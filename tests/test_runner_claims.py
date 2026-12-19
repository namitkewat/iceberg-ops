"""Tests for claim-before-apply, checksums and repair in MigrationRunner."""

from __future__ import annotations

import hashlib
import textwrap
from pathlib import Path

import pyarrow as pa
import pytest

from iceberg_ops.core.utils import create_arrow_table
from iceberg_ops.history import (
    DEFAULT_META_NAMESPACE,
    HISTORY_FORMAT_PROPERTY,
    ConcurrentMigrationError,
    MigrationHistory,
)
from iceberg_ops.results import HistoryRecord, MigrationFailedError, RepairResult
from iceberg_ops.runner import MigrationRunner, migration_checksum

HISTORY_ID = f"{DEFAULT_META_NAMESPACE}.migration_history"

_NOOP = """
from iceberg_ops.migration import BaseMigration
class Migration(BaseMigration):
    version = "{version}"
    description = "step {version}"
    def upgrade(self, ctx): pass
    def downgrade(self, ctx): pass
"""

_FAILING = """
from iceberg_ops.migration import BaseMigration
class Migration(BaseMigration):
    version = "{version}"
    description = "step {version}"
    def upgrade(self, ctx): raise ValueError("boom")
    def downgrade(self, ctx): raise ValueError("cannot undo")
"""

_NO_DOWNGRADE = """
from iceberg_ops.migration import BaseMigration
class Migration(BaseMigration):
    version = "{version}"
    description = "step {version}"
    def upgrade(self, ctx): pass
"""

_INTERRUPTED = """
from iceberg_ops.migration import BaseMigration
class Migration(BaseMigration):
    version = "{version}"
    description = "step {version}"
    def upgrade(self, ctx): raise KeyboardInterrupt()
    def downgrade(self, ctx): pass
"""


def _write(directory: Path, version: str, template: str = _NOOP) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{version}_step.py"
    path.write_text(textwrap.dedent(template.format(version=version)), encoding="utf-8")
    return path


def _runner(catalog, directory: Path, **kwargs) -> MigrationRunner:
    kwargs.setdefault("echo", None)
    return MigrationRunner(catalog, namespace="ns", migrations_dir=str(directory), **kwargs)


def _attempts(runner: MigrationRunner) -> list[tuple[str, int, str | None, str]]:
    return [
        (r["version"], r["attempt"], r["operation"], r["status"])
        for r in runner._history.get_attempts("ns")
    ]


class TestClaimBeforeApply:
    def test_the_claim_is_in_history_while_upgrade_runs(
        self, sqlite_catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        runner = _runner(sqlite_catalog, d, applied_by="job-a")
        seen: list[list[tuple[str, str, str]]] = []
        real_finish = runner._history.finish

        def spying_finish(claim, status, error=None):
            other = MigrationHistory(sqlite_catalog)
            seen.append(
                [(r["version"], r["status"], r["applied_by"]) for r in other.get_all("ns")]
            )
            real_finish(claim, status, error)

        monkeypatch.setattr(runner._history, "finish", spying_finish)

        runner.migrate()

        assert seen == [[("0001", "claimed", "job-a")]]
        assert _attempts(runner) == [("0001", 1, "upgrade", "applied")]

    def test_a_second_run_stops_before_upgrade(
        self, sqlite_catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A run that starts while another holds the claim runs nothing."""
        d = tmp_path / "migrations"
        _write(d, "0001")
        first = _runner(sqlite_catalog, d, applied_by="job-a")
        lines: list[str] = []
        second = _runner(sqlite_catalog, d, applied_by="job-b", echo=lines.append)
        outcome: list[BaseException] = []
        real_finish = first._history.finish

        def finish_after_the_other_run(claim, status, error=None):
            try:
                second.migrate()
            except ConcurrentMigrationError as exc:
                outcome.append(exc)
            real_finish(claim, status, error)

        monkeypatch.setattr(first._history, "finish", finish_after_the_other_run)

        first.migrate()

        assert len(outcome) == 1
        message = str(outcome[0])
        assert "0001 by job-a" in message and "repair --release-claims" in message
        assert not any("Applying" in line for line in lines)
        assert _attempts(first) == [("0001", 1, "upgrade", "applied")]

    def test_rollback_racing_a_migrate_withdraws_its_claim(
        self, sqlite_catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Two runs on different versions: the one that sees the other's claim backs off."""
        d = tmp_path / "migrations"
        _write(d, "0001")
        _write(d, "0002")
        runner = _runner(sqlite_catalog, d)
        runner.migrate(target="0001")
        other = MigrationHistory(sqlite_catalog, applied_by="job-b")
        real_baseline = runner._check_no_concurrent_migration

        def baseline_then_other_claims() -> set[str]:
            baseline = real_baseline()
            other.get_all("ns")
            other.claim("0002", "ns", "step 0002")
            return baseline

        monkeypatch.setattr(runner, "_check_no_concurrent_migration", baseline_then_other_claims)

        with pytest.raises(ConcurrentMigrationError, match="Nothing was run for 0001"):
            runner.rollback(steps=1)

        # No trace of the withdrawn downgrade; the other run's claim is untouched.
        assert _attempts(runner) == [
            ("0001", 1, "upgrade", "applied"),
            ("0002", 1, "upgrade", "claimed"),
        ]

    def test_failed_upgrade_closes_the_claim(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001", _FAILING)
        runner = _runner(memory_catalog, d)

        with pytest.raises(MigrationFailedError):
            runner.migrate()
        with pytest.raises(MigrationFailedError):
            runner.migrate()

        assert _attempts(runner) == [
            ("0001", 1, "upgrade", "failed"),
            ("0001", 2, "upgrade", "failed"),
        ]
        assert runner._history.get_claims("ns") == []

    def test_interrupt_during_upgrade_closes_the_claim(
        self, memory_catalog, tmp_path: Path
    ) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001", _INTERRUPTED)
        runner = _runner(memory_catalog, d)

        with pytest.raises(KeyboardInterrupt):
            runner.migrate()

        (row,) = runner._history.get_attempts("ns")
        assert row["status"] == "failed" and row["error"].startswith("KeyboardInterrupt")

    def test_failed_downgrade_is_recorded_and_the_version_stays_applied(
        self, memory_catalog, tmp_path: Path
    ) -> None:
        d = tmp_path / "migrations"
        path = _write(d, "0001")
        runner = _runner(memory_catalog, d)
        runner.migrate()
        path.write_text(
            textwrap.dedent(_FAILING.format(version="0001")).replace(
                'raise ValueError("boom")', "pass"
            ),
            encoding="utf-8",
        )

        with pytest.raises(RuntimeError, match="Rollback of 0001 failed: cannot undo"):
            runner.rollback()

        assert _attempts(runner) == [
            ("0001", 1, "upgrade", "applied"),
            ("0001", 2, "downgrade", "failed"),
        ]
        assert runner._history.get_applied_versions("ns") == {"0001"}
        assert runner.status().migrations[0].status == "applied"

    def test_unimplemented_downgrade_leaves_no_claim(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001", _NO_DOWNGRADE)
        runner = _runner(memory_catalog, d)
        runner.migrate()

        with pytest.raises(NotImplementedError):
            runner.rollback()

        assert runner._history.get_claims("ns") == []
        assert runner._history.get_applied_versions("ns") == {"0001"}
        # A later migrate is not blocked.
        assert runner.migrate().applied == ()


class TestStaleClaim:
    @pytest.fixture
    def stuck(self, sqlite_catalog, tmp_path: Path) -> MigrationRunner:
        """0001 applied; a run on 0002 died after claiming it."""
        d = tmp_path / "migrations"
        _write(d, "0001")
        _write(d, "0002")
        runner = _runner(sqlite_catalog, d)
        runner.migrate(target="0001")
        MigrationHistory(sqlite_catalog, applied_by="dead-job").claim("0002", "ns", "step 0002")
        return runner

    def test_every_writing_command_refuses(self, stuck: MigrationRunner) -> None:
        for command in (stuck.migrate, stuck.rollback, stuck.stamp):
            with pytest.raises(ConcurrentMigrationError, match="0002 by dead-job") as info:
                command()
            assert "run in progress" in str(info.value)
        assert _attempts(stuck) == [
            ("0001", 1, "upgrade", "applied"),
            ("0002", 1, "upgrade", "claimed"),
        ]

    def test_status_shows_the_claim(self, stuck: MigrationRunner) -> None:
        lines: list[str] = []
        stuck._echo = lines.append

        result = stuck.status()

        assert [m.version for m in result.claimed] == ["0002"]
        assert result.claimed[0].applied_by == "dead-job"
        # A claimed version is neither applied nor something migrate would run.
        assert result.pending == () and [m.version for m in result.applied] == ["0001"]
        assert result.to_dict()["claimed"] == ["0002"]
        assert any("[claimed    ] 0002" in line and "(by dead-job)" in line for line in lines)

    def test_repair_dry_run_changes_nothing(self, stuck: MigrationRunner) -> None:
        result = stuck.repair(release_claims=True, dry_run=True)

        assert isinstance(result, RepairResult) and result.dry_run
        assert [(m.version, m.status) for m in result.released] == [("0002", "claimed")]
        assert stuck._history.get_claims("ns")[0]["version"] == "0002"

    def test_repair_releases_and_migrate_runs_again(self, stuck: MigrationRunner) -> None:
        result = stuck.repair(release_claims=True)

        assert [(m.version, m.status) for m in result.released] == [("0002", "failed")]
        assert result.checksums == () and not result.dry_run
        assert [m.version for m in stuck.migrate().applied] == ["0002"]
        assert _attempts(stuck) == [
            ("0001", 1, "upgrade", "applied"),
            ("0002", 1, "upgrade", "failed"),
            ("0002", 2, "upgrade", "applied"),
        ]
        assert stuck.repair(release_claims=True, checksums=True) == RepairResult(namespace="ns")

    def test_repair_can_be_limited_to_versions(self, stuck: MigrationRunner) -> None:
        assert stuck.repair(release_claims=True, versions=["1"]).released == ()
        assert [m.version for m in stuck.repair(release_claims=True, versions=[2]).released] == [
            "0002"
        ]

    def test_released_downgrade_claim_leaves_the_version_applied(
        self, sqlite_catalog, tmp_path: Path
    ) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        runner = _runner(sqlite_catalog, d)
        runner.migrate()
        MigrationHistory(sqlite_catalog).claim("0001", "ns", "step 0001", operation="downgrade")

        result = runner.repair(release_claims=True)

        assert [(m.version, m.status) for m in result.released] == [("0001", "applied")]
        assert runner._history.get_applied_versions("ns") == {"0001"}

    def test_repair_needs_to_be_told_what_to_do(self, stuck: MigrationRunner) -> None:
        with pytest.raises(ValueError, match="release_claims=True, checksums=True"):
            stuck.repair()
        with pytest.raises(ValueError, match="Invalid version"):
            stuck.repair(release_claims=True, versions=["abc"])


class TestChecksums:
    def test_checksum_ignores_line_endings(self, tmp_path: Path) -> None:
        lf = tmp_path / "lf.py"
        crlf = tmp_path / "crlf.py"
        cr = tmp_path / "cr.py"
        lf.write_bytes(b"a = 1\nb = 2\n")
        crlf.write_bytes(b"a = 1\r\nb = 2\r\n")
        cr.write_bytes(b"a = 1\rb = 2\r")

        expected = hashlib.sha256(b"a = 1\nb = 2\n").hexdigest()

        assert migration_checksum(lf) == migration_checksum(str(crlf)) == expected
        assert migration_checksum(cr) == expected
        assert migration_checksum(lf) != hashlib.sha256(b"a = 1\nb = 3\n").hexdigest()

    def test_migrate_and_stamp_record_the_file_checksum(
        self, memory_catalog, tmp_path: Path
    ) -> None:
        d = tmp_path / "migrations"
        first = _write(d, "0001")
        second = _write(d, "0002")
        runner = _runner(memory_catalog, d)
        runner.migrate(target="0001")
        runner.stamp()

        rows = runner._history.get_attempts("ns")

        assert [(r["version"], r["operation"], r["checksum"]) for r in rows] == [
            ("0001", "upgrade", migration_checksum(first)),
            ("0002", "stamp", migration_checksum(second)),
        ]
        assert runner.status().edited == ()

    def test_an_edited_applied_file_is_reported_and_repaired(
        self, memory_catalog, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        d = tmp_path / "migrations"
        first = _write(d, "0001")
        _write(d, "0002")
        lines: list[str] = []
        runner = _runner(memory_catalog, d, echo=lines.append)
        runner.migrate(target="0001")
        first.write_text(first.read_text(encoding="utf-8") + "# edited later\n", encoding="utf-8")

        status = runner.status()
        assert [m.version for m in status.edited] == ["0001"]
        assert status.to_dict()["edited"] == ["0001"]
        assert any("0001" in line and "(file changed since applied)" in line for line in lines)

        # migrate warns and carries on; the edited version is not re-run.
        lines.clear()
        with caplog.at_level("WARNING", logger="iceberg_ops.runner"):
            applied = runner.migrate().applied
        assert [m.version for m in applied] == ["0002"]
        assert any("[warning] changed since applied: 0001" in line for line in lines)
        assert "changed after being applied" in caplog.text

        preview = runner.repair(checksums=True, dry_run=True)
        assert [m.version for m in preview.checksums] == ["0001"]
        assert [m.version for m in runner.status().edited] == ["0001"]

        done = runner.repair(checksums=True)
        assert [m.version for m in done.checksums] == ["0001"] and done.released == ()
        assert runner.status().edited == ()
        assert _attempts(runner) == [
            ("0001", 1, "upgrade", "applied"),
            ("0001", 2, "repair", "applied"),
            ("0002", 1, "upgrade", "applied"),
        ]
        assert runner._history.get_all("ns")[0]["checksum"] == migration_checksum(first)
        assert runner.repair(checksums=True).checksums == ()

    def test_a_rolled_back_version_is_not_edited(self, memory_catalog, tmp_path: Path) -> None:
        """Editing a migration that is not applied is the normal way to fix it."""
        d = tmp_path / "migrations"
        first = _write(d, "0001")
        runner = _runner(memory_catalog, d)
        runner.migrate()
        runner.rollback()
        first.write_text(first.read_text(encoding="utf-8") + "# fixed\n", encoding="utf-8")

        assert runner.status().edited == ()
        runner.migrate()
        assert runner.status().edited == ()
        assert runner._history.get_all("ns")[0]["checksum"] == migration_checksum(first)


class TestHistoryCommand:
    def test_history_lists_every_attempt(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        path = _write(d, "0001", _FAILING)
        lines: list[str] = []
        runner = _runner(memory_catalog, d, echo=lines.append, applied_by="job-a")
        with pytest.raises(MigrationFailedError):
            runner.migrate()
        path.write_text(textwrap.dedent(_NOOP.format(version="0001")), encoding="utf-8")
        runner.migrate()
        runner.rollback()
        lines.clear()

        result = runner.history()

        assert all(isinstance(r, HistoryRecord) for r in result.records)
        assert [(r.attempt, r.operation, r.status) for r in result.records] == [
            (1, "upgrade", "failed"),
            (2, "upgrade", "applied"),
            (3, "downgrade", "rolled_back"),
        ]
        first = result.records[0]
        assert first.error == "ValueError: boom" and first.applied_by == "job-a"
        assert first.duration_ms is not None and first.checksum and first.tool_version
        assert first.started_at is not None and first.recorded_at >= first.started_at
        data = result.to_dict()["records"][2]
        assert data["operation"] == "downgrade" and data["attempt"] == 3
        header = next(line for line in lines if line.lstrip().startswith("VERSION"))
        assert header.split() == [
            "VERSION",
            "#",
            "OPERATION",
            "STATUS",
            "APPLIED",
            "AT",
            "BY",
            "DESCRIPTION",
        ]
        body = [line.split()[:4] for line in lines if line.lstrip().startswith("0001")]
        assert body == [
            ["0001", "1", "upgrade", "failed"],
            ["0001", "2", "upgrade", "applied"],
            ["0001", "3", "downgrade", "rolled_back"],
        ]


class TestHistoryFromAnOlderRelease:
    def _old_history(self, catalog) -> None:
        schema = pa.schema(list(MigrationHistory.SCHEMA)[:6])
        catalog.create_namespace_if_not_exists(DEFAULT_META_NAMESPACE)
        tbl = catalog.create_table(
            HISTORY_ID, schema=schema, properties={HISTORY_FORMAT_PROPERTY: "1"}
        )
        tbl.append(
            create_arrow_table(
                schema,
                [
                    {
                        "version": "0001",
                        "namespace": "ns",
                        "description": "step 0001",
                        "applied_at": "2026-11-09T07:00:00+00:00",
                        "status": "applied",
                        "error": None,
                    }
                ],
            )
        )

    def test_status_reads_it_and_migrate_upgrades_it(self, sqlite_catalog, tmp_path: Path) -> None:
        self._old_history(sqlite_catalog)
        d = tmp_path / "migrations"
        _write(d, "0001")
        _write(d, "0002")
        runner = _runner(sqlite_catalog, d)

        before = runner.status()
        assert [(m.version, m.status) for m in before.migrations] == [
            ("0001", "applied"),
            ("0002", "pending"),
        ]
        # No checksum was recorded by the older release: nothing to compare.
        assert before.edited == () and before.migrations[0].applied_by is None
        assert sqlite_catalog.load_table(HISTORY_ID).properties[HISTORY_FORMAT_PROPERTY] == "1"

        assert [m.version for m in runner.migrate().applied] == ["0002"]

        assert sqlite_catalog.load_table(HISTORY_ID).properties[HISTORY_FORMAT_PROPERTY] == "2"
        assert _attempts(runner) == [
            ("0001", 1, None, "applied"),
            ("0002", 1, "upgrade", "applied"),
        ]
        history = runner.history()
        assert history.records[0].operation is None and history.records[0].checksum is None
        # The old row can be rolled back like any other.
        runner.rollback(target="0000")
        assert runner._history.get_applied_versions("ns") == set()
