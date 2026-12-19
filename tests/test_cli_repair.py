"""CLI tests for ``repair``, attempt history and the checks built on them."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from click.testing import CliRunner

from iceberg_ops.cli import EXIT_CHECK_FAILED, main
from iceberg_ops.core.catalog import CatalogFactory
from iceberg_ops.history import MigrationHistory

_ARGS = ["--catalog", "sqlite", "--namespace", "ns", "--db-path", "catalog.db"]
_ARGS += ["--warehouse", "warehouse"]
_JSON = [*_ARGS, "--format", "json"]

_NOOP = """
from iceberg_ops.migration import BaseMigration
class Migration(BaseMigration):
    version = "{version}"
    description = "step {version}"
    def upgrade(self, ctx): pass
    def downgrade(self, ctx): pass
"""


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty working directory with two no-op migrations."""
    monkeypatch.chdir(tmp_path)
    migrations = tmp_path / "migrations"
    migrations.mkdir()
    for version in ("0001", "0002"):
        (migrations / f"{version}_step.py").write_text(
            textwrap.dedent(_NOOP.format(version=version)), encoding="utf-8"
        )
    return tmp_path


def _run(*args: str, json_output: bool = False):
    return CliRunner().invoke(main, [*(_JSON if json_output else _ARGS), *args])


def _claim_as_a_dead_job(project: Path, version: str, operation: str = "upgrade") -> None:
    """Leave a claim in the history, as a run that was killed would."""
    catalog = CatalogFactory.build(
        "sqlite", db_path=str(project / "catalog.db"), warehouse_dir=str(project / "warehouse")
    )
    try:
        MigrationHistory(catalog, applied_by="dead-job").claim(
            version, "ns", f"step {version}", operation=operation
        )
    finally:
        catalog.close()


class TestStaleClaim:
    def test_migrate_refuses_and_says_how_to_recover(self, project: Path) -> None:
        assert _run("migrate", "--target", "1").exit_code == 0
        _claim_as_a_dead_job(project, "0002")

        result = _run("migrate")

        assert result.exit_code == 1, result.output
        assert "run in progress: 0002 by dead-job" in result.output
        assert "iceberg-ops repair --release-claims" in result.output
        assert "Applying" not in result.output

    def test_status_and_check_report_the_claim(self, project: Path) -> None:
        assert _run("migrate", "--target", "1").exit_code == 0
        _claim_as_a_dead_job(project, "0002")

        status = _run("status")
        check = _run("check", "--allow-pending")
        data = json.loads(_run("check", "--allow-pending", json_output=True).output)

        assert "[claimed    ] 0002 - step 0002" in status.output
        assert "(by dead-job)" in status.output
        assert check.exit_code == EXIT_CHECK_FAILED, check.output
        assert "[x] 1 version(s) claimed by an unfinished run" in check.output
        assert "repair --release-claims" in check.output
        assert data["ok"] is False and data["problems"]["claimed"] == ["0002"]
        assert data["problems"]["pending"] == []

    def test_release_claims_then_migrate(self, project: Path) -> None:
        assert _run("migrate", "--target", "1").exit_code == 0
        _claim_as_a_dead_job(project, "0002")

        preview = _run("repair", "--release-claims", "--dry-run")
        assert preview.exit_code == 0, preview.output
        assert "[released] 0002 - claim of dead-job (upgrade) would be released" in preview.output
        assert "Nothing was changed." in preview.output
        assert _run("migrate").exit_code == 1

        done = _run("repair", "--release-claims")
        assert done.exit_code == 0, done.output
        assert "[released] 0002 - claim of dead-job (upgrade) was released" in done.output

        migrate = _run("migrate")
        assert migrate.exit_code == 0, migrate.output
        assert "[ok] 0002 applied." in migrate.output
        assert _run("check").exit_code == 0

    def test_repair_json_and_version_filter(self, project: Path) -> None:
        assert _run("migrate").exit_code == 0
        _claim_as_a_dead_job(project, "0002", operation="downgrade")

        other = json.loads(_run("repair", "--release-claims", "1", json_output=True).output)
        mine = json.loads(_run("repair", "--release-claims", "2", json_output=True).output)

        assert other == {
            "namespace": "ns",
            "dry_run": False,
            "released": [],
            "checksums": [],
            "accepted_drift": [],
        }
        assert [(m["version"], m["status"]) for m in mine["released"]] == [("0002", "applied")]
        assert mine["released"][0]["applied_by"] == "dead-job"
        # The released rollback left the version applied.
        assert _run("check").exit_code == 0

    def test_repair_usage_errors(self, project: Path) -> None:
        nothing = _run("repair")
        bad = _run("repair", "--release-claims", "abc")

        assert (
            nothing.exit_code == 2
            and "--release-claims, --checksums or --accept-drift" in nothing.output
        )
        assert bad.exit_code == 2 and "Invalid version" in bad.output

    def test_nothing_to_repair(self, project: Path) -> None:
        assert _run("migrate").exit_code == 0
        result = _run("repair", "--release-claims", "--checksums")
        assert result.exit_code == 0 and "[ns] Nothing to repair." in result.output


class TestEditedMigration:
    def _edit(self, project: Path, version: str) -> None:
        path = project / "migrations" / f"{version}_step.py"
        path.write_text(path.read_text(encoding="utf-8") + "# edited\n", encoding="utf-8")

    def test_check_fails_until_the_checksum_is_repaired(self, project: Path) -> None:
        assert _run("migrate").exit_code == 0
        assert _run("check").exit_code == 0
        self._edit(project, "0001")

        check = _run("check")
        data = json.loads(_run("check", json_output=True).output)
        status = _run("status")

        assert check.exit_code == EXIT_CHECK_FAILED, check.output
        assert "[x] 1 applied migration(s) edited since (see repair --checksums): 0001" in (
            check.output
        )
        assert data["problems"]["edited"] == ["0001"] and data["ok"] is False
        assert "0001 - step 0001" in status.output
        assert "(file changed since applied)" in status.output

        preview = _run("repair", "--checksums", "--dry-run")
        assert "[checksum] 0001 - checksum would be re-recorded from the file" in preview.output
        assert _run("check").exit_code == EXIT_CHECK_FAILED

        done = _run("repair", "--checksums")
        assert done.exit_code == 0, done.output
        assert "[checksum] 0001 - checksum was re-recorded from the file" in done.output
        assert _run("check").exit_code == 0

    def test_migrate_warns_about_an_edited_file_and_still_runs(self, project: Path) -> None:
        assert _run("migrate", "--target", "1").exit_code == 0
        self._edit(project, "0001")

        result = _run("migrate")

        assert result.exit_code == 0, result.output
        assert "[warning] changed since applied: 0001" in result.output
        assert "[ok] 0002 applied." in result.output

    def test_line_ending_change_is_not_an_edit(self, project: Path) -> None:
        assert _run("migrate").exit_code == 0
        path = project / "migrations" / "0001_step.py"
        crlf, lf = bytes((13, 10)), bytes((10,))
        unix = path.read_bytes().replace(crlf, lf)
        # Rewrite the file with the other line ending than it has now.
        flipped = unix if crlf in path.read_bytes() else unix.replace(lf, crlf)
        assert flipped != path.read_bytes()
        path.write_bytes(flipped)

        assert _run("check").exit_code == 0


class TestHistoryAttempts:
    def test_history_has_one_line_per_attempt(self, project: Path) -> None:
        assert _run("migrate").exit_code == 0
        assert _run("rollback").exit_code == 0
        assert _run("migrate").exit_code == 0

        text = _run("history")
        data = json.loads(_run("history", json_output=True).output)

        assert text.exit_code == 0, text.output
        rows = [line.split()[:4] for line in text.output.splitlines() if line.startswith("  000")]
        assert rows == [
            ["0001", "1", "upgrade", "applied"],
            ["0002", "1", "upgrade", "applied"],
            ["0002", "2", "downgrade", "rolled_back"],
            ["0002", "3", "upgrade", "applied"],
        ]
        records = data["records"]
        assert [(r["version"], r["attempt"], r["operation"], r["status"]) for r in records] == [
            ("0001", 1, "upgrade", "applied"),
            ("0002", 1, "upgrade", "applied"),
            ("0002", 2, "downgrade", "rolled_back"),
            ("0002", 3, "upgrade", "applied"),
        ]
        assert set(records[0]) == {
            "version",
            "description",
            "attempt",
            "operation",
            "status",
            "started_at",
            "recorded_at",
            "duration_ms",
            "error",
            "checksum",
            "tool_version",
            "applied_by",
        }
        assert len(records[0]["checksum"]) == 64

    def test_applied_by_comes_from_the_environment(
        self, project: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ICEBERG_OPS_APPLIED_BY", "release-pipeline#118")
        assert _run("migrate").exit_code == 0

        data = json.loads(_run("history", json_output=True).output)

        assert {r["applied_by"] for r in data["records"]} == {"release-pipeline#118"}
        assert "release-pipeline#118" in _run("history").output
