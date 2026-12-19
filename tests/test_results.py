"""Tests for the result objects the MigrationRunner commands return."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest

from iceberg_ops.results import (
    HistoryResult,
    MigrateResult,
    MigrationFailedError,
    MigrationState,
    PlanResult,
    RollbackResult,
    StampResult,
    StatusResult,
)
from iceberg_ops.runner import MigrationRunner

_NOOP = """
from iceberg_ops.migration import BaseMigration
class Migration(BaseMigration):
    version = "{version}"
    description = "{description}"
    def upgrade(self, ctx): pass
    def downgrade(self, ctx): pass
"""

_FAILING = """
from iceberg_ops.migration import BaseMigration
class Migration(BaseMigration):
    version = "{version}"
    description = "{description}"
    def upgrade(self, ctx): raise ValueError("boom")
    def downgrade(self, ctx): pass
"""


def _write(directory: Path, version: str, *, template: str = _NOOP) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{version}_step.py"
    text = template.format(version=version, description=f"step {version}")
    path.write_text(textwrap.dedent(text), encoding="utf-8")
    return path


def _runner(catalog, directory: Path, **kwargs) -> MigrationRunner:
    return MigrationRunner(catalog, namespace="ns", migrations_dir=str(directory), **kwargs)


def _versions(states) -> list[str]:
    return [m.version for m in states]


class TestStatusResult:
    def test_nothing_applied_yet(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        _write(d, "0002")

        result = _runner(memory_catalog, d).status()

        assert isinstance(result, StatusResult)
        assert result.namespace == "ns"
        assert _versions(result.migrations) == ["0001", "0002"]
        assert {m.status for m in result.migrations} == {"pending"}
        assert _versions(result.pending) == ["0001", "0002"]
        assert result.applied == () and result.failed == ()
        assert result.out_of_order == () and result.missing_files == ()
        assert all(m.recorded_at is None for m in result.migrations)

    def test_applied_and_rolled_back(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        _write(d, "0002")
        runner = _runner(memory_catalog, d)
        runner.migrate()
        runner.rollback(steps=1)

        result = runner.status()

        assert [(m.version, m.status) for m in result.migrations] == [
            ("0001", "applied"),
            ("0002", "rolled_back"),
        ]
        assert _versions(result.applied) == ["0001"]
        # A rolled-back version is pending again: migrate would apply it.
        assert _versions(result.pending) == ["0002"]
        assert all(m.recorded_at for m in result.migrations)

    def test_failed_migration_carries_its_error(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        _write(d, "0002", template=_FAILING)
        runner = _runner(memory_catalog, d)
        with pytest.raises(RuntimeError):
            runner.migrate()

        result = runner.status()

        assert _versions(result.failed) == ["0002"]
        assert result.failed[0].error == "ValueError: boom"
        assert _versions(result.pending) == ["0002"]

    def test_out_of_order_and_missing_file(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0002")
        third = _write(d, "0003")
        runner = _runner(memory_catalog, d)
        runner.migrate()
        # A branch with an older number is merged late, and a file is lost.
        _write(d, "0001")
        third.unlink()

        result = runner.status()

        assert _versions(result.out_of_order) == ["0001"]
        assert _versions(result.missing_files) == ["0003"]
        missing = result.missing_files[0]
        assert missing.file_missing and missing.status == "applied"
        assert missing.description == "step 0003"
        # The lost file is not "pending": there is nothing to apply.
        assert _versions(result.pending) == ["0001"]

    def test_to_dict_is_json_serialisable(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        _write(d, "0002")
        runner = _runner(memory_catalog, d)
        runner.migrate(target="0001")

        data = json.loads(json.dumps(runner.status().to_dict()))

        assert data["namespace"] == "ns"
        assert data["pending"] == ["0002"]
        assert data["failed"] == [] and data["out_of_order"] == []
        assert data["claimed"] == [] and data["edited"] == []
        assert data["migrations"][0] == {
            "version": "0001",
            "description": "step 0001",
            "status": "applied",
            "recorded_at": data["migrations"][0]["recorded_at"],
            "error": None,
            "file_missing": False,
            "applied_by": data["migrations"][0]["applied_by"],
            "edited": False,
            "risk": None,
        }


class TestCommandResults:
    def test_plan(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        for version in ("0001", "0002", "0003"):
            _write(d, version)

        result = _runner(memory_catalog, d).plan(target=2)

        assert isinstance(result, PlanResult)
        assert result.target == "0002"
        assert _versions(result.pending) == ["0001", "0002"]
        assert result.to_dict()["pending"][0]["status"] == "pending"

    def test_migrate_returns_what_this_run_applied(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        _write(d, "0002")
        runner = _runner(memory_catalog, d)

        first = runner.migrate(target="0001")
        second = runner.migrate()
        third = runner.migrate()

        assert isinstance(first, MigrateResult)
        assert (first.target, _versions(first.applied)) == ("0001", ["0001"])
        assert (second.target, _versions(second.applied)) == (None, ["0002"])
        assert third.applied == ()
        assert {m.status for m in (*first.applied, *second.applied)} == {"applied"}

    def test_failure_says_what_was_applied_before_it(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        _write(d, "0002", template=_FAILING)
        _write(d, "0003")

        with pytest.raises(MigrationFailedError, match="Migration 0002 failed: boom") as excinfo:
            _runner(memory_catalog, d).migrate()

        assert isinstance(excinfo.value, RuntimeError)
        assert excinfo.value.version == "0002"
        assert _versions(excinfo.value.applied) == ["0001"]

    def test_rollback(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        for version in ("0001", "0002", "0003"):
            _write(d, version)
        runner = _runner(memory_catalog, d)
        runner.migrate()

        preview = runner.rollback(steps=2, dry_run=True)
        done = runner.rollback(steps=2)
        nothing = runner.rollback(target="0001")

        assert isinstance(preview, RollbackResult)
        assert preview.dry_run and _versions(preview.rolled_back) == ["0003", "0002"]
        assert {m.status for m in preview.rolled_back} == {"applied"}
        assert not done.dry_run and _versions(done.rolled_back) == ["0003", "0002"]
        assert {m.status for m in done.rolled_back} == {"rolled_back"}
        assert nothing.rolled_back == ()

    def test_stamp(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        _write(d, "0002")
        runner = _runner(memory_catalog, d)

        preview = runner.stamp(dry_run=True)
        done = runner.stamp(target="0001")
        rest = runner.stamp()
        again = runner.stamp()

        assert isinstance(preview, StampResult)
        assert preview.dry_run and _versions(preview.stamped) == ["0001", "0002"]
        assert {m.status for m in preview.stamped} == {"pending"}
        assert _versions(done.stamped) == ["0001"] and done.stamped[0].status == "applied"
        assert _versions(rest.stamped) == ["0002"]
        assert again.stamped == ()

    def test_history(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        _write(d, "0002", template=_FAILING)
        runner = _runner(memory_catalog, d)
        empty = runner.history()
        with pytest.raises(RuntimeError):
            runner.migrate()

        result = runner.history()

        assert isinstance(empty, HistoryResult) and empty.records == ()
        assert [(m.version, m.status) for m in result.records] == [
            ("0001", "applied"),
            ("0002", "failed"),
        ]
        assert result.records[1].error == "ValueError: boom"
        assert json.loads(json.dumps(result.to_dict()))["records"][0]["version"] == "0001"


class TestEcho:
    def test_default_prints_the_report(self, memory_catalog, tmp_path: Path, capsys) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        _runner(memory_catalog, d).status()
        assert "Migration Status" in capsys.readouterr().out

    def test_none_runs_silently(self, memory_catalog, tmp_path: Path, capsys) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        runner = _runner(memory_catalog, d, echo=None)

        runner.plan()
        result = runner.migrate()
        runner.status()
        runner.history()
        runner.rollback(dry_run=True)
        runner.stamp(dry_run=True)

        captured = capsys.readouterr()
        assert captured.out == "" and captured.err == ""
        assert _versions(result.applied) == ["0001"]

    def test_callable_receives_the_report_lines(
        self, memory_catalog, tmp_path: Path, capsys
    ) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        lines: list[str] = []

        _runner(memory_catalog, d, echo=lines.append).migrate()

        assert capsys.readouterr().out == ""
        assert any("Applying 0001 - step 0001" in line for line in lines)
        assert any("[ok] 0001 applied." in line for line in lines)


class TestMigrationState:
    def test_is_immutable(self) -> None:
        state = MigrationState(version="0001", description="x", status="applied")
        with pytest.raises(AttributeError):
            state.status = "failed"  # type: ignore[misc]

    def test_defaults(self) -> None:
        state = MigrationState(version="0001", description="x", status="pending")
        assert state.to_dict() == {
            "version": "0001",
            "description": "x",
            "status": "pending",
            "recorded_at": None,
            "error": None,
            "file_missing": False,
            "applied_by": None,
            "edited": False,
            "risk": None,
        }
