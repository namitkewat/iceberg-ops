"""Tests for migration risk classes and the destructive-migration guard."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pyarrow as pa
import pytest
from click.testing import CliRunner

from iceberg_ops.autogen import (
    MigrationOp,
    diff_table,
    op_risk,
    ops_risk,
    render_migration_file,
)
from iceberg_ops.cli import main
from iceberg_ops.migration import RISK_LEVELS, BaseMigration
from iceberg_ops.results import DestructiveMigrationError
from iceberg_ops.runner import MigrationRunner

_MIGRATION = """
import pyarrow as pa
from iceberg_ops.migration import BaseMigration
class Migration(BaseMigration):
    version = "{version}"
    description = "step {version}"
{risk_line}
    def upgrade(self, ctx):
        ctx.create_table_if_not_exists("t{version}", pa.schema([pa.field("id", pa.int64())]))
    def downgrade(self, ctx):
        ctx.drop_table_if_exists("t{version}")
"""


def _write(directory: Path, version: str, risk: str | None = None) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    risk_line = f"    risk = {risk!r}" if risk is not None else ""
    (directory / f"{version}_step.py").write_text(
        textwrap.dedent(_MIGRATION.format(version=version, risk_line=risk_line)),
        encoding="utf-8",
    )


def _runner(catalog, directory: Path, **kwargs) -> MigrationRunner:
    kwargs.setdefault("echo", None)
    return MigrationRunner(catalog, namespace="ns", migrations_dir=str(directory), **kwargs)


class TestOpRisk:
    @pytest.mark.parametrize(
        ("op", "expected"),
        [
            (MigrationOp("add_column", {"name": "a"}), "safe"),
            (MigrationOp("rename_column", {"old_name": "a", "new_name": "b"}), "safe"),
            (MigrationOp("delete_column", {"name": "a"}), "destructive"),
            (MigrationOp("type_change", {"name": "a"}), "irreversible"),
            (MigrationOp("add_partition_field", {"partition_name": "p"}), "safe"),
            (MigrationOp("remove_partition_field", {"partition_name": "p"}), "irreversible"),
            (MigrationOp("set_sort_order", {"sort_fields": []}), "irreversible"),
            (
                MigrationOp("set_sort_order", {"sort_fields": [], "old_sort_fields": []}),
                "safe",
            ),
            (MigrationOp("set_property", {"key": "k", "value": "v"}), "safe"),
            (MigrationOp("remove_property", {"key": "k", "old_value": "v"}), "safe"),
            (MigrationOp("remove_property", {"key": "k", "old_value": None}), "irreversible"),
        ],
    )
    def test_each_op_kind(self, op: MigrationOp, expected: str) -> None:
        assert op_risk(op) == expected
        assert expected in RISK_LEVELS

    def test_a_migration_takes_its_highest_risk(self) -> None:
        add = MigrationOp("add_column", {"name": "a"})
        widen = MigrationOp("type_change", {"name": "a"})
        drop = MigrationOp("delete_column", {"name": "a"})
        assert ops_risk([]) == "safe"
        assert ops_risk([add]) == "safe"
        assert ops_risk([add, widen]) == "irreversible"
        assert ops_risk([widen, drop, add]) == "destructive"

    def test_base_migration_declares_nothing(self) -> None:
        assert BaseMigration.risk is None

    def test_generated_file_declares_its_risk(self, memory_catalog) -> None:
        memory_catalog.create_namespace("ns")
        tbl = memory_catalog.create_table(
            "ns.t", schema=pa.schema([pa.field("id", pa.int64()), pa.field("old", pa.string())])
        )
        keep = diff_table(
            tbl, pa.schema([pa.field("id", pa.int64()), pa.field("old", pa.string())])
        )
        drop = diff_table(tbl, pa.schema([pa.field("id", pa.int64())]))

        assert keep.risk == "safe" and drop.risk == "destructive"
        for plan in (keep, drop):
            source = render_migration_file(
                version="0002", description="x", ops=plan.ops, target_table="t"
            )
            assert f"    risk = {plan.risk!r}\n" in source
            compile(source, "generated.py", "exec")


class TestDestructiveGuard:
    def test_destructive_migration_stops_the_whole_run(
        self, sqlite_catalog, tmp_path: Path
    ) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001", "safe")
        _write(d, "0002", "destructive")
        _write(d, "0003")
        runner = _runner(sqlite_catalog, d)

        with pytest.raises(DestructiveMigrationError, match="0002") as info:
            runner.migrate()

        assert isinstance(info.value, RuntimeError)
        assert info.value.versions == ("0002",)
        assert "--allow-destructive" in str(info.value)
        # Nothing ran, not even the safe migration before it, and nothing was recorded.
        assert not sqlite_catalog.table_exists("ns.t0001")
        assert runner._history.get_all("ns") == []

    def test_allow_destructive_runs_everything(self, sqlite_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001", "safe")
        _write(d, "0002", "destructive")
        runner = _runner(sqlite_catalog, d)

        result = runner.migrate(allow_destructive=True)

        assert [(m.version, m.risk) for m in result.applied] == [
            ("0001", "safe"),
            ("0002", "destructive"),
        ]
        assert sqlite_catalog.table_exists("ns.t0002")

    def test_a_target_below_the_destructive_version_is_not_blocked(
        self, sqlite_catalog, tmp_path: Path
    ) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001", "irreversible")
        _write(d, "0002", "destructive")
        runner = _runner(sqlite_catalog, d)

        assert [m.version for m in runner.migrate(target="0001").applied] == ["0001"]
        with pytest.raises(DestructiveMigrationError):
            runner.migrate()
        # Once it is applied there is nothing left to guard.
        runner.migrate(allow_destructive=True)
        assert runner.migrate().applied == ()

    def test_undeclared_risk_runs_as_before(self, sqlite_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001")
        runner = _runner(sqlite_catalog, d)

        result = runner.migrate()

        assert [(m.version, m.risk) for m in result.applied] == [("0001", None)]

    def test_plan_and_status_show_the_declared_risk(self, sqlite_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001", "safe")
        _write(d, "0002", "destructive")
        _write(d, "0003")
        lines: list[str] = []
        runner = _runner(sqlite_catalog, d, echo=lines.append)

        plan = runner.plan()

        assert [(m.version, m.risk) for m in plan.pending] == [
            ("0001", "safe"),
            ("0002", "destructive"),
            ("0003", None),
        ]
        assert plan.to_dict()["pending"][1]["risk"] == "destructive"
        assert any(line.endswith("0002 - step 0002  (destructive)") for line in lines)
        assert any(line.endswith("0003 - step 0003") for line in lines)
        assert any(
            "Destructive: 0002. migrate needs --allow-destructive" in line for line in lines
        )
        assert [m.risk for m in runner.status().migrations] == ["safe", "destructive", None]

    def test_unknown_risk_is_a_load_error(self, sqlite_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001", "dangerous")
        runner = _runner(sqlite_catalog, d)
        with pytest.raises(RuntimeError, match="risk 'dangerous' is not one of"):
            runner.plan()


_ARGS = ["--catalog", "sqlite", "--namespace", "ns", "--db-path", "catalog.db"]
_ARGS += ["--warehouse", "warehouse"]


class TestCli:
    @pytest.fixture
    def project(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
        monkeypatch.chdir(tmp_path)
        _write(tmp_path / "migrations", "0001", "safe")
        _write(tmp_path / "migrations", "0002", "destructive")
        return tmp_path

    def test_migrate_refuses_then_runs_with_the_flag(self, project: Path) -> None:
        runner = CliRunner()

        refused = runner.invoke(main, [*_ARGS, "migrate"])
        plan = runner.invoke(main, [*_ARGS, "--format", "json", "plan"])
        allowed = runner.invoke(main, [*_ARGS, "migrate", "--allow-destructive"])

        assert refused.exit_code == 1, refused.output
        assert "Pending migration(s) 0002" in refused.output
        assert "Nothing was applied" in refused.output
        assert "Applying" not in refused.output
        assert [m["risk"] for m in json.loads(plan.stdout)["pending"]] == ["safe", "destructive"]
        assert allowed.exit_code == 0, allowed.output
        assert "[ok] 0002 applied." in allowed.output

    def test_revision_reports_the_risk_of_what_it_generated(self, project: Path) -> None:
        runner = CliRunner()
        assert runner.invoke(main, [*_ARGS, "migrate", "--allow-destructive"]).exit_code == 0
        (project / "target.yaml").write_text(
            "strict: true\ncolumns:\n  - {name: other, type: string}\n", encoding="utf-8"
        )

        result = runner.invoke(
            main,
            [
                *_ARGS,
                "revision",
                "-m",
                "replace id",
                "--autogenerate",
                "--target-table",
                "t0001",
                "--target-schema-yaml",
                "target.yaml",
            ],
        )

        assert result.exit_code == 0, result.output
        assert "Risk: destructive (it drops data)" in result.output
        source = (project / "migrations" / "0003_replace_id.py").read_text(encoding="utf-8")
        assert "    risk = 'destructive'\n" in source
        assert runner.invoke(main, [*_ARGS, "migrate"]).exit_code == 1
        assert runner.invoke(main, [*_ARGS, "migrate", "--allow-destructive"]).exit_code == 0
