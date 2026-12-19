"""Tests for the saved plan: review a plan, then apply it only if nothing changed."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from click.testing import CliRunner

from iceberg_ops import __version__
from iceberg_ops.cli import main
from iceberg_ops.results import (
    PLAN_FORMAT,
    DestructiveMigrationError,
    MigrationState,
    PlanChangedError,
    PlanResult,
)
from iceberg_ops.runner import MigrationRunner, migration_checksum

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


def _write(directory: Path, version: str, risk: str | None = None) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    risk_line = f"    risk = {risk!r}" if risk is not None else ""
    path = directory / f"{version}_step.py"
    path.write_text(
        textwrap.dedent(_MIGRATION.format(version=version, risk_line=risk_line)),
        encoding="utf-8",
    )
    return path


def _runner(catalog, directory: Path) -> MigrationRunner:
    return MigrationRunner(catalog, namespace="ns", migrations_dir=str(directory), echo=None)


def _applied(runner: MigrationRunner) -> list[str]:
    return [m.version for m in runner.status().applied]


@pytest.fixture
def migrations(tmp_path: Path) -> Path:
    """A migrations directory with versions 0001 to 0003."""
    d = tmp_path / "migrations"
    for version in ("0001", "0002", "0003"):
        _write(d, version)
    return d


# ---------------------------------------------------------------------------
# The plan itself
# ---------------------------------------------------------------------------


class TestPlanResult:
    def test_plan_records_applied_versions_and_pending_checksums(
        self, memory_catalog, migrations: Path
    ) -> None:
        runner = _runner(memory_catalog, migrations)
        runner.migrate(target="0001")

        plan = runner.plan()

        assert plan.applied == ("0001",)
        assert [m.version for m in plan.pending] == ["0002", "0003"]
        assert plan.checksums == {
            "0002": migration_checksum(migrations / "0002_step.py"),
            "0003": migration_checksum(migrations / "0003_step.py"),
        }
        data = plan.to_dict()
        assert data["applied"] == ["0001"] and data["checksums"] == plan.checksums
        json.dumps(data)

    def test_plan_writes_nothing_to_the_catalog(self, memory_catalog, migrations: Path) -> None:
        _runner(memory_catalog, migrations).plan()
        assert memory_catalog.list_namespaces() == []

    def test_save_and_load_round_trip(
        self, memory_catalog, migrations: Path, tmp_path: Path
    ) -> None:
        _write(migrations, "0004", risk="destructive")
        runner = _runner(memory_catalog, migrations)
        runner.migrate(target="0001")
        plan = runner.plan(target="0004")
        path = tmp_path / "plan.json"

        plan.save(path)
        loaded = PlanResult.load(path)

        assert loaded.namespace == "ns" and loaded.target == "0004"
        assert loaded.applied == plan.applied and loaded.checksums == plan.checksums
        assert [(m.version, m.description, m.status, m.risk) for m in loaded.pending] == [
            ("0002", "step 0002", "pending", None),
            ("0003", "step 0003", "pending", None),
            ("0004", "step 0004", "pending", "destructive"),
        ]
        assert plan.differences(loaded) == [] and loaded.differences(plan) == []

    def test_saved_file_is_plain_json_with_lf_endings(
        self, memory_catalog, migrations: Path, tmp_path: Path
    ) -> None:
        path = tmp_path / "plan.json"
        _runner(memory_catalog, migrations).plan(target=1).save(path)

        raw = path.read_bytes()
        assert bytes((13,)) not in raw and raw.endswith(b"}\n")
        document = json.loads(raw)
        assert document["format"] == PLAN_FORMAT and document["tool_version"] == __version__
        assert document["created_at"].endswith("+00:00")
        assert document["namespace"] == "ns" and document["target"] == "0001"
        assert document["applied"] == []
        assert document["pending"] == [
            {
                "version": "0001",
                "description": "step 0001",
                "risk": None,
                "checksum": migration_checksum(migrations / "0001_step.py"),
            }
        ]

    @pytest.mark.parametrize(
        ("text", "message"),
        [
            ("not json", "is not a saved plan"),
            ("[1, 2]", "is not a saved plan"),
            ('{"namespace": "ns"}', "is not a saved plan"),
            ('{"format": 99}', "plan format 99"),
            ('{"format": 1, "namespace": "ns"}', "not a complete saved plan"),
            (
                '{"format": 1, "namespace": "ns", "target": null, "applied": [], '
                '"pending": [{"version": "0001", "description": "x", "checksum": null}]}',
                "must be a non-empty string",
            ),
            (
                '{"format": 1, "namespace": "", "target": null, "applied": [], "pending": []}',
                "must be a non-empty string",
            ),
            (
                '{"format": 1, "namespace": "ns", "target": 3, "applied": [], "pending": []}',
                "must be a non-empty string",
            ),
        ],
    )
    def test_load_refuses_what_is_not_a_plan(
        self, tmp_path: Path, text: str, message: str
    ) -> None:
        path = tmp_path / "plan.json"
        path.write_text(text, encoding="utf-8")
        with pytest.raises(ValueError, match=message):
            PlanResult.load(path)

    def test_load_of_a_missing_file_raises_oserror(self, tmp_path: Path) -> None:
        with pytest.raises(OSError, match="nope"):
            PlanResult.load(tmp_path / "nope.json")

    def test_differences_name_each_kind_of_change(self) -> None:
        def plan(applied: tuple[str, ...], pending: dict[str, str]) -> PlanResult:
            return PlanResult(
                namespace="ns",
                target=None,
                pending=tuple(MigrationState(v, f"step {v}", "pending") for v in pending),
                applied=applied,
                checksums=dict(pending),
            )

        saved = plan(("0001", "0002"), {"0003": "a", "0004": "b", "0005": "c"})
        current = plan(("0001", "0003"), {"0002": "x", "0004": "B", "0006": "d"})

        assert saved.differences(current) == [
            "0003 has been applied since the plan was made",
            "0002 was applied when the plan was made and no longer is",
            "0006 is pending but not in the plan",
            "the file of 0004 was edited after the plan was made",
            "0005 is in the plan but its migration file is gone",
        ]


# ---------------------------------------------------------------------------
# migrate(plan=...)
# ---------------------------------------------------------------------------


class TestMigrateWithPlan:
    def test_unchanged_plan_is_applied(
        self, memory_catalog, migrations: Path, tmp_path: Path
    ) -> None:
        runner = _runner(memory_catalog, migrations)
        runner.migrate(target="0001")
        runner.plan().save(tmp_path / "plan.json")

        result = runner.migrate(plan=PlanResult.load(tmp_path / "plan.json"))

        assert [m.version for m in result.applied] == ["0002", "0003"]
        assert _applied(runner) == ["0001", "0002", "0003"]

    def test_plan_target_limits_the_run(self, memory_catalog, migrations: Path) -> None:
        runner = _runner(memory_catalog, migrations)
        plan = runner.plan(target="0002")

        result = runner.migrate(plan=plan)

        assert result.target == "0002"
        assert _applied(runner) == ["0001", "0002"]

    def test_file_added_after_a_targeted_plan_does_not_matter(
        self, memory_catalog, migrations: Path
    ) -> None:
        """The plan stops at its target; a later version is not part of it."""
        runner = _runner(memory_catalog, migrations)
        plan = runner.plan(target="0002")
        _write(migrations, "0004")

        runner.migrate(plan=plan)

        assert _applied(runner) == ["0001", "0002"]

    def test_new_migration_file_stops_an_untargeted_plan(
        self, memory_catalog, migrations: Path
    ) -> None:
        runner = _runner(memory_catalog, migrations)
        plan = runner.plan()
        _write(migrations, "0004")

        with pytest.raises(PlanChangedError, match="0004 is pending but not in the plan") as exc:
            runner.migrate(plan=plan)

        assert exc.value.differences == ("0004 is pending but not in the plan",)
        assert "Nothing was applied" in str(exc.value)
        assert _applied(runner) == []

    def test_edited_pending_file_stops_the_run(self, memory_catalog, migrations: Path) -> None:
        runner = _runner(memory_catalog, migrations)
        plan = runner.plan()
        path = migrations / "0002_step.py"
        path.write_text(path.read_text(encoding="utf-8") + "\n# reviewed? no\n", encoding="utf-8")

        with pytest.raises(PlanChangedError, match="the file of 0002 was edited"):
            runner.migrate(plan=plan)
        assert _applied(runner) == []

    def test_line_ending_change_is_not_an_edit(self, memory_catalog, migrations: Path) -> None:
        runner = _runner(memory_catalog, migrations)
        plan = runner.plan()
        path = migrations / "0002_step.py"
        raw, crlf = path.read_bytes(), bytes((13, 10))
        # Flip the line endings, whichever kind the platform wrote.
        path.write_bytes(raw.replace(crlf, b"\n") if crlf in raw else raw.replace(b"\n", crlf))

        runner.migrate(plan=plan)
        assert _applied(runner) == ["0001", "0002", "0003"]

    def test_removed_pending_file_stops_the_run(self, memory_catalog, migrations: Path) -> None:
        runner = _runner(memory_catalog, migrations)
        plan = runner.plan()
        (migrations / "0002_step.py").unlink()

        with pytest.raises(PlanChangedError, match="0002 is in the plan but its migration file"):
            runner.migrate(plan=plan)
        assert _applied(runner) == []

    def test_removed_target_file_stops_the_run(self, memory_catalog, migrations: Path) -> None:
        runner = _runner(memory_catalog, migrations)
        plan = runner.plan(target="0003")
        (migrations / "0003_step.py").unlink()

        with pytest.raises(PlanChangedError, match="its target 0003 is not a migration file"):
            runner.migrate(plan=plan)
        assert _applied(runner) == []

    def test_version_applied_by_someone_else_stops_the_run(
        self, memory_catalog, migrations: Path
    ) -> None:
        runner = _runner(memory_catalog, migrations)
        plan = runner.plan()
        _runner(memory_catalog, migrations).migrate(target="0001")

        with pytest.raises(PlanChangedError, match="0001 has been applied since") as exc:
            runner.migrate(plan=plan)

        assert exc.value.differences == ("0001 has been applied since the plan was made",)
        assert _applied(runner) == ["0001"]

    def test_rollback_since_the_plan_stops_the_run(self, memory_catalog, migrations: Path) -> None:
        runner = _runner(memory_catalog, migrations)
        runner.migrate(target="0002")
        plan = runner.plan()
        runner.rollback()

        with pytest.raises(PlanChangedError) as exc:
            runner.migrate(plan=plan)

        assert exc.value.differences == (
            "0002 was applied when the plan was made and no longer is",
        )
        assert _applied(runner) == ["0001"]

    def test_plan_with_nothing_pending_applies_nothing(
        self, memory_catalog, migrations: Path
    ) -> None:
        runner = _runner(memory_catalog, migrations)
        runner.migrate()
        plan = runner.plan()

        assert runner.migrate(plan=plan).applied == ()

    def test_plan_for_another_namespace_is_refused(self, memory_catalog, migrations: Path) -> None:
        plan = _runner(memory_catalog, migrations).plan()
        other = MigrationRunner(
            memory_catalog, namespace="other", migrations_dir=str(migrations), echo=None
        )
        with pytest.raises(ValueError, match="made for namespace 'ns', not 'other'"):
            other.migrate(plan=plan)

    def test_target_and_plan_together_are_refused(self, memory_catalog, migrations: Path) -> None:
        runner = _runner(memory_catalog, migrations)
        with pytest.raises(ValueError, match="a target or a plan, not both"):
            runner.migrate(target="0001", plan=runner.plan())
        assert _applied(runner) == []

    def test_destructive_plan_still_needs_the_flag(self, memory_catalog, migrations: Path) -> None:
        _write(migrations, "0004", risk="destructive")
        runner = _runner(memory_catalog, migrations)
        plan = runner.plan()

        with pytest.raises(DestructiveMigrationError):
            runner.migrate(plan=plan)
        assert _applied(runner) == []

        runner.migrate(plan=plan, allow_destructive=True)
        assert _applied(runner) == ["0001", "0002", "0003", "0004"]


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

_ARGS = ["--catalog", "sqlite", "--namespace", "ns", "--db-path", "catalog.db"]
_ARGS += ["--warehouse", "warehouse"]


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A working directory with migrations 0001 and 0002."""
    monkeypatch.chdir(tmp_path)
    for version in ("0001", "0002"):
        _write(tmp_path / "migrations", version)
    return tmp_path


def _cli(*args: str, json_output: bool = False):
    prefix = [*_ARGS, "--format", "json"] if json_output else _ARGS
    return CliRunner().invoke(main, [*prefix, *args])


class TestCli:
    def test_plan_out_then_migrate_plan(self, project: Path) -> None:
        result = _cli("plan", "--out", "plan.json")
        assert result.exit_code == 0, result.output
        assert "Saved the plan to plan.json" in result.stderr
        assert "[pending] 0001" in result.stdout
        assert json.loads((project / "plan.json").read_text(encoding="utf-8"))["applied"] == []

        result = _cli("migrate", "--plan", "plan.json")
        assert result.exit_code == 0, result.output
        assert "Applied 2 migration(s)" in result.output

    def test_plan_out_with_json_output_keeps_stdout_one_document(self, project: Path) -> None:
        result = _cli("plan", "--out", "plan.json", "--target", "1", json_output=True)
        assert result.exit_code == 0, result.output
        data = json.loads(result.stdout)
        assert [m["version"] for m in data["pending"]] == ["0001"]
        assert data["applied"] == [] and list(data["checksums"]) == ["0001"]
        assert (project / "plan.json").exists()

    def test_changed_plan_stops_migrate_with_status_1(self, project: Path) -> None:
        assert _cli("plan", "--out", "plan.json").exit_code == 0
        _write(project / "migrations", "0003")

        result = _cli("migrate", "--plan", "plan.json")

        assert result.exit_code == 1, result.output
        assert "The plan no longer matches namespace 'ns'" in result.stderr
        assert "0003 is pending but not in the plan" in result.stderr
        status = json.loads(_cli("status", json_output=True).stdout)
        assert {m["status"] for m in status["migrations"]} == {"pending"}

    def test_plan_and_target_together_are_a_usage_error(self, project: Path) -> None:
        assert _cli("plan", "--out", "plan.json").exit_code == 0
        result = _cli("migrate", "--plan", "plan.json", "--target", "1")
        assert result.exit_code == 2
        assert "--plan cannot be combined with --target" in result.output

    def test_missing_or_broken_plan_file_is_a_usage_error(self, project: Path) -> None:
        result = _cli("migrate", "--plan", "nope.json")
        assert result.exit_code == 2 and "--plan:" in result.output

        (project / "broken.json").write_text("{", encoding="utf-8")
        result = _cli("migrate", "--plan", "broken.json")
        assert result.exit_code == 2 and "is not a saved plan" in result.output

    def test_plan_for_another_namespace_is_a_usage_error(self, project: Path) -> None:
        assert _cli("plan", "--out", "plan.json").exit_code == 0
        args = [arg if arg != "ns" else "other" for arg in _ARGS]
        result = CliRunner().invoke(main, [*args, "migrate", "--plan", "plan.json"])
        assert result.exit_code == 2
        assert "made for namespace 'ns', not 'other'" in result.output

    def test_unwritable_plan_path_fails_cleanly(self, project: Path) -> None:
        result = _cli("plan", "--out", "no_such_dir/plan.json")
        assert result.exit_code == 1
        assert "Cannot write the plan to no_such_dir/plan.json" in result.output
