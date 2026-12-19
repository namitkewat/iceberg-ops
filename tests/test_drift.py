"""Tests for drift detection: recorded table state compared with the live table."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from click.testing import CliRunner
from pyiceberg import types as ice_types
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.sorting import NullOrder, SortDirection, SortField, SortOrder
from pyiceberg.transforms import IdentityTransform

from iceberg_ops.cli import main
from iceberg_ops.core.catalog import CatalogFactory
from iceberg_ops.drift import (
    STATE_FORMAT_PROPERTY,
    TableStateStore,
    describe_table,
    diff_descriptions,
)
from iceberg_ops.results import DriftResult, TableDrift
from iceberg_ops.runner import MigrationRunner

STATE_ID = "_iceberg_ops.table_state"

_SCHEMA = Schema(
    ice_types.NestedField(1, "id", ice_types.LongType(), required=True),
    ice_types.NestedField(2, "name", ice_types.StringType(), required=True),
    ice_types.NestedField(3, "qty", ice_types.IntegerType(), required=False),
    ice_types.NestedField(
        4,
        "address",
        ice_types.StructType(
            ice_types.NestedField(5, "city", ice_types.StringType(), required=False)
        ),
        required=False,
    ),
)

_CREATE = """
from pyiceberg import types as ice_types
from pyiceberg.schema import Schema
from iceberg_ops.migration import BaseMigration

class Migration(BaseMigration):
    version = "0001"
    description = "create items"

    def upgrade(self, ctx):
        ctx.create_table_if_not_exists(
            "items",
            Schema(
                ice_types.NestedField(1, "id", ice_types.LongType(), required=True),
                ice_types.NestedField(2, "name", ice_types.StringType(), required=False),
            ),
        )

    def downgrade(self, ctx):
        ctx.drop_table_if_exists("items")
"""

_ADD_QTY = """
from pyiceberg import types as ice_types
from iceberg_ops.migration import BaseMigration

class Migration(BaseMigration):
    version = "0002"
    description = "add qty"

    def upgrade(self, ctx):
        ctx.enforce_column("items", "qty", ice_types.IntegerType())

    def downgrade(self, ctx):
        ctx.delete_column_if_exists("items", "qty")
"""

_RENAME_TABLE = """
from iceberg_ops.migration import BaseMigration

class Migration(BaseMigration):
    version = "0003"
    description = "rename items"

    def upgrade(self, ctx):
        ctx.rename_table("items", "products")

    def downgrade(self, ctx):
        ctx.rename_table("products", "items")
"""


def _write(directory: Path, name: str, body: str) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / name).write_text(textwrap.dedent(body), encoding="utf-8")


def _runner(catalog, directory: Path, **kwargs) -> MigrationRunner:
    kwargs.setdefault("echo", None)
    return MigrationRunner(catalog, namespace="ns", migrations_dir=str(directory), **kwargs)


class TestDescribeAndDiff:
    def _table(self, catalog, **kwargs):
        catalog.create_namespace_if_not_exists("ns")
        return catalog.create_table("ns.t", schema=_SCHEMA, **kwargs)

    def test_description_is_json_and_leaves_docs_and_properties_out(self, memory_catalog) -> None:
        tbl = self._table(
            memory_catalog,
            partition_spec=PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "name")),
            sort_order=SortOrder(
                SortField(1, IdentityTransform(), SortDirection.DESC, NullOrder.NULLS_LAST)
            ),
            properties={"owner": "x"},
        )

        description = describe_table(tbl)

        assert json.loads(json.dumps(description)) == description
        assert description["format_version"] == 2
        assert description["columns"][0] == {
            "id": 1,
            "name": "id",
            "type": "long",
            "required": True,
        }
        assert description["columns"][3]["type"].startswith("struct<")
        assert description["partition_spec"] == [
            {"name": "name", "source": "name", "transform": "identity"}
        ]
        assert description["sort_order"] == [
            {
                "source": "id",
                "transform": "identity",
                "direction": "desc",
                "null_order": "nulls-last",
            }
        ]
        assert "properties" not in description and "owner" not in json.dumps(description)

    def test_same_table_has_no_differences(self, memory_catalog) -> None:
        tbl = self._table(memory_catalog)
        assert diff_descriptions(describe_table(tbl), describe_table(tbl)) == []

    def test_every_kind_of_column_change_is_named(self, memory_catalog) -> None:
        tbl = self._table(memory_catalog)
        before = describe_table(tbl)
        with tbl.update_schema() as upd:
            upd.rename_column("name", "title")
            upd.update_column("qty", field_type=ice_types.LongType())
            upd.make_column_optional("id")
            upd.add_column("extra", ice_types.StringType())
            upd.delete_column("address")
        with tbl.update_schema() as upd:
            upd.move_first("extra")
            upd.move_first("qty")

        lines = diff_descriptions(before, describe_table(tbl))

        assert lines == [
            "column 'id' changed from required to optional",
            "column 'name' was renamed to 'title'",
            "column 'qty' changed type: int -> long",
            "column 'address' (struct<5: city: optional string>) was removed",
            "column 'extra' (string) was added",
            "column order changed",
        ]

    def test_layout_changes_are_named(self, memory_catalog) -> None:
        tbl = self._table(memory_catalog)
        before = describe_table(tbl)
        with tbl.update_spec() as spec:
            spec.add_field("name", IdentityTransform(), "by_name")
        with tbl.update_sort_order() as order:
            order.asc("id", IdentityTransform())
        with tbl.update_schema() as upd:
            upd.set_identifier_fields("id")

        lines = diff_descriptions(before, describe_table(tbl))

        assert lines == [
            "identifier fields: none -> id",
            "partition spec: none -> by_name identity name",
            "sort order: none -> id asc nulls-last identity",
        ]

    def test_dropped_and_readded_column_is_not_the_same_column(self, memory_catalog) -> None:
        tbl = self._table(memory_catalog)
        before = describe_table(tbl)
        with tbl.update_schema() as upd:
            upd.delete_column("qty")
        with tbl.update_schema() as upd:
            upd.add_column("qty", ice_types.IntegerType())

        lines = diff_descriptions(before, describe_table(tbl))

        assert lines == ["column 'qty' (int) was removed", "column 'qty' (int) was added"]

    def test_doc_and_property_changes_are_not_drift(self, memory_catalog) -> None:
        tbl = self._table(memory_catalog)
        before = describe_table(tbl)
        with tbl.update_schema() as upd:
            upd.update_column("name", doc="display name")
        with tbl.transaction() as tx:
            tx.set_properties({"write.target-file-size-bytes": "1"})
        assert diff_descriptions(before, describe_table(tbl)) == []


class TestStateStore:
    def test_reading_creates_nothing(self, memory_catalog) -> None:
        store = TableStateStore(memory_catalog)
        assert store.get_all("ns") == []
        store.forget("ns", "ns.t")
        assert memory_catalog.list_namespaces() == []

    def test_record_replace_forget(self, memory_catalog) -> None:
        store = TableStateStore(memory_catalog)
        store.record("ns", "ns.b", {"columns": []}, "0001")
        store.record("ns", "ns.a", {"columns": [1]}, "0001")
        store.record("other", "other.a", {"columns": []}, "0004")
        store.record("ns", "ns.a", {"columns": [2]}, "0002")

        records = store.get_all("ns")

        assert [(r["table_name"], r["version"], r["description"]) for r in records] == [
            ("ns.a", "0002", {"columns": [2]}),
            ("ns.b", "0001", {"columns": []}),
        ]
        assert memory_catalog.load_table(STATE_ID).scan().to_arrow().num_rows == 3
        store.forget("ns", "ns.a")
        assert [r["table_name"] for r in store.get_all("ns")] == ["ns.b"]
        assert [r["table_name"] for r in store.get_all("other")] == ["other.a"]

    def test_newer_layout_is_refused(self, memory_catalog) -> None:
        store = TableStateStore(memory_catalog)
        store.record("ns", "ns.a", {}, "0001")
        with memory_catalog.load_table(STATE_ID).transaction() as tx:
            tx.set_properties({STATE_FORMAT_PROPERTY: "2"})
        with pytest.raises(RuntimeError, match="Upgrade iceberg-ops"):
            store.get_all("ns")


class TestRunnerDrift:
    def test_nothing_recorded_yet(self, memory_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001_create.py", _CREATE)
        lines: list[str] = []

        result = _runner(memory_catalog, d, echo=lines.append).drift()

        assert result == DriftResult(namespace="ns", tables=())
        assert any("no table state recorded yet" in line for line in lines)
        assert memory_catalog.list_namespaces() == []

    def test_migrate_records_and_a_hand_change_is_reported(
        self, sqlite_catalog, tmp_path: Path
    ) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001_create.py", _CREATE)
        _write(d, "0002_add_qty.py", _ADD_QTY)
        lines: list[str] = []
        runner = _runner(sqlite_catalog, d, echo=lines.append)
        runner.migrate()

        clean = runner.drift()
        assert [(t.table, t.version, t.drifted) for t in clean.tables] == [
            ("ns.items", "0002", False)
        ]
        assert clean.drifted == () and clean.to_dict()["drifted"] == []

        # Someone changes the table outside the migrations.
        tbl = sqlite_catalog.load_table("ns.items")
        with tbl.update_schema() as upd:
            upd.add_column("hotfix", ice_types.StringType())
        lines.clear()

        result = runner.drift()

        (item,) = result.drifted
        assert isinstance(item, TableDrift) and not item.missing
        assert item.differences == ("column 'hotfix' (string) was added",)
        assert result.to_dict()["tables"][0]["drifted"] is True
        assert any("[DRIFT] ns.items - differs from its state as of 0002" in x for x in lines)
        assert any("column 'hotfix' (string) was added" in x for x in lines)

    def test_accepting_drift(self, sqlite_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001_create.py", _CREATE)
        runner = _runner(sqlite_catalog, d)
        runner.migrate()
        with sqlite_catalog.load_table("ns.items").update_schema() as upd:
            upd.add_column("hotfix", ice_types.StringType())

        preview = runner.repair(accept_drift=True, dry_run=True)
        assert preview.accepted_drift == ("ns.items",) and preview.dry_run
        assert len(runner.drift().drifted) == 1

        assert runner.repair(accept_drift=True, tables=["other"]).accepted_drift == ()
        done = runner.repair(accept_drift=True, tables=["items"])

        assert done.accepted_drift == ("ns.items",)
        assert done.to_dict()["accepted_drift"] == ["ns.items"]
        assert runner.drift().drifted == ()
        assert runner.repair(accept_drift=True).accepted_drift == ()

    def test_a_table_dropped_by_hand_is_missing(self, sqlite_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001_create.py", _CREATE)
        runner = _runner(sqlite_catalog, d)
        runner.migrate()
        sqlite_catalog.drop_table("ns.items")

        (item,) = runner.drift().drifted
        assert item.missing and item.differences == ()

        runner.repair(accept_drift=True)
        assert runner.drift().tables == ()

    def test_rollback_updates_the_record(self, sqlite_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001_create.py", _CREATE)
        _write(d, "0002_add_qty.py", _ADD_QTY)
        runner = _runner(sqlite_catalog, d)
        runner.migrate()

        runner.rollback()
        assert [(t.table, t.version, t.drifted) for t in runner.drift().tables] == [
            ("ns.items", "0002", False)
        ]
        columns = TableStateStore(sqlite_catalog).get_all("ns")[0]["description"]["columns"]
        assert [c["name"] for c in columns] == ["id", "name"]

        # Rolling back the creating migration drops the table and its record.
        runner.rollback()
        assert runner.drift().tables == ()

    def test_renamed_table_moves_its_record(self, sqlite_catalog, tmp_path: Path) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001_create.py", _CREATE)
        _write(d, "0003_rename.py", _RENAME_TABLE)
        runner = _runner(sqlite_catalog, d)

        runner.migrate()

        assert [(t.table, t.version, t.drifted) for t in runner.drift().tables] == [
            ("ns.products", "0003", False)
        ]

    def test_a_failed_record_does_not_fail_the_migration(
        self,
        sqlite_catalog,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001_create.py", _CREATE)
        runner = _runner(sqlite_catalog, d)

        def refuse(*args, **kwargs):
            raise OSError("state table unavailable")

        monkeypatch.setattr(runner._states, "record", refuse)
        with caplog.at_level("WARNING", logger="iceberg_ops.runner"):
            result = runner.migrate()

        assert [m.version for m in result.applied] == ["0001"]
        assert "Could not record the state of ns.items" in caplog.text
        assert runner.status().migrations[0].status == "applied"

    def test_a_failed_migration_leaves_the_previous_record(
        self, sqlite_catalog, tmp_path: Path
    ) -> None:
        d = tmp_path / "migrations"
        _write(d, "0001_create.py", _CREATE)
        _write(
            d,
            "0002_half.py",
            """
            from pyiceberg import types as ice_types
            from iceberg_ops.migration import BaseMigration

            class Migration(BaseMigration):
                version = "0002"
                description = "fails half-way"

                def upgrade(self, ctx):
                    ctx.enforce_column("items", "qty", ice_types.IntegerType())
                    raise ValueError("boom")

                def downgrade(self, ctx):
                    pass
            """,
        )
        runner = _runner(sqlite_catalog, d)
        with pytest.raises(RuntimeError, match="boom"):
            runner.migrate()

        # The half-applied step shows up against the last good state.
        (item,) = runner.drift().drifted
        assert item.version == "0001"
        assert item.differences == ("column 'qty' (int) was added",)

    def test_tables_reached_through_load_table_are_tracked(
        self, memory_catalog, tmp_path: Path
    ) -> None:
        memory_catalog.create_namespace("ns")
        memory_catalog.create_table("ns.raw", schema=_SCHEMA)
        d = tmp_path / "migrations"
        _write(
            d,
            "0001_direct.py",
            """
            from pyiceberg import types as ice_types
            from iceberg_ops.migration import BaseMigration

            class Migration(BaseMigration):
                version = "0001"
                description = "use the table directly"

                def upgrade(self, ctx):
                    with ctx.load_table("raw").update_schema() as upd:
                        upd.add_column("flag", ice_types.BooleanType())

                def downgrade(self, ctx):
                    pass
            """,
        )
        runner = _runner(memory_catalog, d)

        runner.migrate()

        (item,) = runner.drift().tables
        assert (item.table, item.version, item.drifted) == ("ns.raw", "0001", False)


_ARGS = ["--catalog", "sqlite", "--namespace", "ns", "--db-path", "catalog.db"]
_ARGS += ["--warehouse", "warehouse"]


class TestCli:
    @pytest.fixture
    def project(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
        monkeypatch.chdir(tmp_path)
        _write(tmp_path / "migrations", "0001_create.py", _CREATE)
        assert CliRunner().invoke(main, [*_ARGS, "migrate"]).exit_code == 0
        return tmp_path

    def _change_by_hand(self, project: Path) -> None:
        catalog = CatalogFactory.build(
            "sqlite", db_path=str(project / "catalog.db"), warehouse_dir=str(project / "warehouse")
        )
        try:
            with catalog.load_table("ns.items").update_schema() as upd:
                upd.add_column("hotfix", ice_types.StringType())
        finally:
            catalog.close()

    def test_check_drift_fails_until_accepted(self, project: Path) -> None:
        runner = CliRunner()
        assert runner.invoke(main, [*_ARGS, "check", "--drift"]).exit_code == 0
        self._change_by_hand(project)

        plain = runner.invoke(main, [*_ARGS, "check"])
        drift = runner.invoke(main, [*_ARGS, "check", "--drift"])
        data = json.loads(
            runner.invoke(main, [*_ARGS, "--format", "json", "check", "--drift"]).stdout
        )

        assert plain.exit_code == 0, plain.output
        assert drift.exit_code == 3, drift.output
        assert "[x] 1 table(s) changed outside their migrations" in drift.output
        assert "ns.items: column 'hotfix' (string) was added" in drift.output
        assert data["ok"] is False and data["problems"]["drifted"] == ["ns.items"]
        assert data["drift"][0]["differences"] == ["column 'hotfix' (string) was added"]

        preview = runner.invoke(main, [*_ARGS, "repair", "--accept-drift", "--dry-run"])
        assert "[drift] ns.items - would be accepted" in preview.output
        assert runner.invoke(main, [*_ARGS, "check", "--drift"]).exit_code == 3

        done = runner.invoke(main, [*_ARGS, "repair", "--accept-drift", "--table", "items"])
        assert done.exit_code == 0, done.output
        assert "[drift] ns.items - live table recorded as the expected state" in done.output
        assert runner.invoke(main, [*_ARGS, "check", "--drift"]).exit_code == 0

    def test_plain_check_json_has_no_drift_key(self, project: Path) -> None:
        data = json.loads(CliRunner().invoke(main, [*_ARGS, "--format", "json", "check"]).stdout)
        assert "drift" not in data and "drifted" not in data["problems"]

    def test_table_option_needs_accept_drift(self, project: Path) -> None:
        result = CliRunner().invoke(main, [*_ARGS, "repair", "--checksums", "--table", "items"])
        assert (
            result.exit_code == 2 and "--table is only valid with --accept-drift" in result.output
        )

    def test_dropped_table_is_reported(self, project: Path) -> None:
        catalog = CatalogFactory.build(
            "sqlite", db_path=str(project / "catalog.db"), warehouse_dir=str(project / "warehouse")
        )
        try:
            catalog.drop_table("ns.items")
            with pytest.raises(NoSuchTableError):
                catalog.load_table("ns.items")
        finally:
            catalog.close()

        result = CliRunner().invoke(main, [*_ARGS, "check", "--drift"])

        assert result.exit_code == 3, result.output
        assert "ns.items: the table no longer exists" in result.output
