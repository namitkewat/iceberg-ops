"""Grouped column changes and one-commit table creation.

Covers ``MigrationContext.alter_columns`` (several column changes in one
commit), the ``with ctx.alter_columns(...)`` blocks autogenerate writes
for adjacent column steps, and ``revision --autogenerate --create-table``.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from click.testing import CliRunner, Result
from pyiceberg import types as ice_types
from pyiceberg.exceptions import ValidationError

from iceberg_ops.autogen import (
    MigrationOp,
    TableLayout,
    render_create_table_file,
    render_migration_body,
)
from iceberg_ops.cli import main
from iceberg_ops.core.schema import SchemaContract
from iceberg_ops.migration import MigrationContext

_BASE = pa.schema(
    [
        pa.field("id", pa.int32(), nullable=False),
        pa.field("price", pa.float32()),
        pa.field("old", pa.string()),
        pa.field("address", pa.struct([pa.field("city", pa.string())])),
    ]
)


def _commits(table: Any) -> int:
    """Number of metadata commits the table has seen (the first one included)."""
    table.refresh()
    return len(table.metadata.metadata_log) + 1


@pytest.fixture
def ctx_and_table(memory_catalog: Any, make_table: Any) -> tuple[MigrationContext, Any]:
    table = make_table(memory_catalog, "sales.orders", _BASE)
    return MigrationContext(memory_catalog, "sales", "0002", "alter"), table


class TestAlterColumns:
    def test_many_changes_make_one_commit(self, ctx_and_table: Any) -> None:
        ctx, table = ctx_and_table
        before = _commits(table)
        with ctx.alter_columns("orders") as cols:
            for index in range(40):
                cols.enforce_column(f"c{index:02d}", ice_types.StringType())
            cols.enforce_column("id", ice_types.LongType())
            cols.enforce_column("price", pa.float64(), doc="unit price")
            cols.enforce_column("address.zip", ice_types.StringType())
            cols.delete_column_if_exists("old")
            assert len(cols) == 44

        assert _commits(table) == before + 1
        schema = table.schema()
        assert len(schema.fields) == 43
        assert schema.find_field("id").field_type == ice_types.LongType()
        assert schema.find_field("price").field_type == ice_types.DoubleType()
        assert schema.find_field("price").doc == "unit price"
        assert schema.find_field("address.zip").field_type == ice_types.StringType()
        assert "old" not in schema.column_names
        assert "sales.orders" in ctx.touched_tables

    def test_running_the_block_again_commits_nothing(self, ctx_and_table: Any) -> None:
        ctx, table = ctx_and_table

        def block() -> None:
            with ctx.alter_columns("orders") as cols:
                cols.enforce_column("status", ice_types.StringType(), doc="state")
                cols.delete_column_if_exists("old")
                cols.make_column_optional("id")
                cols.set_column_doc("price", "unit price")

        block()
        after_first = _commits(table)
        block()
        assert _commits(table) == after_first
        schema = table.schema()
        assert not schema.find_field("id").required
        assert schema.find_field("price").doc == "unit price"
        assert schema.find_field("status").doc == "state"

    def test_failing_block_commits_nothing(self, ctx_and_table: Any) -> None:
        ctx, table = ctx_and_table
        before = _commits(table)
        with (
            pytest.raises(ValidationError, match="Cannot change column type"),
            ctx.alter_columns("orders") as cols,
        ):
            cols.enforce_column("status", ice_types.StringType())
            cols.enforce_column("price", ice_types.StringType())
        assert _commits(table) == before
        assert "status" not in table.schema().column_names

    @pytest.mark.parametrize(("first", "second"), [("old", "old"), ("address", "address.city")])
    def test_overlapping_changes_are_refused(
        self, ctx_and_table: Any, first: str, second: str
    ) -> None:
        ctx, table = ctx_and_table
        before = _commits(table)
        with pytest.raises(ValueError, match="overlaps"), ctx.alter_columns("orders") as cols:
            cols.delete_column_if_exists(first)
            cols.set_column_doc(second, "x")
        assert _commits(table) == before

    def test_missing_parent_struct_is_refused(self, ctx_and_table: Any) -> None:
        ctx, _ = ctx_and_table
        with (
            pytest.raises(ValueError, match="Parent struct 'nope' does not exist"),
            ctx.alter_columns("orders") as cols,
        ):
            cols.enforce_column("nope.zip", ice_types.StringType())

    def test_identifier_field_stays_required(self, ctx_and_table: Any) -> None:
        ctx, table = ctx_and_table
        ctx.set_identifier_fields("orders", "id")
        before = _commits(table)
        with pytest.raises(ValueError, match="identifier"), ctx.alter_columns("orders") as cols:
            cols.make_column_optional("id")
        assert _commits(table) == before

    def test_unknown_column_is_refused(self, ctx_and_table: Any) -> None:
        ctx, _ = ctx_and_table
        with (
            pytest.raises(ValueError, match="does not exist"),
            ctx.alter_columns("orders") as cols,
        ):
            cols.set_column_doc("nope", "x")

    def test_nanosecond_type_needs_format_version_3(self, ctx_and_table: Any) -> None:
        ctx, _ = ctx_and_table
        with (
            pytest.raises(ValueError, match="format version"),
            ctx.alter_columns("orders") as cols,
        ):
            cols.enforce_column("ts", ice_types.TimestampNanoType())


def _add(name: str, ice_type: ice_types.IcebergType | None = None) -> MigrationOp:
    return MigrationOp(
        kind="add_column",
        args={"name": name, "iceberg_type": ice_type or ice_types.StringType(), "doc": None},
    )


def _body(source: str) -> list[ast.stmt]:
    """Parse a rendered method body (it is indented two levels)."""
    return ast.parse("if True:\n    if True:\n" + source).body[0].body[0].body  # type: ignore[attr-defined]


class TestGeneratedGroups:
    def test_adjacent_column_steps_share_one_block(self) -> None:
        upgrade, downgrade = render_migration_body(
            [
                _add("a"),
                _add("b"),
                MigrationOp(kind="set_doc", args={"name": "c", "doc": "new", "old_doc": "old"}),
            ],
            target_table="orders",
        )
        assert [type(node).__name__ for node in _body(upgrade)] == ["Assign", "With"]
        assert "with ctx.alter_columns(target_table) as cols:" in upgrade
        assert "cols.enforce_column('a', ice_types.StringType())" in upgrade
        assert "cols.set_column_doc('c', 'new')" in upgrade
        assert "ctx.enforce_column" not in upgrade
        # The downgrade undoes the same steps, newest first, in one block.
        assert [type(node).__name__ for node in _body(downgrade)] == ["Assign", "With"]
        assert downgrade.index("cols.set_column_doc('c', 'old')") < downgrade.index(
            "cols.delete_column_if_exists('b')"
        )

    def test_single_column_step_is_not_wrapped(self) -> None:
        upgrade, downgrade = render_migration_body([_add("a")], target_table="orders")
        assert "ctx.enforce_column(target_table, 'a', ice_types.StringType())" in upgrade
        assert "alter_columns" not in upgrade
        assert "alter_columns" not in downgrade

    def test_second_step_on_one_column_starts_a_new_group(self) -> None:
        upgrade, _ = render_migration_body(
            [
                _add("a"),
                MigrationOp(
                    kind="type_change",
                    args={
                        "name": "n",
                        "old_iceberg_type": ice_types.IntegerType(),
                        "new_iceberg_type": ice_types.LongType(),
                    },
                ),
                MigrationOp(kind="set_doc", args={"name": "n", "doc": "count", "old_doc": None}),
                _add("b"),
            ],
            target_table="orders",
        )
        assert [type(node).__name__ for node in _body(upgrade)] == ["Assign", "With", "With"]
        first, second = upgrade.split("with ctx.alter_columns(target_table) as cols:")[1:]
        assert "cols.enforce_column('n', ice_types.LongType())" in first
        assert "cols.set_column_doc('n', 'count')" in second
        assert "cols.enforce_column('b'" in second

    def test_parent_and_nested_field_do_not_share_a_group(self) -> None:
        upgrade, _ = render_migration_body(
            [
                MigrationOp(kind="set_doc", args={"name": "address", "doc": "d", "old_doc": None}),
                _add("address.zip"),
            ],
            target_table="orders",
        )
        assert "alter_columns" not in upgrade
        assert "ctx.set_column_doc(target_table, 'address', 'd')" in upgrade
        assert "ctx.enforce_column(target_table, 'address.zip'" in upgrade

    def test_rename_and_layout_steps_split_groups(self) -> None:
        upgrade, _ = render_migration_body(
            [
                _add("a"),
                _add("b"),
                MigrationOp(kind="rename_column", args={"old_name": "x", "new_name": "y"}),
                _add("c"),
                MigrationOp(kind="set_property", args={"key": "k", "value": "v"}),
                _add("d"),
                _add("e"),
            ],
            target_table="orders",
        )
        assert [type(node).__name__ for node in _body(upgrade)] == [
            "Assign",
            "With",
            "Expr",
            "Expr",
            "Expr",
            "With",
        ]
        assert "ctx.enforce_rename(target_table, 'x', 'y')" in upgrade
        assert "ctx.enforce_column(target_table, 'c', ice_types.StringType())" in upgrade

    def test_blocked_method_keeps_plain_commented_steps(self) -> None:
        _, downgrade = render_migration_body(
            [_add("a"), _add("b"), MigrationOp(kind="delete_column", args={"name": "gone"})],
            target_table="orders",
        )
        assert "raise NotImplementedError" in downgrade
        assert "alter_columns" not in downgrade
        assert "# ctx.delete_column_if_exists(target_table, 'b')" in downgrade


class TestRenderCreateTable:
    _TARGET = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("day", pa.date32()),
            pa.field("tags", pa.list_(pa.string())),
        ]
    )

    def test_one_create_call_with_schema_and_layout(self) -> None:
        source = render_create_table_file(
            version="0001",
            description="create orders",
            target=self._TARGET,
            target_table="orders",
            layout=TableLayout(
                partition_by=(("day", "month", "day_month"),),
                sort_by=(("id", "desc"),),
                properties={"write.target-file-size-bytes": "1024", "obsolete": None},
            ),
        )
        compile(source, "0001_create_orders.py", "exec")
        assert source.count("ctx.create_table_if_not_exists(") == 1
        assert "ice_types.NestedField(1, 'id', ice_types.LongType(), required=True)" in source
        assert "transform=transforms.MonthTransform(), name='day_month'" in source
        assert "direction=SortDirection.DESC, null_order=NullOrder.NULLS_LAST" in source
        assert "'write.target-file-size-bytes': '1024'" in source
        assert "obsolete" not in source
        assert "ctx.drop_table_if_exists('orders')" in source
        assert "risk = 'safe'" in source

    def test_contract_target(self, tmp_path: Path) -> None:
        path = tmp_path / "contract.yaml"
        path.write_text(
            "columns:\n"
            "  - {name: id, type: long, required: true}\n"
            "  - {name: note, type: string, doc: free text}\n",
            encoding="utf-8",
        )
        contract = SchemaContract.from_yaml(str(path))
        source = render_create_table_file(
            version="0001", description="create t", target=contract, target_table="t"
        )
        assert "ice_types.NestedField(1, 'id', ice_types.LongType(), required=True)" in source
        assert "doc='free text'" in source
        assert "partition_spec" not in source

    @pytest.mark.parametrize(
        ("layout", "message"),
        [
            (TableLayout(partition_by=(("nope", "identity", "nope"),)), "does not have"),
            (TableLayout(sort_by=(("nope", "asc"),)), "does not have"),
            (TableLayout(partition_by=(("id", "day", "id_day"),)), "cannot be applied"),
            (TableLayout(properties={"format-version": "two"}), "must be a number"),
        ],
    )
    def test_bad_layout_is_refused(self, layout: TableLayout, message: str) -> None:
        with pytest.raises(ValueError, match=message):
            render_create_table_file(
                version="0001",
                description="x",
                target=self._TARGET,
                target_table="orders",
                layout=layout,
            )

    def test_format_version_3_type_needs_the_property(self) -> None:
        target = pa.schema([pa.field("ts", pa.timestamp("ns"))])
        with pytest.raises(ValueError, match="format version"):
            render_create_table_file(
                version="0001", description="x", target=target, target_table="t"
            )
        source = render_create_table_file(
            version="0001",
            description="x",
            target=target,
            target_table="t",
            layout=TableLayout(properties={"format-version": "3"}),
        )
        assert "TimestampNanoType()" in source

    def test_empty_and_unsupported_targets(self) -> None:
        with pytest.raises(ValueError, match="no columns"):
            render_create_table_file(
                version="0001", description="x", target=pa.schema([]), target_table="t"
            )
        with pytest.raises(TypeError, match="Unsupported target type"):
            render_create_table_file(
                version="0001",
                description="x",
                target={"id": "long"},  # type: ignore[arg-type]
                target_table="t",
            )
        with pytest.raises(ValueError, match="four digits"):
            render_create_table_file(
                version="1", description="x", target=self._TARGET, target_table="t"
            )


# ---------------------------------------------------------------------------
# End to end through the CLI (file-backed catalog: every call re-opens it)
# ---------------------------------------------------------------------------

_WIDE = (
    "columns:\n"
    "  - {name: id, type: long, required: true}\n"
    "  - {name: day, type: date}\n"
    + "".join(f"  - {{name: c{index:02d}, type: string}}\n" for index in range(40))
)
_LAYOUT = (
    "partition_by:\n"
    "  - {column: day, transform: month}\n"
    "sort_by:\n"
    "  - id\n"
    "properties:\n"
    "  write.target-file-size-bytes: '134217728'\n"
)


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An initialised iceberg-ops project as the working directory."""
    monkeypatch.chdir(tmp_path)
    result = CliRunner().invoke(main, ["init"])
    assert result.exit_code == 0, result.output
    return tmp_path


def _cli(*args: str) -> Result:
    return CliRunner().invoke(
        main,
        [
            "--catalog",
            "sqlite",
            "--namespace",
            "lake",
            "--db-path",
            "catalog.db",
            "--warehouse",
            "warehouse",
            *args,
        ],
    )


def _autogenerate(*extra: str, message: str = "wide") -> Result:
    return _cli(
        "revision",
        "--autogenerate",
        "-m",
        message,
        "--target-table",
        "wide",
        "--target-schema-yaml",
        "wide.yaml",
        *extra,
    )


def _table(project: Path) -> Any:
    from iceberg_ops.core.catalog import CatalogFactory

    catalog = CatalogFactory.build(
        "sqlite",
        db_path=str(project / "catalog.db"),
        warehouse_dir=str(project / "warehouse"),
    )
    return catalog, catalog.load_table("lake.wide")


class TestCreateTableCli:
    def test_wide_table_is_created_in_one_commit(self, project: Path) -> None:
        (project / "wide.yaml").write_text(_WIDE + _LAYOUT, encoding="utf-8")

        missing = _autogenerate()
        assert missing.exit_code == 2
        assert "add --create-table" in missing.output

        created = _autogenerate("--create-table")
        assert created.exit_code == 0, created.output
        assert "creates the table in one commit" in created.output
        assert _cli("migrate").exit_code == 0

        catalog, table = _table(project)
        try:
            assert _commits(table) == 1
            assert len(table.schema().fields) == 42
            assert table.schema().find_field("id").required
            assert [f.name for f in table.spec().fields] == ["day_month"]
            assert len(table.sort_order().fields) == 1
            assert table.properties["write.target-file-size-bytes"] == "134217728"
        finally:
            catalog.close()

        # The created table matches the target, the history and the drift record.
        rediff = _autogenerate(message="again")
        assert "No schema or layout differences detected" in rediff.output
        (project / "migrations" / "0002_again.py").unlink()
        check = _cli("check", "--drift")
        assert check.exit_code == 0, check.output

        assert _cli("rollback").exit_code == 0
        catalog, _ = _table_or_none(project)
        assert catalog is None

    def test_existing_table_is_refused(self, project: Path) -> None:
        (project / "wide.yaml").write_text(_WIDE, encoding="utf-8")
        assert _autogenerate("--create-table").exit_code == 0
        assert _cli("migrate").exit_code == 0
        again = _autogenerate("--create-table", message="again")
        assert again.exit_code == 2
        assert "already exists" in again.output
        assert not (project / "migrations" / "0002_again.py").exists()

    def test_flag_combinations(self, project: Path) -> None:
        (project / "wide.yaml").write_text(_WIDE, encoding="utf-8")
        alone = _cli("revision", "-m", "x", "--create-table")
        assert alone.exit_code == 2
        assert "only valid with --autogenerate" in alone.output
        hinted = _autogenerate("--create-table", "--rename-hint", "a:b")
        assert hinted.exit_code == 2
        assert "--rename-hint cannot be combined" in hinted.output

    def test_bad_layout_is_a_usage_error(self, project: Path) -> None:
        (project / "wide.yaml").write_text(
            _WIDE + "partition_by:\n  - {column: id, transform: day}\n", encoding="utf-8"
        )
        result = _autogenerate("--create-table")
        assert result.exit_code == 2
        assert "cannot be applied" in result.output
        assert list((project / "migrations").glob("0001_*.py")) == []


def _table_or_none(project: Path) -> tuple[Any, Any]:
    """``(None, None)`` when ``lake.wide`` is gone; else the open catalog and table."""
    from pyiceberg.exceptions import NoSuchTableError

    from iceberg_ops.core.catalog import CatalogFactory

    catalog = CatalogFactory.build(
        "sqlite",
        db_path=str(project / "catalog.db"),
        warehouse_dir=str(project / "warehouse"),
    )
    try:
        return catalog, catalog.load_table("lake.wide")
    except NoSuchTableError:
        catalog.close()
        return None, None


class TestGroupedMigrationCli:
    def test_widening_a_table_is_one_commit_and_rolls_back(self, project: Path) -> None:
        (project / "narrow.yaml").write_text(
            "columns:\n  - {name: id, type: long, required: true}\n  - {name: day, type: date}\n",
            encoding="utf-8",
        )
        (project / "wide.yaml").write_text(_WIDE, encoding="utf-8")
        seeded = _cli(
            "revision",
            "--autogenerate",
            "--create-table",
            "-m",
            "create wide",
            "--target-table",
            "wide",
            "--target-schema-yaml",
            "narrow.yaml",
        )
        assert seeded.exit_code == 0, seeded.output
        assert _cli("migrate").exit_code == 0

        widened = _autogenerate(message="widen")
        assert widened.exit_code == 0, widened.output
        assert "40 operation(s)" in widened.output
        source = (project / "migrations" / "0002_widen.py").read_text(encoding="utf-8")
        assert source.count("with ctx.alter_columns(target_table) as cols:") == 2

        # A saved plan pins the grouped file like any other.
        assert _cli("plan", "--out", "plan.json").exit_code == 0
        applied = _cli("migrate", "--plan", "plan.json")
        assert applied.exit_code == 0, applied.output

        catalog, table = _table(project)
        try:
            assert _commits(table) == 2
            assert len(table.schema().fields) == 42
        finally:
            catalog.close()
        assert _cli("check", "--drift").exit_code == 0

        assert _cli("rollback").exit_code == 0
        catalog, table = _table(project)
        try:
            assert _commits(table) == 3
            assert [f.name for f in table.schema().fields] == ["id", "day"]
        finally:
            catalog.close()
        assert _cli("check", "--drift", "--allow-pending").exit_code == 0
