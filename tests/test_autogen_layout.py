"""Tests for autogenerating partition spec, sort order and property changes."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pyarrow as pa
import pytest
from click.testing import CliRunner
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.sorting import NullOrder, SortDirection, SortField, SortOrder
from pyiceberg.transforms import BucketTransform, IdentityTransform
from pyiceberg.types import DateType, LongType, NestedField, StringType

from iceberg_ops.autogen import (
    RevisionPlan,
    TableLayout,
    diff_table,
    layout_diff_to_ops,
    render_migration_body,
)
from iceberg_ops.cli import main
from iceberg_ops.core.catalog import CatalogFactory
from iceberg_ops.scaffolding import next_revision_path

_SCHEMA = Schema(
    NestedField(1, "order_id", LongType(), required=True),
    NestedField(2, "customer_id", LongType(), required=False),
    NestedField(3, "region", StringType(), required=False),
    NestedField(4, "order_date", DateType(), required=False),
)


def _table(catalog, *, spec: PartitionSpec | None = None, sort_order: SortOrder | None = None):
    catalog.create_namespace_if_not_exists("ns")
    kwargs = {}
    if spec is not None:
        kwargs["partition_spec"] = spec
    if sort_order is not None:
        kwargs["sort_order"] = sort_order
    return catalog.create_table(
        "ns.orders", schema=_SCHEMA, properties={"owner": "sales", "tier": "gold"}, **kwargs
    )


def _kinds(ops) -> list[tuple[str, dict]]:
    return [(op.kind, op.args) for op in ops]


class TestTableLayoutParsing:
    def test_full_layout(self) -> None:
        layout = TableLayout.from_mapping(
            {
                "columns": [{"name": "ignored", "type": "long"}],
                "partition_by": [
                    "region",
                    {"column": "order_date", "transform": "Day"},
                    {"column": "customer_id", "transform": "bucket[16]"},
                    {"column": "region", "transform": "truncate[2]", "name": "region_prefix"},
                ],
                "sort_by": ["customer_id", {"column": "order_id", "direction": "DESC"}],
                "properties": {"a": 1, "b": "x", "c": True, "gone": None},
            }
        )

        assert layout.partition_by == (
            ("region", "identity", "region"),
            ("order_date", "day", "order_date_day"),
            ("customer_id", "bucket[16]", "customer_id_bucket"),
            ("region", "truncate[2]", "region_prefix"),
        )
        assert layout.sort_by == (("customer_id", "asc"), ("order_id", "desc"))
        assert layout.properties == {"a": "1", "b": "x", "c": "true", "gone": None}
        assert not layout.is_empty()

    def test_absent_keys_are_not_compared_and_empty_lists_are(self) -> None:
        assert TableLayout.from_mapping({"columns": []}).is_empty()
        layout = TableLayout.from_mapping(
            {"partition_by": [], "sort_by": None, "properties": None}
        )
        assert (layout.partition_by, layout.sort_by, layout.properties) == ((), (), {})
        assert not layout.is_empty()

    @pytest.mark.parametrize(
        ("data", "message"),
        [
            ([], "expected a mapping"),
            ({"partition_by": "region"}, "'partition_by' must be a list"),
            ({"partition_by": [{"transform": "day"}]}, "needs a non-empty string 'column'"),
            ({"partition_by": [{"column": "d", "transform": "weekly"}]}, "unknown transform"),
            (
                {"partition_by": [{"column": "d", "transform": "void"}]},
                "'void' is not a transform",
            ),
            ({"partition_by": [{"column": "d", "nam": "x"}]}, "unknown key"),
            ({"partition_by": ["d", {"column": "e", "name": "d"}]}, "duplicate partition field"),
            ({"sort_by": [{"column": "d", "direction": "up"}]}, "'asc' or 'desc'"),
            ({"sort_by": ["d", "d"]}, "listed twice"),
            ({"sort_by": [5]}, "column name or a mapping"),
            ({"properties": ["a"]}, "must be a mapping"),
            ({"properties": {"a": {"b": 1}}}, "must be a scalar"),
            ({"properties": {"format-version": 2}}, "upgrade_format_version"),
        ],
    )
    def test_malformed_layouts_are_refused(self, data, message: str) -> None:
        with pytest.raises(ValueError, match=message):
            TableLayout.from_mapping(data)

    def test_from_yaml(self, tmp_path: Path) -> None:
        path = tmp_path / "orders.yaml"
        path.write_text(
            textwrap.dedent(
                """
                strict: true
                columns:
                  - {name: order_id, type: long}
                partition_by:
                  - region
                sort_by:
                  - {column: order_id, direction: desc}
                properties:
                  owner: finance
                """
            ),
            encoding="utf-8",
        )
        layout = TableLayout.from_yaml(path)
        assert layout == TableLayout(
            partition_by=(("region", "identity", "region"),),
            sort_by=(("order_id", "desc"),),
            properties={"owner": "finance"},
        )
        path.write_text("partition_by: [", encoding="utf-8")
        with pytest.raises(ValueError, match="not valid YAML"):
            TableLayout.from_yaml(path)


class TestLayoutDiff:
    def test_nothing_given_and_nothing_different(self, memory_catalog) -> None:
        tbl = _table(memory_catalog)
        assert layout_diff_to_ops(table=tbl, layout=TableLayout()) == []
        same = TableLayout(partition_by=(), sort_by=(), properties={"owner": "sales"})
        assert layout_diff_to_ops(table=tbl, layout=same) == []

    def test_partition_fields_are_added_and_removed(self, memory_catalog) -> None:
        spec = PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "region"))
        tbl = _table(memory_catalog, spec=spec)
        layout = TableLayout(
            partition_by=(
                ("order_date", "day", "order_day"),
                ("customer_id", "bucket[8]", "customer_id_bucket"),
            )
        )

        ops = layout_diff_to_ops(table=tbl, layout=layout)

        assert _kinds(ops) == [
            ("remove_partition_field", {"partition_name": "region"}),
            (
                "add_partition_field",
                {
                    "source_column": "order_date",
                    "transform_source": "transforms.DayTransform()",
                    "partition_name": "order_day",
                },
            ),
            (
                "add_partition_field",
                {
                    "source_column": "customer_id",
                    "transform_source": "transforms.BucketTransform(num_buckets=8)",
                    "partition_name": "customer_id_bucket",
                },
            ),
        ]

    def test_unchanged_partition_field_is_left_alone(self, memory_catalog) -> None:
        spec = PartitionSpec(PartitionField(2, 1000, BucketTransform(8), "customer_id_bucket"))
        tbl = _table(memory_catalog, spec=spec)
        layout = TableLayout(partition_by=(("customer_id", "bucket[8]", "customer_id_bucket"),))
        assert layout_diff_to_ops(table=tbl, layout=layout) == []

    def test_partition_field_changed_in_place_is_refused(self, memory_catalog) -> None:
        spec = PartitionSpec(PartitionField(2, 1000, BucketTransform(8), "by_customer"))
        tbl = _table(memory_catalog, spec=spec)
        with pytest.raises(ValueError, match="give the new field another name"):
            layout_diff_to_ops(
                table=tbl,
                layout=TableLayout(partition_by=(("customer_id", "bucket[16]", "by_customer"),)),
            )
        with pytest.raises(ValueError, match="source column 'customer_id' -> 'order_id'"):
            layout_diff_to_ops(
                table=tbl,
                layout=TableLayout(partition_by=(("order_id", "bucket[8]", "by_customer"),)),
            )

    def test_unknown_column_and_unusable_transform_are_refused(self, memory_catalog) -> None:
        tbl = _table(memory_catalog)
        with pytest.raises(ValueError, match="names column 'nope'"):
            layout_diff_to_ops(
                table=tbl, layout=TableLayout(partition_by=(("nope", "identity", "nope"),))
            )
        with pytest.raises(ValueError, match="cannot be applied to column 'region'"):
            layout_diff_to_ops(
                table=tbl, layout=TableLayout(partition_by=(("region", "day", "region_day"),))
            )
        with pytest.raises(ValueError, match="sort_by names column 'nope'"):
            layout_diff_to_ops(table=tbl, layout=TableLayout(sort_by=(("nope", "asc"),)))

    def test_column_added_or_renamed_by_the_same_revision(self, memory_catalog) -> None:
        spec = PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "region"))
        tbl = _table(memory_catalog, spec=spec)
        layout = TableLayout(
            partition_by=(("area", "identity", "region"), ("channel", "identity", "channel")),
            sort_by=(("area", "asc"),),
        )

        ops = layout_diff_to_ops(
            table=tbl,
            layout=layout,
            rename_hints={"region": "area"},
            target_columns=["order_id", "area", "channel"],
        )

        # The renamed source column is the same field: only the new one is added.
        assert [op.kind for op in ops] == ["add_partition_field", "set_sort_order"]
        assert ops[0].args["source_column"] == "channel"

    def test_sort_order_is_set_with_the_previous_one_recorded(self, memory_catalog) -> None:
        order = SortOrder(
            SortField(2, IdentityTransform(), SortDirection.ASC, NullOrder.NULLS_FIRST),
            SortField(1, IdentityTransform(), SortDirection.DESC, NullOrder.NULLS_LAST),
        )
        tbl = _table(memory_catalog, sort_order=order)
        same = TableLayout(sort_by=(("customer_id", "asc"), ("order_id", "desc")))
        assert layout_diff_to_ops(table=tbl, layout=same) == []

        ops = layout_diff_to_ops(table=tbl, layout=TableLayout(sort_by=(("order_date", "desc"),)))

        assert _kinds(ops) == [
            (
                "set_sort_order",
                {
                    "sort_fields": [("order_date", "desc")],
                    "old_sort_fields": [("customer_id", "asc"), ("order_id", "desc")],
                },
            )
        ]
        upgrade, downgrade = render_migration_body(ops, target_table="orders")
        assert "sort_fields=[('order_date', 'desc')]" in upgrade
        assert "sort_fields=[('customer_id', 'asc'), ('order_id', 'desc')]" in downgrade
        assert "NotImplementedError" not in downgrade

        cleared = layout_diff_to_ops(table=tbl, layout=TableLayout(sort_by=()))
        assert cleared[0].args["sort_fields"] == []

    def test_sort_order_that_cannot_be_written_back_blocks_the_downgrade(
        self, memory_catalog
    ) -> None:
        order = SortOrder(
            SortField(2, IdentityTransform(), SortDirection.ASC, NullOrder.NULLS_LAST)
        )
        tbl = _table(memory_catalog, sort_order=order)

        ops = layout_diff_to_ops(table=tbl, layout=TableLayout(sort_by=(("customer_id", "asc"),)))

        assert ops[0].args["old_sort_fields"] is None
        _upgrade, downgrade = render_migration_body(ops, target_table="orders")
        assert "the previous sort order is not recorded" in downgrade

    def test_properties_are_set_and_removed_and_the_rest_left_alone(self, memory_catalog) -> None:
        tbl = _table(memory_catalog)
        layout = TableLayout(properties={"owner": "finance", "tier": None, "new": "1", "x": None})

        ops = layout_diff_to_ops(table=tbl, layout=layout)

        assert _kinds(ops) == [
            ("remove_property", {"key": "tier", "old_value": "gold"}),
            ("set_property", {"key": "new", "value": "1", "old_value": None}),
            ("set_property", {"key": "owner", "value": "finance", "old_value": "sales"}),
        ]


class TestDiffTable:
    def test_schema_and_layout_in_one_plan(self, memory_catalog) -> None:
        tbl = _table(memory_catalog)
        target = pa.schema(
            [
                pa.field("order_id", pa.int64(), nullable=False),
                pa.field("customer_id", pa.int64()),
                pa.field("region", pa.string()),
                pa.field("order_date", pa.date32()),
                pa.field("channel", pa.string()),
            ]
        )
        layout = TableLayout(partition_by=(("channel", "identity", "channel"),))

        plan = diff_table(tbl, target, layout=layout)

        assert isinstance(plan, RevisionPlan)
        assert [op.kind for op in plan.ops] == ["add_column", "add_partition_field"]
        assert plan.upgrade_blockers == [] and plan.downgrade_blockers == []
        assert plan.kept_columns == [] and plan.uncompared_columns == []
        # Without a layout only the schema is compared.
        assert [op.kind for op in diff_table(tbl, target).ops] == ["add_column"]


class TestNextRevisionPath:
    def test_flat_and_namespace_directories(self, tmp_path: Path) -> None:
        migrations = tmp_path / "migrations"
        (migrations / "sales").mkdir(parents=True)
        (migrations / "0003_x.py").write_text("", encoding="utf-8")

        assert next_revision_path("Add SKU!", migrations) == (
            "0004",
            migrations / "0004_add_sku.py",
        )
        assert next_revision_path("first", migrations, "sales") == (
            "0001",
            migrations / "sales" / "0001_first.py",
        )
        assert next_revision_path("!!!", migrations, "other")[1].name == "0004_migration.py"
        with pytest.raises(FileNotFoundError):
            next_revision_path("x", tmp_path / "absent")


_ARGS = ["--catalog", "sqlite", "--namespace", "ns", "--db-path", "catalog.db"]
_ARGS += ["--warehouse", "warehouse"]

_CREATE = """
from pyiceberg.schema import Schema
from pyiceberg.types import DateType, LongType, NestedField, StringType

from iceberg_ops.migration import BaseMigration

class Migration(BaseMigration):
    version = "0001"
    description = "create orders"

    def upgrade(self, ctx):
        ctx.create_table_if_not_exists(
            "orders",
            Schema(
                NestedField(1, "order_id", LongType(), required=True),
                NestedField(2, "customer_id", LongType(), required=False),
                NestedField(3, "region", StringType(), required=False),
                NestedField(4, "order_date", DateType(), required=False),
            ),
            properties={"owner": "sales"},
        )
        ctx.replace_sort_order("orders", sort_fields=[("order_id", "asc")])

    def downgrade(self, ctx):
        ctx.drop_table_if_exists("orders")
"""

_CONTRACT = """
columns:
  - {name: order_id, type: long, required: true}
  - {name: customer_id, type: long}
  - {name: region, type: string}
  - {name: order_date, type: date}
  - {name: channel, type: string}
"""

_LAYOUT = """
partition_by:
  - region
  - {column: channel, name: sales_channel}
sort_by:
  - customer_id
  - {column: order_date, direction: desc}
properties:
  owner: finance
  write.target-file-size-bytes: 134217728
"""


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "migrations").mkdir()
    (tmp_path / "migrations" / "0001_create_orders.py").write_text(
        textwrap.dedent(_CREATE), encoding="utf-8"
    )
    result = CliRunner().invoke(main, [*_ARGS, "migrate"])
    assert result.exit_code == 0, result.output
    return tmp_path


def _load(project: Path):
    catalog = CatalogFactory.build(
        "sqlite", db_path=str(project / "catalog.db"), warehouse_dir=str(project / "warehouse")
    )
    try:
        return catalog.load_table("ns.orders")
    finally:
        catalog.close()


def _describe(project: Path) -> tuple[list[tuple[str, str]], list[tuple[str, str]], dict]:
    tbl = _load(project)
    schema = tbl.schema()
    spec = [(f.name, schema.find_column_name(f.source_id)) for f in tbl.spec().fields]
    order = [
        (schema.find_column_name(f.source_id), f.direction.value) for f in tbl.sort_order().fields
    ]
    return spec, order, dict(tbl.properties)


def _autogenerate(*extra: str):
    base = ["revision", "-m", "layout", "--autogenerate", "--target-table", "orders"]
    return CliRunner().invoke(main, [*_ARGS, *base, *extra])


class TestRevisionAutogenerateLayout:
    def test_layout_in_the_contract_file_round_trips(self, project: Path) -> None:
        (project / "orders.yaml").write_text(
            textwrap.dedent(_CONTRACT) + textwrap.dedent(_LAYOUT), encoding="utf-8"
        )

        result = _autogenerate("--target-schema-yaml", "orders.yaml")

        assert result.exit_code == 0, result.output
        assert "with 6 operation(s)" in result.output
        assert "raises until edited" not in result.output
        source = (project / "migrations" / "0002_layout.py").read_text(encoding="utf-8")
        assert "from pyiceberg import transforms" in source
        assert (
            "add_fields=[('channel', transforms.IdentityTransform(), 'sales_channel')]" in source
        )
        assert "{'write.target-file-size-bytes': '134217728'}" in source

        migrate = CliRunner().invoke(main, [*_ARGS, "migrate"])
        assert migrate.exit_code == 0, migrate.output
        spec, order, props = _describe(project)
        assert spec == [("region", "region"), ("sales_channel", "channel")]
        assert order == [("customer_id", "asc"), ("order_date", "desc")]
        assert props["owner"] == "finance"
        assert props["write.target-file-size-bytes"] == "134217728"

        # Nothing is left to generate.
        again = _autogenerate("--target-schema-yaml", "orders.yaml")
        assert again.exit_code == 0, again.output
        assert "with 0 operation(s)" in again.output
        assert "(No schema or layout differences detected" in again.output
        (project / "migrations" / "0003_layout.py").unlink()

        rollback = CliRunner().invoke(main, [*_ARGS, "rollback"])
        assert rollback.exit_code == 0, rollback.output
        spec, order, props = _describe(project)
        assert spec == [] and order == [("order_id", "asc")]
        assert props["owner"] == "sales" and "write.target-file-size-bytes" not in props
        assert "channel" not in _load(project).schema().column_names

    def test_layout_file_with_an_arrow_schema(self, project: Path) -> None:
        (project / "layout.yaml").write_text("sort_by: [region]\n", encoding="utf-8")
        (project / "schemas.py").write_text(
            textwrap.dedent(
                """
                import pyarrow as pa
                ORDERS = pa.schema(
                    [
                        pa.field("order_id", pa.int64(), nullable=False),
                        pa.field("customer_id", pa.int64()),
                        pa.field("region", pa.string()),
                        pa.field("order_date", pa.date32()),
                    ]
                )
                """
            ),
            encoding="utf-8",
        )

        result = _autogenerate(
            "--target-schema-arrow", "schemas:ORDERS", "--target-layout-yaml", "layout.yaml"
        )

        assert result.exit_code == 0, result.output
        assert "with 1 operation(s)" in result.output
        source = (project / "migrations" / "0002_layout.py").read_text(encoding="utf-8")
        assert "sort_fields=[('region', 'asc')]" in source
        assert "sort_fields=[('order_id', 'asc')]" in source  # the downgrade

    def test_schema_only_contract_reports_schema_only(self, project: Path) -> None:
        (project / "orders.yaml").write_text(
            textwrap.dedent(_CONTRACT).replace("  - {name: channel, type: string}\n", ""),
            encoding="utf-8",
        )
        result = _autogenerate("--target-schema-yaml", "orders.yaml")
        assert result.exit_code == 0, result.output
        assert "(No schema differences detected" in result.output

    def test_usage_errors(self, project: Path) -> None:
        (project / "orders.yaml").write_text(
            textwrap.dedent(_CONTRACT) + "sort_by: [region]\n", encoding="utf-8"
        )
        (project / "layout.yaml").write_text("sort_by: [nope]\n", encoding="utf-8")
        (project / "bad.yaml").write_text("sort_by: region\n", encoding="utf-8")
        (project / "plain.yaml").write_text(textwrap.dedent(_CONTRACT), encoding="utf-8")

        both = _autogenerate(
            "--target-schema-yaml", "orders.yaml", "--target-layout-yaml", "layout.yaml"
        )
        unknown = _autogenerate(
            "--target-schema-yaml", "plain.yaml", "--target-layout-yaml", "layout.yaml"
        )
        malformed = _autogenerate(
            "--target-schema-yaml", "plain.yaml", "--target-layout-yaml", "bad.yaml"
        )
        missing = _autogenerate(
            "--target-schema-yaml", "plain.yaml", "--target-layout-yaml", "absent.yaml"
        )
        plain = CliRunner().invoke(
            main, [*_ARGS, "revision", "-m", "x", "--target-layout-yaml", "layout.yaml"]
        )

        assert both.exit_code == 2 and "already holds layout keys" in both.output
        assert unknown.exit_code == 2 and "sort_by names column 'nope'" in unknown.output
        assert malformed.exit_code == 2 and "'sort_by' must be a list" in malformed.output
        assert missing.exit_code == 2 and "--target-layout-yaml 'absent.yaml'" in missing.output
        assert plain.exit_code == 2 and "only valid with --autogenerate" in plain.output
        assert sorted(p.name for p in (project / "migrations").glob("0*.py")) == [
            "0001_create_orders.py"
        ]
