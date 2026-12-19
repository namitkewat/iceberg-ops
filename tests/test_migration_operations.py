"""Tests for the table and column operations of MigrationContext."""

from __future__ import annotations

import pyarrow as pa
import pytest
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.types import DoubleType, LongType, NestedField, StringType, StructType

from iceberg_ops.migration import MigrationContext

_SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "name", StringType(), required=True),
    NestedField(3, "price", DoubleType(), required=True),
    NestedField(4, "note", StringType(), required=False),
    NestedField(
        5,
        "address",
        StructType(
            NestedField(6, "city", StringType(), required=True),
            NestedField(7, "zip", StringType(), required=False),
        ),
        required=False,
    ),
)


@pytest.fixture
def ctx(memory_catalog) -> MigrationContext:
    memory_catalog.create_namespace("ns")
    memory_catalog.create_table("ns.items", schema=_SCHEMA)
    return MigrationContext(
        catalog=memory_catalog, namespace="ns", version="0001", description="t"
    )


def _append(ctx: MigrationContext, table: str = "items", start: int = 1) -> None:
    tbl = ctx.load_table(table)
    row = {
        "id": start,
        "name": "a",
        "price": 1.5,
        "note": None,
        "address": {"city": "x", "zip": None},
    }
    tbl.append(pa.Table.from_pylist([row], schema=tbl.schema().as_arrow()))


def _names(ctx: MigrationContext, table: str = "items") -> list[str]:
    return [f.name for f in ctx.load_table(table).schema().fields]


class TestMakeColumnOptional:
    def test_required_column_becomes_optional(self, ctx: MigrationContext) -> None:
        _append(ctx)
        ctx.make_column_optional("items", "name")

        tbl = ctx.load_table("items")
        assert tbl.schema().find_field("name").required is False
        row = {"id": 2, "name": None, "price": 2.0, "note": None, "address": None}
        tbl.append(pa.Table.from_pylist([row], schema=tbl.schema().as_arrow()))
        assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == [1, 2]

    def test_is_idempotent(self, ctx: MigrationContext) -> None:
        ctx.make_column_optional("items", "name")
        schema_id = ctx.load_table("items").metadata.current_schema_id

        ctx.make_column_optional("items", "name")
        ctx.make_column_optional("items", "note")  # optional from the start

        assert ctx.load_table("items").metadata.current_schema_id == schema_id

    def test_nested_field(self, ctx: MigrationContext) -> None:
        ctx.make_column_optional("items", "address.city")
        assert ctx.load_table("items").schema().find_field("address.city").required is False

    def test_identifier_field_is_refused(self, ctx: MigrationContext) -> None:
        ctx.set_identifier_fields("items", "id")
        with pytest.raises(ValueError, match="identifier field and must stay required"):
            ctx.make_column_optional("items", "id")
        assert ctx.load_table("items").schema().find_field("id").required is True

    def test_unknown_column_and_table(self, ctx: MigrationContext) -> None:
        with pytest.raises(ValueError, match="nope"):
            ctx.make_column_optional("items", "nope")
        with pytest.raises(NoSuchTableError):
            ctx.make_column_optional("missing", "id")


class TestSetIdentifierFields:
    def test_set_replace_and_clear(self, ctx: MigrationContext) -> None:
        ctx.set_identifier_fields("items", "id")
        assert ctx.load_table("items").schema().identifier_field_names() == {"id"}

        ctx.set_identifier_fields("items", "id", "name")
        assert ctx.load_table("items").schema().identifier_field_names() == {"id", "name"}

        ctx.set_identifier_fields("items")
        assert ctx.load_table("items").schema().identifier_field_names() == set()

    def test_is_idempotent(self, ctx: MigrationContext) -> None:
        ctx.set_identifier_fields("items", "id", "name")
        before = ctx.load_table("items").metadata.current_schema_id

        ctx.set_identifier_fields("items", "name", "id")

        assert ctx.load_table("items").metadata.current_schema_id == before

    def test_optional_column_is_refused(self, ctx: MigrationContext) -> None:
        with pytest.raises(ValueError, match="is optional; identifier fields must be required"):
            ctx.set_identifier_fields("items", "id", "note")
        assert ctx.load_table("items").schema().identifier_field_names() == set()

    def test_float_column_and_unknown_column_are_refused(self, ctx: MigrationContext) -> None:
        with pytest.raises(ValueError):
            ctx.set_identifier_fields("items", "price")
        with pytest.raises(ValueError, match="nope"):
            ctx.set_identifier_fields("items", "nope")
        assert ctx.load_table("items").schema().identifier_field_names() == set()


class TestMoveColumn:
    def test_first_before_after(self, ctx: MigrationContext) -> None:
        _append(ctx)
        ctx.move_column("items", "note", first=True)
        assert _names(ctx) == ["note", "id", "name", "price", "address"]

        ctx.move_column("items", "note", after="name")
        assert _names(ctx) == ["id", "name", "note", "price", "address"]

        ctx.move_column("items", "address", before="id")
        assert _names(ctx) == ["address", "id", "name", "note", "price"]
        # Data written before the moves still reads by column name.
        row = ctx.load_table("items").scan().to_arrow().to_pylist()[0]
        assert (row["id"], row["name"], row["price"]) == (1, "a", 1.5)

    def test_running_it_again_changes_nothing(self, ctx: MigrationContext) -> None:
        ctx.move_column("items", "note", first=True)
        ctx.move_column("items", "note", first=True)
        assert _names(ctx) == ["note", "id", "name", "price", "address"]

    def test_nested_field_moves_within_its_struct(self, ctx: MigrationContext) -> None:
        ctx.move_column("items", "address.zip", first=True)
        struct = ctx.load_table("items").schema().find_field("address").field_type
        assert [f.name for f in struct.fields] == ["zip", "city"]

    @pytest.mark.parametrize(
        "kwargs",
        [{}, {"first": True, "after": "id"}, {"before": "id", "after": "name"}],
    )
    def test_needs_exactly_one_position(self, ctx: MigrationContext, kwargs) -> None:
        with pytest.raises(ValueError, match="exactly one of"):
            ctx.move_column("items", "note", **kwargs)

    def test_unknown_columns(self, ctx: MigrationContext) -> None:
        with pytest.raises(ValueError, match="nope"):
            ctx.move_column("items", "nope", first=True)
        with pytest.raises(ValueError):
            ctx.move_column("items", "note", after="nope")
        with pytest.raises(ValueError):
            ctx.move_column("items", "note", before="address.city")
        assert _names(ctx) == ["id", "name", "price", "note", "address"]


class TestRenameTable:
    def test_renames_and_keeps_the_data(self, ctx: MigrationContext) -> None:
        _append(ctx)
        ctx.rename_table("items", "products")

        assert not ctx.catalog.table_exists("ns.items")
        assert ctx.load_table("products").scan().to_arrow().num_rows == 1

    def test_is_idempotent(self, ctx: MigrationContext) -> None:
        ctx.rename_table("items", "products")
        ctx.rename_table("items", "products")
        assert ctx.catalog.table_exists("ns.products")

    def test_moves_to_a_namespace_it_creates(self, ctx: MigrationContext) -> None:
        ctx.rename_table("items", "archive.items_2026")
        assert ctx.catalog.table_exists("archive.items_2026")
        assert not ctx.catalog.table_exists("ns.items")

    def test_both_exist_is_refused(self, ctx: MigrationContext) -> None:
        ctx.catalog.create_table("ns.products", schema=_SCHEMA)
        with pytest.raises(ValueError, match="both tables exist"):
            ctx.rename_table("items", "products")
        assert ctx.catalog.table_exists("ns.items")

    def test_same_name_and_missing_table(self, ctx: MigrationContext) -> None:
        with pytest.raises(ValueError, match="already the table's name"):
            ctx.rename_table("items", "ns.items")
        with pytest.raises(NoSuchTableError):
            ctx.rename_table("missing", "other")
        # A refused rename does not leave a namespace behind.
        with pytest.raises(NoSuchTableError):
            ctx.rename_table("missing", "elsewhere.other")
        assert ("elsewhere",) not in ctx.catalog.list_namespaces()


class TestUpgradeFormatVersion:
    def test_upgrades_v1_to_v2_and_is_idempotent(self, ctx: MigrationContext) -> None:
        ctx.catalog.create_table("ns.old", schema=_SCHEMA, properties={"format-version": "1"})
        _append(ctx, "old")
        assert ctx.load_table("old").metadata.format_version == 1

        ctx.upgrade_format_version("old", 2)
        ctx.upgrade_format_version("old", 2)

        tbl = ctx.load_table("old")
        assert tbl.metadata.format_version == 2
        _append(ctx, "old", start=2)
        assert tbl.refresh().scan().to_arrow().num_rows == 2

    def test_downgrade_is_refused(self, ctx: MigrationContext) -> None:
        with pytest.raises(ValueError, match="cannot downgrade it to 1"):
            ctx.upgrade_format_version("items", 1)
        assert ctx.load_table("items").metadata.format_version == 2

    def test_version_the_library_cannot_write_is_refused(self, ctx: MigrationContext) -> None:
        with pytest.raises(ValueError, match="writes tables up to version 2"):
            ctx.upgrade_format_version("items", 3)
        assert ctx.load_table("items").metadata.format_version == 2


class TestTags:
    def test_tags_the_current_snapshot(self, ctx: MigrationContext) -> None:
        _append(ctx)
        before = ctx.load_table("items").current_snapshot().snapshot_id

        assert ctx.create_tag("items", "before-0002") is True
        _append(ctx, start=2)

        tbl = ctx.load_table("items")
        assert tbl.metadata.refs["before-0002"].snapshot_id == before
        assert tbl.current_snapshot().snapshot_id != before
        assert tbl.scan(snapshot_id=before).to_arrow().num_rows == 1

    def test_an_existing_tag_is_never_moved(self, ctx: MigrationContext) -> None:
        _append(ctx)
        first = ctx.load_table("items").current_snapshot().snapshot_id
        ctx.create_tag("items", "before-0002")
        _append(ctx, start=2)

        # A re-run of the migration, after it already changed the table.
        assert ctx.create_tag("items", "before-0002") is False

        assert ctx.load_table("items").metadata.refs["before-0002"].snapshot_id == first

    def test_explicit_snapshot_and_retention(self, ctx: MigrationContext) -> None:
        _append(ctx)
        first = ctx.load_table("items").current_snapshot().snapshot_id
        _append(ctx, start=2)

        ctx.create_tag("items", "first", snapshot_id=first, max_ref_age_ms=86_400_000)

        ref = ctx.load_table("items").metadata.refs["first"]
        assert ref.snapshot_id == first and ref.max_ref_age_ms == 86_400_000
        with pytest.raises(ValueError, match="has no snapshot 12345"):
            ctx.create_tag("items", "other", snapshot_id=12345)

    def test_empty_table_has_nothing_to_tag(self, ctx: MigrationContext) -> None:
        with pytest.raises(ValueError, match="has no snapshot to tag"):
            ctx.create_tag("items", "before-0002")

    def test_branch_name_is_refused(self, ctx: MigrationContext) -> None:
        _append(ctx)
        with pytest.raises(ValueError, match="'main' is a branch"):
            ctx.create_tag("items", "main")
        with pytest.raises(ValueError, match="'main' is a branch"):
            ctx.remove_tag("items", "main")

    def test_remove_tag(self, ctx: MigrationContext) -> None:
        _append(ctx)
        ctx.create_tag("items", "before-0002")

        assert ctx.remove_tag("items", "before-0002") is True
        assert ctx.remove_tag("items", "before-0002") is False

        assert "before-0002" not in ctx.load_table("items").metadata.refs
        with pytest.raises(NoSuchTableError):
            ctx.remove_tag("missing", "x")
