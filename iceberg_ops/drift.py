"""
iceberg_ops.drift
=================
Drift detection: tell when a table was changed outside its migrations.

After a migration's ``upgrade()`` or ``downgrade()`` succeeds, the
runner records what each table the migration touched looks like: its
columns, identifier fields, partition spec, sort order and format
version. ``MigrationRunner.drift()`` (``iceberg-ops check --drift``)
later compares that record with the live table and reports the
differences. A table changed by hand, by another tool, or by a
migration that was edited after it ran shows up there.

What is compared
----------------
Columns (field id, name, type, nullability; a nested type is compared
with its inner fields), identifier fields, partition fields, sort
fields and the format version. Column docs and table properties are
**not** compared: engines and maintenance jobs set properties as a
matter of course, and neither changes what a reader or writer sees in
the data.

Where the record lives
----------------------
In ``<meta_namespace>.table_state``, an Iceberg table next to the
migration history, with one row per managed table::

    namespace     string  - the namespace the runner managed
    table_name    string  - fully-qualified table identifier
    version       string  - the migration version that last touched it
    recorded_at   string  - ISO-8601 UTC time of the record
    state         string  - the table description, as JSON
    tool_version  string  - iceberg-ops release that wrote the row

The table is created by the first record; reading never creates it. A
table has a record only once a migration run by this release (or a
later one) has touched it, or the record was taken with
``repair --accept-drift``; tables without a record are not reported.

Public API
----------
``describe_table(table)``
    The description of a table that drift detection compares.

``diff_descriptions(expected, actual)``
    Human-readable differences between two descriptions.

``TableStateStore``
    Reads and writes the ``table_state`` table.
"""

from __future__ import annotations

import datetime
import json
import logging
import warnings
from typing import TYPE_CHECKING, Any

import pyarrow as pa

from iceberg_ops.history import DEFAULT_META_NAMESPACE

if TYPE_CHECKING:
    from pyiceberg.catalog import Catalog
    from pyiceberg.table import Table

logger = logging.getLogger(__name__)

_STATE_TABLE = "table_state"

# Layout version of the state table, stored as a table property.
STATE_FORMAT_PROPERTY = "iceberg-ops.state-format"
STATE_FORMAT = 1

__all__ = [
    "STATE_FORMAT",
    "STATE_FORMAT_PROPERTY",
    "TableStateStore",
    "describe_table",
    "diff_descriptions",
]


def describe_table(table: Table) -> dict[str, Any]:
    """
    Return the description of *table* that drift detection compares.

    Parameters
    ----------
    table : pyiceberg.table.Table
        The table to describe (as loaded; it is not refreshed).

    Returns
    -------
    dict
        JSON-serialisable, with the keys ``format_version``,
        ``columns`` (``id``, ``name``, ``type``, ``required`` per
        top-level column; a nested type's text carries its inner
        fields), ``identifier_fields`` (column names), ``partition_spec``
        (``name``, ``source``, ``transform`` per field, removed fields
        left out) and ``sort_order`` (``source``, ``transform``,
        ``direction``, ``null_order`` per field). Docs and properties
        are not part of it.
    """
    from pyiceberg.transforms import VoidTransform

    schema = table.schema()

    def source(field_id: int) -> str:
        return schema.find_column_name(field_id) or f"<field {field_id}>"

    return {
        "format_version": int(table.format_version),
        "columns": [
            {
                "id": int(f.field_id),
                "name": f.name,
                "type": str(f.field_type),
                "required": bool(f.required),
            }
            for f in schema.fields
        ],
        "identifier_fields": sorted(schema.identifier_field_names()),
        "partition_spec": [
            {"name": f.name, "source": source(f.source_id), "transform": str(f.transform)}
            for f in table.spec().fields
            if not isinstance(f.transform, VoidTransform)
        ],
        "sort_order": [
            {
                "source": source(f.source_id),
                "transform": str(f.transform),
                "direction": str(f.direction.value),
                "null_order": str(f.null_order.value),
            }
            for f in table.sort_order().fields
        ],
    }


def _nullability(required: bool) -> str:
    return "required" if required else "optional"


def diff_descriptions(expected: dict[str, Any], actual: dict[str, Any]) -> list[str]:
    """
    Describe how *actual* differs from *expected*.

    Parameters
    ----------
    expected : dict
        The recorded description (see :func:`describe_table`).
    actual : dict
        The description of the live table.

    Returns
    -------
    list of str
        One line per difference, empty when the two agree. Columns are
        matched by field id, so a rename reads as a rename and a column
        that was dropped and added again under the same name reads as a
        removal and an addition.
    """
    lines: list[str] = []
    if expected.get("format_version") != actual.get("format_version"):
        lines.append(
            f"format version {expected.get('format_version')} -> {actual.get('format_version')}"
        )

    old_columns = {c["id"]: c for c in expected.get("columns", [])}
    new_columns = {c["id"]: c for c in actual.get("columns", [])}
    for field_id, old in old_columns.items():
        new = new_columns.get(field_id)
        if new is None:
            lines.append(f"column '{old['name']}' ({old['type']}) was removed")
            continue
        if old["name"] != new["name"]:
            lines.append(f"column '{old['name']}' was renamed to '{new['name']}'")
        if old["type"] != new["type"]:
            lines.append(f"column '{new['name']}' changed type: {old['type']} -> {new['type']}")
        if old["required"] != new["required"]:
            lines.append(
                f"column '{new['name']}' changed from {_nullability(old['required'])} "
                f"to {_nullability(new['required'])}"
            )
    for field_id, new in new_columns.items():
        if field_id not in old_columns:
            lines.append(f"column '{new['name']}' ({new['type']}) was added")

    order_old = [c["name"] for c in expected.get("columns", []) if c["id"] in new_columns]
    order_new = [
        old_columns[c["id"]]["name"] for c in actual.get("columns", []) if c["id"] in old_columns
    ]
    if order_old != order_new:
        lines.append("column order changed")

    def one_line(items: list[dict[str, Any]], keys: tuple[str, ...]) -> str:
        if not items:
            return "none"
        return ", ".join(" ".join(str(item[key]) for key in keys) for item in items)

    if expected.get("identifier_fields") != actual.get("identifier_fields"):
        old_ids = ", ".join(expected.get("identifier_fields") or []) or "none"
        new_ids = ", ".join(actual.get("identifier_fields") or []) or "none"
        lines.append(f"identifier fields: {old_ids} -> {new_ids}")
    if expected.get("partition_spec") != actual.get("partition_spec"):
        spec_keys = ("name", "transform", "source")
        lines.append(
            f"partition spec: {one_line(expected.get('partition_spec') or [], spec_keys)} -> "
            f"{one_line(actual.get('partition_spec') or [], spec_keys)}"
        )
    if expected.get("sort_order") != actual.get("sort_order"):
        sort_keys = ("source", "direction", "null_order", "transform")
        lines.append(
            f"sort order: {one_line(expected.get('sort_order') or [], sort_keys)} -> "
            f"{one_line(actual.get('sort_order') or [], sort_keys)}"
        )
    return lines


class TableStateStore:
    """
    The recorded description of each managed table.

    Backed by the Iceberg table ``<meta_namespace>.table_state`` (see
    the module docstring). It is created by the first :meth:`record`;
    reading an absent table returns nothing and creates nothing.

    Parameters
    ----------
    catalog : Catalog
        The live PyIceberg catalog.
    meta_namespace : str
        Namespace dedicated to framework metadata. Default:
        ``"_iceberg_ops"``.
    """

    SCHEMA = pa.schema(
        [
            pa.field("namespace", pa.large_utf8(), nullable=False),
            pa.field("table_name", pa.large_utf8(), nullable=False),
            pa.field("version", pa.large_utf8(), nullable=True),
            pa.field("recorded_at", pa.large_utf8(), nullable=False),
            pa.field("state", pa.large_utf8(), nullable=False),
            pa.field("tool_version", pa.large_utf8(), nullable=True),
        ]
    )

    def __init__(self, catalog: Catalog, meta_namespace: str = DEFAULT_META_NAMESPACE) -> None:
        self._catalog = catalog
        self._meta_ns = meta_namespace
        self._table_id = f"{meta_namespace}.{_STATE_TABLE}"

    def _load(self) -> Table | None:
        """Return the state table, or ``None`` if it does not exist yet."""
        from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

        try:
            tbl = self._catalog.load_table(self._table_id)
        except (NoSuchTableError, NoSuchNamespaceError):
            return None
        raw = tbl.properties.get(STATE_FORMAT_PROPERTY, str(STATE_FORMAT))
        if not raw.isdigit() or int(raw) > STATE_FORMAT:
            raise RuntimeError(
                f"Table {self._table_id} has layout {raw!r} ({STATE_FORMAT_PROPERTY}); this "
                f"iceberg-ops release reads layout {STATE_FORMAT}. Upgrade iceberg-ops."
            )
        return tbl

    def _load_or_create(self) -> Table:
        """Return the state table, creating it and its namespace if needed."""
        from pyiceberg.exceptions import TableAlreadyExistsError

        existing = self._load()
        if existing is not None:
            return existing
        self._catalog.create_namespace_if_not_exists(self._meta_ns)
        try:
            return self._catalog.create_table(
                self._table_id,
                schema=self.SCHEMA,
                properties={
                    STATE_FORMAT_PROPERTY: str(STATE_FORMAT),
                    "write.metadata.metrics.column.namespace": "full",
                    "write.metadata.metrics.column.table_name": "full",
                },
            )
        except TableAlreadyExistsError:
            loaded = self._load()
            assert loaded is not None
            return loaded

    @staticmethod
    def _key(namespace: str, table_name: str) -> Any:
        from pyiceberg.expressions import And, EqualTo

        # EqualTo's positional __init__ is hidden from mypy by pydantic.
        return And(
            EqualTo("namespace", namespace),  # type: ignore[call-arg, arg-type]
            EqualTo("table_name", table_name),  # type: ignore[call-arg, arg-type]
        )

    def record(
        self,
        namespace: str,
        table_name: str,
        description: dict[str, Any],
        version: str | None = None,
    ) -> None:
        """
        Record *description* as the expected state of a table.

        Replaces the table's previous record.

        Parameters
        ----------
        namespace : str
            The namespace the runner manages.
        table_name : str
            Fully-qualified table identifier.
        description : dict
            The table description (see :func:`describe_table`).
        version : str, optional
            The migration version that produced this state.
        """
        from iceberg_ops import __version__
        from iceberg_ops.core.utils import create_arrow_table

        row = {
            "namespace": namespace,
            "table_name": table_name,
            "version": version,
            "recorded_at": datetime.datetime.now(datetime.UTC).isoformat(),
            "state": json.dumps(description, sort_keys=True),
            "tool_version": __version__,
        }
        tbl = self._load_or_create()
        with warnings.catch_warnings():
            # The first record of a table deletes nothing; that is expected.
            warnings.filterwarnings("ignore", message="Delete operation did not match any records")
            tbl.overwrite(
                create_arrow_table(self.SCHEMA, [row]),
                overwrite_filter=self._key(namespace, table_name),
            )

    def forget(self, namespace: str, table_name: str) -> None:
        """
        Remove the record of a table (after it was dropped or renamed).

        Parameters
        ----------
        namespace : str
            The namespace the runner manages.
        table_name : str
            Fully-qualified table identifier.
        """
        tbl = self._load()
        if tbl is None:
            return
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message="Delete operation did not match any records")
            tbl.delete(delete_filter=self._key(namespace, table_name))

    def get_all(self, namespace: str) -> list[dict[str, Any]]:
        """
        Return the records of *namespace*.

        Parameters
        ----------
        namespace : str
            The namespace the runner manages.

        Returns
        -------
        list of dict
            One entry per recorded table, ordered by table name, with
            the keys ``table_name``, ``version``, ``recorded_at`` and
            ``description`` (the parsed state). Empty when nothing was
            recorded.
        """
        from pyiceberg.expressions import EqualTo

        tbl = self._load()
        if tbl is None:
            return []
        row_filter = EqualTo("namespace", namespace)  # type: ignore[call-arg, arg-type]
        rows = tbl.scan(row_filter=row_filter).to_arrow().to_pylist()
        latest: dict[str, dict[str, Any]] = {}
        for row in rows:
            seen = latest.get(row["table_name"])
            if seen is None or row["recorded_at"] >= seen["recorded_at"]:
                latest[row["table_name"]] = row
        return [
            {
                "table_name": row["table_name"],
                "version": row["version"],
                "recorded_at": row["recorded_at"],
                "description": json.loads(row["state"]),
            }
            for _name, row in sorted(latest.items())
        ]
