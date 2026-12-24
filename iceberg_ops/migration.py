"""
iceberg_ops.migration
=====================
``BaseMigration`` and ``MigrationContext`` — the two objects every
migration file works with.

Authoring a migration
---------------------
Create ``migrations/NNNN_<description>.py`` and define::

    from iceberg_ops.migration import BaseMigration, MigrationContext
    import pyarrow as pa

    class Migration(BaseMigration):
        version     = "0001"
        description = "Create orders table"

        def upgrade(self, ctx: MigrationContext) -> None:
            ctx.create_table_if_not_exists(
                ctx.qualified("orders"),          # -> "<namespace>.orders"
                pa.schema([pa.field("id", pa.int64())]),
            )

        def downgrade(self, ctx: MigrationContext) -> None:
            ctx.drop_table_if_exists(ctx.qualified("orders"))

Conventions
-----------
* ``version``  — zero-padded 4-digit string matching the file's ``NNNN``
  prefix.
* ``upgrade()``  — **must be idempotent**.
* ``downgrade()`` — exact reverse of ``upgrade``; raise
  ``NotImplementedError`` when a full undo is impossible (e.g. column
  removal requires a table rewrite).
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import pyarrow as pa

if TYPE_CHECKING:
    from pyiceberg import types as ice_types
    from pyiceberg.catalog import Catalog
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.schema import Schema as IcebergSchema
    from pyiceberg.table import Table
    from pyiceberg.table.sorting import SortOrder

    from iceberg_ops.core.schema import ColumnChanges, SchemaContract, SchemaEvolutionHelper

logger = logging.getLogger(__name__)

# Values a migration may declare as its ``risk``, mildest first.
RISK_LEVELS = ("safe", "irreversible", "destructive")


@dataclass
class MigrationContext:
    """
    Runtime environment injected into every ``upgrade()`` / ``downgrade()``
    call.

    Attributes
    ----------
    catalog : Catalog
        The live PyIceberg catalog being managed.
    namespace : str
        The **target namespace** this migration operates on
        (e.g. ``"sales"``, ``"finance"``). Use ``ctx.qualified(name)``
        to build fully-qualified table identifiers.
    version : str
        Version string of the migration currently executing.
    description : str
        Human-readable description of the migration.
    touched_tables : set of str
        Fully-qualified names of the tables this context has loaded,
        created, dropped or renamed so far. The runner reads it after a
        migration to record what those tables look like (see
        :mod:`iceberg_ops.drift`). A table changed through
        ``ctx.catalog`` directly is not in it.
    """

    catalog: Catalog
    namespace: str
    version: str
    description: str
    touched_tables: set[str] = field(default_factory=set, repr=False, compare=False)

    # ------------------------------------------------------------------
    # Namespace helpers
    # ------------------------------------------------------------------

    def qualified(self, table_name: str) -> str:
        """
        Return a fully-qualified table identifier.

        If *table_name* already contains a dot (``"sales.orders"``), it
        is returned unchanged. Otherwise ``<namespace>.<table_name>`` is
        built.

        Parameters
        ----------
        table_name : str
            Bare (``"orders"``) or qualified (``"sales.orders"``) table
            name.

        Returns
        -------
        str
            The fully-qualified identifier.

        Example
        -------
        ::

            # ctx.namespace = "sales"
            ctx.qualified("orders")         # -> "sales.orders"
            ctx.qualified("sales.orders")   # -> "sales.orders" (unchanged)
        """
        return table_name if "." in table_name else f"{self.namespace}.{table_name}"

    # ------------------------------------------------------------------
    # Table helpers
    # ------------------------------------------------------------------

    def load_table(self, identifier: str) -> Table:
        """
        Load a table by its (relative or fully-qualified) identifier.

        Parameters
        ----------
        identifier : str
            Table name — relative (``"orders"``, qualified with
            ``ctx.namespace``) or qualified (``"sales.orders"``).

        Returns
        -------
        Table
            The loaded PyIceberg table.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        """
        fqn = self.qualified(identifier)
        self.touched_tables.add(fqn)
        return self.catalog.load_table(fqn)

    def create_table_if_not_exists(
        self,
        identifier: str,
        schema: pa.Schema | IcebergSchema,
        *,
        partition_spec: PartitionSpec | None = None,
        sort_order: SortOrder | None = None,
        properties: dict[str, str] | None = None,
        location: str | None = None,
    ) -> Table:
        """
        Create an Iceberg table or silently return the existing one.

        The parent namespace (everything before the last dot, so nested
        namespaces such as ``"sales.eu"`` work) is created automatically
        if it does not exist. If another process creates the table
        between the existence check and the create, the existing table
        is returned.

        Parameters
        ----------
        identifier : str
            Table name — relative (``"orders"``) or qualified
            (``"sales.orders"``). Relative names are qualified with
            ``ctx.namespace``.
        schema : pa.Schema or pyiceberg.schema.Schema
            Schema used when creating a new table.
        partition_spec : PartitionSpec, optional
            Partition spec for a new table. Default: unpartitioned. Its
            fields reference source field ids, so it needs a
            ``pyiceberg.schema.Schema``; with a ``pa.Schema``, create
            the table first and then call :meth:`update_partition_spec`.
        sort_order : SortOrder, optional
            Sort order for a new table. Default: unsorted. Like
            *partition_spec*, it needs a ``pyiceberg.schema.Schema``;
            with a ``pa.Schema``, call :meth:`replace_sort_order` after
            creating the table.
        properties : dict of str to str, optional
            Table properties for a new table.
        location : str, optional
            Table location for a new table. Default: chosen by the
            catalog.

        Returns
        -------
        Table
            The created table, or the existing one unchanged. The
            keyword arguments apply only when the table is created; an
            existing table is never altered to match them.

        Raises
        ------
        ValueError
            If *schema* is a ``pa.Schema`` and *partition_spec* or
            *sort_order* has fields. Raised before anything (namespace
            or table) is created.
        """
        from pyiceberg.exceptions import NoSuchTableError, TableAlreadyExistsError

        if isinstance(schema, pa.Schema) and (
            (partition_spec is not None and partition_spec.fields)
            or (sort_order is not None and sort_order.fields)
        ):
            raise ValueError(
                "partition_spec / sort_order reference source field ids; pass a "
                "pyiceberg.schema.Schema, or create the table with the pyarrow schema "
                "and then call update_partition_spec / replace_sort_order"
            )

        fqn = self.qualified(identifier)
        self.touched_tables.add(fqn)
        ns = fqn.rsplit(".", 1)[0]  # qualified() always returns a dotted name

        try:
            tbl = self.catalog.load_table(fqn)
            logger.debug("Table '%s' already exists.", fqn)
            return tbl
        except NoSuchTableError:
            pass

        create_kwargs: dict[str, Any] = {
            key: value
            for key, value in {
                "partition_spec": partition_spec,
                "sort_order": sort_order,
                "properties": properties,
                "location": location,
            }.items()
            if value is not None
        }
        self.catalog.create_namespace_if_not_exists(ns)
        try:
            tbl = self.catalog.create_table(fqn, schema=schema, **create_kwargs)
        except TableAlreadyExistsError:
            logger.debug("Table '%s' was created concurrently; loading it.", fqn)
            return self.catalog.load_table(fqn)
        logger.info("Created table '%s'.", fqn)
        return tbl

    def drop_table_if_exists(self, identifier: str) -> None:
        """
        Drop a table, silently succeeding if it does not exist.

        Parameters
        ----------
        identifier : str
            Table name — relative or fully qualified.
        """
        from pyiceberg.exceptions import NoSuchTableError

        fqn = self.qualified(identifier)
        self.touched_tables.add(fqn)
        try:
            self.catalog.drop_table(fqn)
            logger.info("Dropped table '%s'.", fqn)
        except NoSuchTableError:
            logger.debug("Table '%s' not found; skip drop.", fqn)

    def get_helper(self, identifier: str) -> SchemaEvolutionHelper:
        """
        Return a ``SchemaEvolutionHelper`` bound to *identifier*.

        Power-user escape hatch — the most common operations (add,
        enforce, rename, delete columns) are exposed directly on this
        context. Reach for the helper when you need its lower-level
        primitives or the ``contract=`` kwarg.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.

        Returns
        -------
        SchemaEvolutionHelper
            A helper bound to the freshly loaded table.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        """
        from iceberg_ops.core.schema import SchemaEvolutionHelper

        return SchemaEvolutionHelper(self.load_table(identifier))

    # ------------------------------------------------------------------
    # Column lifecycle (idempotent / non-idempotent)
    # ------------------------------------------------------------------

    def add_column(
        self,
        identifier: str,
        name: str,
        field_type: ice_types.IcebergType | pa.DataType,
        *,
        doc: str | None = None,
    ) -> None:
        """
        Add a column to a table.

        Non-idempotent — raises if the column already exists. Use
        :meth:`enforce_column` for the idempotent variant.

        Supports dotted paths for nested struct fields (e.g.
        ``"address.zip_code"``); the parent struct must already exist.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        name : str
            New column name. Dotted paths target nested struct fields.
        field_type : ice_types.IcebergType or pa.DataType
            The column's type. A primitive PyArrow type (e.g.
            ``pa.string()``) is translated to its Iceberg equivalent.
        doc : str, optional
            Description stored in the Iceberg schema catalog.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        ValueError
            If the column already exists, the parent struct of a dotted
            *name* does not exist, a PyArrow *field_type* has no
            Iceberg primitive equivalent, or *field_type* needs a newer
            format version than the table has (a nanosecond timestamp
            on a version 2 table, for example).
        """
        from iceberg_ops.core.schema import check_type_fits_format_version

        if isinstance(field_type, pa.DataType):
            from iceberg_ops.core.types import arrow_type_to_iceberg

            field_type = arrow_type_to_iceberg(field_type)
        table = self.load_table(identifier)
        check_type_fits_format_version(table, name, field_type)
        path: str | tuple[str, ...] = tuple(name.split(".")) if "." in name else name
        with table.update_schema() as upd:
            upd.add_column(path, field_type, doc=doc)
        logger.info("Added column '%s' to '%s'.", name, self.qualified(identifier))

    def enforce_column(
        self,
        identifier: str,
        name: str,
        field_type: ice_types.IcebergType | pa.DataType,
        *,
        doc: str | None = None,
        contract: SchemaContract | None = None,
        legacy_archival: bool = False,
    ) -> None:
        """
        Idempotent column enforcement (delegates to
        :meth:`SchemaEvolutionHelper.enforce_column`).

        A column that already has an equivalent type (including an
        identical struct, list or map) is left alone, apart from a doc
        update. A promotion the Iceberg spec allows (``int`` to
        ``long``, ``float`` to ``double``, wider decimal precision at the
        same scale) is applied in place; any other change, including
        ones PyIceberg itself would accept such as ``string`` to
        ``binary``, is incompatible. With ``legacy_archival=False``
        (default), an incompatible type change raises
        ``pyiceberg.exceptions.ValidationError`` and leaves the table
        untouched. With ``legacy_archival=True``, the existing column is
        renamed to ``<name>__legacy_N`` and a fresh column is added; a
        step 2 failure reverses step 1 (compensating transaction).
        Archival happens only on a genuine type incompatibility, never
        because of a commit error or a failing contract.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        name : str
            Canonical column name. Dotted paths target nested struct
            fields.
        field_type : ice_types.IcebergType or pa.DataType
            Intended type. A primitive PyArrow type (e.g.
            ``pa.float64()``) is translated to its Iceberg equivalent.
        doc : str, optional
            Description stored in the Iceberg schema catalog.
        contract : SchemaContract, optional
            If provided, enforced once after the operation completes.
        legacy_archival : bool, optional
            Opt-in to the archive-and-recreate flow on incompatible
            type. Default ``False``.

        Raises
        ------
        pyiceberg.exceptions.ValidationError
            If the type is incompatible and ``legacy_archival`` is
            ``False``.
        ValueError
            If archival is requested for a column referenced by the
            partition spec, sort order or identifier fields.
        SchemaContractViolation
            If *contract* is given and the table does not conform.
        """
        self.get_helper(identifier).enforce_column(
            name,
            field_type,
            doc=doc,
            contract=contract,
            legacy_archival=legacy_archival,
        )

    def enforce_rename(
        self,
        identifier: str,
        old_name: str,
        new_name: str,
        *,
        doc: str | None = None,
        contract: SchemaContract | None = None,
        legacy_archival: bool = False,
    ) -> None:
        """
        Idempotent rename (delegates to
        :meth:`SchemaEvolutionHelper.enforce_rename`).

        Behaviour depends on which of *old_name* / *new_name* exists in
        the current schema; see the helper docstring for the matrix.
        Supports dotted paths for nested struct fields. When both exist,
        the table already has a live column called *new_name*: the
        rename raises ``ValueError`` and leaves the table untouched.
        With ``legacy_archival=True`` the blocking *new_name* is
        archived to ``<new_name>__legacy_N`` (made optional,
        ``[ARCHIVED]`` doc) first, unless the partition spec, sort order
        or identifier fields reference it, which also raises.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        old_name : str
            Current column name. Dotted paths target nested struct
            fields.
        new_name : str
            Desired column name; must share *old_name*'s parent struct.
        doc : str, optional
            Description to set on the renamed column.
        contract : SchemaContract, optional
            If provided, enforced once after the operation completes
            (also when the rename is a no-op).
        legacy_archival : bool, optional
            Opt-in to archiving an existing *new_name* column when both
            names exist. Default ``False``.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        ValueError
            If the names do not share a parent struct, the parent
            struct does not exist, both columns exist and
            ``legacy_archival`` is ``False``, or a colliding *new_name*
            is referenced by the partition spec, sort order or
            identifier fields.
        SchemaContractViolation
            If *contract* is given and the table does not conform.
        """
        self.get_helper(identifier).enforce_rename(
            old_name,
            new_name,
            doc=doc,
            contract=contract,
            legacy_archival=legacy_archival,
        )

    def delete_column(
        self,
        identifier: str,
        column_name: str,
    ) -> None:
        """
        Delete a column from the table schema (metadata-only).

        Old data files still contain the column but it becomes invisible
        to queries after this operation.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        column_name : str
            Name of the column to delete.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        ValueError
            If the column does not exist.
        """
        table = self.load_table(identifier)
        with table.update_schema() as upd:
            upd.delete_column(column_name)
        logger.info(
            "Deleted column '%s' from '%s'.",
            column_name,
            self.qualified(identifier),
        )

    def delete_column_if_exists(
        self,
        identifier: str,
        column_name: str,
    ) -> None:
        """
        Delete a column, silently succeeding if the table does not have it.

        The idempotent form of :meth:`delete_column`: a migration that
        is run again after a partial failure does not fail on a column
        an earlier run already removed. Generated migrations use it.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        column_name : str
            Name of the column to delete. Dotted paths target nested
            struct fields.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        """
        table = self.load_table(identifier)
        try:
            table.schema().find_field(column_name)
        except ValueError:
            logger.debug(
                "Column '%s' not found in '%s'; skip delete.",
                column_name,
                self.qualified(identifier),
            )
            return
        with table.update_schema() as upd:
            upd.delete_column(column_name)
        logger.info(
            "Deleted column '%s' from '%s'.",
            column_name,
            self.qualified(identifier),
        )

    def make_column_optional(self, identifier: str, column_name: str) -> None:
        """
        Make a required column optional, so it accepts nulls.

        Idempotent: a column that is already optional is left alone. A
        metadata-only change. It cannot be undone by a migration (a
        column can only become required again if no row holds a null,
        which Iceberg does not check), so the ``downgrade()`` of a
        migration that calls this should raise ``NotImplementedError``.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        column_name : str
            Name of the column. Dotted paths target nested struct
            fields.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        ValueError
            If the column does not exist, or is one of the table's
            identifier fields (those must stay required; change them
            with :meth:`set_identifier_fields` first).
        """
        table = self.load_table(identifier)
        schema = table.schema()
        field = schema.find_field(column_name)
        if not field.required:
            logger.debug(
                "Column '%s' of '%s' is already optional.", column_name, self.qualified(identifier)
            )
            return
        if field.field_id in schema.identifier_field_ids:
            raise ValueError(
                f"Column '{column_name}' of {self.qualified(identifier)} is an identifier "
                "field and must stay required; remove it from the identifier fields first"
            )
        with table.update_schema() as upd:
            upd.make_column_optional(column_name)
        logger.info("Made column '%s' of '%s' optional.", column_name, self.qualified(identifier))

    def set_column_doc(self, identifier: str, column_name: str, doc: str) -> None:
        """
        Set the description of a column, whatever its type.

        Idempotent: a column that already has this doc is left alone. A
        metadata-only change. Unlike :meth:`enforce_column`, the
        column's type is not stated, so this also works for a struct,
        list or map column whose fields are changing in the same
        migration.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        column_name : str
            Name of the column. Dotted paths target nested struct
            fields.
        doc : str
            The description. An empty string clears it.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        ValueError
            If the column does not exist.
        """
        table = self.load_table(identifier)
        field = table.schema().find_field(column_name)
        if (field.doc or "") == doc:
            logger.debug(
                "Column '%s' of '%s' already has this doc.",
                column_name,
                self.qualified(identifier),
            )
            return
        with table.update_schema() as upd:
            upd.update_column(column_name, doc=doc)
        logger.info("Set the doc of column '%s' of '%s'.", column_name, self.qualified(identifier))

    def set_identifier_fields(self, identifier: str, *column_names: str) -> None:
        """
        Declare the columns that identify a row of the table.

        Iceberg's identifier fields are the table's row identity (its
        primary key in engines that have the notion); they are not
        enforced as unique. The given names replace the current set, and
        calling it with no names clears the set. Idempotent: nothing is
        committed when the table already has exactly these fields.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        *column_names : str
            The identifier columns. Each must be a required column.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        ValueError
            If a column does not exist, is optional, or has a type
            Iceberg does not accept in an identifier (``float``,
            ``double``, or a field nested in a list or map).
        """
        table = self.load_table(identifier)
        schema = table.schema()
        if set(column_names) == schema.identifier_field_names():
            logger.debug("Identifier fields of '%s' are already set.", self.qualified(identifier))
            return
        for name in column_names:
            if not schema.find_field(name).required:
                raise ValueError(
                    f"Column '{name}' of {self.qualified(identifier)} is optional; "
                    "identifier fields must be required columns"
                )
        with table.update_schema() as upd:
            upd.set_identifier_fields(*column_names)
        logger.info(
            "Set identifier fields of '%s' to %s.", self.qualified(identifier), list(column_names)
        )

    def move_column(
        self,
        identifier: str,
        column_name: str,
        *,
        first: bool = False,
        before: str | None = None,
        after: str | None = None,
    ) -> None:
        """
        Move a column to another position among its siblings.

        Changes the column order of the schema only; data files are not
        rewritten. Running it again leaves the column where it is, so it
        is safe to re-run.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        column_name : str
            Name of the column to move. Dotted paths target nested
            struct fields, which move within their struct.
        first : bool, optional
            Move the column to the first position.
        before : str, optional
            Move the column directly before this column.
        after : str, optional
            Move the column directly after this column.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        ValueError
            If not exactly one of *first*, *before* and *after* is
            given, a named column does not exist, or the two columns
            are not in the same struct.
        """
        given = int(bool(first)) + int(before is not None) + int(after is not None)
        if given != 1:
            raise ValueError("move_column needs exactly one of first=True, before= and after=")
        table = self.load_table(identifier)
        table.schema().find_field(column_name)
        with table.update_schema() as upd:
            if before is not None:
                upd.move_before(column_name, before)
            elif after is not None:
                upd.move_after(column_name, after)
            else:
                upd.move_first(column_name)
        logger.info("Moved column '%s' of '%s'.", column_name, self.qualified(identifier))

    @contextmanager
    def alter_columns(self, identifier: str) -> Iterator[ColumnChanges]:
        """
        Change several columns of one table in a single commit.

        Use it as a ``with`` block. The calls inside are staged and
        written together when the block ends, so a table on object
        storage gets one metadata write for the whole set instead of
        one per column, and the set is applied as a whole or not at
        all::

            with ctx.alter_columns("orders") as cols:
                cols.enforce_column("status", StringType())
                cols.enforce_column("amount", DoubleType())
                cols.delete_column_if_exists("legacy_flag")

        The block offers ``enforce_column``, ``delete_column_if_exists``,
        ``make_column_optional`` and ``set_column_doc``; each is
        idempotent, so a block that is run again commits nothing. A
        block may change each column once, and it has no rename: a
        rename cannot share a commit with an add of the old name, so
        call :meth:`enforce_rename` outside the block. If the block
        raises, nothing is committed.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.

        Yields
        ------
        ColumnChanges
            The object the changes are staged on; see
            :class:`iceberg_ops.core.schema.ColumnChanges`.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        ValueError
            If two calls in the block touch the same column, or a call
            names a column that cannot be changed that way.
        pyiceberg.exceptions.ValidationError
            If ``enforce_column`` meets an incompatible type.
        """
        from iceberg_ops.core.schema import ColumnChanges

        changes = ColumnChanges(self.load_table(identifier))
        yield changes
        count = changes.commit()
        logger.info(
            "Applied %d column change(s) to '%s' in one commit.",
            count,
            self.qualified(identifier),
        )

    # ------------------------------------------------------------------
    # Table lifecycle
    # ------------------------------------------------------------------

    def rename_table(self, identifier: str, new_identifier: str) -> None:
        """
        Rename a table, or move it to another namespace of the catalog.

        Idempotent: if the old name is gone and the new one exists, the
        rename is taken as already done. The target namespace is created
        if it does not exist. The table's data and metadata files stay
        where they are. Earlier migrations keep the old name in their
        files; that is fine, they are not run again.

        Parameters
        ----------
        identifier : str
            Current table name — relative or qualified.
        new_identifier : str
            New table name — relative or qualified.

        Raises
        ------
        ValueError
            If both names are the same table, or both tables exist.
        NoSuchTableError
            If neither table exists.
        """
        old = self.qualified(identifier)
        new = self.qualified(new_identifier)
        if old == new:
            raise ValueError(f"rename_table: {old} is already the table's name")
        self.touched_tables.update((old, new))
        old_exists = self.catalog.table_exists(old)
        new_exists = self.catalog.table_exists(new)
        if old_exists and new_exists:
            raise ValueError(
                f"Cannot rename {old} to {new}: both tables exist. Drop or rename one of them."
            )
        if new_exists:
            logger.debug("Table '%s' is already named '%s'.", old, new)
            return
        if not old_exists:
            from pyiceberg.exceptions import NoSuchTableError

            raise NoSuchTableError(f"Table does not exist: {old}")
        self.catalog.create_namespace_if_not_exists(new.rsplit(".", 1)[0])
        self.catalog.rename_table(old, new)
        logger.info("Renamed table '%s' to '%s'.", old, new)

    def upgrade_format_version(self, identifier: str, format_version: int) -> None:
        """
        Upgrade a table to a newer Iceberg format version.

        Idempotent: a table already at *format_version* is left alone.
        **Irreversible**: Iceberg has no downgrade, so the
        ``downgrade()`` of a migration that calls this should raise
        ``NotImplementedError``. Every engine that reads or writes the
        table must support the new version.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        format_version : int
            The version to upgrade to.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        ValueError
            If the table is already at a higher version, or the
            installed PyIceberg cannot write *format_version* (0.12
            writes versions 1 and 2).
        """
        from pyiceberg.table.metadata import SUPPORTED_TABLE_FORMAT_VERSION

        table = self.load_table(identifier)
        fqn = self.qualified(identifier)
        current = table.metadata.format_version
        if current == format_version:
            logger.debug("Table '%s' is already at format version %d.", fqn, current)
            return
        if current > format_version:
            raise ValueError(
                f"Table {fqn} is at format version {current}; Iceberg cannot downgrade "
                f"it to {format_version}"
            )
        if format_version > SUPPORTED_TABLE_FORMAT_VERSION:
            raise ValueError(
                f"Cannot upgrade {fqn} to format version {format_version}: the installed "
                f"PyIceberg writes tables up to version {SUPPORTED_TABLE_FORMAT_VERSION}"
            )
        with table.transaction() as tx:
            # PyIceberg types the argument as Literal[1, 2, 3].
            tx.upgrade_table_version(format_version)  # type: ignore[arg-type]
        logger.info("Upgraded table '%s' to format version %d.", fqn, format_version)

    def create_tag(
        self,
        identifier: str,
        tag_name: str,
        *,
        snapshot_id: int | None = None,
        max_ref_age_ms: int | None = None,
    ) -> bool:
        """
        Tag a snapshot of a table, so it stays readable under a name.

        Typical use: tag the current snapshot before a migration changes
        the table, so the earlier state can be read back
        (``table.scan(snapshot_id=...)`` or ``FOR VERSION AS OF
        '<tag>'`` in an engine) and is kept by snapshot expiry.

        Idempotent, and it never moves a tag: if a tag of this name
        exists it is kept where it is, even if it points at another
        snapshot. That is what a re-run after a partial failure needs,
        since by then the current snapshot may already be the changed
        one.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        tag_name : str
            Name of the tag.
        snapshot_id : int, optional
            The snapshot to tag. Default: the table's current snapshot.
        max_ref_age_ms : int, optional
            How long snapshot expiry keeps the tag, in milliseconds.
            Default: kept until removed.

        Returns
        -------
        bool
            ``True`` if the tag was created, ``False`` if it already
            existed.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        ValueError
            If a branch of that name exists, *snapshot_id* is not a
            snapshot of the table, or the table has no snapshot yet (an
            empty table has nothing to tag).
        """
        table = self.load_table(identifier)
        fqn = self.qualified(identifier)
        if self._existing_tag(table, fqn, tag_name):
            logger.debug("Tag '%s' already exists on '%s'; kept as it is.", tag_name, fqn)
            return False
        if snapshot_id is None:
            current = table.current_snapshot()
            if current is None:
                raise ValueError(f"Table {fqn} has no snapshot to tag '{tag_name}' on")
            snapshot_id = current.snapshot_id
        elif table.snapshot_by_id(snapshot_id) is None:
            raise ValueError(f"Table {fqn} has no snapshot {snapshot_id}")
        table.manage_snapshots().create_tag(snapshot_id, tag_name, max_ref_age_ms).commit()
        logger.info("Tagged snapshot %d of '%s' as '%s'.", snapshot_id, fqn, tag_name)
        return True

    def remove_tag(self, identifier: str, tag_name: str) -> bool:
        """
        Remove a tag from a table; the reverse of :meth:`create_tag`.

        Idempotent: a tag that does not exist is skipped. The snapshot
        itself is not removed, only its name; snapshot expiry may remove
        it later.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        tag_name : str
            Name of the tag.

        Returns
        -------
        bool
            ``True`` if the tag was removed, ``False`` if there was
            none.

        Raises
        ------
        NoSuchTableError
            If the table does not exist.
        ValueError
            If the name belongs to a branch.
        """
        table = self.load_table(identifier)
        fqn = self.qualified(identifier)
        if not self._existing_tag(table, fqn, tag_name):
            logger.debug("Tag '%s' not found on '%s'; skip removal.", tag_name, fqn)
            return False
        table.manage_snapshots().remove_tag(tag_name).commit()
        logger.info("Removed tag '%s' from '%s'.", tag_name, fqn)
        return True

    @staticmethod
    def _existing_tag(table: Table, fqn: str, tag_name: str) -> bool:
        """
        Whether *table* has a tag called *tag_name*.

        Raises
        ------
        ValueError
            If the name belongs to a branch.
        """
        from pyiceberg.table.refs import SnapshotRefType

        ref = table.metadata.refs.get(tag_name)
        if ref is None:
            return False
        if ref.snapshot_ref_type != SnapshotRefType.TAG:
            raise ValueError(f"'{tag_name}' is a branch of {fqn}, not a tag")
        return True

    # ------------------------------------------------------------------
    # Partition spec management
    # ------------------------------------------------------------------

    def update_partition_spec(
        self,
        identifier: str,
        add_fields: list[tuple[str, Any, str]] | None = None,
        remove_fields: list[str] | None = None,
    ) -> None:
        """
        Evolve the partition spec of a table.

        Uses PyIceberg's ``table.update_spec()`` context manager to add
        or remove partition fields in a single atomic commit.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        add_fields : list of (column_name, transform, partition_name), optional
            Each tuple contains:

            - ``column_name`` — source column in the table schema.
            - ``transform`` — a PyIceberg ``Transform`` instance
              (e.g. ``DayTransform()``, ``IdentityTransform()``).
            - ``partition_name`` — the name for the new partition field.
        remove_fields : list of str, optional
            Names of partition fields to remove (void-out).

        Example
        -------
        ::

            from pyiceberg.transforms import DayTransform
            ctx.update_partition_spec("orders", add_fields=[
                ("created_at", DayTransform(), "created_day"),
            ])
        """
        table = self.load_table(identifier)
        with table.update_spec() as update:
            for col_name, transform, part_name in add_fields or []:
                update.add_field(col_name, transform, part_name)
            for field_name in remove_fields or []:
                update.remove_field(field_name)
        logger.info("Updated partition spec for '%s'.", self.qualified(identifier))

    # ------------------------------------------------------------------
    # Sort order management
    # ------------------------------------------------------------------

    def replace_sort_order(
        self,
        identifier: str,
        sort_fields: list[tuple[str, str]] | None = None,
    ) -> None:
        """
        Replace the sort order of a table.

        Builds a new sort order from the provided column / direction
        pairs and commits it via ``table.update_sort_order()``.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        sort_fields : list of (column_name, direction), optional
            Each tuple is ``(column_name, "asc" | "desc")``. If *None*
            or empty, the sort order is cleared.

        Raises
        ------
        ValueError
            If *direction* is not ``"asc"`` or ``"desc"``.

        Example
        -------
        ::

            ctx.replace_sort_order("orders", sort_fields=[
                ("order_id", "asc"),
                ("created_at", "desc"),
            ])
        """
        from pyiceberg.table.sorting import NullOrder
        from pyiceberg.transforms import IdentityTransform

        table = self.load_table(identifier)

        if not sort_fields:
            if table.sort_order().is_unsorted:
                logger.debug("'%s' is already unsorted.", self.qualified(identifier))
                return
            self._clear_sort_order(table)
            logger.info("Cleared sort order for '%s'.", self.qualified(identifier))
            return

        for col_name, direction in sort_fields:
            if direction not in ("asc", "desc"):
                raise ValueError(
                    f"Invalid sort direction '{direction}' for column "
                    f"'{col_name}'. Must be 'asc' or 'desc'."
                )

        update = table.update_sort_order()
        for col_name, direction in sort_fields:
            null_order = NullOrder.NULLS_FIRST if direction == "asc" else NullOrder.NULLS_LAST
            if direction == "asc":
                update.asc(col_name, IdentityTransform(), null_order)
            else:
                update.desc(col_name, IdentityTransform(), null_order)
        update.commit()
        logger.info("Replaced sort order for '%s'.", self.qualified(identifier))

    @staticmethod
    def _clear_sort_order(table: Table) -> None:
        """
        Make the unsorted order the table's default sort order.

        PyIceberg's ``update_sort_order().commit()`` with no fields fails
        on a table that never had the unsorted order (one created with a
        sort order): it adds the unsorted order (id 0) and then selects
        "the last added order" by highest id, which is the old one. The
        two metadata updates are sent explicitly here instead, guarded by
        the same requirement PyIceberg uses, so a concurrent change of
        the default sort order still fails the commit.
        """
        from pyiceberg.table.sorting import UNSORTED_SORT_ORDER
        from pyiceberg.table.update import (
            AddSortOrderUpdate,
            AssertDefaultSortOrderId,
            SetDefaultSortOrderUpdate,
            TableUpdate,
        )

        metadata = table.metadata
        unsorted_id = UNSORTED_SORT_ORDER.order_id
        # The models accept their Python field names at runtime; mypy only
        # sees the dashed aliases of the pydantic-synthesised signatures.
        updates: list[TableUpdate] = []
        if metadata.sort_order_by_id(unsorted_id) is None:
            updates.append(
                AddSortOrderUpdate(sort_order=UNSORTED_SORT_ORDER)  # type: ignore[call-arg]
            )
        updates.append(
            SetDefaultSortOrderUpdate(sort_order_id=unsorted_id)  # type: ignore[call-arg]
        )
        requirement = AssertDefaultSortOrderId(
            default_sort_order_id=metadata.default_sort_order_id  # type: ignore[call-arg]
        )
        table.catalog.commit_table(table, (requirement,), tuple(updates))

    # ------------------------------------------------------------------
    # Table properties management
    # ------------------------------------------------------------------

    def set_table_properties(
        self,
        identifier: str,
        properties: dict[str, str],
    ) -> None:
        """
        Set one or more Iceberg table properties.

        Uses a PyIceberg transaction so all properties land in a single
        atomic commit.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        properties : dict of str to str
            Properties to set. Any key is allowed, including keys such
            as ``"properties"``.

        Example
        -------
        ::

            ctx.set_table_properties("orders", {
                "write.parquet.compression-codec": "zstd",
            })
        """
        table = self.load_table(identifier)
        with table.transaction() as txn:
            # Positional dict: keys such as "properties" must not collide
            # with set_properties' own parameter names.
            txn.set_properties(properties)
        logger.info(
            "Set %d properties on '%s'.",
            len(properties),
            self.qualified(identifier),
        )

    def unset_table_properties(
        self,
        identifier: str,
        keys: list[str],
    ) -> None:
        """
        Remove one or more Iceberg table properties.

        Uses a PyIceberg transaction so all keys are removed atomically.
        Keys that do not exist are silently ignored.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        keys : list of str
            Property keys to remove.

        Example
        -------
        ::

            ctx.unset_table_properties("orders", [
                "write.parquet.compression-codec",
            ])
        """
        table = self.load_table(identifier)
        with table.transaction() as txn:
            txn.remove_properties(*keys)
        logger.info(
            "Unset %d properties from '%s'.",
            len(keys),
            self.qualified(identifier),
        )

    def set_compaction_target_size(
        self,
        identifier: str,
        target_mb: int,
    ) -> None:
        """
        Set the target data file size for writers.

        Sets the standard Iceberg ``write.target-file-size-bytes``
        property. PyIceberg's writers use it as their bin-packing
        target. iceberg-ops' compaction helpers take an explicit
        ``target_size_mb`` (default 512) and do not read it; managed
        services such as S3 Tables configure compaction targets through
        their own maintenance settings.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        target_mb : int
            Target file size in megabytes. Stored as
            ``target_mb * 1024 * 1024``.

        Example
        -------
        ::

            ctx.set_compaction_target_size("orders", target_mb=256)
        """
        self.set_table_properties(
            identifier,
            {"write.target-file-size-bytes": str(target_mb * 1024 * 1024)},
        )

    def set_snapshot_retention(
        self,
        identifier: str,
        *,
        min_snapshots: int | None = None,
        max_age_hours: int | None = None,
    ) -> None:
        """
        Configure snapshot retention via standard Iceberg properties.

        Sets one or both of:

        * ``history.expire.min-snapshots-to-keep`` — minimum number of
          snapshots Iceberg must retain regardless of age (Iceberg
          default: 1).
        * ``history.expire.max-snapshot-age-ms`` — snapshots older than
          this become eligible for expiration (Iceberg default: 5 days).

        Both conditions must be satisfied for a snapshot to be expired.
        Calling with both arguments ``None`` is a no-op.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        min_snapshots : int, optional
            Minimum snapshot count to retain.
        max_age_hours : int, optional
            Maximum snapshot age in hours. Stored as
            ``max_age_hours * 3600 * 1000`` milliseconds.

        Notes
        -----
        These are the standard Iceberg properties read by engines'
        expire-snapshots procedures. Do not set them on AWS S3 Tables:
        S3 Tables manages retention through its own maintenance
        configuration, and AWS documents that these properties make its
        snapshot management fail; a warning is logged when the catalog
        is configured for S3 Tables.
        :func:`~iceberg_ops.maintenance.snapshots.expire_snapshots` reads these
        properties when its ``max_age_hours`` / ``min_snapshots``
        arguments are omitted.

        Example
        -------
        ::

            ctx.set_snapshot_retention("orders", min_snapshots=5, max_age_hours=72)
        """
        props: dict[str, str] = {}
        if min_snapshots is not None:
            props["history.expire.min-snapshots-to-keep"] = str(min_snapshots)
        if max_age_hours is not None:
            props["history.expire.max-snapshot-age-ms"] = str(max_age_hours * 3600 * 1000)
        if props:
            catalog_props = getattr(self.catalog, "properties", None) or {}
            if catalog_props.get("rest.signing-name") == "s3tables":
                logger.warning(
                    "Setting history.expire.* on '%s', but the catalog is AWS S3 Tables, "
                    "which manages snapshot retention itself; AWS documents that these "
                    "properties make S3 Tables snapshot management fail.",
                    self.qualified(identifier),
                )
            self.set_table_properties(identifier, props)

    def set_clustering_keys(
        self,
        identifier: str,
        columns: list[str],
        *,
        direction: str = "asc",
    ) -> None:
        """
        Set the table's Iceberg sort order on columns with a uniform
        direction.

        The sort order is the only portable, spec-defined clustering
        mechanism; iceberg-ops writes no vendor-specific properties.
        Whether an engine or managed service uses the sort order when
        writing or compacting depends on that engine. This is a single
        :meth:`replace_sort_order` commit.

        Parameters
        ----------
        identifier : str
            Table name — relative or qualified.
        columns : list of str
            One or more column names to cluster by, in priority order.
            Must be non-empty.
        direction : str, optional
            ``"asc"`` (default) or ``"desc"``. Applied uniformly to
            every column. For mixed directions, call
            :meth:`replace_sort_order` directly.

        Raises
        ------
        ValueError
            If *columns* is empty, or if *direction* is not ``"asc"`` /
            ``"desc"``.
        """
        if not columns:
            raise ValueError("set_clustering_keys requires at least one column.")

        self.replace_sort_order(
            identifier,
            sort_fields=[(c, direction) for c in columns],
        )


class BaseMigration:
    """
    Abstract base class for all migration files.

    Subclass this and name the subclass ``Migration`` exactly — the
    runner discovers it by that name.

    The runner calls methods in this order::

        pre_upgrade()    -> upgrade()    -> post_upgrade()
        pre_downgrade()  -> downgrade()  -> post_downgrade()

    All four hook methods (``pre_upgrade``, ``post_upgrade``,
    ``pre_downgrade``, ``post_downgrade``) are optional no-ops by
    default. Override them to add precondition checks, notifications,
    or cleanup logic around the core migration.

    Class attributes
    ----------------
    version : str
        Zero-padded 4-digit string (``"0001"``). Must be unique within
        the project.
    description : str
        Short summary stored in the migration history table.
    risk : str or None
        What running ``upgrade()`` puts at stake, declared by the
        author (generated migrations declare it):

        ``"safe"``
            ``downgrade()`` restores the previous state.
        ``"irreversible"``
            Nothing is lost, but ``downgrade()`` cannot restore the
            previous state (a widened type, a removed partition field,
            a format upgrade).
        ``"destructive"``
            Data stops being reachable (a dropped column or table).
            ``migrate`` refuses to run it without
            ``allow_destructive=True`` (``--allow-destructive``).

        ``None`` (the default) declares nothing: the migration runs as
        before and ``plan`` shows no risk for it.
    """

    version: str = ""
    description: str = ""
    risk: str | None = None

    # ------------------------------------------------------------------
    # Core migration methods
    # ------------------------------------------------------------------

    def upgrade(self, ctx: MigrationContext) -> None:
        """
        Apply this migration. Must be idempotent.

        Parameters
        ----------
        ctx : MigrationContext
            Runtime context: catalog, target namespace and table helpers.

        Raises
        ------
        NotImplementedError
            Unless overridden.
        """
        raise NotImplementedError(f"{self.__class__.__name__}.upgrade() not implemented.")

    def downgrade(self, ctx: MigrationContext) -> None:
        """
        Reverse this migration.

        Raise ``NotImplementedError`` when a full undo is not possible
        (e.g. column removal requires a full table rewrite in Iceberg).

        Parameters
        ----------
        ctx : MigrationContext
            Runtime context: catalog, target namespace and table helpers.

        Raises
        ------
        NotImplementedError
            Unless overridden.
        """
        raise NotImplementedError(f"{self.__class__.__name__}.downgrade() not implemented.")

    # ------------------------------------------------------------------
    # Lifecycle hooks (optional, default is no-op)
    # ------------------------------------------------------------------

    def pre_upgrade(self, ctx: MigrationContext) -> None:
        """
        Override to validate preconditions before ``upgrade()``.

        If this method raises, ``upgrade()`` does not run and the
        migration is recorded as failed.

        Parameters
        ----------
        ctx : MigrationContext
            Runtime context: catalog, target namespace and table helpers.
        """

    def post_upgrade(self, ctx: MigrationContext) -> None:
        """
        Override to perform post-migration actions after ``upgrade()``.

        If this method raises, the migration is still recorded as
        applied (the schema change already committed); a warning is
        logged.

        Parameters
        ----------
        ctx : MigrationContext
            Runtime context: catalog, target namespace and table helpers.
        """

    def pre_downgrade(self, ctx: MigrationContext) -> None:
        """
        Override to validate preconditions before ``downgrade()``.

        If this method raises, ``downgrade()`` does not run and the
        rollback fails.

        Parameters
        ----------
        ctx : MigrationContext
            Runtime context: catalog, target namespace and table helpers.
        """

    def post_downgrade(self, ctx: MigrationContext) -> None:
        """
        Override to perform post-rollback cleanup.

        If this method raises, the rollback is still recorded as
        completed; a warning is logged.

        Parameters
        ----------
        ctx : MigrationContext
            Runtime context: catalog, target namespace and table helpers.
        """

    def __repr__(self) -> str:
        return f"<Migration {self.version}: {self.description}>"
