Schema Migrations
=================

iceberg-ops takes the Alembic mental model -- versioned ``NNNN_*.py``
files driven by a ``MigrationContext`` -- and adapts it to PyIceberg's
metadata-only DDL primitives. Each file has an ``upgrade()`` and a
``downgrade()``; the runner applies pending files in version order and
records each version's status in a history table inside your own
catalog.

Migration file conventions
--------------------------

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Rule
     - Detail
   * - File name
     - ``NNNN_<description>.py`` (4-digit zero-padded version, an
       underscore, then a slug). Files that do not match are ignored.
   * - Class name
     - Must be exactly ``Migration``. A matching file without a
       ``Migration`` class is skipped with a warning.
   * - ``version``
     - String equal to the file's ``NNNN`` prefix. A mismatch, or two
       files with the same version, is an error.
   * - ``description``
     - Human-readable description; surfaces in ``status`` / ``history``.
   * - ``upgrade()``
     - Must be idempotent (see `Concurrent runs`_). Prefer
       ``ctx.create_table_if_not_exists`` / ``enforce_column`` /
       ``enforce_rename`` over raw create / add / rename.
   * - ``downgrade()``
     - Reverses ``upgrade()``. When a step cannot be undone, raise
       ``NotImplementedError`` before changing anything (see
       `Downgrades`_).
   * - Table identifiers
     - Pass bare table names (``"orders"``); the context qualifies them
       with the namespace the runner was given, so one file serves
       every namespace. A dotted name (``"sales.orders"``) is used
       unchanged and pins the migration to that table.
   * - Directory layout
     - Flat (``migrations/0001_*.py``) or one subdirectory per
       namespace (``migrations/sales/0001_*.py``); a subdirectory named
       after the runner's namespace is used when it exists. A missing
       migrations directory is an error (``FileNotFoundError``). So is
       a namespace without a subdirectory when the migration files live
       only in other namespaces' subdirectories: the namespace is most
       likely mistyped. The namespace is used as a directory name, not
       a path: a name with a path separator, or ``..``, never selects a
       subdirectory.

Each ``ctx`` helper call is its own Iceberg commit, so a migration is
not atomic: if ``upgrade()`` fails half-way, the earlier steps stay
committed and the version is recorded as ``failed``. A failed version
is pending again on the next ``migrate``, which is another reason to
keep ``upgrade()`` idempotent.

MigrationContext API
--------------------

The context is injected into every ``upgrade()`` / ``downgrade()`` call.
The core helpers are available as direct methods on the context;
``ctx.get_helper(table)`` returns a ``SchemaEvolutionHelper`` for its
lower-level primitives.

Types: column helpers take a PyIceberg type
(``pyiceberg.types.DoubleType()``, ``StringType()``, ...) or a
primitive PyArrow type (``pa.float64()``, ``pa.string()``), which is
translated to its Iceberg equivalent. Nested types (struct / list /
map) must be given as PyIceberg types. Table schemas take a
``pyarrow.Schema`` or a ``pyiceberg.schema.Schema``.

The date and time translation follows PyIceberg's own, so a column
declared from an Arrow type can also be written with it:

* ``pa.date32()`` is a date and ``pa.time64("us")`` a time. ``date64``,
  ``time32`` and ``time64("ns")`` are rejected with ``ValueError``.
* Second, millisecond and microsecond timestamps become ``timestamp``,
  or ``timestamptz`` with a UTC time zone (``"UTC"``, ``"+00:00"``,
  ``"Etc/UTC"``, ``"Z"``). Any other time zone is rejected: Iceberg
  stores ``timestamptz`` in UTC.
* Nanosecond timestamps become ``timestamp_ns`` / ``timestamptz_ns``,
  which need a format-version-3 table. ``add_column`` and
  ``enforce_column`` refuse a version 3 type on a version 1 or 2 table
  with ``ValueError`` and leave the table untouched (PyIceberg 0.12
  itself would accept it and leave the table with a schema its format
  version does not allow).

**Table lifecycle**

* ``ctx.create_table_if_not_exists(identifier, schema, *,
  partition_spec=None, sort_order=None, properties=None,
  location=None)`` -- create the table, or return the existing one
  unchanged. The keyword arguments apply only when the table is
  created. The parent namespace is created if needed (nested
  namespaces such as ``"sales.eu"`` work). ``partition_spec`` and
  ``sort_order`` reference source field ids, so pass them together
  with a ``pyiceberg.schema.Schema``; with a ``pyarrow.Schema``, create
  the table first and then call ``update_partition_spec`` /
  ``replace_sort_order``.
* ``ctx.drop_table_if_exists(identifier)``
* ``ctx.rename_table(identifier, new_identifier)`` -- rename a table or
  move it to another namespace (created if missing). Idempotent: when
  the old name is gone and the new one exists, nothing is done. The
  table's files do not move.
* ``ctx.upgrade_format_version(identifier, format_version)`` -- upgrade
  the table's Iceberg format version. Idempotent and **irreversible**:
  the ``downgrade()`` should raise ``NotImplementedError``. PyIceberg
  0.12 writes versions 1 and 2, so 3 is refused.
* ``ctx.create_tag(identifier, tag_name, *, snapshot_id=None,
  max_ref_age_ms=None)`` -- name a snapshot (the current one by
  default) so the state before a change stays readable and is kept by
  snapshot expiry. It never moves an existing tag, so a re-run after a
  partial failure keeps the tag on the original snapshot. Returns
  whether the tag was created. ``ctx.remove_tag(identifier, tag_name)``
  is the reverse. An empty table has no snapshot to tag.
* ``ctx.load_table(identifier)``
* ``ctx.qualified(name)`` -- returns ``"<namespace>.<name>"``; a name
  that already contains a dot is returned unchanged.

**Column lifecycle**

* ``ctx.add_column(identifier, name, field_type, *, doc=None)`` -- add
  a new column. Raises if it already exists. Dotted names
  (``"address.zip_code"``) add a field to an existing struct.
* ``ctx.enforce_column(identifier, name, field_type, *, doc=None,
  contract=None, legacy_archival=False)`` -- ensure the column exists
  with the given type; see the `Behaviour matrix`_ below.
* ``ctx.enforce_rename(identifier, old_name, new_name, *, doc=None,
  contract=None, legacy_archival=False)`` -- rename idempotently. Both
  names must share a parent struct. When both names exist the rename
  is refused, unless ``legacy_archival=True`` (see
  `Rename collisions`_).
* ``ctx.delete_column(identifier, column_name)`` -- metadata-only
  delete. Data files still hold the values (reachable by time travel).
  Raises if the column does not exist.
* ``ctx.delete_column_if_exists(identifier, column_name)`` -- the
  idempotent form: a column that is already gone is skipped, so a
  re-run ``upgrade()`` does not fail on it.
* ``with ctx.alter_columns(identifier) as cols:`` -- change several
  columns in **one commit**. Inside the block call
  ``cols.enforce_column(name, type, doc=None)``,
  ``cols.delete_column_if_exists(name)``,
  ``cols.make_column_optional(name)`` and
  ``cols.set_column_doc(name, doc)``; they are staged and written
  together when the block ends, so the set applies as a whole or not
  at all, and a table on object storage gets one metadata write
  instead of one per column. Each call is idempotent, a block may
  change each column once, and there is no rename in a block (a rename
  cannot share a commit with an add of the old name).
* ``ctx.make_column_optional(identifier, column_name)`` -- let a
  required column accept nulls. Idempotent. There is no safe way back
  (Iceberg does not check for nulls when a column becomes required), so
  the ``downgrade()`` should raise ``NotImplementedError``.
* ``ctx.set_column_doc(identifier, column_name, doc)`` -- set the
  description of a column of any type; an empty string clears it.
  Idempotent.
* ``ctx.set_identifier_fields(identifier, *column_names)`` -- declare
  the columns that identify a row (not enforced as unique). Replaces the
  current set; no names clears it. The columns must be required.
* ``ctx.move_column(identifier, column_name, *, first=False,
  before=None, after=None)`` -- change the column order; exactly one
  position must be given. Data files are not rewritten.

Not offered: adding a **required** column and column **default
values**. Both need Iceberg format version 3 (a required column can only
be added to a table with rows if it has a default), and PyIceberg 0.12
cannot write version 3 tables. It does accept a default on a version 2
table, where other engines do not read it, so iceberg-ops does not pass
defaults through. Add the column as optional and backfill it.

**Partition spec evolution**

* ``ctx.update_partition_spec(identifier, add_fields=None,
  remove_fields=None)`` -- add / remove partition fields in one
  commit. ``add_fields`` is a list of ``(source_column, transform,
  partition_name)`` tuples, where ``transform`` is a PyIceberg
  transform instance such as ``DayTransform()``; ``remove_fields`` is a
  list of partition field names. Writing to a table partitioned by a
  non-identity transform (bucket, truncate, year, month, day, hour)
  needs ``pyiceberg-core``: ``pip install "iceberg-ops[transforms]"``.

**Sort order management**

* ``ctx.replace_sort_order(identifier, sort_fields=None)`` -- replace
  the table's sort order. Each entry is ``(column, "asc" | "desc")``
  with an identity transform (``asc`` sorts nulls first, ``desc``
  nulls last). ``None`` or an empty list clears the sort order.

**Table properties**

* ``ctx.set_table_properties(identifier, properties)`` -- set one or
  more Iceberg table properties in one commit.
* ``ctx.unset_table_properties(identifier, keys)`` -- remove
  properties by key; missing keys are ignored.

**Convenience accessors**

* ``ctx.set_compaction_target_size(identifier, target_mb)`` -- sets
  ``write.target-file-size-bytes`` (``target_mb`` MiB), which
  PyIceberg's writers use as their target file size. The iceberg-ops
  compaction helper does not read it; it takes an explicit
  ``target_size_mb``.
* ``ctx.set_snapshot_retention(identifier, *, min_snapshots=None,
  max_age_hours=None)`` -- sets the standard
  ``history.expire.min-snapshots-to-keep`` /
  ``history.expire.max-snapshot-age-ms`` properties.
  :py:func:`iceberg_ops.maintenance.expire_snapshots` reads them when
  its own arguments are omitted. Do not use it on AWS S3 Tables, which
  manages snapshot retention itself; a warning is logged when the
  catalog is configured for S3 Tables.
* ``ctx.set_clustering_keys(identifier, columns, *, direction="asc")``
  -- sets the table sort order on ``columns`` (the same as
  ``replace_sort_order`` with one direction for every column). It
  writes no other properties.

Lifecycle hooks
---------------

``BaseMigration`` carries four optional hooks:

.. code-block:: text

   pre_upgrade()    -> upgrade()    -> post_upgrade()
   pre_downgrade()  -> downgrade()  -> post_downgrade()

All four are no-ops by default. Error semantics:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Hook
     - If it raises
   * - ``pre_upgrade``
     - The migration is not applied: it is recorded as ``failed``, the
       run stops, and ``migrate`` raises ``RuntimeError`` (the CLI
       exits 1).
   * - ``post_upgrade``
     - The migration is already recorded as applied -- a warning is
       logged, nothing is rolled back.
   * - ``pre_downgrade``
     - The rollback stops with an error (``RuntimeError``); the version
       stays applied.
   * - ``post_downgrade``
     - The rollback is already recorded -- a warning is logged.

Example: pre_upgrade quality gate
---------------------------------

.. code-block:: python

   # migrations/0010_add_session_duration.py
   from pyiceberg.types import DoubleType

   from iceberg_ops.migration import BaseMigration, MigrationContext


   class Migration(BaseMigration):
       version = "0010"
       description = "Add session_duration with non-empty gate"

       def pre_upgrade(self, ctx: MigrationContext) -> None:
           tbl = ctx.load_table("events")
           if tbl.current_snapshot() is None:
               raise RuntimeError("Cannot migrate empty events table.")

       def upgrade(self, ctx: MigrationContext) -> None:
           ctx.enforce_column("events", "session_duration", DoubleType())

       def downgrade(self, ctx: MigrationContext) -> None:
           ctx.delete_column("events", "session_duration")

Downgrades
----------

``downgrade()`` undoes ``upgrade()`` where the prior state is known: a
column that ``upgrade()`` added can be deleted, a rename can be renamed
back, a property can be restored to its old value. Some steps cannot
be undone:

* a column delete (re-adding it creates a new, empty column; the old
  values are reachable only by time travel);
* a type promotion such as ``int -> long`` (Iceberg only widens types);
* a legacy-archival type change (see below).

For those, raise ``NotImplementedError`` as the first statement of
``downgrade()``, before any reversible step runs, so a rollback leaves
the table untouched. The runner re-raises ``NotImplementedError``
(the CLI exits 1 with one ``Error:`` line), the version stays applied,
and the rollback stops; versions already rolled back earlier in the
same run stay rolled back. Files written by ``revision --autogenerate``
follow this rule (see :doc:`autogenerate`).

Before any ``downgrade()`` runs, ``rollback`` checks that the
migration file of every version it has to undo exists; if one is
missing, nothing is rolled back. ``rollback(target="0000")`` (CLI:
``rollback --target 0000``) rolls back every applied migration.

Legacy archival on incompatible type change
-------------------------------------------

Iceberg's spec only allows *promoting* primitive types in place
(``int -> long``, ``float -> double``, ``decimal`` precision widening
at the same scale). Anything else -- ``int -> string``,
``string -> long``, ``string -> binary``, a decimal scale change,
``timestamp -> date`` -- is not a promotion. ``enforce_column`` checks
this allow-list itself rather than relying on PyIceberg, which accepts
some changes the spec forbids. Because Iceberg has no atomic "drop and
re-add a column with the same name" primitive, the helper implements
an **archive-and-recreate** flow guarded by a compensating
transaction.

Opting in is explicit: pass ``legacy_archival=True`` to
``ctx.enforce_column``. By default an incompatible type change raises
``pyiceberg.exceptions.ValidationError`` and the table is left
untouched, so the migration author sees the conflict and decides what
to do (cast in a backfill, write a data migration, drop the column,
etc.).

Behaviour matrix
~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Starting state
     - Action
   * - Column absent
     - Add a new column with the requested type.
   * - Column present, equivalent type (including an identical
       struct / list / map)
     - No-op; only a changed ``doc`` is written.
   * - Column present, promotable primitive type (e.g.
       ``int -> long``)
     - In-place ``update_column``.
   * - Column present, incompatible type, ``legacy_archival=False``
     - Raise ``pyiceberg.exceptions.ValidationError``. Schema
       unchanged.
   * - Column present, incompatible type, ``legacy_archival=True``
     - **Step 1**: rename the existing column to ``<name>__legacy_N``
       (and make it optional if it was required).
       **Step 2**: add a fresh column at the original name with the
       new type and prefix the legacy column's doc with
       ``[ARCHIVED]``. If step 2 fails, the helper renames the legacy
       column back, restores its required flag (compensating
       transaction) and re-raises the step-2 error. If that
       compensation also fails, a ``RuntimeError`` names the stranded
       column.

Archival is refused with ``ValueError`` (table untouched) for a
column that the partition spec, the sort order or the identifier
fields reference, because the archived column keeps its field id and
those references would silently move to it. Archival runs only on a
genuine type incompatibility: commit errors and failing contracts
propagate without archiving anything.

The two steps are separate commits. If the process dies between them,
the column exists only as ``<name>__legacy_N``; re-running
``enforce_column`` then sees the column as absent and adds the fresh
one. The new column starts empty: existing rows read it as null until
you backfill it.

Rename collisions
~~~~~~~~~~~~~~~~~

When both ``old`` and ``new`` exist, the table already has a live
column called ``new``. ``ctx.enforce_rename(table, old, new)`` then
raises ``ValueError`` and leaves the table untouched: moving a live
column out of the way is never done unasked. This matters when one
migration file is applied to several namespaces whose tables differ.

Pass ``legacy_archival=True`` to use the same archival path as
``enforce_column``: the blocking ``new`` column is renamed to
``<new>__legacy_N`` (and made optional), then ``old`` is renamed to
``new`` and the archived column gets an ``[ARCHIVED]`` doc. The same
layout check applies (``ValueError`` if the partition spec, sort order
or identifier fields reference the blocking column). If the rename
fails, the archive is renamed back (compensating transaction) and the
error is re-raised.

The ``__legacy_N`` suffix
~~~~~~~~~~~~~~~~~~~~~~~~~

``N`` starts at ``1`` and increments. Every archival call scans the
current schema (or, for nested fields, the current parent struct's
children) for existing ``<leaf>__legacy_<int>`` siblings and picks
``max(N) + 1``. A column that has been re-archived three times will
therefore have siblings ``v__legacy_1``, ``v__legacy_2``, and
``v__legacy_3`` all coexisting in the schema.

Nested struct fields use dotted paths (``address.zip_code``); the
archival is scoped to the parent struct, so the archived sibling is
``address.zip_code__legacy_1`` and never collides with a top-level
``zip_code`` column or a sibling struct's ``zip_code``.

Example
~~~~~~~

.. code-block:: python

   # migrations/0042_retype_duration.py
   import pyarrow as pa

   from iceberg_ops.migration import BaseMigration, MigrationContext


   class Migration(BaseMigration):
       version = "0042"
       description = "Re-type events.duration from int to string"

       def upgrade(self, ctx: MigrationContext) -> None:
           # int -> string is not a promotion. Opt in to archival so the
           # historical int values are preserved as duration__legacy_1
           # while a fresh string column takes the canonical name.
           ctx.enforce_column(
               "events",
               "duration",
               pa.string(),
               legacy_archival=True,
           )

       def downgrade(self, ctx: MigrationContext) -> None:
           # Raised before any change: the archived column carries the
           # original data; rename it back by hand if needed.
           raise NotImplementedError(
               "Reversing a legacy_archival type change requires a manual "
               "rename of duration__legacy_1 back to duration."
           )

After ``upgrade`` runs, the schema contains both ``duration``
(string) and ``duration__legacy_1`` (int). The legacy column's doc
carries the ``[ARCHIVED]`` prefix so it is obvious at a glance which
fields are historical.

Interaction with autogenerate
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``iceberg-ops revision --autogenerate`` (see :doc:`autogenerate`)
emits a type change only when it is an Iceberg promotion
(``ctx.enforce_column(target_table, "<name>", <wider type>)``), and
never adds ``legacy_archival=True``. For any other type change the
generated ``upgrade()`` raises ``NotImplementedError`` before any step
runs, with the generated calls kept as comments. The generated
``downgrade()`` of any type change raises as well, because a type
cannot be narrowed back. To finish such a file, either:

* write the step with ``legacy_archival=True`` to opt into the
  archive-and-recreate flow, or
* replace it with a hand-written data migration (see
  :doc:`data_migration`) that copies the old values into a new column
  before dropping the original.

Migration history
-----------------

The runner records history in the ``_iceberg_ops.migration_history``
Iceberg table of the same catalog (the meta-namespace is
configurable). The table holds **one row per attempt** to run a
version:

.. list-table::
   :header-rows: 1
   :widths: 22 78

   * - Column
     - Meaning
   * - ``version``, ``namespace``, ``description``
     - The migration and the namespace it was run for.
   * - ``attempt``
     - 1, 2, 3, ... within the version.
   * - ``operation``
     - ``upgrade``, ``downgrade``, ``stamp`` or ``repair``.
   * - ``status``
     - ``claimed`` while the attempt runs, then ``applied``,
       ``rolled_back`` or ``failed``.
   * - ``error``
     - ``<ExceptionType>: <message>`` of a failed attempt (no
       traceback), up to 2,000 characters.
   * - ``started_at``, ``applied_at``, ``duration_ms``
     - When the attempt was claimed, when its status last changed, and
       the time between the two.
   * - ``checksum``
     - SHA-256 of the migration file at the time (see `Checksums`_).
   * - ``tool_version``, ``applied_by``
     - The iceberg-ops release and who ran the attempt.

A version that failed and was applied on the second try has two rows; a
rollback adds a third. The *current* status of a version, which
``status`` shows and ``migrate`` acts on, is the status of its latest
attempt. A ``downgrade()`` that fails is recorded but does not change
it: the version stays applied. ``iceberg-ops history`` (or
``runner.history()``) lists every attempt.

``applied_by`` is ``<user>@<host>`` of the process unless the
``ICEBERG_OPS_APPLIED_BY`` environment variable (or
``MigrationRunner(applied_by=...)``) names something else, a pipeline
run for example. Everyone who can read the catalog can read the history
table, this column included.

``plan``, ``status``, ``check`` and ``history`` only read the catalog:
they do not create the namespace or the table, which are created on the
first write. ``plan``, ``status`` and ``check`` still import every
migration file (see :ref:`migration-trust-model`).

``stamp`` records versions as applied without running ``upgrade()``,
to adopt iceberg-ops on tables that already exist. It does not check
that the live schema matches what the stamped migrations would have
produced. ``revision --baseline`` writes the migration to stamp from
the live table itself, so the two agree (see :doc:`autogenerate`).

``rollback`` and ``stamp`` change the history (and ``rollback`` the
tables). Both take ``--dry-run`` (``dry_run=True`` from Python), which
lists the versions they would act on and changes nothing; ``plan`` does
the same for ``migrate``.

Upgrading from 0.3 or earlier
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Releases up to 0.3 kept one row per version in a six-column table. The
table property ``iceberg-ops.history-format`` records which layout a
table has: ``1`` for that one (a table written by 0.1.0 has no such
property and is layout 1 as well), ``2`` for the one described above.

This release reads a layout-1 table as it is. The first command that
writes history (``migrate``, ``rollback``, ``stamp``, ``repair``)
upgrades the table in place, in one commit: the new columns are added,
the property becomes ``2``, and the existing rows are kept, each as
attempt 1 of its version with the new columns empty. Nothing needs to
be run by hand.

The upgrade is one-way. Releases 0.2 and 0.3 refuse a layout-2 table
(``HistoryFormatError``) and 0.1.0 does not know about layouts at all,
so move every job that runs migrations against a catalog to the new
release together. A release that meets a higher layout than it knows
refuses to read or write the history instead of misreading it.

Concurrent runs
---------------

A run **claims** each version before it runs it. ``migrate`` writes the
attempt row with status ``claimed``, calls ``upgrade()``, then sets the
row to ``applied`` or ``failed``; ``rollback`` does the same around
``downgrade()``. The claim is written with a commit that fails if any
other process changed the history of the same version first, so:

* of two runs that reach the same version at the same moment, one gets
  the claim and the other raises
  ``iceberg_ops.history.ConcurrentMigrationError`` (also importable from
  ``iceberg_ops.runner``) **before** its ``upgrade()`` is called;
* a run that starts while another run holds a claim anywhere in the
  namespace refuses to start, with the same error, naming who holds the
  claim and since when;
* a ``migrate`` and a ``rollback`` that claim different versions at the
  same moment both look at the namespace again after claiming; whichever
  sees the other's claim withdraws its own and raises.

Runners for different namespaces can share the history table and do
not block each other.

A claim is not a lease and does not expire. If the process is killed
between the claim and the result (an out-of-memory kill, a cancelled CI
job that is not given time to clean up, a lost network), the row stays
``claimed`` and every later run of the namespace refuses to start.
``status`` shows the version as ``[claimed]`` and ``check`` fails on it.
Once you are sure the other run is gone, release the claim:

.. code-block:: bash

   iceberg-ops repair --release-claims --dry-run   # show what would be released
   iceberg-ops repair --release-claims

The released attempt is recorded as failed, so ``migrate`` runs the
version again. Its ``upgrade()`` may have partly run the first time,
which is why ``upgrade()`` must be idempotent. A released rollback
leaves the version applied. If the other run was in fact still alive,
its result is not recorded: it raises ``ConcurrentMigrationError`` when
it tries.

An exception or Ctrl-C inside ``upgrade()`` does not leave a claim: the
runner records the attempt as failed on its way out. When a migration's
own commit conflicts with a concurrent commit to a user table, the
attempt is recorded as failed and the runner raises
``ConcurrentMigrationError``.

Checksums
---------

When a version is applied or stamped, the runner records the SHA-256 of
its migration file, computed with every line ending normalised to LF so
that a Windows checkout and a Linux one agree. If the file changes
afterwards:

* ``status`` marks the version ``(file changed since applied)``, and
  ``StatusResult.edited`` lists it;
* ``check`` fails (exit status 3);
* ``migrate`` prints a warning and carries on. The applied version is
  not run again.

An applied migration describes what was done to the tables, so the
usual answer to a change is a new migration. Where the edit changes
nothing that matters (a comment, a formatter run), accept it:

.. code-block:: bash

   iceberg-ops repair --checksums --dry-run   # list the edited versions
   iceberg-ops repair --checksums 0003        # accept the edit to 0003

This adds a ``repair`` attempt carrying the file's current checksum; the
earlier rows keep theirs. Editing a migration that is *not* applied
(pending, failed or rolled back) needs no repair: the checksum is taken
when it is applied. Versions applied by a release up to 0.3 have no
recorded checksum and are never reported as edited.

.. _migration-trust-model:

Trust model
-----------

Migration files are Python code, and the runner executes them.
``status``, ``current``, ``plan``, ``migrate``, ``rollback`` and
``stamp`` (and the matching ``MigrationRunner`` methods) import every
``NNNN_*.py`` file in the migrations directory, or in its
``<namespace>/`` subdirectory when that exists, before they print or
change anything. Module-level code in those files runs with the
caller's catalog credentials, so ``plan`` and ``status`` write nothing
to the catalog but are not safe to run on files you have not reviewed.
``history`` reads the history table without importing the files.
``revision --target-schema-arrow module:attr`` imports the module it
names, looking in the current directory first.

Review migration files, the ``migrations_dir`` setting of a cloned
project's ``iceberg-ops.yaml``, and modules named by
``--target-schema-arrow`` as you would any other code. Do not run these
commands on an untrusted branch with production credentials, for
example in a CI job triggered by ``pull_request_target``.

The catalog itself can also come from the working directory. PyIceberg
reads ``.pyiceberg.yaml`` from ``$PYICEBERG_HOME``, then the home
directory, then the current directory, and uses the first file it finds.
On a machine with no such file in the first two places, a
``.pyiceberg.yaml`` in a cloned project decides where
``--catalog-name NAME`` connects, and credentials you supply through
``PYICEBERG_CATALOG__<NAME>__*`` environment variables are sent there.
Check a cloned project for that file before you run a command with
credentials in the environment.

Running migrations from Python
------------------------------

The CLI (see :doc:`cli`) wraps ``MigrationRunner``. The same flow from
Python, against a throwaway in-memory catalog:

.. code-block:: python

   import tempfile
   from pathlib import Path

   from iceberg_ops.core.catalog import CatalogFactory
   from iceberg_ops.runner import MigrationRunner

   migrations_dir = Path(tempfile.mkdtemp()) / "migrations"
   migrations_dir.mkdir()
   (migrations_dir / "0001_create_orders.py").write_text(
       '''
   import pyarrow as pa

   from iceberg_ops.migration import BaseMigration, MigrationContext


   class Migration(BaseMigration):
       version = "0001"
       description = "Create orders table"

       def upgrade(self, ctx: MigrationContext) -> None:
           ctx.create_table_if_not_exists(
               "orders",
               pa.schema([pa.field("order_id", pa.int64(), nullable=False)]),
           )

       def downgrade(self, ctx: MigrationContext) -> None:
           ctx.drop_table_if_exists("orders")
   ''',
       encoding="utf-8",
   )

   catalog = CatalogFactory.build("memory")  # use your own catalog in practice
   runner = MigrationRunner(catalog, namespace="sales", migrations_dir=str(migrations_dir))

   runner.plan()  # writes nothing to the catalog, but imports every migration file
   result = runner.migrate()  # applies 0001 to sales.orders
   assert [m.version for m in result.applied] == ["0001"]
   status = runner.status()
   assert not status.pending and not status.failed
   runner.rollback(steps=1)  # runs 0001's downgrade()

Every command prints its report and returns it as a result object from
``iceberg_ops.results`` (``StatusResult``, ``PlanResult``,
``MigrateResult``, ``RollbackResult``, ``StampResult``,
``RepairResult``, ``HistoryResult``, ``DriftResult``), each with a
``to_dict()`` for JSON. Pass
``echo=None`` to ``MigrationRunner`` to run silently, or any callable
to receive the report lines. When a migration fails, ``migrate()``
raises ``MigrationFailedError`` (a ``RuntimeError``) whose ``applied``
attribute lists what the run applied before the failure.

Risk classes and destructive migrations
---------------------------------------

A migration can say what running it puts at stake, with a ``risk``
class attribute:

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - ``risk``
     - Meaning
   * - ``"safe"``
     - ``downgrade()`` restores the previous state: an added or renamed
       column, an added partition field, a property change.
   * - ``"irreversible"``
     - Nothing is lost, but ``downgrade()`` cannot restore the previous
       state: a widened type, a removed partition field, a column made
       optional, a format upgrade.
   * - ``"destructive"``
     - Data stops being reachable: a dropped column or table.

.. code-block:: python

   # illustrative
   class Migration(BaseMigration):
       version = "0007"
       description = "drop the legacy status column"
       risk = "destructive"

``plan`` shows the class next to each pending migration. ``migrate``
refuses a run that includes a pending ``"destructive"`` migration,
before it applies anything (the safe migrations in front of it
included), and raises ``DestructiveMigrationError``. Review the
migration, then run it deliberately:

.. code-block:: bash

   iceberg-ops plan
   iceberg-ops migrate --allow-destructive

From Python that is ``runner.migrate(allow_destructive=True)``. A
deploy job that never passes the flag therefore cannot drop a column
unattended.

Generated migrations declare their class, worked out from their steps
(see :doc:`autogenerate`). In a hand-written migration the attribute is
optional: a migration without it is shown with no class and runs as
before. The declaration is the author's statement, not something the
runner verifies, so a hand-written ``ctx.delete_column(...)`` is only
guarded if its migration says ``risk = "destructive"``. ``rollback`` is
not guarded: undoing a migration is always a deliberate act, and
``rollback --dry-run`` shows what it would undo.

Review a plan, then apply it
----------------------------

``plan`` shows what ``migrate`` would do at the moment you look. When
the review and the run are apart (a pull request and a deploy, an
approval step in a pipeline), save the plan and apply that file:

.. code-block:: bash

   iceberg-ops plan --out plan.json        # review this, attach it to the approval
   iceberg-ops migrate --plan plan.json    # applies exactly what the plan lists

``migrate --plan`` stops before it applies anything, with exit status
1, when the plan no longer describes what the run would do:

* a version was applied, or rolled back, since the plan was made;
* a migration file was added that would now be pending, or a planned
  one was removed;
* the file of a planned migration was edited (its checksum differs;
  line endings alone do not count).

The message names each difference. Make the plan again and review it.

The plan is a small JSON file: the namespace, the target, the versions
that were applied, and each pending migration with its description,
risk and file checksum. It holds no credentials and no table data. A
plan made with ``--target`` covers the versions up to that target, so
a migration file added after it does not disturb the plan; ``--plan``
and ``--target`` cannot be combined. A destructive migration in a plan
still needs ``--allow-destructive`` on the ``migrate`` command.

From Python:

.. code-block:: python

   # illustrative
   from iceberg_ops.results import PlanChangedError, PlanResult

   runner.plan().save("plan.json")
   ...
   try:
       runner.migrate(plan=PlanResult.load("plan.json"))
   except PlanChangedError as exc:
       print(exc.differences)

What the plan pins is the migration files and the migration history.
It does not look at the tables: a table changed outside its migrations
is what ``check --drift`` reports (see `Drift detection`_). The files
still run when ``migrate`` is called, so a plan is not a recording of
the changes themselves; a migration that reads the table and decides
what to do can act differently from one run to the next.

Checking in CI
--------------

``iceberg-ops check`` is a gate for pipelines. It writes nothing and
exits 3 when the namespace is not in step with the migration files:

* a migration is pending (never applied, failed or rolled back);
* a migration's latest attempt failed;
* a pending migration has a lower version than an applied one, which
  usually means a branch with an older number was merged late;
* an applied version has no migration file any more;
* the file of an applied migration was edited after it was applied (see
  `Checksums`_);
* a version is claimed by a run that has not recorded a result (see
  `Concurrent runs`_): a deploy is still running, or one died;
* with ``--drift``, a table no longer looks the way its migrations left
  it (see `Drift detection`_).

After a deploy, ``check`` should pass. On a pull request, where new
migrations are expected, use ``check --allow-pending``: the other
checks still apply. Like ``status``, ``check`` imports the migration
files (see `Trust model`_). From Python, the same questions are
properties of ``runner.status()``: ``pending``, ``failed``,
``out_of_order``, ``missing_files``, ``edited`` and ``claimed``.

A job for a pull request and one for after the deploy:

.. code-block:: yaml

   # .github/workflows/migrations.yml (excerpt)
   jobs:
     check:
       runs-on: ubuntu-latest
       steps:
         - uses: actions/checkout@v7
         - uses: actions/setup-python@v7
           with:
             python-version: "3.12"
         - run: pip install iceberg-ops
         # On a pull request: new migrations are expected.
         - run: iceberg-ops check --allow-pending
           if: github.event_name == 'pull_request'
         # After the deploy job: everything applied, nothing changed by hand.
         - run: iceberg-ops check --drift
           if: github.event_name != 'pull_request'

The catalog and namespace come from ``iceberg-ops.yaml`` in the
repository; credentials come from the job's environment (see
:doc:`cli`).

Drift detection
---------------

A table can change without a migration: a hotfix in a notebook, another
tool, a migration that was edited after it ran. ``check --drift``
catches that.

Each time a migration's ``upgrade()`` or ``downgrade()`` succeeds, the
runner records what every table it touched looks like, in the
``_iceberg_ops.table_state`` Iceberg table: the columns (field id, name,
type, nullability, with the inner fields of nested types), the
identifier fields, the partition fields, the sort fields and the format
version. ``check --drift`` compares each recorded table with the live
one and fails, with exit status 3, when they differ:

.. code-block:: text

   Check  (namespace: sales)
     [x] 1 table(s) changed outside their migrations (see repair --accept-drift): sales.orders
           sales.orders: column 'hotfix' (string) was added

From Python, ``runner.drift()`` returns a ``DriftResult`` with the same
information per table. What to know:

* **What counts.** Column docs and table properties are not compared:
  engines and maintenance jobs set properties as a matter of course.
  Columns are matched by field id, so a column that was dropped and
  added again under the same name is reported (its old data is gone).
* **Which tables.** Those a migration reached through the migration
  context: every ``ctx`` helper, and ``ctx.load_table``. A table changed
  through ``ctx.catalog`` directly is not recorded. A table has a record
  only once a migration has touched it under a release that records
  table state; tables without one are not reported, so drift detection
  starts empty on an existing project and fills in as migrations run.
* **A failed migration.** Its tables are not re-recorded, so the steps
  it did apply show up as drift against the last good state until the
  migration succeeds.
* **Accepting a change.** If the out-of-band change is the state you
  want, record it: ``iceberg-ops repair --accept-drift`` (``--table``
  limits it; ``--dry-run`` lists). Better still, write the change as a
  migration; its steps are idempotent, so it applies cleanly over the
  hotfix and records the table.
* **Cost.** Recording is one small commit to ``table_state`` per table
  a migration touches, after the migration itself is recorded. If that
  commit fails the migration still counts as applied and a warning is
  logged. ``check`` without ``--drift`` does not read the state table.

Schema contracts
----------------

Schema contracts encode "this is what the table must look like" and
verify the live schema matches. They are useful as a CI gate or as
the target of an autogenerate run (see :doc:`autogenerate`).

Python API:

.. code-block:: python

   import pyarrow as pa
   from pyiceberg import types as ice_types

   from iceberg_ops.core.catalog import CatalogFactory
   from iceberg_ops.core.schema import ColumnSpec, SchemaContract

   catalog = CatalogFactory.build("memory")
   catalog.create_namespace("sales")
   table = catalog.create_table(
       "sales.orders",
       pa.schema(
           [
               pa.field("order_id", pa.int64(), nullable=False),
               pa.field("order_total", pa.float64()),
           ]
       ),
   )

   contract = SchemaContract(
       columns=[
           ColumnSpec("order_id", ice_types.LongType(), required=True),
           ColumnSpec("order_total", ice_types.DoubleType()),
       ],
       strict=False,
   )
   contract.enforce(table)  # raises SchemaContractViolation on drift

``required=True`` means the column must be present; it does not check
nullability. Types are compared exactly, so a column that was promoted
(``int -> long``) is reported if the contract still names the old
type. ``strict=True`` also reports columns the contract does not list.

YAML contracts (PyYAML is a core dependency):

.. code-block:: yaml

   # contracts/orders.yaml
   strict: false
   columns:
     - name: order_id
       type: long
       required: true
     - name: order_total
       type: double
     - name: created_at
       type: timestamptz

.. code-block:: python

   # illustrative: needs contracts/orders.yaml and a loaded table
   from iceberg_ops.core.schema import SchemaContract

   contract = SchemaContract.from_yaml("contracts/orders.yaml")
   contract.enforce(table)

The file is read as UTF-8 and validated: ``columns`` must be a
non-empty list with unique names, and ``strict`` / ``required`` must
be booleans. Supported types (case-insensitive): ``boolean``, ``int``
(or ``integer``), ``long``, ``float``, ``double``, ``string``,
``binary``, ``date``, ``time``, ``timestamp``, ``timestamptz``,
``uuid``, ``decimal(P,S)``, ``fixed[N]``, and the other Iceberg
primitive type strings such as ``timestamp_ns``. Nested types are not
supported.

See :doc:`api/migration`, :doc:`api/runner` and :doc:`api/schema` for
the full reference.
