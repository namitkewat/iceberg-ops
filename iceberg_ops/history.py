"""
iceberg_ops.history
===================
``MigrationHistory`` — stores migration records as a real Iceberg table
inside a dedicated **meta-namespace** within the user's own catalog.

Why Iceberg-backed (not SQLite)?
--------------------------------
* Works with *any* catalog backend — SQLite locally, Glue / Hive / REST
  in prod. The history moves with the data; no extra SQLite file to
  manage or replicate.
* The history table benefits from all Iceberg guarantees: ACID writes,
  time travel, schema evolution.
* A single history table tracks migrations for *all* managed namespaces
  via a ``namespace`` column, so one catalog deployment is all you
  need.

Default layout
--------------
::

    _iceberg_ops/                  <- meta_namespace (configurable)
    `-- migration_history          <- one row per attempt

Schema of ``migration_history``
-------------------------------
::

    version       string  - zero-padded version string ("0001", ...)
    namespace     string  - the user-managed namespace targeted
    description   string  - human-readable migration summary
    applied_at    string  - ISO-8601 UTC time of the row's last status change
    status        string  - "claimed" | "applied" | "rolled_back" | "failed"
    error         string  - error message excerpt when status="failed"
    attempt       int     - 1-based attempt number within (version, namespace)
    operation     string  - "upgrade" | "downgrade" | "stamp" | "repair"
    started_at    string  - ISO-8601 UTC time the attempt was claimed
    duration_ms   long    - time from claim to the final status
    checksum      string  - SHA-256 of the migration file, LF-normalised
    tool_version  string  - iceberg-ops release that wrote the row
    applied_by    string  - who ran it (``user@host`` unless overridden)

One row per attempt
-------------------
Every run of a version adds a row: a failed ``upgrade()`` and its later
successful retry are two rows, a rollback is a third. Rows are never
replaced by a later attempt. The *current* status of a version is the
status of its latest attempt; a failed ``downgrade()`` does not change
it (the version stays applied).

Claims
------
A runner writes its attempt row with status ``"claimed"`` before it
calls ``upgrade()`` or ``downgrade()``, and sets the final status when
the call returns. The claim is written with the same conflict-checked
write as every other row, so of two runners that start the same version
only one gets the claim; the other stops before running anything. A
claim left behind by a process that died is released with
:meth:`MigrationHistory.release_claim` (``iceberg-ops repair
--release-claims``).

Layout version
--------------
The table property ``iceberg-ops.history-format`` records the layout of
the table. This release writes layout ``2`` (the schema above). Layout
``1`` (releases up to 0.3) has the first six columns and one row per
version; a table without the property was written by release 0.1.0 and
is layout 1 too. A layout-1 table is read as it is and upgraded in
place by the first history write: the columns are added, the property
is raised, and the existing rows are kept. The upgrade is one-way.
Releases 0.2 and 0.3 refuse a layout-2 table
(:class:`HistoryFormatError`), as this release refuses a higher layout
than it knows, instead of misreading it.
"""

from __future__ import annotations

import datetime
import getpass
import logging
import os
import socket
import time
import warnings
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import pyarrow as pa
from pyiceberg.catalog import Catalog

if TYPE_CHECKING:
    from pyiceberg.expressions import BooleanExpression
    from pyiceberg.table import Table

logger = logging.getLogger(__name__)

DEFAULT_META_NAMESPACE = "_iceberg_ops"
_HISTORY_TABLE = "migration_history"

# Layout version of the history table, stored as a table property. A
# release that changes the layout raises it, so an older release can
# refuse a table it cannot read correctly. A table without the property
# was written by release 0.1.0 and has layout 1.
HISTORY_FORMAT_PROPERTY = "iceberg-ops.history-format"
HISTORY_FORMAT = 2

# Environment variable that overrides the ``applied_by`` value.
APPLIED_BY_ENV = "ICEBERG_OPS_APPLIED_BY"

_ERROR_LIMIT = 2000
_APPLIED_BY_LIMIT = 200

# Keep exact (untruncated) column bounds for the key columns, so the
# key-scoped overwrite in ``_rewrite_key`` does not report a false
# conflict between namespaces that share a long common prefix. Raise the
# commit retry budget above PyIceberg's default of 4: runners for many
# namespaces can write history at the same moment, and each lost race
# for a different key is retried. A same-key conflict is still never
# retried (it surfaces as ``ValidationException`` during the retry).
_HISTORY_TABLE_PROPERTIES = {
    HISTORY_FORMAT_PROPERTY: str(HISTORY_FORMAT),
    "write.metadata.metrics.column.version": "full",
    "write.metadata.metrics.column.namespace": "full",
    "commit.retry.num-retries": "20",
    "commit.retry.max-wait-ms": "5000",
}

# Columns added by layout 2, in table order.
_LAYOUT_2_COLUMNS = (
    "attempt",
    "operation",
    "started_at",
    "duration_ms",
    "checksum",
    "tool_version",
    "applied_by",
)

_FINAL_STATUSES = ("applied", "rolled_back", "failed")


class ConcurrentMigrationError(RuntimeError):
    """
    Raised when another process holds or changed the migration history
    of a version this run works on.

    A runner claims a version in the history table before it runs
    ``upgrade()`` or ``downgrade()``. This error means the claim could
    not be taken (another runner has it, or changed the version's
    history first), in which case nothing was run for that version, or
    that the history changed under a claim this run held, in which case
    the final status of the attempt is not recorded. If the other
    process is no longer alive, release its claim with ``iceberg-ops
    repair --release-claims`` and re-run.
    """


class HistoryFormatError(RuntimeError):
    """
    Raised when the history table has a layout this release cannot use.

    The table was written by a newer iceberg-ops (its
    ``iceberg-ops.history-format`` property is higher than this release
    supports), or the property is not a positive number. Nothing is read
    or written; upgrade iceberg-ops.
    """


@dataclass(frozen=True, slots=True)
class Claim:
    """
    A claim this process holds on one attempt of a version.

    Returned by :meth:`MigrationHistory.claim` and handed back to
    :meth:`MigrationHistory.finish` or :meth:`MigrationHistory.abandon`.

    Attributes
    ----------
    version : str
        The claimed migration version.
    namespace : str
        The namespace the version belongs to.
    operation : str
        ``"upgrade"`` or ``"downgrade"``.
    attempt : int
        The attempt number of the claimed row.
    started_at : str
        ISO-8601 UTC time the claim was written.
    """

    version: str
    namespace: str
    operation: str
    attempt: int
    started_at: str
    _clock: float = field(default_factory=time.monotonic, repr=False, compare=False)


def default_applied_by() -> str:
    """
    Return the ``applied_by`` value recorded with each history row.

    Returns
    -------
    str
        The ``ICEBERG_OPS_APPLIED_BY`` environment variable when it is
        set and not blank, otherwise ``"<user>@<host>"`` of the running
        process (``"unknown"`` for a part that cannot be determined).
        Limited to 200 characters.
    """
    explicit = os.environ.get(APPLIED_BY_ENV, "").strip()
    if explicit:
        return explicit[:_APPLIED_BY_LIMIT]
    try:
        user = getpass.getuser()
    except Exception:
        user = "unknown"
    try:
        host = socket.gethostname() or "unknown"
    except Exception:
        host = "unknown"
    return f"{user}@{host}"[:_APPLIED_BY_LIMIT]


def _now() -> str:
    """Return the current UTC time as an ISO-8601 string."""
    return datetime.datetime.now(datetime.UTC).isoformat()


def _eq(column: str, value: str) -> BooleanExpression:
    """Return the PyIceberg expression ``column == value``."""
    from pyiceberg.expressions import EqualTo

    # EqualTo's custom positional __init__ is hidden from mypy by the
    # pydantic-synthesised signature.
    return EqualTo(column, value)  # type: ignore[call-arg, arg-type]


def _order(row: dict[str, Any]) -> tuple[int, str]:
    """Sort key of an attempt row within its ``(version, namespace)``."""
    return (row.get("attempt") or 1, row["applied_at"])


def _attempts_of_key(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Return the attempt rows of one key, oldest first.

    Rows written by layout 1 carry no attempt number. Layout 1 kept one
    row per key, so several such rows are duplicates left by a retried
    commit: only the newest is kept, as attempt 1.

    Parameters
    ----------
    rows : list of dict
        Raw history rows of one ``(version, namespace)``.

    Returns
    -------
    list of dict
        Copies of the rows, ordered by attempt, each with every layout-2
        key present.
    """
    legacy = [r for r in rows if r.get("attempt") is None]
    numbered = [r for r in rows if r.get("attempt") is not None]
    kept: list[dict[str, Any]] = []
    if legacy:
        newest = max(legacy, key=lambda r: r["applied_at"])
        kept.append({**newest, "attempt": 1})
    kept.extend(dict(r) for r in numbered)
    for row in kept:
        for name in _LAYOUT_2_COLUMNS:
            row.setdefault(name, None)
    return sorted(kept, key=_order)


def _current_row(attempts: list[dict[str, Any]]) -> dict[str, Any] | None:
    """
    Return the row that holds a version's current status.

    That is the latest attempt, except that a failed ``downgrade()``
    leaves the version as it was: such rows are skipped.

    Parameters
    ----------
    attempts : list of dict
        The attempt rows of one key, oldest first.

    Returns
    -------
    dict or None
        The deciding row, or ``None`` when *attempts* is empty.
    """
    deciding = [
        row
        for row in attempts
        if not (row["status"] == "failed" and row.get("operation") == "downgrade")
    ]
    if deciding:
        return deciding[-1]
    return attempts[-1] if attempts else None


def _group_by_version(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Group raw rows of one namespace by version, attempts oldest first."""
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(row["version"], []).append(row)
    return {version: _attempts_of_key(found) for version, found in grouped.items()}


def _fingerprint(rows: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    """Return a comparable summary of a key's rows (layout independent)."""
    return sorted((r["applied_at"], r["status"], r.get("attempt") or 0) for r in rows)


class MigrationHistory:
    """
    Iceberg-backed migration state store.

    The ``<meta_namespace>`` namespace and the ``migration_history``
    table inside it are created on first write; reading an absent table
    returns empty results and creates nothing. No external database
    required.

    Each attempt to run a version is one row; see the module docstring
    for the columns, how the current status of a version is derived, and
    how a layout-1 table is upgraded.

    Concurrent writers are not locked out by the catalog; the history
    does that itself. Every write replaces the rows of one
    ``(version, namespace)`` with a key-scoped overwrite, and fails with
    :class:`ConcurrentMigrationError` if another process committed a
    change to the same key after this handle last read the table. A
    runner uses that to claim a version before running it
    (:meth:`claim`). A write that loses a race against writes for other
    keys (for example runners for other namespaces) is retried, up to
    the history table's ``commit.retry.num-retries`` (20 on a table
    created by iceberg-ops).

    Parameters
    ----------
    catalog : Catalog
        The live PyIceberg catalog (same one the user manages data in).
    meta_namespace : str
        Namespace dedicated to framework metadata. Users should never
        write their own tables here. Default: ``"_iceberg_ops"``.
    applied_by : str, optional
        Recorded in the ``applied_by`` column of every row this handle
        writes. Default: :func:`default_applied_by`. Everyone who can
        read the catalog can read it.
    """

    SCHEMA = pa.schema(
        [
            pa.field("version", pa.large_utf8(), nullable=False),
            pa.field("namespace", pa.large_utf8(), nullable=False),
            pa.field("description", pa.large_utf8(), nullable=True),
            pa.field("applied_at", pa.large_utf8(), nullable=False),
            pa.field("status", pa.large_utf8(), nullable=False),
            pa.field("error", pa.large_utf8(), nullable=True),
            pa.field("attempt", pa.int32(), nullable=True),
            pa.field("operation", pa.large_utf8(), nullable=True),
            pa.field("started_at", pa.large_utf8(), nullable=True),
            pa.field("duration_ms", pa.int64(), nullable=True),
            pa.field("checksum", pa.large_utf8(), nullable=True),
            pa.field("tool_version", pa.large_utf8(), nullable=True),
            pa.field("applied_by", pa.large_utf8(), nullable=True),
        ]
    )

    def __init__(
        self,
        catalog: Catalog,
        meta_namespace: str = DEFAULT_META_NAMESPACE,
        applied_by: str | None = None,
    ) -> None:
        self._catalog = catalog
        self._meta_ns = meta_namespace
        self._table_id = f"{meta_namespace}.{_HISTORY_TABLE}"
        self._table: Table | None = None
        self._applied_by = (applied_by or default_applied_by())[:_APPLIED_BY_LIMIT]
        # True once a read found no history table: that read's baseline
        # is "empty", which the first write must still honour.
        self._read_found_no_table = False

    # ------------------------------------------------------------------
    # Table access
    # ------------------------------------------------------------------

    def _load(self) -> Table | None:
        """Return the history table, or ``None`` if it does not exist yet."""
        from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

        if self._table is None:
            try:
                tbl = self._catalog.load_table(self._table_id)
            except (NoSuchTableError, NoSuchNamespaceError):
                return None
            self._check_format(tbl)
            self._table = tbl
            logger.debug("Migration history table found: %s", self._table_id)
        return self._table

    def _layout(self, tbl: Table) -> int:
        """
        Return the layout version of *tbl* (1 when the property is absent).

        Raises
        ------
        HistoryFormatError
            If the ``iceberg-ops.history-format`` property is not a
            positive integer or is higher than :data:`HISTORY_FORMAT`.
        """
        raw = tbl.properties.get(HISTORY_FORMAT_PROPERTY)
        if raw is None:
            return 1
        try:
            found = int(raw)
        except ValueError:
            found = 0
        if found < 1 or found > HISTORY_FORMAT:
            raise HistoryFormatError(
                f"History table {self._table_id} has layout {raw!r} "
                f"({HISTORY_FORMAT_PROPERTY}); this iceberg-ops release reads layouts "
                f"1 to {HISTORY_FORMAT}. Upgrade iceberg-ops to use this catalog's "
                "migration history."
            )
        return found

    def _check_format(self, tbl: Table) -> None:
        """Refuse a history table with a layout this release cannot use."""
        self._layout(tbl)

    def _upgrade_layout(self, tbl: Table) -> bool:
        """
        Bring a layout-1 history table to the current layout, in place.

        Adds the layout-2 columns that are missing and raises the
        ``iceberg-ops.history-format`` property, in one commit. Existing
        rows are not rewritten; they read as attempt 1 with the new
        columns empty.

        Returns
        -------
        bool
            ``True`` if the table was at a lower layout when called (the
            handle has been refreshed by the upgrade), ``False`` if
            there was nothing to do.

        Raises
        ------
        Exception
            Whatever the catalog raised, if the upgrade commit failed
            and the table is still at the lower layout afterwards.
        """
        if self._layout(tbl) >= HISTORY_FORMAT:
            return False
        from pyiceberg.types import IntegerType, LongType, StringType

        types = {"attempt": IntegerType(), "duration_ms": LongType()}
        present = {f.name for f in tbl.schema().fields}
        missing = [name for name in _LAYOUT_2_COLUMNS if name not in present]
        try:
            with tbl.transaction() as tx:
                if missing:
                    with tx.update_schema() as update:
                        for name in missing:
                            update.add_column(name, types.get(name, StringType()))
                tx.set_properties({HISTORY_FORMAT_PROPERTY: str(HISTORY_FORMAT)})
        except Exception:
            # Another writer may have upgraded the table at the same
            # moment; that is fine as long as it is upgraded now.
            tbl.refresh()
            if self._layout(tbl) < HISTORY_FORMAT:
                raise
        logger.info(
            "Upgraded migration history table %s to layout %d.", self._table_id, HISTORY_FORMAT
        )
        return True

    def _load_or_create(self) -> Table:
        """Return the history table, creating it and its namespace if needed."""
        from pyiceberg.exceptions import TableAlreadyExistsError

        existing = self._load()
        if existing is not None:
            return existing
        self._catalog.create_namespace_if_not_exists(self._meta_ns)
        try:
            tbl = self._catalog.create_table(
                self._table_id,
                schema=self.SCHEMA,
                properties=_HISTORY_TABLE_PROPERTIES,
            )
            logger.info("Created migration history table: %s", self._table_id)
        except TableAlreadyExistsError:
            # Another process created it between our load and create.
            tbl = self._catalog.load_table(self._table_id)
            self._check_format(tbl)
        self._table = tbl
        return tbl

    # ------------------------------------------------------------------
    # Write helpers
    # ------------------------------------------------------------------

    def _row(
        self,
        version: str,
        namespace: str,
        description: str | None,
        status: str,
        *,
        attempt: int,
        operation: str,
        started_at: str,
        error: str | None = None,
        checksum: str | None = None,
    ) -> dict[str, Any]:
        """Build a new attempt row stamped with this handle's identity."""
        from iceberg_ops import __version__

        return {
            "version": version,
            "namespace": namespace,
            "description": description,
            "applied_at": started_at,
            "status": status,
            "error": error[:_ERROR_LIMIT] if error else None,
            "attempt": attempt,
            "operation": operation,
            "started_at": started_at,
            "duration_ms": None,
            "checksum": checksum,
            "tool_version": __version__,
            "applied_by": self._applied_by,
        }

    def _rewrite_key(
        self,
        version: str,
        namespace: str,
        change: Callable[[list[dict[str, Any]]], list[dict[str, Any]] | None],
        *,
        doing: str,
    ) -> bool:
        """
        Replace the rows of ``(version, namespace)`` with what *change* returns.

        *change* receives the key's attempt rows (oldest first) as this
        handle last read the table and returns the full new list, or
        ``None`` to write nothing. It may raise to refuse the write.

        Uses an overwrite scoped to the key rather than ``Table.upsert``
        or an append: the delete half of the overwrite registers the key
        as a conflict filter, so a concurrent write to the same key
        fails loudly instead of being retried into a second row (see
        apache/iceberg-python#4194). The handle is deliberately not
        refreshed first: its last read is the optimistic baseline. If
        that read found no history table, rows for the key that exist by
        the time the table is loaded count as a concurrent write.

        Parameters
        ----------
        version, namespace : str
            The key.
        change : callable
            Maps the key's current attempt rows to its new rows.
        doing : str
            What the write records, for error messages.

        Returns
        -------
        bool
            ``True`` if rows were written, ``False`` if *change*
            returned ``None``.

        Raises
        ------
        ConcurrentMigrationError
            If another process committed a change to the same key since
            this handle last read the table, or the commit retries ran
            out because other writers kept committing first.
        """
        from pyiceberg.exceptions import CommitFailedException, ValidationException
        from pyiceberg.expressions import And

        from iceberg_ops.core.utils import create_arrow_table

        key = And(_eq("version", version), _eq("namespace", namespace))
        baseline_empty = self._table is None and self._read_found_no_table
        tbl = self._load_or_create()
        found = tbl.scan(row_filter=key).to_arrow().to_pylist()
        if self._upgrade_layout(tbl):
            # The upgrade commit refreshed the handle and with it the
            # baseline; make sure the key did not change underneath.
            after = tbl.scan(row_filter=key).to_arrow().to_pylist()
            if _fingerprint(after) != _fingerprint(found):
                raise ConcurrentMigrationError(
                    f"History of {version} [{namespace}] was changed concurrently; "
                    f"{doing} not recorded. Another runner is likely migrating this "
                    "namespace."
                )
            found = after
        if baseline_empty and found:
            raise ConcurrentMigrationError(
                f"History of {version} [{namespace}] was written concurrently after "
                f"this runner found no history; {doing} not recorded. Another runner "
                "is likely migrating this namespace."
            )
        rows = change(_attempts_of_key(found))
        if rows is None:
            return False
        try:
            with warnings.catch_warnings():
                # The first write of a key deletes nothing; that is expected.
                warnings.filterwarnings(
                    "ignore",
                    message="Delete operation did not match any records",
                )
                if rows:
                    tbl.overwrite(create_arrow_table(self.SCHEMA, rows), overwrite_filter=key)
                else:
                    tbl.delete(delete_filter=key)
        except ValidationException as exc:
            tbl.refresh()
            raise ConcurrentMigrationError(
                f"History of {version} [{namespace}] was changed concurrently; "
                f"{doing} not recorded. Another runner is likely migrating this "
                "namespace."
            ) from exc
        except CommitFailedException as exc:
            tbl.refresh()
            raise ConcurrentMigrationError(
                f"History table was contended by concurrent writers (retries "
                f"exhausted); {doing} of {version} [{namespace}] not recorded. "
                "Re-run; upgrade() must be idempotent."
            ) from exc
        return True

    @staticmethod
    def _in_progress(version: str, namespace: str, row: dict[str, Any]) -> str:
        """Return the message for a version another process has claimed."""
        holder = row.get("applied_by") or "another runner"
        since = row.get("started_at") or row["applied_at"]
        return (
            f"Migration {version} [{namespace}] is claimed by {holder} "
            f"({row.get('operation') or 'run'} started {since}). "
            "If that run is no longer alive, release the claim with "
            "`iceberg-ops repair --release-claims` and re-run."
        )

    def _record(
        self,
        version: str,
        namespace: str,
        description: str,
        status: str,
        *,
        operation: str,
        error: str | None = None,
        checksum: str | None = None,
    ) -> None:
        """Add a finished attempt row (no claim) for ``(version, namespace)``."""
        now = _now()

        def change(attempts: list[dict[str, Any]]) -> list[dict[str, Any]]:
            current = _current_row(attempts)
            if current is not None and current["status"] == "claimed":
                raise ConcurrentMigrationError(self._in_progress(version, namespace, current))
            number = (attempts[-1]["attempt"] if attempts else 0) + 1
            row = self._row(
                version,
                namespace,
                description,
                status,
                attempt=number,
                operation=operation,
                started_at=now,
                error=error,
                checksum=checksum,
            )
            return [*attempts, row]

        self._rewrite_key(version, namespace, change, doing=f"status '{status}'")

    def record_applied(
        self,
        version: str,
        namespace: str,
        description: str,
        *,
        checksum: str | None = None,
        operation: str = "upgrade",
    ) -> None:
        """
        Record a migration as applied, as a new finished attempt.

        The runner uses this for ``stamp`` (``operation="stamp"``); for
        a migration it runs it uses :meth:`claim` and :meth:`finish`.

        Parameters
        ----------
        version : str
            Migration version (``"0001"``).
        namespace : str
            Target namespace of the migration.
        description : str
            Human-readable migration summary.
        checksum : str, optional
            Checksum of the migration file to record with the row.
        operation : str, optional
            What produced the row. Default ``"upgrade"``.

        Raises
        ------
        ConcurrentMigrationError
            If another process holds a claim on the version or changed
            its history concurrently.
        """
        self._record(
            version, namespace, description, "applied", operation=operation, checksum=checksum
        )
        logger.info("Migration %s [%s] -> applied.", version, namespace)

    def record_rolled_back(self, version: str, namespace: str, description: str) -> None:
        """
        Record a migration as rolled back, as a new finished attempt.

        Parameters
        ----------
        version : str
            Migration version (``"0001"``).
        namespace : str
            Target namespace of the migration.
        description : str
            Human-readable migration summary.

        Raises
        ------
        ConcurrentMigrationError
            If another process holds a claim on the version or changed
            its history concurrently.
        """
        self._record(version, namespace, description, "rolled_back", operation="downgrade")
        logger.info("Migration %s [%s] -> rolled_back.", version, namespace)

    def record_failed(
        self,
        version: str,
        namespace: str,
        description: str,
        error: str,
    ) -> None:
        """
        Record a failed ``upgrade()`` attempt, as a new finished attempt.

        Parameters
        ----------
        version : str
            Migration version (``"0001"``).
        namespace : str
            Target namespace of the migration.
        description : str
            Human-readable migration summary.
        error : str
            Error text; truncated to 2000 characters.

        Raises
        ------
        ConcurrentMigrationError
            If another process holds a claim on the version or changed
            its history concurrently.
        """
        self._record(version, namespace, description, "failed", operation="upgrade", error=error)
        logger.warning("Migration %s [%s] -> failed.", version, namespace)

    # ------------------------------------------------------------------
    # Claims
    # ------------------------------------------------------------------

    def claim(
        self,
        version: str,
        namespace: str,
        description: str,
        *,
        operation: str = "upgrade",
        checksum: str | None = None,
    ) -> Claim:
        """
        Claim the next attempt of a version before running it.

        Writes an attempt row with status ``"claimed"``. Of several
        processes that claim the same version at the same time, one
        succeeds and the others raise.

        Parameters
        ----------
        version : str
            Migration version (``"0001"``).
        namespace : str
            Target namespace of the migration.
        description : str
            Human-readable migration summary.
        operation : str, optional
            ``"upgrade"`` (default) or ``"downgrade"``.
        checksum : str, optional
            Checksum of the migration file to record with the attempt.

        Returns
        -------
        Claim
            Hand it to :meth:`finish` when the operation ends, or to
            :meth:`abandon` if it was never started.

        Raises
        ------
        ValueError
            If *operation* is not ``"upgrade"`` or ``"downgrade"``.
        ConcurrentMigrationError
            If the version is claimed by another process, was changed
            concurrently, is already applied (for an upgrade) or is not
            applied (for a downgrade). Nothing was written.
        """
        if operation not in ("upgrade", "downgrade"):
            raise ValueError(f"operation must be 'upgrade' or 'downgrade', got {operation!r}")
        now = _now()
        taken: dict[str, int] = {}

        def change(attempts: list[dict[str, Any]]) -> list[dict[str, Any]]:
            current = _current_row(attempts)
            status = current["status"] if current is not None else None
            if current is not None and status == "claimed":
                raise ConcurrentMigrationError(self._in_progress(version, namespace, current))
            if operation == "upgrade" and current is not None and status == "applied":
                raise ConcurrentMigrationError(
                    f"Migration {version} [{namespace}] was applied by "
                    f"{current.get('applied_by') or 'another runner'} after this run "
                    "read the history; not applying it again."
                )
            if operation == "downgrade" and status != "applied":
                raise ConcurrentMigrationError(
                    f"Migration {version} [{namespace}] is no longer applied "
                    f"(status: {status or 'none'}); another runner changed it. "
                    "Not rolling it back."
                )
            number = (attempts[-1]["attempt"] if attempts else 0) + 1
            taken["attempt"] = number
            row = self._row(
                version,
                namespace,
                description,
                "claimed",
                attempt=number,
                operation=operation,
                started_at=now,
                checksum=checksum,
            )
            return [*attempts, row]

        self._rewrite_key(version, namespace, change, doing="claim")
        claim = Claim(
            version=version,
            namespace=namespace,
            operation=operation,
            attempt=taken["attempt"],
            started_at=now,
        )
        logger.debug(
            "Claimed %s [%s] for %s (attempt %d).", version, namespace, operation, claim.attempt
        )
        return claim

    @staticmethod
    def _held(attempts: list[dict[str, Any]], claim: Claim) -> dict[str, Any] | None:
        """Return the row of *claim* if it is still claimed, else ``None``."""
        for row in attempts:
            if (
                row["attempt"] == claim.attempt
                and row["status"] == "claimed"
                and row.get("started_at") == claim.started_at
            ):
                return row
        return None

    def finish(self, claim: Claim, status: str, error: str | None = None) -> None:
        """
        Set the final status of a claimed attempt.

        Parameters
        ----------
        claim : Claim
            The claim returned by :meth:`claim`.
        status : str
            ``"applied"``, ``"rolled_back"`` or ``"failed"``.
        error : str, optional
            Error text for a failed attempt; truncated to 2000
            characters.

        Raises
        ------
        ValueError
            If *status* is not a final status.
        ConcurrentMigrationError
            If the claim is no longer held (it was released by
            ``repair`` or the version's history was changed by another
            process). The status is not recorded.
        """
        if status not in _FINAL_STATUSES:
            raise ValueError(f"status must be one of {_FINAL_STATUSES}, got {status!r}")
        now = _now()
        elapsed = int((time.monotonic() - claim._clock) * 1000)

        def change(attempts: list[dict[str, Any]]) -> list[dict[str, Any]]:
            row = self._held(attempts, claim)
            if row is None:
                raise ConcurrentMigrationError(
                    f"The claim on {claim.version} [{claim.namespace}] was released or "
                    f"replaced by another process; status '{status}' not recorded."
                )
            row.update(
                status=status,
                applied_at=now,
                error=error[:_ERROR_LIMIT] if error else None,
                duration_ms=elapsed,
            )
            return attempts

        self._rewrite_key(claim.version, claim.namespace, change, doing=f"status '{status}'")
        log = logger.warning if status == "failed" else logger.info
        log("Migration %s [%s] -> %s.", claim.version, claim.namespace, status)

    def abandon(self, claim: Claim) -> None:
        """
        Withdraw a claim whose operation was never started.

        The claimed row is removed, so the version's history reads as if
        the claim had not been made. A claim that is no longer held is
        left alone.

        Parameters
        ----------
        claim : Claim
            The claim returned by :meth:`claim`.

        Raises
        ------
        ConcurrentMigrationError
            If the version's history was changed concurrently.
        """

        def change(attempts: list[dict[str, Any]]) -> list[dict[str, Any]] | None:
            row = self._held(attempts, claim)
            if row is None:
                return None
            return [r for r in attempts if r is not row]

        self._rewrite_key(claim.version, claim.namespace, change, doing="claim withdrawal")

    def release_claim(
        self,
        version: str,
        namespace: str,
        reason: str = "claim released by repair; the run did not report a result",
    ) -> bool:
        """
        Release a claim left behind by a process that died.

        The claimed attempt becomes ``"failed"`` with *reason* as its
        error, so a claimed upgrade is pending again and a claimed
        downgrade leaves the version applied. If the process that held
        the claim is in fact still running, its final status will not be
        recorded (it raises :class:`ConcurrentMigrationError`).

        Parameters
        ----------
        version : str
            Migration version (``"0001"``).
        namespace : str
            Target namespace of the migration.
        reason : str, optional
            Error text recorded on the released attempt.

        Returns
        -------
        bool
            ``True`` if a claim was released, ``False`` if the version
            had none.

        Raises
        ------
        ConcurrentMigrationError
            If the version's history was changed concurrently.
        """
        now = _now()

        def change(attempts: list[dict[str, Any]]) -> list[dict[str, Any]] | None:
            claimed = [r for r in attempts if r["status"] == "claimed"]
            if not claimed:
                return None
            for row in claimed:
                row.update(status="failed", applied_at=now, error=reason[:_ERROR_LIMIT])
            return attempts

        released = self._rewrite_key(version, namespace, change, doing="claim release")
        if released:
            logger.warning("Released the claim on %s [%s].", version, namespace)
        return released

    def record_checksum(self, version: str, namespace: str, checksum: str) -> None:
        """
        Record a new checksum for an applied version.

        Adds a ``"repair"`` attempt with status ``"applied"`` and the
        given checksum; the earlier rows keep the checksum they were
        written with.

        Parameters
        ----------
        version : str
            Migration version (``"0001"``).
        namespace : str
            Target namespace of the migration.
        checksum : str
            The checksum to record.

        Raises
        ------
        ValueError
            If the version's current status is not ``"applied"``.
        ConcurrentMigrationError
            If the version's history was changed concurrently.
        """
        now = _now()

        def change(attempts: list[dict[str, Any]]) -> list[dict[str, Any]]:
            current = _current_row(attempts)
            if current is None or current["status"] != "applied":
                status = current["status"] if current is not None else "none"
                raise ValueError(
                    f"Migration {version} [{namespace}] is not applied (status: {status}); "
                    "a checksum is only recorded for an applied version."
                )
            row = self._row(
                version,
                namespace,
                current.get("description"),
                "applied",
                attempt=attempts[-1]["attempt"] + 1,
                operation="repair",
                started_at=now,
                checksum=checksum,
            )
            return [*attempts, row]

        self._rewrite_key(version, namespace, change, doing="checksum")
        logger.info("Recorded a new checksum for %s [%s].", version, namespace)

    # ------------------------------------------------------------------
    # Read helpers
    # ------------------------------------------------------------------

    def _rows(self, namespace: str) -> dict[str, list[dict[str, Any]]]:
        """Return the attempt rows of *namespace*, grouped by version."""
        tbl = self._load()
        if tbl is None:
            self._read_found_no_table = True
            return {}
        tbl.refresh()
        self._check_format(tbl)
        rows = tbl.scan(row_filter=_eq("namespace", namespace)).to_arrow().to_pylist()
        return _group_by_version(rows)

    def get_applied_versions(self, namespace: str) -> set[str]:
        """
        Return the versions whose current status is ``"applied"``.

        Parameters
        ----------
        namespace : str
            Namespace to read history for.

        Returns
        -------
        set of str
            Applied versions. Empty when the history table does not
            exist yet (it is not created by reads).
        """
        return {r["version"] for r in self.get_all(namespace) if r["status"] == "applied"}

    def get_all(self, namespace: str) -> list[dict[str, Any]]:
        """
        Return the current history row of every version in *namespace*.

        Parameters
        ----------
        namespace : str
            Namespace to read history for.

        Returns
        -------
        list of dict
            One row per version, ordered by version ascending: the row
            that holds the version's current status. Each row has one
            key per column of the history table (see the module
            docstring). Empty when the history table does not exist
            yet.
        """
        current = (_current_row(attempts) for attempts in self._rows(namespace).values())
        return sorted((r for r in current if r is not None), key=lambda r: r["version"])

    def get_attempts(self, namespace: str) -> list[dict[str, Any]]:
        """
        Return every attempt row of *namespace*.

        Parameters
        ----------
        namespace : str
            Namespace to read history for.

        Returns
        -------
        list of dict
            One row per attempt, ordered by version, then attempt. A
            version recorded by a release that kept one row per version
            has a single row, as attempt 1. Empty when the history
            table does not exist yet.
        """
        grouped = self._rows(namespace)
        return [row for version in sorted(grouped) for row in grouped[version]]

    def get_claims(self, namespace: str) -> list[dict[str, Any]]:
        """
        Return the versions of *namespace* that are claimed right now.

        Parameters
        ----------
        namespace : str
            Namespace to read history for.

        Returns
        -------
        list of dict
            The current row of every version whose status is
            ``"claimed"``, ordered by version.
        """
        return [r for r in self.get_all(namespace) if r["status"] == "claimed"]
