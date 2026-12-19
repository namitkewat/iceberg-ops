"""
iceberg_ops.maintenance.snapshots
=================================
Expire old snapshots based on age and minimum count policy.

Public API
----------
``expire_snapshots(table, *, max_age_hours=None, min_snapshots=None, dry_run=False)``
    Identify and expire snapshots older than *max_age_hours*, while
    always keeping the newest *min_snapshots* of every branch and never
    expiring a branch or tag head. Unset arguments fall back to the
    table's ``history.expire.*`` properties, then to the Iceberg
    defaults (5 days, 1 snapshot).

Expiry is metadata-only: the snapshots are removed from table metadata
but their data files stay on storage until an orphan cleanup (see
:func:`iceberg_ops.maintenance.remove_orphan_files`, ``file://`` only)
reclaims them.
"""

from __future__ import annotations

import datetime
import logging
from dataclasses import dataclass, field

from pyiceberg.table import Table
from pyiceberg.utils.properties import property_as_int

logger = logging.getLogger(__name__)


# Iceberg's table-property names and defaults for snapshot retention.
_MAX_AGE_PROPERTY = "history.expire.max-snapshot-age-ms"
_MIN_SNAPSHOTS_PROPERTY = "history.expire.min-snapshots-to-keep"
_DEFAULT_MAX_AGE_MS = 432_000_000  # 5 days
_DEFAULT_MIN_SNAPSHOTS = 1
_MS_PER_HOUR = 3_600_000
# Attempts at the expiry commit when the table changes underneath it.
_COMMIT_ATTEMPTS = 3


def _expire_snapshot_ids(table: Table, snapshot_ids: list[int]) -> None:
    """Remove the given *snapshot_ids* from the table metadata.

    The caller must have filtered out branch and tag heads already.

    The commit asserts that every branch and tag still points at the
    snapshot it pointed at when the table was last refreshed.
    ``Table.maintenance.expire_snapshots()`` sends no such requirement,
    and removing a snapshot also removes any ref that points at it, so
    a concurrent rollback onto an expiring snapshot could otherwise
    drop the branch.

    Parameters
    ----------
    table : Table
        The Iceberg table whose snapshots should be expired.
    snapshot_ids : list of int
        Snapshot IDs to expire. An empty list is a no-op.

    Raises
    ------
    CommitFailedException
        If a branch or tag moved since the table was refreshed.
    """
    if not snapshot_ids:
        return
    from pyiceberg.table.update import AssertRefSnapshotId, RemoveSnapshotsUpdate

    # The models accept their Python field names at runtime; mypy only
    # sees the dashed aliases of the pydantic-synthesised signatures.
    requirements = tuple(
        AssertRefSnapshotId(ref=name, snapshot_id=ref.snapshot_id)  # type: ignore[call-arg]
        for name, ref in table.metadata.refs.items()
    )
    update = RemoveSnapshotsUpdate(snapshot_ids=snapshot_ids)  # type: ignore[call-arg]
    table.catalog.commit_table(table, requirements, (update,))


def _plan_expiry(
    table: Table,
    *,
    min_snapshots: int,
    cutoff_ms: int | None,
    now_ms: int,
) -> tuple[list[int], list[int]]:
    """
    Choose the snapshots to expire from the table's current metadata.

    Retention follows the Iceberg rules, per branch: walking back from
    a branch head, a snapshot is kept while it is among the first
    ``min-snapshots-to-keep`` or younger than ``max-snapshot-age``. A
    branch's own ``min-snapshots-to-keep`` / ``max-snapshot-age-ms``
    settings take precedence over the table-level values passed in.
    Branch and tag heads are always kept. A snapshot no branch reaches
    (left behind by a rollback, for example) is kept only while it is
    younger than the table-level age.

    Parameters
    ----------
    table : Table
        The refreshed table.
    min_snapshots : int
        Table-level minimum number of snapshots to keep per branch.
    cutoff_ms : int or None
        Table-level age cutoff as epoch milliseconds; ``None`` expires
        nothing by age.
    now_ms : int
        Current time as epoch milliseconds, for per-branch ages.

    Returns
    -------
    tuple of (list of int, list of int)
        The snapshot IDs to expire, and the IDs old enough to expire
        that are kept only because a branch or tag points at them. Both
        are newest first.
    """
    from pyiceberg.table.refs import SnapshotRefType
    from pyiceberg.table.snapshots import ancestors_of

    metadata = table.metadata
    snapshots = sorted(metadata.snapshots, key=lambda s: s.timestamp_ms, reverse=True)
    if cutoff_ms is None:
        return [], []

    heads = {ref.snapshot_id for ref in metadata.refs.values()}
    kept_by_rule: set[int] = set()
    branches = [
        ref for ref in metadata.refs.values() if ref.snapshot_ref_type == SnapshotRefType.BRANCH
    ]
    for ref in branches:
        head = metadata.snapshot_by_id(ref.snapshot_id)
        min_keep = ref.min_snapshots_to_keep or min_snapshots
        branch_cutoff = (
            cutoff_ms if ref.max_snapshot_age_ms is None else now_ms - ref.max_snapshot_age_ms
        )
        for index, snap in enumerate(ancestors_of(head, metadata)):
            if index >= min_keep and snap.timestamp_ms < branch_cutoff:
                # Older ancestors are further back and older still.
                break
            kept_by_rule.add(snap.snapshot_id)
    if not branches:
        # No branch to walk (a table whose main branch was removed):
        # keep the newest snapshots by time instead.
        kept_by_rule.update(s.snapshot_id for s in snapshots[:min_snapshots])

    old_enough = [s for s in snapshots if s.timestamp_ms < cutoff_ms]
    keep = kept_by_rule | heads
    expire_ids = [s.snapshot_id for s in old_enough if s.snapshot_id not in keep]
    protected_ids = [
        s.snapshot_id
        for s in old_enough
        if s.snapshot_id in heads and s.snapshot_id not in kept_by_rule
    ]
    return expire_ids, protected_ids


@dataclass
class SnapshotExpiryResult:
    """
    Result of a snapshot expiry operation.

    Attributes
    ----------
    total_snapshots : int
        Number of snapshots before the operation.
    expired_count : int
        Number of snapshots expired (or identified for expiry in dry-run).
    retained_count : int
        Number of snapshots retained after the operation.
    expired_ids : list[int]
        Snapshot IDs that were (or would be) expired.
    protected_ids : list[int]
        Snapshot IDs that were old enough to expire but were kept
        because a branch or tag points at them.
    """

    total_snapshots: int
    expired_count: int
    retained_count: int
    expired_ids: list[int] = field(default_factory=list)
    protected_ids: list[int] = field(default_factory=list)


def expire_snapshots(
    table: Table,
    *,
    max_age_hours: float | None = None,
    min_snapshots: int | None = None,
    dry_run: bool = False,
) -> SnapshotExpiryResult:
    """
    Expire old snapshots based on age and minimum count policy.

    Retention follows the Iceberg rules and is worked out per branch:
    walking back from each branch head, a snapshot is kept while it is
    among the newest *min_snapshots* of that branch or younger than
    *max_age_hours*. A branch's own ``min-snapshots-to-keep`` /
    ``max-snapshot-age-ms`` settings take precedence. Branch and tag
    heads are never expired. A snapshot that no branch reaches any more
    (left behind by a rollback, for example) does not count towards
    *min_snapshots* and expires once it is older than *max_age_hours*.
    Dry-run and real runs select the same snapshots.

    Expiry is metadata-only: data files of expired snapshots stay on
    storage until an orphan cleanup reclaims them.

    Parameters
    ----------
    table : Table
        The Iceberg table to manage.
    max_age_hours : float, optional
        Expire snapshots older than this many hours. When ``None``
        (the default), the table property
        ``history.expire.max-snapshot-age-ms`` is used, falling back to
        the Iceberg default of 5 days (120 hours). An age that reaches
        back before the Unix epoch (for example the property set to
        ``9223372036854775807``, Java's ``Long.MAX_VALUE``) expires
        nothing by age.
    min_snapshots : int, optional
        Always keep at least this many snapshots of every branch,
        counted back from its head. When ``None`` (the
        default), the table property
        ``history.expire.min-snapshots-to-keep`` is used, falling back
        to the Iceberg default of ``1``.
    dry_run : bool, optional
        If True, report which snapshots would be expired without acting.
        Default ``False``.

    Returns
    -------
    SnapshotExpiryResult
        Statistics about expired snapshots.

    Raises
    ------
    ValueError
        If the resolved ``min_snapshots`` is below 1 or the resolved
        ``max_age_hours`` is negative, or if a ``history.expire.*``
        property is not an integer.
    CommitFailedException
        If branches or tags kept moving while the expiry was being
        committed (three attempts). Nothing was expired.

    Notes
    -----
    The commit asserts that every branch and tag still points where it
    did when the snapshots were chosen; if one moved, the choice is
    made again from the new state. A tag or branch *created* on an
    expiring snapshot between the refresh and the commit cannot be
    asserted and is dropped with the snapshot. Avoid creating refs on
    old snapshots while an expiry runs.
    """
    table.refresh()

    if max_age_hours is None:
        max_age_ms = property_as_int(table.properties, _MAX_AGE_PROPERTY, _DEFAULT_MAX_AGE_MS)
        max_age_hours = (_DEFAULT_MAX_AGE_MS if max_age_ms is None else max_age_ms) / _MS_PER_HOUR
    if min_snapshots is None:
        min_keep = property_as_int(
            table.properties, _MIN_SNAPSHOTS_PROPERTY, _DEFAULT_MIN_SNAPSHOTS
        )
        min_snapshots = _DEFAULT_MIN_SNAPSHOTS if min_keep is None else min_keep

    if min_snapshots < 1:
        raise ValueError(f"min_snapshots must be >= 1, got {min_snapshots!r}")
    if max_age_hours < 0:
        raise ValueError(f"max_age_hours must be >= 0, got {max_age_hours!r}")

    # Integer milliseconds, not timedelta: a "never expire by age" value
    # such as Long.MAX_VALUE ms would overflow timedelta / datetime.
    # ``None`` means the age reaches back before the epoch, so no
    # snapshot is old enough.
    now_ms = int(datetime.datetime.now(datetime.UTC).timestamp() * 1000)
    age_ms = max_age_hours * _MS_PER_HOUR
    cutoff_ms: int | None = now_ms - int(age_ms) if age_ms < now_ms else None
    cutoff_label = (
        "none"
        if cutoff_ms is None
        else datetime.datetime.fromtimestamp(cutoff_ms / 1000, tz=datetime.UTC).isoformat()
    )

    from pyiceberg.exceptions import CommitFailedException

    for attempt in range(1, _COMMIT_ATTEMPTS + 1):
        total = len(table.metadata.snapshots)
        expire_ids, protected_ids = _plan_expiry(
            table, min_snapshots=min_snapshots, cutoff_ms=cutoff_ms, now_ms=now_ms
        )

        if not expire_ids:
            logger.info(
                "No snapshots to expire for '%s' (%d total, cutoff=%s).",
                table.name(),
                total,
                cutoff_label,
            )
            return SnapshotExpiryResult(
                total_snapshots=total,
                expired_count=0,
                retained_count=total,
                expired_ids=[],
                protected_ids=protected_ids,
            )

        if dry_run:
            logger.info(
                "Expire dry-run for '%s': would expire %d of %d snapshots.",
                table.name(),
                len(expire_ids),
                total,
            )
            return SnapshotExpiryResult(
                total_snapshots=total,
                expired_count=len(expire_ids),
                retained_count=total - len(expire_ids),
                expired_ids=expire_ids,
                protected_ids=protected_ids,
            )

        try:
            _expire_snapshot_ids(table, expire_ids)
            break
        except CommitFailedException:
            # A branch or tag moved (another commit landed) since the
            # refresh. Choose again from the new state.
            if attempt == _COMMIT_ATTEMPTS:
                raise
            logger.info(
                "'%s' changed while expiring snapshots; retrying (%d of %d).",
                ".".join(table.name()),
                attempt,
                _COMMIT_ATTEMPTS - 1,
            )
            table.refresh()

    table.refresh()
    retained = len(table.metadata.snapshots)

    logger.info(
        "Expired %d snapshots from '%s' (%d -> %d).",
        len(expire_ids),
        table.name(),
        total,
        retained,
    )

    return SnapshotExpiryResult(
        total_snapshots=total,
        expired_count=len(expire_ids),
        retained_count=retained,
        expired_ids=expire_ids,
        protected_ids=protected_ids,
    )
