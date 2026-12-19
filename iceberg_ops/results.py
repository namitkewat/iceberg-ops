"""
iceberg_ops.results
===================
Result objects returned by the :class:`~iceberg_ops.runner.MigrationRunner`
commands.

Every runner command returns one of these, so a caller can act on what
happened without parsing printed text. All of them are immutable and
turn into plain, JSON-serialisable data with ``to_dict()`` (the CLI's
``--format json`` prints exactly that).

Public API
----------
``MigrationState``
    One migration version and its recorded status.

``StatusResult``
    Returned by ``status()``: every discovered migration and every
    history row, with helpers for what a CI gate asks about (pending,
    failed, out of order, missing files).

``PlanResult``, ``MigrateResult``, ``RollbackResult``, ``StampResult``
    Returned by the command of the same name. A ``PlanResult`` can be
    saved to a file and handed to ``migrate()`` later, which then
    applies it only if nothing changed in between.

``RepairResult``
    Returned by ``repair()``: the claims released and the checksums
    re-recorded.

``HistoryResult``
    Returned by ``history()``: every recorded attempt of the namespace,
    each a ``HistoryRecord``.

``DriftResult``
    Returned by ``drift()``: each table with a recorded state and how
    the live table differs from it (``TableDrift``).

``MigrationFailedError``
    Raised by ``migrate()`` when a migration fails; carries the versions
    applied before the failure.

``DestructiveMigrationError``
    Raised by ``migrate()`` before anything runs when a pending
    migration declares itself destructive and was not allowed.

``PlanChangedError``
    Raised by ``migrate()`` before anything runs when it is given a
    saved plan that no longer describes what it would do.

Usage
-----
::

    result = runner.status()
    if result.failed or result.pending:
        raise SystemExit(f"not up to date: {result.to_dict()}")
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

__all__ = [
    "PLAN_FORMAT",
    "DestructiveMigrationError",
    "DriftResult",
    "HistoryRecord",
    "HistoryResult",
    "MigrateResult",
    "MigrationFailedError",
    "MigrationState",
    "PlanChangedError",
    "PlanResult",
    "RepairResult",
    "RollbackResult",
    "StampResult",
    "StatusResult",
    "TableDrift",
]

PLAN_FORMAT = 1
"""Format number written into a saved plan file (see ``PlanResult.save``)."""


@dataclass(frozen=True, slots=True)
class MigrationState:
    """
    One migration version and its recorded status.

    Attributes
    ----------
    version : str
        Zero-padded migration version, e.g. ``"0002"``.
    description : str
        The migration's description (from the file, or from the history
        row when the file is missing).
    status : str
        ``"applied"``, ``"pending"``, ``"rolled_back"``, ``"failed"`` or
        ``"claimed"``. ``"pending"`` means the history has no row for
        the version; ``"claimed"`` means a runner has started the
        version and not yet recorded a result.
    recorded_at : str or None
        ISO-8601 UTC time of the latest status change, or ``None`` for
        a version the history does not know.
    error : str or None
        Error text recorded for a ``"failed"`` version.
    file_missing : bool
        ``True`` for a history row whose migration file is no longer
        discovered.
    applied_by : str or None
        Who recorded the version's current status, or ``None`` when the
        history does not say.
    edited : bool
        ``True`` for an applied version whose migration file no longer
        has the checksum recorded when it was applied.
    risk : str or None
        The risk the migration file declares (``"safe"``,
        ``"irreversible"`` or ``"destructive"``), or ``None`` when it
        declares none or the file is missing.
    """

    version: str
    description: str
    status: str
    recorded_at: str | None = None
    error: str | None = None
    file_missing: bool = False
    applied_by: str | None = None
    edited: bool = False
    risk: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """
        Return the state as a plain dict.

        Returns
        -------
        dict
            One key per attribute.
        """
        return asdict(self)


@dataclass(frozen=True, slots=True)
class StatusResult:
    """
    Every migration of a namespace with its status.

    Attributes
    ----------
    namespace : str
        The namespace the runner manages.
    migrations : tuple of MigrationState
        Discovered migrations in version order, followed by history
        rows whose file is missing (``file_missing=True``).
    """

    namespace: str
    migrations: tuple[MigrationState, ...]

    @property
    def applied(self) -> tuple[MigrationState, ...]:
        """Migrations whose current status is ``"applied"``."""
        return tuple(m for m in self.migrations if m.status == "applied")

    @property
    def pending(self) -> tuple[MigrationState, ...]:
        """Discovered migrations that ``migrate`` would run (never run, failed or rolled back)."""
        return tuple(
            m
            for m in self.migrations
            if m.status not in ("applied", "claimed") and not m.file_missing
        )

    @property
    def claimed(self) -> tuple[MigrationState, ...]:
        """Versions a runner has started and not yet recorded a result for."""
        return tuple(m for m in self.migrations if m.status == "claimed")

    @property
    def edited(self) -> tuple[MigrationState, ...]:
        """Applied versions whose migration file changed after it was applied."""
        return tuple(m for m in self.migrations if m.edited)

    @property
    def failed(self) -> tuple[MigrationState, ...]:
        """Migrations whose latest recorded attempt failed."""
        return tuple(m for m in self.migrations if m.status == "failed")

    @property
    def missing_files(self) -> tuple[MigrationState, ...]:
        """History rows whose migration file is no longer discovered."""
        return tuple(m for m in self.migrations if m.file_missing)

    @property
    def out_of_order(self) -> tuple[MigrationState, ...]:
        """
        Pending migrations with a lower version than an applied one.

        They would be applied after migrations that were written later,
        which usually means a branch with an older version number was
        merged late.
        """
        applied = [m.version for m in self.migrations if m.status == "applied"]
        if not applied:
            return ()
        newest = max(applied)
        return tuple(m for m in self.pending if m.version < newest)

    def to_dict(self) -> dict[str, Any]:
        """
        Return the result as plain data.

        Returns
        -------
        dict
            ``namespace``, ``migrations`` (a list of dicts), and the
            version lists ``pending``, ``failed``, ``claimed``,
            ``edited``, ``missing_files`` and ``out_of_order``.
        """
        return {
            "namespace": self.namespace,
            "migrations": [m.to_dict() for m in self.migrations],
            "pending": [m.version for m in self.pending],
            "failed": [m.version for m in self.failed],
            "claimed": [m.version for m in self.claimed],
            "edited": [m.version for m in self.edited],
            "missing_files": [m.version for m in self.missing_files],
            "out_of_order": [m.version for m in self.out_of_order],
        }


@dataclass(frozen=True, slots=True)
class PlanResult:
    """
    The migrations ``migrate()`` would apply.

    Attributes
    ----------
    namespace : str
        The namespace the runner manages.
    target : str or None
        The normalised target version, or ``None`` for "all".
    pending : tuple of MigrationState
        The migrations that would be applied, in order.
    applied : tuple of str
        The versions that were applied when the plan was made, sorted.
    checksums : dict of str to str
        The checksum of each pending migration file, by version.

    Notes
    -----
    A plan can be reviewed now and applied later: :meth:`save` writes
    it to a file, :meth:`load` reads it back, and
    ``MigrationRunner.migrate(plan=...)`` applies it only when the
    namespace still has the same applied versions and the same pending
    migration files, byte for byte (see :meth:`differences`). The plan
    pins the migration files and the migration history; it does not
    look at the tables themselves (``check --drift`` does).
    """

    namespace: str
    target: str | None
    pending: tuple[MigrationState, ...]
    applied: tuple[str, ...] = ()
    checksums: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """
        Return the result as plain data.

        Returns
        -------
        dict
            ``namespace``, ``target``, ``pending`` (a list of dicts),
            ``applied`` (a list of versions) and ``checksums``.
        """
        return {
            "namespace": self.namespace,
            "target": self.target,
            "pending": [m.to_dict() for m in self.pending],
            "applied": list(self.applied),
            "checksums": dict(self.checksums),
        }

    def save(self, path: str | os.PathLike[str]) -> None:
        """
        Write the plan to *path* as JSON, for a later ``migrate(plan=...)``.

        The file holds the namespace, the target, the applied versions
        and, per pending migration, its version, description, risk and
        file checksum. It holds no credentials and no table data. An
        existing file is replaced.

        Parameters
        ----------
        path : str or os.PathLike
            Where to write the plan.

        Raises
        ------
        OSError
            If the file cannot be written.
        """
        from iceberg_ops import __version__

        document = {
            "format": PLAN_FORMAT,
            "tool_version": __version__,
            "created_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "namespace": self.namespace,
            "target": self.target,
            "applied": list(self.applied),
            "pending": [
                {
                    "version": m.version,
                    "description": m.description,
                    "risk": m.risk,
                    "checksum": self.checksums.get(m.version),
                }
                for m in self.pending
            ],
        }
        text = json.dumps(document, indent=2) + "\n"
        Path(path).write_text(text, encoding="utf-8", newline="\n")

    @classmethod
    def load(cls, path: str | os.PathLike[str]) -> PlanResult:
        """
        Read a plan written by :meth:`save`.

        Parameters
        ----------
        path : str or os.PathLike
            The plan file.

        Returns
        -------
        PlanResult
            The saved plan.

        Raises
        ------
        OSError
            If the file cannot be read.
        ValueError
            If the file is not a plan, was written in a newer plan
            format, or lacks a checksum for a pending migration.
        """
        try:
            document = json.loads(Path(path).read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"{os.fspath(path)} is not a saved plan: {exc}") from None
        if not isinstance(document, dict) or "format" not in document:
            raise ValueError(f"{os.fspath(path)} is not a saved plan.")
        if document["format"] != PLAN_FORMAT:
            raise ValueError(
                f"{os.fspath(path)} has plan format {document['format']!r}; this version "
                f"of iceberg-ops reads format {PLAN_FORMAT}. Make the plan again."
            )
        try:
            namespace = document["namespace"]
            target = document["target"]
            applied = document["applied"]
            entries = [
                (e["version"], e["description"], e.get("risk"), e["checksum"])
                for e in document["pending"]
            ]
        except (KeyError, TypeError) as exc:
            raise ValueError(f"{os.fspath(path)} is not a complete saved plan: {exc!r}") from None
        strings = [namespace, *applied, *(v for entry in entries for v in (entry[0], entry[3]))]
        if not all(isinstance(value, str) and value for value in strings) or not (
            target is None or isinstance(target, str)
        ):
            raise ValueError(
                f"{os.fspath(path)} is not a complete saved plan: the namespace, each "
                "version and each checksum must be a non-empty string."
            )
        return cls(
            namespace=namespace,
            target=target,
            pending=tuple(
                MigrationState(version=v, description=str(d), status="pending", risk=r)
                for v, d, r, _ in entries
            ),
            applied=tuple(sorted(applied)),
            checksums={v: c for v, _, _, c in entries},
        )

    def differences(self, current: PlanResult) -> list[str]:
        """
        List what changed between this plan and *current*.

        Parameters
        ----------
        current : PlanResult
            A plan made now, for the same namespace and target.

        Returns
        -------
        list of str
            One sentence per difference: a version applied or no longer
            applied since this plan was made, a pending migration this
            plan does not have, one it has that is gone, and one whose
            file was edited. Empty when applying *current* does exactly
            what this plan says.
        """
        found: list[str] = []
        was_applied, now_applied = set(self.applied), set(current.applied)
        found.extend(
            f"{version} has been applied since the plan was made"
            for version in sorted(now_applied - was_applied)
        )
        found.extend(
            f"{version} was applied when the plan was made and no longer is"
            for version in sorted(was_applied - now_applied)
        )
        planned = [m.version for m in self.pending]
        pending_now = [m.version for m in current.pending]
        found.extend(
            f"{version} is pending but not in the plan"
            for version in pending_now
            if version not in planned and version not in was_applied
        )
        for version in planned:
            if version not in pending_now:
                if version not in now_applied:
                    found.append(f"{version} is in the plan but its migration file is gone")
            elif self.checksums.get(version) != current.checksums.get(version):
                found.append(f"the file of {version} was edited after the plan was made")
        return found


@dataclass(frozen=True, slots=True)
class MigrateResult:
    """
    The migrations a ``migrate()`` run applied.

    Attributes
    ----------
    namespace : str
        The namespace the runner manages.
    target : str or None
        The normalised target version, or ``None`` for "all".
    applied : tuple of MigrationState
        The migrations applied by this run, in order. Empty when
        everything was already up to date.
    """

    namespace: str
    target: str | None
    applied: tuple[MigrationState, ...]

    def to_dict(self) -> dict[str, Any]:
        """
        Return the result as plain data.

        Returns
        -------
        dict
            ``namespace``, ``target`` and ``applied`` (a list of dicts).
        """
        return {
            "namespace": self.namespace,
            "target": self.target,
            "applied": [m.to_dict() for m in self.applied],
        }


@dataclass(frozen=True, slots=True)
class RollbackResult:
    """
    The migrations a ``rollback()`` run undid, or would undo.

    Attributes
    ----------
    namespace : str
        The namespace the runner manages.
    rolled_back : tuple of MigrationState
        The migrations rolled back, newest first. With ``dry_run`` they
        are the ones that would be rolled back and their status is
        still ``"applied"``.
    dry_run : bool
        Whether the run only listed the migrations.
    """

    namespace: str
    rolled_back: tuple[MigrationState, ...]
    dry_run: bool = False

    def to_dict(self) -> dict[str, Any]:
        """
        Return the result as plain data.

        Returns
        -------
        dict
            ``namespace``, ``dry_run`` and ``rolled_back`` (a list of
            dicts).
        """
        return {
            "namespace": self.namespace,
            "dry_run": self.dry_run,
            "rolled_back": [m.to_dict() for m in self.rolled_back],
        }


@dataclass(frozen=True, slots=True)
class StampResult:
    """
    The migrations a ``stamp()`` run marked applied, or would mark.

    Attributes
    ----------
    namespace : str
        The namespace the runner manages.
    stamped : tuple of MigrationState
        The migrations stamped, in order. With ``dry_run`` they are the
        ones that would be stamped and keep their previous status.
    dry_run : bool
        Whether the run only listed the migrations.
    """

    namespace: str
    stamped: tuple[MigrationState, ...]
    dry_run: bool = False

    def to_dict(self) -> dict[str, Any]:
        """
        Return the result as plain data.

        Returns
        -------
        dict
            ``namespace``, ``dry_run`` and ``stamped`` (a list of dicts).
        """
        return {
            "namespace": self.namespace,
            "dry_run": self.dry_run,
            "stamped": [m.to_dict() for m in self.stamped],
        }


@dataclass(frozen=True, slots=True)
class RepairResult:
    """
    What a ``repair()`` run changed in the history, or would change.

    Attributes
    ----------
    namespace : str
        The namespace the runner manages.
    released : tuple of MigrationState
        Versions whose claim was released, in order. Their status is
        the one they have afterwards (``"failed"`` for a released
        upgrade, ``"applied"`` for a released downgrade); with
        ``dry_run`` it is still ``"claimed"``.
    checksums : tuple of MigrationState
        Applied versions whose checksum was re-recorded from the
        current file, in order.
    accepted_drift : tuple of str
        Tables whose recorded state was replaced by the live table's.
    dry_run : bool
        Whether the run only listed the versions.
    """

    namespace: str
    released: tuple[MigrationState, ...] = ()
    checksums: tuple[MigrationState, ...] = ()
    accepted_drift: tuple[str, ...] = ()
    dry_run: bool = False

    def to_dict(self) -> dict[str, Any]:
        """
        Return the result as plain data.

        Returns
        -------
        dict
            ``namespace``, ``dry_run``, ``released`` and ``checksums``
            (lists of dicts) and ``accepted_drift`` (table names).
        """
        return {
            "namespace": self.namespace,
            "dry_run": self.dry_run,
            "released": [m.to_dict() for m in self.released],
            "checksums": [m.to_dict() for m in self.checksums],
            "accepted_drift": list(self.accepted_drift),
        }


@dataclass(frozen=True, slots=True)
class HistoryRecord:
    """
    One recorded attempt to run a version.

    Attributes
    ----------
    version : str
        Zero-padded migration version.
    description : str
        The migration's description as recorded.
    attempt : int
        1-based number of the attempt within the version.
    operation : str or None
        ``"upgrade"``, ``"downgrade"``, ``"stamp"`` or ``"repair"``;
        ``None`` for a row recorded before attempts were kept.
    status : str
        ``"claimed"``, ``"applied"``, ``"rolled_back"`` or ``"failed"``.
    started_at : str or None
        ISO-8601 UTC time the attempt started.
    recorded_at : str
        ISO-8601 UTC time of the attempt's last status change.
    duration_ms : int or None
        Time from start to the final status, in milliseconds.
    error : str or None
        Error text of a failed attempt.
    checksum : str or None
        SHA-256 of the migration file (LF-normalised) at the time.
    tool_version : str or None
        The iceberg-ops release that recorded the attempt.
    applied_by : str or None
        Who ran the attempt.
    """

    version: str
    description: str
    attempt: int
    operation: str | None
    status: str
    started_at: str | None
    recorded_at: str
    duration_ms: int | None = None
    error: str | None = None
    checksum: str | None = None
    tool_version: str | None = None
    applied_by: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """
        Return the record as a plain dict.

        Returns
        -------
        dict
            One key per attribute.
        """
        return asdict(self)


@dataclass(frozen=True, slots=True)
class HistoryResult:
    """
    Every recorded attempt of a namespace.

    Attributes
    ----------
    namespace : str
        The namespace the runner manages.
    records : tuple of HistoryRecord
        One entry per attempt, ordered by version, then attempt.
    """

    namespace: str
    records: tuple[HistoryRecord, ...]

    def to_dict(self) -> dict[str, Any]:
        """
        Return the result as plain data.

        Returns
        -------
        dict
            ``namespace`` and ``records`` (a list of dicts).
        """
        return {
            "namespace": self.namespace,
            "records": [m.to_dict() for m in self.records],
        }


@dataclass(frozen=True, slots=True)
class TableDrift:
    """
    One table with a recorded state, compared with the live table.

    Attributes
    ----------
    table : str
        Fully-qualified table identifier.
    version : str or None
        The migration version that last recorded the table's state.
    recorded_at : str
        ISO-8601 UTC time of the record.
    differences : tuple of str
        How the live table differs from the record, one line each;
        empty when it does not.
    missing : bool
        ``True`` when the table no longer exists in the catalog.
    """

    table: str
    version: str | None
    recorded_at: str
    differences: tuple[str, ...] = ()
    missing: bool = False

    @property
    def drifted(self) -> bool:
        """Whether the live table differs from the record or is gone."""
        return self.missing or bool(self.differences)

    def to_dict(self) -> dict[str, Any]:
        """
        Return the comparison as a plain dict.

        Returns
        -------
        dict
            One key per attribute, plus ``drifted``.
        """
        return {**asdict(self), "differences": list(self.differences), "drifted": self.drifted}


@dataclass(frozen=True, slots=True)
class DriftResult:
    """
    Every recorded table of a namespace, compared with the catalog.

    Attributes
    ----------
    namespace : str
        The namespace the runner manages.
    tables : tuple of TableDrift
        One entry per table with a recorded state, ordered by name.
    """

    namespace: str
    tables: tuple[TableDrift, ...]

    @property
    def drifted(self) -> tuple[TableDrift, ...]:
        """The tables that differ from their record or no longer exist."""
        return tuple(t for t in self.tables if t.drifted)

    def to_dict(self) -> dict[str, Any]:
        """
        Return the result as plain data.

        Returns
        -------
        dict
            ``namespace``, ``tables`` (a list of dicts) and ``drifted``
            (the names of the tables that drifted).
        """
        return {
            "namespace": self.namespace,
            "tables": [t.to_dict() for t in self.tables],
            "drifted": [t.table for t in self.drifted],
        }


class MigrationFailedError(RuntimeError):
    """
    Raised by ``migrate()`` when a migration's ``upgrade()`` fails.

    A :class:`RuntimeError`, as before; it additionally says which
    version failed and which versions the run had applied by then.

    Parameters
    ----------
    message : str
        The error message.
    version : str
        The version whose ``upgrade()`` (or ``pre_upgrade()``) failed.
    applied : tuple of MigrationState
        The migrations this run applied before the failure, in order.

    Attributes
    ----------
    version : str
        The failed version.
    applied : tuple of MigrationState
        The migrations applied before the failure.
    """

    def __init__(self, message: str, *, version: str, applied: tuple[MigrationState, ...]) -> None:
        super().__init__(message)
        self.version = version
        self.applied = applied


class PlanChangedError(RuntimeError):
    """
    Raised by ``migrate()`` when a saved plan no longer matches.

    Raised before any migration of the run is claimed or run.

    Parameters
    ----------
    message : str
        The error message.
    differences : tuple of str
        What changed since the plan was made.

    Attributes
    ----------
    differences : tuple of str
        One sentence per difference (see ``PlanResult.differences``).
    """

    def __init__(self, message: str, *, differences: tuple[str, ...]) -> None:
        super().__init__(message)
        self.differences = differences


class DestructiveMigrationError(RuntimeError):
    """
    Raised by ``migrate()`` when a pending migration is destructive and
    the run did not allow that.

    Raised before any migration of the run is claimed or run.

    Parameters
    ----------
    message : str
        The error message.
    versions : tuple of str
        The pending versions that declare ``risk = "destructive"``.

    Attributes
    ----------
    versions : tuple of str
        The destructive versions the run would have applied.
    """

    def __init__(self, message: str, *, versions: tuple[str, ...]) -> None:
        super().__init__(message)
        self.versions = versions
