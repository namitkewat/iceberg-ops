"""
iceberg_ops.runner
==================
``MigrationRunner`` — discovers, applies, and rolls back Iceberg
migrations for a specific **namespace** inside a catalog.

The runner manages one namespace at a time. To manage multiple
namespaces (e.g. ``"sales"`` and ``"finance"``), create one runner per
namespace — they share the same catalog and the same history table but
track state independently via the ``namespace`` column in
``_iceberg_ops.migration_history``.

Migration directory layout
--------------------------
The runner supports two directory layouts:

1. **Flat** (default, backwards compatible)::

       migrations/
         0001_create_orders.py
         0002_add_sku.py

2. **Namespace-scoped** (preferred for multi-namespace projects)::

       migrations/
         sales/
           0001_create_orders.py
         finance/
           0001_create_invoices.py

   When the runner's namespace matches a subdirectory name under
   ``migrations_dir``, that subdirectory is used automatically. If no
   matching subdirectory exists, the flat layout is used as a fallback.
   When the flat directory holds no migration files but other
   subdirectories do, a namespace without a subdirectory is an error
   (it is most likely mistyped). A namespace that is not a single path
   component (it contains a path separator or is ``..``) never selects
   a subdirectory.

Concurrent runs
---------------
The runner claims each version in the history table before it calls
``upgrade()`` or ``downgrade()``, and records the result when the call
returns. Of two runs that start the same version, one gets the claim
and the other raises
:class:`~iceberg_ops.history.ConcurrentMigrationError` before it runs
anything; a run that starts while another holds a claim in the
namespace stops the same way. A claim is not a lease: if the process
dies between the claim and the result (killed, lost its network), the
claim stays and every later run refuses to start until it is released
with :meth:`MigrationRunner.repair` (``iceberg-ops repair
--release-claims``). The released attempt counts as failed, and its
``upgrade()`` may have partly run, so ``upgrade()`` must still be
idempotent.
Runners for different namespaces may share the history table; a
history write that loses a race against other namespaces' writes is
retried, up to the history table's ``commit.retry.num-retries``.

Checksums
---------
The SHA-256 of each migration file (line endings normalised to LF) is
recorded when the version is applied or stamped. ``status()`` marks an
applied version whose file has changed since, ``migrate()`` warns about
it, and ``repair(checksums=True)`` records the file's current checksum
once the change is accepted. Versions applied by releases up to 0.3
have no recorded checksum and are never reported as changed.

Versions
--------
Migration files are named ``NNNN_<description>.py`` and the
``Migration.version`` attribute must equal the ``NNNN`` prefix. A
``target`` argument accepts 1-4 digits (``"2"``, ``"0002"``) or an
``int`` and is normalised with :func:`normalize_version`, so ``"2"``
and ``"10"`` order numerically.

Usage
-----
::

    from iceberg_ops.core.catalog import CatalogFactory
    from iceberg_ops.runner       import MigrationRunner

    catalog = CatalogFactory.build("sqlite")

    runner = MigrationRunner(
        catalog,
        namespace="sales",                     # required: target namespace
        meta_namespace="_iceberg_ops",         # optional: where history lives
        migrations_dir="./migrations",         # optional: migration files
    )

    runner.status()                            # show pending / applied state
    runner.migrate()                           # apply all pending migrations
    runner.migrate(target="0002")              # apply up to version 0002
                                               # ("2" and 2 work too)
    runner.rollback(steps=1)                   # undo the last migration
    runner.rollback(target="0001")             # roll back until 0001 is latest
    runner.stamp()                             # mark migrations applied
                                               # without running upgrade(),
                                               # used to adopt iceberg-ops on
                                               # an existing schema.
    runner.history()                           # every recorded attempt
    runner.repair(release_claims=True)         # release a claim left by a
                                               # run that died

Results
-------
Every command prints a report and returns it as a result object from
:mod:`iceberg_ops.results`, so a caller does not have to parse text::

    status = runner.status()
    if status.failed or status.out_of_order:
        ...
    applied = [m.version for m in runner.migrate().applied]

Pass ``echo=None`` to run silently, or a callable to receive the report
lines instead of printing them.
"""

from __future__ import annotations

import hashlib
import importlib.util
import logging
import os
import re
import sys
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any

from pyiceberg.exceptions import CommitFailedException, ValidationException

from iceberg_ops.drift import TableStateStore, describe_table, diff_descriptions
from iceberg_ops.history import (
    DEFAULT_META_NAMESPACE,
    Claim,
    ConcurrentMigrationError,
    MigrationHistory,
)
from iceberg_ops.migration import RISK_LEVELS, BaseMigration, MigrationContext
from iceberg_ops.results import (
    DestructiveMigrationError,
    DriftResult,
    HistoryRecord,
    HistoryResult,
    MigrateResult,
    MigrationFailedError,
    MigrationState,
    PlanChangedError,
    PlanResult,
    RepairResult,
    RollbackResult,
    StampResult,
    StatusResult,
    TableDrift,
)
from iceberg_ops.scaffolding import namespace_subdir

if TYPE_CHECKING:
    from pyiceberg.catalog import Catalog

logger = logging.getLogger(__name__)

_MIGRATION_FILENAME_RE = re.compile(r"^(\d{4})_.+\.py$")
_VERSION_RE = re.compile(r"[0-9]{1,4}")

DEFAULT_MIGRATIONS_DIR = "./migrations"

# Base version below every migration; ``rollback(target="0000")`` undoes all.
_BASE_VERSION = "0000"


def normalize_version(value: str | int) -> str:
    """
    Normalise a user-supplied migration version to its 4-digit form.

    Parameters
    ----------
    value : str or int
        A version such as ``"2"``, ``"0002"`` or ``2``. Surrounding
        whitespace is ignored.

    Returns
    -------
    str
        The zero-padded 4-digit version, e.g. ``"0002"``.

    Raises
    ------
    ValueError
        If *value* is not 1-4 decimal digits.

    Example
    -------
    >>> normalize_version("2")
    '0002'
    >>> normalize_version(10)
    '0010'
    """
    text = str(value).strip()
    if isinstance(value, bool) or not _VERSION_RE.fullmatch(text):
        raise ValueError(f"Invalid version '{value}': expected 1-4 digits, e.g. '0002'")
    return text.zfill(4)


def migration_checksum(path: str | os.PathLike[str]) -> str:
    """
    Return the checksum recorded for a migration file.

    Parameters
    ----------
    path : str or path-like
        The migration file.

    Returns
    -------
    str
        The hexadecimal SHA-256 of the file's bytes with every line
        ending normalised to LF, so the same file checked out with CRLF
        on Windows and LF elsewhere has one checksum.

    Raises
    ------
    OSError
        If the file cannot be read.
    """
    with open(path, "rb") as handle:
        data = handle.read()
    crlf, cr, lf = bytes((13, 10)), bytes((13,)), bytes((10,))
    return hashlib.sha256(data.replace(crlf, lf).replace(cr, lf)).hexdigest()


def _resolve_target(
    target: str | int | None,
    known: Iterable[str],
    *,
    allow_base: bool = False,
) -> str | None:
    """
    Normalise *target* and check that it names a known version.

    Parameters
    ----------
    target : str, int or None
        User-supplied target version; ``None`` passes through.
    known : iterable of str
        Versions the target may name.
    allow_base : bool, optional
        Also accept ``"0000"`` (below every migration).

    Returns
    -------
    str or None
        The normalised target, or ``None`` when *target* is ``None``.

    Raises
    ------
    ValueError
        If *target* is malformed or not a known version.
    """
    if target is None:
        return None
    version = normalize_version(target)
    known_set = set(known)
    if version in known_set or (allow_base and version == _BASE_VERSION):
        return version
    raise ValueError(f"Unknown target version {version!r}; known: {sorted(known_set)}")


class MigrationRunner:
    """
    Orchestrates discovery, application, and rollback of Iceberg
    migrations for a single target namespace.

    Parameters
    ----------
    catalog : Catalog
        A live PyIceberg catalog (from
        :meth:`iceberg_ops.core.catalog.CatalogFactory.build` or BYOC).
    namespace : str
        **Required.** The namespace whose tables this runner manages
        (e.g. ``"sales"``). History is scoped to this namespace so
        runners for different namespaces can share the same catalog
        and history table. Runs for the *same* namespace exclude each
        other through claims in the history table (see the module
        docstring).
    meta_namespace : str
        Namespace used internally to store migration history.
        Default: ``"_iceberg_ops"``. Should not contain user tables.
    migrations_dir : str
        Directory containing ``NNNN_<description>.py`` migration files.
        Default: ``"./migrations"`` (relative to the current working
        directory).
    echo : callable, optional
        Receives each line of the human-readable report the commands
        produce (default: :func:`print`). Pass ``None`` to run silently
        and work with the returned result objects only.
    applied_by : str, optional
        Recorded with every history row this runner writes, and shown
        to other runners that meet its claim. Default: the
        ``ICEBERG_OPS_APPLIED_BY`` environment variable, else
        ``"<user>@<host>"``. Everyone who can read the catalog can read
        it.
    """

    def __init__(
        self,
        catalog: Catalog,
        namespace: str,
        meta_namespace: str = DEFAULT_META_NAMESPACE,
        migrations_dir: str = DEFAULT_MIGRATIONS_DIR,
        echo: Callable[[str], None] | None = print,
        applied_by: str | None = None,
    ) -> None:
        self._catalog = catalog
        self._namespace = namespace
        self._mig_dir = migrations_dir
        self._echo = echo
        self._history = MigrationHistory(
            catalog, meta_namespace=meta_namespace, applied_by=applied_by
        )
        self._states = TableStateStore(catalog, meta_namespace=meta_namespace)
        # Checksum of every discovered migration file, by version;
        # refreshed by each discovery.
        self._checksums: dict[str, str] = {}
        logger.debug(
            "MigrationRunner ready. namespace=%s meta=%s dir=%s",
            namespace,
            meta_namespace,
            migrations_dir,
        )

    def _say(self, line: str = "") -> None:
        """Send one line of the human-readable report to ``echo``."""
        if self._echo is not None:
            self._echo(line)

    def _state(
        self, mig: BaseMigration, status: str, record: dict[str, Any] | None = None
    ) -> MigrationState:
        """Build the :class:`MigrationState` of *mig* from its history row, if any."""
        return MigrationState(
            version=mig.version,
            description=mig.description,
            status=status,
            recorded_at=record["applied_at"] if record else None,
            error=record.get("error") if record else None,
            applied_by=record.get("applied_by") if record else None,
            edited=self._edited(mig.version, record),
            risk=mig.risk,
        )

    def _edited(self, version: str, record: dict[str, Any] | None) -> bool:
        """
        Whether an applied version's file differs from its recorded checksum.

        ``False`` when the version is not applied, has no recorded
        checksum (applied by a release up to 0.3) or its file was not
        discovered.
        """
        if not record or record.get("status") != "applied":
            return False
        recorded = record.get("checksum")
        current = self._checksums.get(version)
        return bool(recorded and current and recorded != current)

    # ------------------------------------------------------------------
    # Discovery
    # ------------------------------------------------------------------

    def _discover(self) -> list[BaseMigration]:
        """
        Load migration objects from *migrations_dir*, sorted by version.

        Raises
        ------
        FileNotFoundError
            If *migrations_dir* does not exist, or it holds migration
            files only in subdirectories and none is named after this
            namespace. An existing but empty directory yields an empty
            list.
        RuntimeError
            If a migration file fails to import or instantiate, its
            ``version`` does not match the filename prefix, two files
            declare the same version, or its ``risk`` is not a known
            risk class.
        """
        if not os.path.isdir(self._mig_dir):
            raise FileNotFoundError(
                f"Migrations directory not found: {os.path.abspath(self._mig_dir)} "
                "(run `iceberg-ops init` or pass --migrations-dir)"
            )

        ns_dir = namespace_subdir(self._mig_dir, self._namespace)
        search_dir = str(ns_dir) if ns_dir is not None else self._mig_dir
        logger.debug("Migration discovery directory: %s", search_dir)

        filenames = [f for f in sorted(os.listdir(search_dir)) if _MIGRATION_FILENAME_RE.match(f)]
        if not filenames and ns_dir is None:
            self._refuse_unknown_namespace_dir()

        migrations: list[BaseMigration] = []
        seen: dict[str, str] = {}
        self._checksums = {}
        for filename in filenames:
            filepath = os.path.join(search_dir, filename)
            mig = self._load_migration(filepath)
            if mig is None:
                continue
            prefix = filename[:4]
            if mig.version != prefix:
                raise RuntimeError(
                    f"{filepath}: Migration.version {mig.version!r} does not match "
                    f"filename prefix {prefix!r}"
                )
            if mig.version in seen:
                raise RuntimeError(
                    f"Duplicate migration version {mig.version!r}: "
                    f"{seen[mig.version]} and {filepath}"
                )
            if mig.risk is not None and mig.risk not in RISK_LEVELS:
                raise RuntimeError(
                    f"{filepath}: Migration.risk {mig.risk!r} is not one of "
                    f"{', '.join(repr(level) for level in RISK_LEVELS)}"
                )
            seen[mig.version] = filepath
            self._checksums[mig.version] = migration_checksum(filepath)
            migrations.append(mig)

        return sorted(migrations, key=lambda m: m.version)

    def _refuse_unknown_namespace_dir(self) -> None:
        """
        Raise when a per-namespace layout has no directory for this namespace.

        Called when the flat directory holds no migration file and no
        subdirectory matches the namespace. If other subdirectories do
        hold migration files, the project keeps one directory per
        namespace and this namespace is most likely mistyped; reporting
        "up to date" would hide that.

        Raises
        ------
        FileNotFoundError
            If at least one other subdirectory holds migration files.
        """
        others = sorted(
            entry
            for entry in os.listdir(self._mig_dir)
            if os.path.isdir(os.path.join(self._mig_dir, entry))
            and any(
                _MIGRATION_FILENAME_RE.match(name)
                for name in os.listdir(os.path.join(self._mig_dir, entry))
            )
        )
        if others:
            raise FileNotFoundError(
                f"No migrations for namespace {self._namespace!r} in "
                f"{os.path.abspath(self._mig_dir)}: it has no directory of that name "
                f"and no migration files of its own. Namespace directories found: "
                f"{', '.join(others)}."
            )

    @staticmethod
    def _load_migration(filepath: str) -> BaseMigration | None:
        """
        Import *filepath* and instantiate its ``Migration`` class.

        The module is registered in ``sys.modules`` under a name unique
        to its absolute path (so dataclasses and other import-time
        lookups work, and same-named files in different namespace
        directories do not collide).

        Returns
        -------
        BaseMigration or None
            The migration, or ``None`` when the file defines no
            ``Migration`` class.

        Raises
        ------
        RuntimeError
            If importing the file or instantiating ``Migration`` fails.
        """
        stem = re.sub(r"\W", "_", os.path.basename(filepath)[:-3])
        digest = hashlib.sha1(os.path.abspath(filepath).encode(), usedforsecurity=False)
        module_name = f"_iceberg_ops_migration_{digest.hexdigest()[:10]}_{stem}"
        spec = importlib.util.spec_from_file_location(module_name, filepath)
        if spec is None or spec.loader is None:
            logger.warning("Could not load migration: %s", filepath)
            return None
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        try:
            spec.loader.exec_module(module)
        except Exception as exc:
            sys.modules.pop(module_name, None)
            raise RuntimeError(
                f"Failed to load migration {filepath}: {type(exc).__name__}: {exc}"
            ) from exc

        if not hasattr(module, "Migration"):
            logger.warning("'%s' has no Migration class - skipping.", filepath)
            return None
        try:
            mig: BaseMigration = module.Migration()
        except Exception as exc:
            raise RuntimeError(
                f"Failed to load migration {filepath}: {type(exc).__name__}: {exc}"
            ) from exc
        return mig

    def _ctx(self, mig: BaseMigration) -> MigrationContext:
        return MigrationContext(
            catalog=self._catalog,
            namespace=self._namespace,
            version=mig.version,
            description=mig.description,
        )

    def _claimed_message(self, claimed: list[dict[str, Any]]) -> str:
        """Return the error text for versions another run has claimed."""
        held = "; ".join(
            f"{r['version']} by {r.get('applied_by') or 'another runner'} "
            f"({r.get('operation') or 'run'} started {r.get('started_at') or r['applied_at']})"
            for r in claimed
        )
        return (
            f"Namespace {self._namespace!r} has a run in progress: {held}. "
            "If that run is no longer alive, release the claim with "
            "`iceberg-ops repair --release-claims` and re-run."
        )

    def _check_no_concurrent_migration(self) -> set[str]:
        """
        Read the applied versions that a run starts from.

        Raises
        ------
        ConcurrentMigrationError
            If a version of the namespace is claimed: another run is in
            progress, or died without recording a result.
        """
        claimed = self._history.get_claims(self._namespace)
        if claimed:
            raise ConcurrentMigrationError(self._claimed_message(claimed))
        return self._history.get_applied_versions(self._namespace)

    def _claim(self, mig: BaseMigration, operation: str) -> Claim:
        """
        Claim *mig* in the history before running it.

        After the claim is written the namespace is read again: if
        another run holds a claim on a different version (a rollback
        racing a migrate, for example), this claim is withdrawn. Each of
        two racing runs writes its claim before that read, so at most
        one of them goes on.

        Raises
        ------
        ConcurrentMigrationError
            If the version or another version of the namespace is
            claimed by another run, or the version's history changed
            concurrently. Nothing was run.
        """
        claim = self._history.claim(
            mig.version,
            self._namespace,
            mig.description,
            operation=operation,
            checksum=self._checksums.get(mig.version),
        )
        try:
            others = [
                r for r in self._history.get_claims(self._namespace) if r["version"] != mig.version
            ]
        except BaseException:
            self._withdraw(claim)
            raise
        if others:
            self._withdraw(claim)
            raise ConcurrentMigrationError(
                f"{self._claimed_message(others)} Nothing was run for {mig.version}."
            )
        return claim

    def _withdraw(self, claim: Claim) -> None:
        """Withdraw a claim whose operation never started (best effort)."""
        try:
            self._history.abandon(claim)
        except Exception as exc:
            logger.error(
                "Could not withdraw the claim on %s (%s); release it with "
                "`iceberg-ops repair --release-claims`.",
                claim.version,
                exc,
            )

    def _record_failure(self, claim: Claim, exc: BaseException) -> None:
        """
        Close *claim* as failed with the text of *exc*.

        A failure to write the row is logged and swallowed, so the
        operation's own error stays the one raised. The exception is
        :class:`ConcurrentMigrationError` (the claim is no longer
        ours), which is raised unless *exc* is an interrupt or itself a
        :class:`ConcurrentMigrationError`.
        """
        # Everyone with catalog access can read the history table:
        # store the message only and keep the traceback local.
        try:
            self._history.finish(claim, "failed", f"{type(exc).__name__}: {exc}")
        except ConcurrentMigrationError:
            if isinstance(exc, Exception) and not isinstance(exc, ConcurrentMigrationError):
                raise
        except Exception as rec_exc:
            logger.error(
                "Could not record the failure of %s in history: %s",
                claim.version,
                rec_exc,
            )

    def _record_states(self, ctx: MigrationContext) -> None:
        """
        Record what the tables a migration touched look like now.

        Called once the migration's result is in the history. The record
        is what :meth:`drift` compares against later. It is best effort:
        a failure is logged and never fails the migration, because the
        migration itself is already done and recorded.
        """
        from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

        for name in sorted(ctx.touched_tables):
            try:
                try:
                    table = self._catalog.load_table(name)
                except (NoSuchTableError, NoSuchNamespaceError):
                    self._states.forget(self._namespace, name)
                    continue
                self._states.record(self._namespace, name, describe_table(table), ctx.version)
            except Exception as exc:
                logger.warning(
                    "Could not record the state of %s after migration %s (%s); "
                    "`check --drift` will compare it with its previous record.",
                    name,
                    ctx.version,
                    exc,
                )

    def _warn_about_edits(self, all_migs: list[BaseMigration]) -> None:
        """Warn about applied versions whose file changed since it was applied."""
        records = {r["version"]: r for r in self._history.get_all(self._namespace)}
        edited = [m.version for m in all_migs if self._edited(m.version, records.get(m.version))]
        if edited:
            logger.warning(
                "Migration file(s) changed after being applied in %s: %s",
                self._namespace,
                ", ".join(edited),
            )
            self._say(
                f"  [warning] changed since applied: {', '.join(edited)} "
                "(the applied schema is not re-run; `iceberg-ops repair --checksums` "
                "accepts the change)"
            )

    def _verify_no_concurrent_modification(
        self,
        baseline: set[str],
        applied_by_us: set[str],
    ) -> None:
        """
        Re-read applied versions; raise if foreign versions appear.

        Only versions this run did not apply are detected here. A
        concurrent write to a version this run also applies is caught by
        :class:`~iceberg_ops.history.MigrationHistory` when it records
        history.
        """
        current = self._history.get_applied_versions(self._namespace)
        expected = baseline | applied_by_us
        unexpected = current - expected
        if unexpected:
            raise ConcurrentMigrationError(
                f"Concurrent modification detected in namespace "
                f"'{self._namespace}'. Unexpected versions appeared in "
                f"history: {sorted(unexpected)}. Another process may have "
                f"run migrations simultaneously."
            )

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------

    def status(self) -> StatusResult:
        """
        Report the status of every discovered migration for this
        namespace.

        Legend of the printed report: ``[applied]`` ``[pending]``
        ``[rolled_back]`` ``[FAILED]`` ``[claimed]`` (a run has started
        the version and not recorded a result). History rows whose
        migration file is no longer discovered are listed too, marked
        ``(migration file missing)``; an applied version whose file no
        longer has the recorded checksum is marked ``(file changed
        since applied)``.
        Does not write to the catalog (the history table is not
        created), but imports every migration file, which runs its
        module-level code.

        Returns
        -------
        StatusResult
            Every discovered migration in version order, then the
            history rows whose file is missing.

        Raises
        ------
        FileNotFoundError
            If the migrations directory does not exist.
        RuntimeError
            If a migration file cannot be loaded.
        """
        all_migs = self._discover()
        history_map = {r["version"]: r for r in self._history.get_all(self._namespace)}
        markers = {
            "applied": "[applied    ]",
            "pending": "[pending    ]",
            "rolled_back": "[rolled_back]",
            "failed": "[FAILED     ]",
            "claimed": "[claimed    ]",
        }
        states: list[MigrationState] = []

        self._say(f"\nMigration Status  (namespace: {self._namespace})")
        self._say("=" * 72)

        if not all_migs:
            self._say(f"  (no migration files found in {self._mig_dir})")

        for mig in all_migs:
            rec = history_map.get(mig.version)
            status = rec["status"] if rec else "pending"
            ts = f"  ({rec['applied_at']})" if rec else ""
            marker = markers.get(status, "[unknown    ]")
            state = self._state(mig, status, rec)
            note = ""
            if status == "claimed" and state.applied_by:
                note = f" (by {state.applied_by})"
            elif state.edited:
                note = " (file changed since applied)"
            self._say(f"  {marker} {mig.version} - {mig.description}{ts}{note}")
            states.append(state)

        discovered = {m.version for m in all_migs}
        for version, rec in sorted(history_map.items()):
            if version in discovered:
                continue
            marker = markers.get(rec["status"], "[unknown    ]")
            self._say(
                f"  {marker} {version} - {rec['description']}  ({rec['applied_at']})"
                " (migration file missing)"
            )
            states.append(
                MigrationState(
                    version=version,
                    description=rec["description"] or "",
                    status=rec["status"],
                    recorded_at=rec["applied_at"],
                    error=rec.get("error"),
                    file_missing=True,
                    applied_by=rec.get("applied_by"),
                )
            )
        self._say()
        return StatusResult(namespace=self._namespace, migrations=tuple(states))

    def history(self) -> HistoryResult:
        """
        Report every recorded attempt for this namespace.

        A version that failed and was then applied has two entries, a
        rollback adds a third. Reads the history table only; the
        migration files are not imported.

        Returns
        -------
        HistoryResult
            One entry per attempt, ordered by version, then attempt.
        """
        rows = self._history.get_attempts(self._namespace)
        result = HistoryResult(
            namespace=self._namespace,
            records=tuple(
                HistoryRecord(
                    version=r["version"],
                    description=r["description"] or "",
                    attempt=r["attempt"],
                    operation=r["operation"],
                    status=r["status"],
                    started_at=r["started_at"],
                    recorded_at=r["applied_at"],
                    duration_ms=r["duration_ms"],
                    error=r["error"],
                    checksum=r["checksum"],
                    tool_version=r["tool_version"],
                    applied_by=r["applied_by"],
                )
                for r in rows
            ),
        )
        if not rows:
            self._say(f"\n  (no migration history for namespace '{self._namespace}')\n")
            return result

        # Size each column from its widest value so long versions and
        # full ISO-8601 timestamps never push the next column out of line.
        table = [
            (
                str(r["version"]),
                str(r["attempt"]),
                str(r["operation"] or "-"),
                str(r["status"]),
                str(r["applied_at"]),
                str(r["applied_by"] or "-"),
            )
            for r in rows
        ]
        titles = ("VERSION", "#", "OPERATION", "STATUS", "APPLIED AT", "BY")
        widths = [
            max(len(title), *(len(line[i]) for line in table)) for i, title in enumerate(titles)
        ]

        def render(cells: tuple[str, ...], last: str) -> str:
            padded = " ".join(
                f"{cell:<{width}}" for cell, width in zip(cells, widths, strict=True)
            )
            return f"  {padded} {last}"

        header = render(titles, "DESCRIPTION")
        self._say(f"\nMigration History  (namespace: {self._namespace})")
        self._say("=" * 72)
        self._say(header)
        self._say("  " + "-" * max(68, len(header) - 2))
        error_indent = " " * (2 + sum(widths[:3]) + 3)
        for r, cells in zip(rows, table, strict=True):
            self._say(render(cells, str(r["description"] or "")))
            err = r["error"]
            if err:
                # One line, so a multi-line message cannot break the table.
                self._say(f"{error_indent}ERROR: {' '.join(str(err).split())[:80]}")
        self._say()
        return result

    def plan(self, target: str | int | None = None) -> PlanResult:
        """
        Preview pending migrations without applying them.

        No tables are created (not even the history table) and no
        history records are written.

        Parameters
        ----------
        target : str or int, optional
            Show only pending migrations whose version is at most this
            one (inclusive). Accepts 1-4 digits (``"2"``, ``"0002"``)
            or an ``int``; it must name a discovered migration.

        Returns
        -------
        PlanResult
            The migrations ``migrate(target)`` would apply, in order,
            each with the ``risk`` its file declares, together with the
            applied versions and the pending files' checksums. Save it
            with ``PlanResult.save`` and pass it to
            ``migrate(plan=...)`` to apply exactly what was reviewed.

        Raises
        ------
        ValueError
            If *target* is malformed or names no discovered migration.
        FileNotFoundError
            If the migrations directory does not exist.
        RuntimeError
            If a migration file cannot be loaded.
        """
        all_migs = self._discover()
        target_v = _resolve_target(target, (m.version for m in all_migs))
        applied = self._history.get_applied_versions(self._namespace)
        pending = [
            m
            for m in all_migs
            if m.version not in applied and (target_v is None or m.version <= target_v)
        ]

        result = self._plan_result(target_v, pending, applied)

        self._say(f"\nMigration Plan  (namespace: {self._namespace})")
        self._say("=" * 72)

        if not pending:
            self._say(f"  All migrations are up to date for [{self._namespace}].")
            self._say()
            return result

        for mig in pending:
            risk = f"  ({mig.risk})" if mig.risk else ""
            self._say(f"  [pending] {mig.version} - {mig.description}{risk}")

        self._say(f"\n  {len(pending)} migration(s) would be applied to [{self._namespace}].")
        destructive = [m.version for m in pending if m.risk == "destructive"]
        if destructive:
            self._say(
                f"  Destructive: {', '.join(destructive)}. migrate needs "
                "--allow-destructive (allow_destructive=True) to run them."
            )
        self._say()
        return result

    def _plan_result(
        self, target: str | None, pending: list[BaseMigration], applied: Iterable[str]
    ) -> PlanResult:
        """Build the :class:`PlanResult` for *pending* as discovered just now."""
        return PlanResult(
            namespace=self._namespace,
            target=target,
            pending=tuple(self._state(m, "pending") for m in pending),
            applied=tuple(sorted(applied)),
            checksums={
                m.version: self._checksums[m.version]
                for m in pending
                if m.version in self._checksums
            },
        )

    def migrate(
        self,
        target: str | int | None = None,
        *,
        allow_destructive: bool = False,
        plan: PlanResult | None = None,
    ) -> MigrateResult:
        """
        Apply all pending migrations up to *target* (or all if target is
        None).

        Migrations are applied in ascending version order. Any failure
        is recorded as ``"failed"`` and the runner stops immediately.

        Each version is claimed in the history table before its
        ``upgrade()`` runs, so of two ``migrate`` runs for one namespace
        only one runs a given version; the other raises
        :class:`~iceberg_ops.history.ConcurrentMigrationError` without
        running it. A run that is killed between the claim and the
        result leaves the claim behind; release it with
        :meth:`repair` before re-running. The released ``upgrade()``
        may have partly run, so ``upgrade()`` must be idempotent.

        An applied version whose file no longer has the checksum
        recorded for it is reported with a warning; nothing is re-run
        for it.

        Parameters
        ----------
        target : str or int, optional
            Apply only up to (and including) this version. Accepts 1-4
            digits (``"2"``, ``"0002"``) or an ``int``; it must name a
            discovered migration.
        allow_destructive : bool, optional
            Run pending migrations that declare ``risk =
            "destructive"`` (a column or table drop). Without it such a
            run is refused before anything is applied. Migrations that
            declare no risk are not affected.
        plan : PlanResult, optional
            A plan made earlier by :meth:`plan` (usually read back with
            ``PlanResult.load``). The run applies the plan's pending
            migrations, up to the plan's target, and only if nothing
            changed since: the same versions are applied and the same
            migration files are pending, with the same checksums. Do
            not pass *target* as well. A destructive migration in the
            plan still needs *allow_destructive*.

        Returns
        -------
        MigrateResult
            The migrations this run applied, in order (empty when
            everything was up to date).

        Raises
        ------
        ValueError
            If *target* is malformed or names no discovered migration,
            if *target* and *plan* are both given, or if *plan* was made
            for another namespace. Nothing is applied.
        PlanChangedError
            If *plan* no longer describes what the run would do (a
            ``RuntimeError``; its ``differences`` say what changed).
            Nothing is applied.
        FileNotFoundError
            If the migrations directory does not exist.
        RuntimeError
            If a migration file cannot be loaded.
        DestructiveMigrationError
            If a pending migration is destructive and
            *allow_destructive* is false (a ``RuntimeError``). Nothing
            is applied, not even the pending migrations before it.
        MigrationFailedError
            If a migration fails (a ``RuntimeError``). The failure is
            recorded as ``"failed"``; if that history write itself
            fails, it is logged and the migration's own error is still
            the one raised. Its ``applied`` attribute lists what this
            run applied before the failure.
        ConcurrentMigrationError
            If another run holds a claim in the namespace or took the
            version first (nothing is run for it), if a migration's own
            commit conflicted with a concurrent commit (the attempt is
            recorded as failed), or if the claim was released while
            ``upgrade()`` ran (the result is not recorded). If another
            runner's versions appear in history after this run recorded
            a version, this run's version stays recorded as applied.

        Notes
        -----
        Once a version is recorded as applied, later errors (from the
        history re-read that looks for other runners, for example)
        propagate unchanged and never turn that row into ``"failed"``.
        A failure is recorded as ``"<ExceptionType>: <message>"``; the
        traceback is only logged locally, at ``DEBUG`` level. An
        interrupt (Ctrl-C) during ``upgrade()`` is recorded as a failed
        attempt too, so it leaves no claim behind.
        """
        if plan is not None:
            if target is not None:
                raise ValueError(
                    "migrate takes a target or a plan, not both: the plan carries its target."
                )
            if plan.namespace != self._namespace:
                raise ValueError(
                    f"The plan was made for namespace {plan.namespace!r}, not {self._namespace!r}."
                )
        all_migs = self._discover()
        if plan is not None and plan.target is not None:
            if plan.target not in {m.version for m in all_migs}:
                raise PlanChangedError(
                    f"The plan no longer matches namespace {self._namespace!r}: its target "
                    f"{plan.target} is not a migration file any more. Nothing was applied.",
                    differences=(f"{plan.target} is in the plan but its migration file is gone",),
                )
            target = plan.target
        target_v = _resolve_target(target, (m.version for m in all_migs))
        baseline = self._check_no_concurrent_migration()
        self._warn_about_edits(all_migs)
        pending = [
            m
            for m in all_migs
            if m.version not in baseline and (target_v is None or m.version <= target_v)
        ]

        if plan is not None:
            differences = plan.differences(self._plan_result(target_v, pending, baseline))
            if differences:
                raise PlanChangedError(
                    f"The plan no longer matches namespace {self._namespace!r}: "
                    f"{'; '.join(differences)}. Nothing was applied. Make the plan again "
                    "and review it.",
                    differences=tuple(differences),
                )

        if not pending:
            self._say(f"  [{self._namespace}] All migrations are up to date.")
            return MigrateResult(namespace=self._namespace, target=target_v, applied=())

        destructive = tuple(m.version for m in pending if m.risk == "destructive")
        if destructive and not allow_destructive:
            raise DestructiveMigrationError(
                f"Pending migration(s) {', '.join(destructive)} of namespace "
                f"{self._namespace!r} are destructive (they drop a column or a table). "
                "Nothing was applied. Review them, then run migrate with "
                "--allow-destructive (allow_destructive=True).",
                versions=destructive,
            )

        applied_by_us: set[str] = set()
        applied_states: list[MigrationState] = []
        for mig in pending:
            ctx = self._ctx(mig)
            logger.info(
                "Applying %s: %s  [ns=%s]",
                mig.version,
                mig.description,
                self._namespace,
            )
            claim = self._claim(mig, "upgrade")
            self._say(f"  Applying {mig.version} - {mig.description} ...")
            try:
                mig.pre_upgrade(ctx)
                mig.upgrade(ctx)
                self._history.finish(claim, "applied")
            except BaseException as exc:
                # Close the claim on every way out, an interrupt included.
                self._record_failure(claim, exc)
                if not isinstance(exc, Exception) or isinstance(exc, ConcurrentMigrationError):
                    raise
                if isinstance(exc, (CommitFailedException, ValidationException)):
                    raise ConcurrentMigrationError(
                        f"Migration {mig.version} hit a concurrent commit in namespace "
                        f"{self._namespace!r}; upgrade() may have partially run: {exc}"
                    ) from exc
                logger.error("Migration %s FAILED: %s", mig.version, exc)
                logger.debug("Traceback of failed migration %s", mig.version, exc_info=True)
                raise MigrationFailedError(
                    f"Migration {mig.version} failed: {exc}",
                    version=mig.version,
                    applied=tuple(applied_states),
                ) from exc

            # Recorded as applied: nothing below may record "failed".
            applied_by_us.add(mig.version)
            applied_states.append(self._state(mig, "applied"))
            try:
                self._verify_no_concurrent_modification(baseline, applied_by_us)
                try:
                    mig.post_upgrade(ctx)
                except Exception as post_err:
                    logger.warning(
                        "Post-upgrade hook failed for %s: %s",
                        mig.version,
                        post_err,
                    )
            finally:
                self._record_states(ctx)
            self._say(f"  [ok] {mig.version} applied.")

        self._say(f"\n  Done. Applied {len(pending)} migration(s) to [{self._namespace}].")
        return MigrateResult(
            namespace=self._namespace, target=target_v, applied=tuple(applied_states)
        )

    def rollback(
        self,
        steps: int = 1,
        target: str | int | None = None,
        *,
        dry_run: bool = False,
    ) -> RollbackResult:
        """
        Roll back applied migrations (highest version first).

        Like :meth:`migrate`, each version is claimed in the history
        table before its ``downgrade()`` runs, and the run refuses to
        start while another run holds a claim in the namespace. A
        ``downgrade()`` that fails is recorded as a failed attempt and
        the version stays applied.

        Parameters
        ----------
        steps : int
            Number of migrations to undo; must be at least 1. Ignored
            when *target* is set.
        target : str or int, optional
            Roll back until the last applied version is *target* (i.e.
            undo all versions strictly greater than *target*). Accepts
            1-4 digits or an ``int``; ``"0000"`` undoes every applied
            migration. Must name a discovered or applied version.
        dry_run : bool, optional
            Print the migrations that would be rolled back, newest
            first, and return. No ``downgrade()`` runs and nothing is
            written; the same checks run, so a missing migration file
            is still reported.

        Returns
        -------
        RollbackResult
            The migrations rolled back (or, with *dry_run*, the ones
            that would be), newest first.

        Raises
        ------
        ValueError
            If *steps* is below 1 (without *target*), or *target* is
            malformed or unknown. Nothing is rolled back.
        FileNotFoundError
            If the migrations directory does not exist.
        RuntimeError
            If a migration file to undo is missing (checked before any
            ``downgrade()`` runs, so nothing is rolled back), a file
            cannot be loaded, or a ``downgrade()`` fails.
        NotImplementedError
            If a migration's ``downgrade()`` is not implemented.
        ConcurrentMigrationError
            If another run holds a claim in the namespace or changed
            the version first (nothing is run for it), another runner
            recorded history for this namespace during the run, or a
            migration's own commit conflicted with a concurrent commit.

        Notes
        -----
        Once a version is recorded as rolled back, later errors (from
        the history re-read that looks for other runners, for example)
        propagate unchanged rather than as a ``Rollback of ... failed``
        error.
        """
        if target is None and steps < 1:
            raise ValueError(f"steps must be >= 1, got {steps}")
        all_migs = {m.version: m for m in self._discover()}
        baseline = self._check_no_concurrent_migration()
        target_v = _resolve_target(target, set(all_migs) | baseline, allow_base=True)
        applied_vers = sorted(baseline, reverse=True)

        nothing = RollbackResult(namespace=self._namespace, rolled_back=(), dry_run=dry_run)
        if not applied_vers:
            self._say(f"  [{self._namespace}] Nothing to roll back.")
            return nothing

        to_undo = (
            [v for v in applied_vers if v > target_v]
            if target_v is not None
            else applied_vers[:steps]
        )

        if not to_undo:
            self._say(f"  [{self._namespace}] Nothing to roll back.")
            return nothing

        missing = [v for v in to_undo if v not in all_migs]
        if missing:
            raise RuntimeError(
                f"Migration file(s) for {missing} not found in {self._mig_dir}; "
                "nothing rolled back"
            )

        if dry_run:
            for version in to_undo:
                self._say(f"  [would roll back] {version} - {all_migs[version].description}")
            self._say(
                f"\n  {len(to_undo)} migration(s) would be rolled back from "
                f"[{self._namespace}]. Nothing was changed."
            )
            return RollbackResult(
                namespace=self._namespace,
                rolled_back=tuple(self._state(all_migs[v], "applied") for v in to_undo),
                dry_run=True,
            )

        rolled_back_by_us: set[str] = set()
        undone: list[MigrationState] = []
        for version in to_undo:
            mig = all_migs[version]
            ctx = self._ctx(mig)
            logger.info(
                "Rolling back %s: %s  [ns=%s]",
                mig.version,
                mig.description,
                self._namespace,
            )
            claim = self._claim(mig, "downgrade")
            self._say(f"  Rolling back {mig.version} - {mig.description} ...")
            try:
                mig.pre_downgrade(ctx)
                mig.downgrade(ctx)
                self._history.finish(claim, "rolled_back")
            except BaseException as exc:
                # Close the claim on every way out; a failed downgrade
                # leaves the version applied.
                self._record_failure(claim, exc)
                if not isinstance(exc, Exception) or isinstance(
                    exc, (NotImplementedError, ConcurrentMigrationError)
                ):
                    raise
                if isinstance(exc, (CommitFailedException, ValidationException)):
                    raise ConcurrentMigrationError(
                        f"Rollback of {mig.version} hit a concurrent commit in namespace "
                        f"{self._namespace!r}; downgrade() may have partially run: {exc}"
                    ) from exc
                logger.error("Rollback of %s FAILED: %s", mig.version, exc)
                raise RuntimeError(f"Rollback of {mig.version} failed: {exc}") from exc

            # Recorded as rolled back: later errors propagate unchanged.
            rolled_back_by_us.add(version)
            undone.append(self._state(mig, "rolled_back"))
            try:
                self._verify_no_concurrent_modification(
                    baseline - rolled_back_by_us,
                    set(),
                )
                try:
                    mig.post_downgrade(ctx)
                except Exception as post_err:
                    logger.warning(
                        "Post-downgrade hook failed for %s: %s",
                        mig.version,
                        post_err,
                    )
            finally:
                self._record_states(ctx)
            self._say(f"  [ok] {mig.version} rolled back.")

        self._say(f"\n  Done. Rolled back {len(to_undo)} migration(s) from [{self._namespace}].")
        return RollbackResult(namespace=self._namespace, rolled_back=tuple(undone))

    def stamp(self, target: str | int | None = None, *, dry_run: bool = False) -> StampResult:
        """
        Mark migrations up to *target* as applied without running
        ``upgrade()``.

        Used to adopt iceberg-ops on a database whose schema was created
        out-of-band (e.g. an existing Iceberg deployment that predates
        the framework). For each migration whose current status is not
        ``applied`` (never run, ``failed`` or ``rolled_back``), an
        ``applied`` attempt with operation ``"stamp"`` and the file's
        checksum is added to the history. A ``failed`` version is
        therefore marked applied without being re-run, even if its
        ``upgrade()`` stopped halfway: check such versions before
        stamping. No ``pre_upgrade`` / ``upgrade`` / ``post_upgrade``
        hook runs and no user tables are created. Idempotent —
        re-running is a no-op.

        Parameters
        ----------
        target : str or int, optional
            Latest version to stamp (inclusive). ``None`` (default)
            stamps every discovered migration. Accepts 1-4 digits
            (``"2"``, ``"0002"``) or an ``int``; it must name a
            discovered migration.
        dry_run : bool, optional
            Print the migrations that would be stamped and return.
            Nothing is written (the history table is not created).

        Returns
        -------
        StampResult
            The migrations stamped (or, with *dry_run*, the ones that
            would be), in order.

        Raises
        ------
        ValueError
            If *target* is malformed or names no discovered migration.
        FileNotFoundError
            If the migrations directory does not exist.
        RuntimeError
            If a migration file cannot be loaded.
        ConcurrentMigrationError
            If another run holds a claim in the namespace, or another
            runner recorded history for the same version concurrently.

        Notes
        -----
        ``stamp`` does not validate that the user's actual schema
        matches the stamped baseline. It simply updates the history. If
        your schema diverges from what migrations 0001...N would have
        produced, a subsequent ``migrate`` may still fail when migration
        ``N+1`` runs against a schema it did not expect.
        """
        all_migs = self._discover()
        target_v = _resolve_target(target, (m.version for m in all_migs))
        applied = self._check_no_concurrent_migration()

        to_stamp = [
            m
            for m in all_migs
            if m.version not in applied and (target_v is None or m.version <= target_v)
        ]

        if not to_stamp:
            self._say(f"  [{self._namespace}] Nothing to stamp.")
            return StampResult(namespace=self._namespace, stamped=(), dry_run=dry_run)

        if dry_run:
            for mig in to_stamp:
                self._say(f"  [would stamp] {mig.version} - {mig.description}")
            self._say(
                f"\n  {len(to_stamp)} migration(s) would be stamped for "
                f"[{self._namespace}]. Nothing was changed."
            )
            return StampResult(
                namespace=self._namespace,
                stamped=tuple(self._state(m, "pending") for m in to_stamp),
                dry_run=True,
            )

        stamped: list[MigrationState] = []
        for mig in to_stamp:
            self._history.record_applied(
                mig.version,
                self._namespace,
                mig.description,
                checksum=self._checksums.get(mig.version),
                operation="stamp",
            )
            self._say(f"  [ok] Stamped {mig.version} - {mig.description}")
            stamped.append(self._state(mig, "applied"))

        self._say(f"\n  Done. Stamped {len(to_stamp)} migration(s) for [{self._namespace}].")
        return StampResult(namespace=self._namespace, stamped=tuple(stamped))

    def drift(self) -> DriftResult:
        """
        Compare every table with a recorded state against the catalog.

        The runner records what a table looks like (columns, identifier
        fields, partition spec, sort order, format version) each time a
        migration that touched it succeeds. This reports the tables
        that no longer match their record: changed by hand, by another
        tool, or by a migration edited after it ran. Docs and
        properties are not compared. Writes nothing and imports no
        migration file.

        Returns
        -------
        DriftResult
            One entry per recorded table, with its differences. Tables
            no migration has touched since this was introduced have no
            record and are not listed.
        """
        found = self._compare_states()
        result = DriftResult(namespace=self._namespace, tables=tuple(found))

        self._say(f"\nDrift  (namespace: {self._namespace})")
        self._say("=" * 72)
        if not found:
            self._say("  (no table state recorded yet)")
        for item in found:
            since = f"as of {item.version}" if item.version else "as recorded"
            if item.missing:
                self._say(f"  [DRIFT] {item.table} - the table no longer exists ({since})")
            elif item.differences:
                self._say(f"  [DRIFT] {item.table} - differs from its state {since}:")
                for line in item.differences:
                    self._say(f"            {line}")
            else:
                self._say(f"  [ok   ] {item.table}")
        self._say()
        return result

    def _compare_states(self) -> list[TableDrift]:
        """Compare each recorded table state with the live table."""
        from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

        found: list[TableDrift] = []
        for record in self._states.get_all(self._namespace):
            name = record["table_name"]
            try:
                table = self._catalog.load_table(name)
            except (NoSuchTableError, NoSuchNamespaceError):
                found.append(
                    TableDrift(
                        table=name,
                        version=record["version"],
                        recorded_at=record["recorded_at"],
                        missing=True,
                    )
                )
                continue
            differences = diff_descriptions(record["description"], describe_table(table))
            found.append(
                TableDrift(
                    table=name,
                    version=record["version"],
                    recorded_at=record["recorded_at"],
                    differences=tuple(differences),
                )
            )
        return found

    def repair(
        self,
        *,
        release_claims: bool = False,
        checksums: bool = False,
        accept_drift: bool = False,
        versions: Iterable[str | int] | None = None,
        tables: Iterable[str] | None = None,
        dry_run: bool = False,
    ) -> RepairResult:
        """
        Put the history right after a run that died or a file that was
        edited on purpose.

        Nothing is run and no user table is touched; only history rows
        are written.

        Parameters
        ----------
        release_claims : bool, optional
            Release every claim in the namespace. Use it when the run
            that held the claim is no longer alive: a claimed upgrade
            becomes a failed attempt (``migrate`` will run it again, so
            its ``upgrade()`` must be idempotent), a claimed downgrade
            leaves the version applied. If the other run is in fact
            still alive, its result will not be recorded.
        checksums : bool, optional
            For every applied version whose file no longer has the
            recorded checksum, record the file's current checksum, which
            accepts the edit. The migration is not re-run.
        accept_drift : bool, optional
            For every table that :meth:`drift` reports, replace the
            recorded state with the live table's (or drop the record of
            a table that no longer exists), which accepts the change
            made outside the migrations.
        versions : iterable of str or int, optional
            Limit *release_claims* and *checksums* to these versions.
            Default: every version.
        tables : iterable of str, optional
            Limit *accept_drift* to these tables (bare names are
            qualified with the runner's namespace). Default: every
            drifted table.
        dry_run : bool, optional
            Print what would be repaired and return. Nothing is written.

        Returns
        -------
        RepairResult
            The claims released, the checksums re-recorded and the
            tables whose drift was accepted (or, with *dry_run*, the
            ones that would be).

        Raises
        ------
        ValueError
            If none of *release_claims*, *checksums* and *accept_drift*
            is set, or a version in *versions* is malformed.
        FileNotFoundError
            If the migrations directory does not exist.
        RuntimeError
            If a migration file cannot be loaded.
        ConcurrentMigrationError
            If another process changed a version's history while it was
            being repaired.
        """
        if not (release_claims or checksums or accept_drift):
            raise ValueError(
                "repair needs release_claims=True, checksums=True or accept_drift=True"
            )
        only = {normalize_version(v) for v in versions} if versions is not None else None
        all_migs = {m.version: m for m in self._discover()}

        def wanted(version: str) -> bool:
            return only is None or version in only

        def state(record: dict[str, Any], status: str) -> MigrationState:
            return MigrationState(
                version=record["version"],
                description=record["description"] or "",
                status=status,
                recorded_at=record["applied_at"],
                error=record.get("error"),
                file_missing=record["version"] not in all_migs,
                applied_by=record.get("applied_by"),
            )

        released: list[MigrationState] = []
        fixed: list[MigrationState] = []
        verb = "would be" if dry_run else "was"

        if release_claims:
            for record in self._history.get_claims(self._namespace):
                version = record["version"]
                if not wanted(version):
                    continue
                after = "applied" if record.get("operation") == "downgrade" else "failed"
                if dry_run:
                    released.append(state(record, "claimed"))
                elif self._history.release_claim(version, self._namespace):
                    released.append(state(record, after))
                else:
                    continue
                self._say(
                    f"  [released] {version} - claim of "
                    f"{record.get('applied_by') or 'another runner'} "
                    f"({record.get('operation') or 'run'}) {verb} released"
                )

        if checksums:
            for record in self._history.get_all(self._namespace):
                version = record["version"]
                if not wanted(version) or not self._edited(version, record):
                    continue
                if not dry_run:
                    self._history.record_checksum(
                        version, self._namespace, self._checksums[version]
                    )
                fixed.append(state(record, "applied"))
                self._say(f"  [checksum] {version} - checksum {verb} re-recorded from the file")

        accepted: list[str] = []
        if accept_drift:
            from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

            chosen = None
            if tables is not None:
                chosen = {t if "." in t else f"{self._namespace}.{t}" for t in tables}
            for item in self._compare_states():
                if not item.drifted or (chosen is not None and item.table not in chosen):
                    continue
                if not dry_run:
                    try:
                        live = self._catalog.load_table(item.table)
                    except (NoSuchTableError, NoSuchNamespaceError):
                        self._states.forget(self._namespace, item.table)
                    else:
                        self._states.record(
                            self._namespace, item.table, describe_table(live), item.version
                        )
                accepted.append(item.table)
                if dry_run:
                    what = "would be accepted"
                elif item.missing:
                    what = "record dropped (the table is gone)"
                else:
                    what = "live table recorded as the expected state"
                self._say(f"  [drift] {item.table} - {what}")

        if not released and not fixed and not accepted:
            self._say(f"  [{self._namespace}] Nothing to repair.")
        elif dry_run:
            self._say("\n  Nothing was changed.")
        return RepairResult(
            namespace=self._namespace,
            released=tuple(released),
            checksums=tuple(fixed),
            accepted_drift=tuple(accepted),
            dry_run=dry_run,
        )
