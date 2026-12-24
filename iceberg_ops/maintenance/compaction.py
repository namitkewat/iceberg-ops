"""
iceberg_ops.maintenance.compaction
==================================
Rewrite small data files into larger ones to improve query performance.

Public API
----------
``compact_small_files_streaming(table, *, target_size_mb=512, ...)``
    Partition-aware compaction for Identity-partitioned (or
    unpartitioned) tables. Reads each qualifying partition via
    :meth:`Table.scan().to_arrow_batch_reader`, writes pre-staged
    Parquet files of roughly ``target_size_mb``, then swaps them in
    with a single PyIceberg transaction.

Memory
------
PyIceberg's batch reader decodes whole files before yielding batches
(apache/iceberg-python#2407, apache/iceberg-python#4028), so peak
memory grows with the number and size of files per partition. It is
not bounded by ``target_size_mb``.

Scope
-----
A basic helper for self-managed tables. On the local filesystem
(``file://`` URIs and plain paths, including Windows drive-letter
paths) the compacted files are written with the operating system's
file calls. On any other location (``s3://`` and the other schemes the
table's ``FileIO`` can write) they are uploaded through
``table.io``, one file at a time, and a failed upload or delete is
retried with exponential backoff. Remote compaction is tested against
the S3 API only. Delete files and v3 deletion vectors are out of scope.

Object stores
-------------
* The swap is still one catalog commit; nothing relies on conditional
  writes of the object store. Compacted files get unique names, so an
  upload never overwrites an existing object.
* Uploads are sequential. PyIceberg reads the source files with its
  own thread pool; set ``PYICEBERG_MAX_WORKERS`` (or ``max-workers`` in
  ``.pyiceberg.yaml``) to a small number on a store that throttles
  parallel requests (``503 SlowDown``).
* The old data files stay in the bucket until their snapshots are
  expired and the files are removed; compaction never deletes a data
  file the table references.
"""

from __future__ import annotations

import logging
import os
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote_plus, urlparse

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.expressions import AlwaysTrue, And, BooleanExpression, EqualTo, IsNull
from pyiceberg.io import FileIO
from pyiceberg.table import Table
from pyiceberg.transforms import IdentityTransform

logger = logging.getLogger(__name__)


@dataclass
class CompactionResult:
    """
    Result of a compaction operation.

    Attributes
    ----------
    files_before : int
        Total data files before compaction.
    files_after : int
        Total data files after compaction.
    bytes_before : int
        Total bytes across all data files before compaction.
    bytes_after : int
        Total bytes across all data files after compaction.
    files_rewritten : int
        Number of small files that were (or would be) rewritten.
    skipped : bool
        True if compaction was skipped (no partition met the
        ``min_file_count`` threshold).
    """

    files_before: int
    files_after: int
    bytes_before: int
    bytes_after: int
    files_rewritten: int
    skipped: bool = False


def _iter_file_records(
    table: Table,
    batch_size: int = 10_000,
) -> Iterator[dict[str, Any]]:
    """
    Stream ``{path, size_bytes, record_count, partition, spec_id}``
    records for each data file.

    Iterates ``table.inspect.data_files()`` via
    ``to_batches(max_chunksize=batch_size)``. Delete files are not
    listed. ``inspect.data_files()`` itself builds one Python dict per
    file, so memory still grows with the file count; this iterator only
    avoids a second full copy.

    The caller is responsible for ``table.refresh()`` before calling
    this helper - the iterator is otherwise pure.

    Parameters
    ----------
    table : Table
        The Iceberg table to inspect.
    batch_size : int, optional
        Maximum number of file rows per Arrow ``RecordBatch``. Default
        ``10_000``.

    Yields
    ------
    dict
        ``{"path": str, "size_bytes": int, "record_count": int,
        "partition": dict, "spec_id": int}`` for each data file in the
        current snapshot. ``partition`` is the struct of partition
        values for the file (empty dict for unpartitioned tables).
    """
    files_arrow = table.inspect.data_files()
    for batch in files_arrow.to_batches(max_chunksize=batch_size):
        paths = batch.column("file_path")
        sizes = batch.column("file_size_in_bytes")
        counts = batch.column("record_count")
        partitions = batch.column("partition")
        spec_ids = batch.column("spec_id")
        for i in range(batch.num_rows):
            yield {
                "path": paths[i].as_py(),
                "size_bytes": sizes[i].as_py(),
                "record_count": counts[i].as_py(),
                "partition": partitions[i].as_py() or {},
                "spec_id": spec_ids[i].as_py(),
            }


def _is_drive_path(location: str) -> bool:
    """True if *location* is a local path with a drive (Windows only).

    ``urlparse`` reads the drive letter of a path like ``C:/wh/t`` as
    the scheme ``c``; PyIceberg treats such locations as local files.
    """
    return bool(os.path.splitdrive(location)[0])


def _file_uri_to_local_path(uri: str) -> str:
    """Convert a ``file://`` URI or a local path to a local filesystem path.

    Mirrors the helper in :mod:`iceberg_ops.maintenance.orphans` - kept
    private here to avoid cross-module imports inside ``maintenance/``.
    """
    if _is_drive_path(uri):
        return os.path.normpath(uri)
    parsed = urlparse(uri)
    if parsed.scheme == "file":
        path = (parsed.netloc + parsed.path) if parsed.netloc else parsed.path
        if os.name == "nt" and path.startswith("/") and len(path) > 2 and path[2] == ":":
            path = path[1:]
        return os.path.normpath(path)
    return uri


def _partition_key(partition: dict) -> tuple[tuple[str, object], ...]:
    """Hashable key for a partition value dict. Empty for unpartitioned."""
    return tuple(sorted(partition.items()))


def _partition_predicate(
    partition: dict,
    spec_fields,
    schema,
) -> BooleanExpression:
    """Build a row filter that matches exactly one partition.

    Only Identity-transformed partition fields are supported - for
    those, the partition struct value equals the source column value.
    Non-identity transforms (Bucket / Truncate / Year / etc.) cannot be
    inverted to a row predicate without scanning all data, so partitions
    using those transforms are skipped by the caller.

    Parameters
    ----------
    partition : dict
        Partition struct value, e.g. ``{"region": "eu", "year": 2024}``.
    spec_fields : list[PartitionField]
        ``table.spec().fields`` - used to look up source column names.
    schema : Schema
        ``table.schema()`` - used to resolve ``source_id`` to column
        name.

    Returns
    -------
    BooleanExpression
        A predicate over source columns. ``AlwaysTrue`` for empty
        partition (unpartitioned table).
    """
    if not partition:
        return AlwaysTrue()

    # Map partition spec field name -> source column name (Identity only).
    source_by_spec_name: dict[str, str] = {}
    for f in spec_fields:
        if isinstance(f.transform, IdentityTransform):
            source_by_spec_name[f.name] = schema.find_field(f.source_id).name

    clauses: list[BooleanExpression] = []
    for spec_name, value in partition.items():
        if spec_name not in source_by_spec_name:
            # Caller should have filtered this out. Raise rather than
            # silently dropping to a broader predicate that might delete
            # more than intended.
            raise ValueError(
                f"Cannot build row filter for partition field {spec_name!r}: "
                "non-Identity transforms not yet supported in streaming compaction."
            )
        col = source_by_spec_name[spec_name]
        # PyIceberg's stub for IsNull / EqualTo is narrower than the
        # runtime signature - both accept ``str`` for the term at runtime.
        if value is None:
            clauses.append(IsNull(col))  # type: ignore[arg-type, misc]
        else:
            clauses.append(EqualTo(col, value))  # type: ignore[arg-type, misc, call-arg]

    expr = clauses[0]
    for c in clauses[1:]:
        expr = And(expr, c)
    return expr


def _partition_dir_segment(partition: dict, spec_fields) -> str:
    """Derive the on-disk subdirectory for a partition value.

    For an Identity-transformed partition ``{"region": "eu"}`` this
    returns ``"region=eu"``. Multiple Identity fields produce
    ``"a=1/b=2"``. Returns ``""`` for unpartitioned.

    Names and values are escaped with ``quote_plus(..., safe="")`` the
    way PyIceberg's ``PartitionSpec.partition_to_path`` escapes them,
    so a value such as ``"../x"`` or ``"a#b"`` stays one literal path
    segment (``region=..%2Fx``, ``region=a%23b``). ``None`` is written
    as ``null``.
    """
    if not partition:
        return ""
    parts: list[str] = []
    for f in spec_fields:
        if not isinstance(f.transform, IdentityTransform):
            continue
        if f.name in partition:
            v = partition[f.name]
            value = "null" if v is None else str(v)
            parts.append(f"{quote_plus(f.name, safe='')}={quote_plus(value, safe='')}")
    return "/".join(parts)


def _has_only_identity_transforms(partition: dict, spec_fields) -> bool:
    """True iff every spec field referenced by *partition* is Identity."""
    spec_by_name = {f.name: f for f in spec_fields}
    for name in partition:
        spec_field = spec_by_name.get(name)
        if spec_field is None or not isinstance(spec_field.transform, IdentityTransform):
            return False
    return True


def _flush_buffer(
    buffer: list[pa.RecordBatch],
    *,
    output_path: str,
    sort_keys: list[tuple[str, str]] | None,
) -> int:
    """Write *buffer* to *output_path* as a single Parquet file.

    Returns the number of rows written. Resetting the caller's buffer
    via ``buffer.clear()`` is the caller's responsibility.
    """
    table = pa.Table.from_batches(buffer)
    if sort_keys:
        table = table.sort_by(sort_keys)
    pq.write_table(table, output_path)
    return int(table.num_rows)


def _is_local_location(location: str) -> bool:
    """Whether *location* is on the local filesystem (a path or a ``file://`` URI)."""
    return _is_drive_path(location) or urlparse(location).scheme in ("", "file")


# Storage errors a retry cannot fix.
_NOT_TRANSIENT = (FileNotFoundError, PermissionError, IsADirectoryError, NotADirectoryError)

# Longest wait between two attempts of one storage call.
_MAX_RETRY_DELAY_SECONDS = 60.0


def _with_retries[T](action: Callable[[], T], *, what: str, retries: int, delay: float) -> T:
    """Run *action*; retry a failed storage call with exponential backoff.

    Object stores answer overload with errors such as ``503 SlowDown``,
    which reach Python as :class:`OSError`. The wait doubles after each
    failed attempt (*delay*, ``2 * delay``, ...) up to one minute. A
    missing file or a permission error is raised at once.

    Parameters
    ----------
    action : callable
        The storage call. It must be safe to run again after a failure.
    what : str
        Description for the log line.
    retries : int
        Retries after the first attempt.
    delay : float
        Seconds to wait before the first retry.

    Returns
    -------
    object
        Whatever *action* returns.

    Raises
    ------
    OSError
        The last error, once the retries are used up.
    """
    attempt = 0
    while True:
        try:
            return action()
        except _NOT_TRANSIENT:
            raise
        except OSError as exc:
            if attempt >= retries:
                raise
            wait = min(delay * (2**attempt), _MAX_RETRY_DELAY_SECONDS)
            attempt += 1
            logger.warning(
                "%s failed (%s); retry %d of %d in %.1f s.", what, exc, attempt, retries, wait
            )
            time.sleep(wait)


def _upload_parquet(io: FileIO, uri: str, table: pa.Table) -> None:
    """Write *table* to *uri* as one Parquet object through *io*.

    The object appears when the stream closes. ``overwrite=True`` skips
    the existence check: the names are unique, and a retried upload
    must be able to replace what a failed attempt left.
    """
    with io.new_output(uri).create(overwrite=True) as stream:
        pq.write_table(table, stream)


def _stage_buffer(
    buffer: list[pa.RecordBatch],
    *,
    sort_keys: list[tuple[str, str]] | None,
    local_path: str | None,
    uri: str,
    io: FileIO,
    retries: int,
    delay: float,
) -> None:
    """Write *buffer* as one staged Parquet file.

    With *local_path* the file is written there; otherwise it is
    uploaded to *uri* through *io*, with retries.
    """
    if local_path is not None:
        _flush_buffer(buffer, output_path=local_path, sort_keys=sort_keys)
        return
    table = pa.Table.from_batches(buffer)
    if sort_keys:
        table = table.sort_by(sort_keys)
    _with_retries(
        lambda: _upload_parquet(io, uri, table),
        what=f"Upload of {uri}",
        retries=retries,
        delay=delay,
    )


_COMPACTED_PREFIX = "_iceberg_ops_compacted_"


def _is_compaction_output(path: str) -> bool:
    """Whether *path* names a data file an earlier compaction wrote."""
    return path.replace(chr(92), "/").rsplit("/", 1)[-1].startswith(_COMPACTED_PREFIX)


def _remove_staged_files(paths: list[str]) -> None:
    """Best-effort removal of staged Parquet files that were never committed."""
    for p in paths:
        try:
            os.remove(p)
        except OSError as exc:
            logger.debug("Failed to clean up staged file %s: %s", p, exc)


def _remove_staged_objects(io: FileIO, uris: list[str], *, retries: int, delay: float) -> None:
    """Best-effort removal of staged objects that were never committed.

    An object that cannot be removed is logged and left; it is not
    referenced by the table.
    """
    for uri in uris:
        try:
            _with_retries(
                lambda uri=uri: io.delete(uri),  # type: ignore[misc]
                what=f"Delete of {uri}",
                retries=retries,
                delay=delay,
            )
        except FileNotFoundError:
            continue  # the upload never produced the object
        except Exception as exc:
            logger.warning(
                "Could not remove staged file %s (%s); it is not referenced by the table.",
                uri,
                exc,
            )


def compact_small_files_streaming(
    table: Table,
    *,
    target_size_mb: int = 512,
    min_file_count: int = 5,
    max_table_size_bytes: int | None = None,
    sort_by_iceberg_order: bool = True,
    dry_run: bool = False,
    io_retries: int = 5,
    io_retry_delay: float = 1.0,
) -> CompactionResult:
    """
    Partition-aware compaction of small data files.

    Reads each qualifying partition through a PyArrow
    ``RecordBatchReader``, writes pre-staged Parquet files (one per
    ``target_size_mb`` of in-memory Arrow data, so usually smaller than
    that on disk once compressed), then swaps them in with a single
    PyIceberg transaction. On a local table the files are written to
    disk; on any other location (``s3://`` ...) they are uploaded
    through ``table.io``, one at a time.

    Algorithm
    ---------
    1. Read ``inspect.data_files()`` to collect, per partition, the
       list of small files (size < ``target_size_mb``) and total bytes.
    2. For each partition with at least ``min_file_count`` small files
       that an earlier compaction did not write (its own output files
       are usually below ``target_size_mb`` on disk; counting them
       would rewrite the partition again on every run):

       a. Open ``table.scan(row_filter=<partition predicate>)
          .to_arrow_batch_reader()``.
       b. Buffer batches until ``buffer.nbytes >= target_size_mb``.
       c. (Optional) Pre-sort the buffer via ``table.sort_order()`` if
          ``sort_by_iceberg_order=True`` and the table has a sort
          order.
       d. Flush each full buffer to a NEW Parquet file at
          ``<table.location>/data/<partition_dir>/_iceberg_ops_compacted_<uuid>_<seq>.parquet``.
          ``<partition_dir>`` escapes names and values the way
          PyIceberg does (``region=a%2Fb``), so every staged file
          stays under ``<table.location>/data``.

    3. **Swap** - build one PyIceberg transaction: for each touched
       partition, ``tx.overwrite(empty_df, overwrite_filter=<partition
       predicate>)`` removes the old files; ``tx.add_files(<staged
       URIs>)`` registers the new ones; then commit. The commit writes
       ``2N + 1`` snapshots for ``N`` touched partitions (a delete and
       an empty append per partition, then one append), which
       incremental readers see as new data.

    Failure outcomes
    ----------------
    * Staging or transaction building fails: nothing was committed;
      the staged files are deleted and the error is re-raised.
    * The catalog rejects the commit (``CommitFailedException`` or
      ``ValidationException``): nothing was committed; the staged
      files are deleted and the error is re-raised.
    * Any other commit error (for example ``CommitStateUnknownException``
      or a timeout): the commit may have landed, so the staged files
      are kept, an error is logged, and the error is re-raised. Refresh
      the table and verify; if the commit did not land,
      :func:`~iceberg_ops.maintenance.remove_orphan_files` reclaims the
      files once they are older than its ``older_than_hours``.

    Parameters
    ----------
    table : Table
        The Iceberg table to compact.
    target_size_mb : int, optional
        Files smaller than this are considered "small". Each compacted
        Parquet buffer also caps at this size in memory. Default
        ``512``.
    min_file_count : int, optional
        A partition is only compacted when it has at least this many
        small files. Default ``5``.
    max_table_size_bytes : int or None, optional
        Refuse to run when the total data-file size exceeds this value.
        Default ``None`` (no limit). Useful as a guard in scheduled jobs
        that touch unfamiliar tables.
    sort_by_iceberg_order : bool, optional
        If True (default), pre-sort each output buffer by the table's
        sort order before writing - matches the behaviour S3 Tables
        and Snowflake apply automatically.
    dry_run : bool, optional
        If True, report what would happen without writing or
        committing. Default ``False``.
    io_retries : int, optional
        For a table that is not on the local filesystem: how often a
        failed upload or delete of a staged file is tried again.
        Default ``5``.
    io_retry_delay : float, optional
        Seconds to wait before the first retry; the wait doubles after
        each failed attempt, up to one minute. Default ``1.0``.

    Returns
    -------
    CompactionResult
        Statistics about the compaction.

    Raises
    ------
    ValueError
        If ``target_size_mb`` is not positive, ``io_retries`` or
        ``io_retry_delay`` is negative, or a staging directory would
        resolve outside ``<table.location>/data`` (staged files are
        removed).
    RuntimeError
        If ``max_table_size_bytes`` is set and exceeded.
    NotImplementedError
        If the table has delete files or deletion vectors.
    OSError
        If an upload to object storage still fails after
        ``io_retries`` retries (staged files are removed).
    pyiceberg.exceptions.CommitFailedException
        If the catalog rejects the commit (staged files are removed).
    pyiceberg.exceptions.ValidationException
        If a concurrent commit added files to a partition being
        compacted (staged files are removed).

    Notes
    -----
    Only Identity-transformed partition fields are supported.
    Partitions using Bucket / Truncate / Year / Month / Day / Hour
    transforms are skipped (with a warning log) because their partition
    struct values cannot be inverted to a row predicate without
    scanning all data. Qualifying partitions are rewritten whole, and
    output files use PyArrow's default codec rather than the table's
    configured codec. A concurrent append to a partition being
    compacted fails the run with ``ValidationException`` and the staged
    files are removed. PyIceberg retries the commit after appends to
    other partitions; those appends are preserved and counted in
    ``files_after``. Delete files and v3 deletion vectors are out of
    scope.

    Peak memory is not bounded by ``target_size_mb``: PyIceberg's batch
    reader decodes whole source files (apache/iceberg-python#2407), so
    memory grows with the number and size of files per partition.

    On object storage the swap is still one catalog commit, and the
    compacted files get unique names, so nothing depends on conditional
    writes. Uploads are sequential; PyIceberg reads the source files
    with its own thread pool, which ``PYICEBERG_MAX_WORKERS`` limits on
    a store that throttles parallel requests. Remote compaction is
    tested against the S3 API only.
    """
    if target_size_mb <= 0:
        raise ValueError(f"target_size_mb must be positive, got {target_size_mb!r}")
    if io_retries < 0:
        raise ValueError(f"io_retries must be >= 0, got {io_retries!r}")
    if io_retry_delay < 0:
        raise ValueError(f"io_retry_delay must be >= 0, got {io_retry_delay!r}")

    table.refresh()

    location = table.location()
    remote = not _is_local_location(location)
    io = table.io

    delete_files = table.inspect.delete_files().num_rows
    if delete_files:
        # The rewrite reads rows with the deletes applied but leaves the
        # delete files in the table, where they would be counted and
        # applied again. Refuse instead of producing that state.
        raise NotImplementedError(
            f"Streaming compaction does not support tables with delete files or "
            f"deletion vectors; '{'.'.join(table.name())}' has {delete_files}. "
            "Compact it with an engine that rewrites delete files."
        )

    threshold_bytes = target_size_mb * 1024 * 1024
    spec_fields = list(table.spec().fields)
    schema = table.schema()
    sort_order_fields = list(table.sort_order().fields)

    sort_keys: list[tuple[str, str]] | None = None
    if sort_by_iceberg_order and sort_order_fields:
        sort_keys = []
        for f in sort_order_fields:
            col_name = schema.find_field(f.source_id).name
            direction = "ascending" if f.direction.name == "ASC" else "descending"
            sort_keys.append((col_name, direction))

    # Pass 1: stream the inspect tables, group small files by partition.
    total_files = 0
    total_bytes = 0
    small_files_by_partition: dict[tuple[tuple[str, object], ...], list[dict[str, object]]] = {}

    # Small files an earlier compaction did not write, per partition.
    new_small_files: dict[tuple[tuple[str, object], ...], int] = {}

    for rec in _iter_file_records(table):
        total_files += 1
        size = int(rec["size_bytes"])  # type: ignore[arg-type]
        total_bytes += size
        if size < threshold_bytes:
            partition = rec["partition"] or {}
            key = _partition_key(partition)  # type: ignore[arg-type]
            small_files_by_partition.setdefault(key, []).append(rec)
            if not _is_compaction_output(str(rec["path"])):
                new_small_files[key] = new_small_files.get(key, 0) + 1

    qualifying: list[tuple[tuple[tuple[str, object], ...], list[dict[str, object]]]] = []
    for key, files in small_files_by_partition.items():
        if new_small_files.get(key, 0) < min_file_count:
            continue
        # All Identity? (skip non-identity for now.)
        sample_partition = files[0]["partition"] or {}
        if not _has_only_identity_transforms(sample_partition, spec_fields):  # type: ignore[arg-type]
            logger.warning(
                "Skipping partition %s in '%s': non-Identity transforms not yet "
                "supported in streaming compaction.",
                sample_partition,
                table.name(),
            )
            continue
        qualifying.append((key, files))

    files_rewritten = sum(len(f) for _, f in qualifying)

    if not qualifying:
        logger.info(
            "Streaming compaction skipped for '%s': no partition met min_file_count=%d.",
            table.name(),
            min_file_count,
        )
        return CompactionResult(
            files_before=total_files,
            files_after=total_files,
            bytes_before=total_bytes,
            bytes_after=total_bytes,
            files_rewritten=0,
            skipped=True,
        )

    if dry_run:
        logger.info(
            "Streaming compaction dry-run for '%s': would rewrite %d small files "
            "across %d partition(s).",
            table.name(),
            files_rewritten,
            len(qualifying),
        )
        return CompactionResult(
            files_before=total_files,
            files_after=total_files,
            bytes_before=total_bytes,
            bytes_after=total_bytes,
            files_rewritten=files_rewritten,
            skipped=False,
        )

    if max_table_size_bytes is not None and total_bytes > max_table_size_bytes:
        raise RuntimeError(
            f"compact_small_files_streaming refuses to run on a "
            f"{total_bytes / 1024**3:.1f} GB table "
            f"(limit: {max_table_size_bytes / 1024**3:.1f} GB). "
            "Pass max_table_size_bytes=None to disable the guard."
        )

    # Stage Parquet files. Track them so we can clean up on failure.
    job_uuid = uuid.uuid4().hex[:12]
    table_root_local = "" if remote else _file_uri_to_local_path(location)
    data_root_real = "" if remote else os.path.realpath(os.path.join(table_root_local, "data"))
    base_uri = location.rstrip("/")
    staged_local_paths: list[str] = []
    staged_uris: list[str] = []
    overwrite_filters: list[BooleanExpression] = []

    def remove_staged() -> None:
        if remote:
            _remove_staged_objects(io, staged_uris, retries=io_retries, delay=io_retry_delay)
        else:
            _remove_staged_files(staged_local_paths)

    def stage(
        batches: list[pa.RecordBatch], suffix: str, local_dir: str | None, uri_dir: str
    ) -> None:
        fname = f"{_COMPACTED_PREFIX}{suffix}.parquet"
        local_path = os.path.join(local_dir, fname) if local_dir is not None else None
        # Recorded before the write, so a file that a failed write
        # leaves behind is cleaned up too.
        if local_path is not None:
            staged_local_paths.append(local_path)
        staged_uris.append(f"{uri_dir}/{fname}")
        _stage_buffer(
            batches,
            sort_keys=sort_keys,
            local_path=local_path,
            uri=staged_uris[-1],
            io=io,
            retries=io_retries,
            delay=io_retry_delay,
        )

    try:
        for part_idx, (_key, _files) in enumerate(qualifying):
            sample_partition = _files[0]["partition"] or {}
            partition_filter = _partition_predicate(
                sample_partition,  # type: ignore[arg-type]
                spec_fields,
                schema,
            )
            overwrite_filters.append(partition_filter)
            partition_dir = _partition_dir_segment(sample_partition, spec_fields)  # type: ignore[arg-type]

            # An object key has no links to follow, and every segment of
            # partition_dir is escaped, so a remote key stays under
            # <location>/data. A local directory is checked for escapes.
            local_dir: str | None = None
            if not remote:
                local_dir = (
                    os.path.join(table_root_local, "data", *partition_dir.split("/"))
                    if partition_dir
                    else os.path.join(table_root_local, "data")
                )
                try:
                    inside = (
                        os.path.commonpath([data_root_real, os.path.realpath(local_dir)])
                        == data_root_real
                    )
                except ValueError:  # different drives on Windows
                    inside = False
                if not inside:
                    raise ValueError(
                        f"Refusing to stage compacted files for partition "
                        f"{sample_partition!r}: the staging directory resolves outside "
                        "the table's data directory."
                    )
                os.makedirs(local_dir, exist_ok=True)
            uri_dir = f"{base_uri}/data/{partition_dir}" if partition_dir else f"{base_uri}/data"

            reader = table.scan(row_filter=partition_filter).to_arrow_batch_reader()

            buffer: list[pa.RecordBatch] = []
            buffer_bytes = 0
            seq = 0

            for batch in reader:
                buffer.append(batch)
                buffer_bytes += batch.nbytes
                if buffer_bytes >= threshold_bytes:
                    stage(buffer, f"{job_uuid}_{part_idx}_{seq}", local_dir, uri_dir)
                    buffer.clear()
                    buffer_bytes = 0
                    seq += 1

            if buffer:
                stage(buffer, f"{job_uuid}_{part_idx}_{seq}", local_dir, uri_dir)

        if not staged_uris:
            # Edge case: every qualifying partition was empty after the
            # row filter (shouldn't happen if inspect.files() shows
            # them, but be safe). Treat as no-op skip.
            logger.info(
                "Streaming compaction for '%s': qualifying partitions yielded "
                "no rows; nothing to commit.",
                table.name(),
            )
            return CompactionResult(
                files_before=total_files,
                files_after=total_files,
                bytes_before=total_bytes,
                bytes_after=total_bytes,
                files_rewritten=0,
                skipped=True,
            )

        # Build the swap transaction. Nothing is committed until
        # commit_transaction() below.
        empty_df = schema.as_arrow().empty_table()
        tx = table.transaction()
        for predicate in overwrite_filters:
            tx.overwrite(empty_df, overwrite_filter=predicate)
        tx.add_files(staged_uris)

    except Exception:
        # Nothing was committed, so the staged files are unreferenced.
        remove_staged()
        raise

    try:
        tx.commit_transaction()
    except (CommitFailedException, ValidationException):
        # The catalog definitively rejected the commit.
        remove_staged()
        raise
    except Exception:
        # Unknown outcome (e.g. CommitStateUnknownException, timeout):
        # the commit may have landed and may reference the staged files,
        # so deleting them could make the table unreadable.
        logger.error(
            "Commit state unknown for '%s'; kept %d staged file(s) because the "
            "commit may have landed. Refresh and verify; if it did not land, "
            "remove_orphan_files reclaims them after older_than_hours.",
            table.name(),
            len(staged_uris),
        )
        raise

    table.refresh()

    new_total_files = 0
    new_total_bytes = 0
    for rec in _iter_file_records(table):
        new_total_files += 1
        new_total_bytes += int(rec["size_bytes"])  # type: ignore[arg-type]

    logger.info(
        "Streaming compaction for '%s': %d files (%d bytes) -> %d files (%d bytes); "
        "rewrote %d small file(s) across %d partition(s).",
        table.name(),
        total_files,
        total_bytes,
        new_total_files,
        new_total_bytes,
        files_rewritten,
        len(qualifying),
    )

    return CompactionResult(
        files_before=total_files,
        files_after=new_total_files,
        bytes_before=total_bytes,
        bytes_after=new_total_bytes,
        files_rewritten=files_rewritten,
    )
