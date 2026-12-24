"""Compaction against an S3 API (a moto server; no real bucket is used).

The tables live in a SQLite catalog whose warehouse is an ``s3://``
location served by ``moto`` in a background thread, so PyIceberg's own
``FileIO`` does every read, upload and delete. Skipped when ``moto``
(with its ``server`` extra) is not installed.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import LongType, NestedField, StringType

from iceberg_ops.maintenance import compact_small_files_streaming, remove_orphan_files
from iceberg_ops.maintenance import compaction as compaction_module

boto3 = pytest.importorskip("boto3")
moto_server = pytest.importorskip("moto.server")

_SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=False),
    NestedField(2, "region", StringType(), required=False),
)
_ARROW = pa.schema([pa.field("id", pa.int64()), pa.field("region", pa.string())])
_PREFIX = "_iceberg_ops_compacted_"


@pytest.fixture(scope="module")
def s3_endpoint() -> Iterator[str]:
    """A moto S3 server on a free local port."""
    server = moto_server.ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    _host, port = server.get_host_and_port()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.stop()


@pytest.fixture
def s3(s3_endpoint: str, tmp_path: Path) -> Iterator[tuple[SqlCatalog, Any, str]]:
    """``(catalog, boto3 client, bucket)`` with an ``s3://`` warehouse in a new bucket."""
    bucket = f"lake-{uuid.uuid4().hex[:10]}"
    client = boto3.client(
        "s3",
        endpoint_url=s3_endpoint,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        region_name="us-east-1",
    )
    client.create_bucket(Bucket=bucket)
    catalog = SqlCatalog(
        "s3test",
        uri=f"sqlite:///{(tmp_path / 'catalog.db').as_posix()}",
        warehouse=f"s3://{bucket}/warehouse",
        **{
            "s3.endpoint": s3_endpoint,
            "s3.access-key-id": "testing",
            "s3.secret-access-key": "testing",
            "s3.region": "us-east-1",
        },
    )
    catalog.create_namespace("lake")
    try:
        yield catalog, client, bucket
    finally:
        catalog.close()
        client.close()


def _keys(client: Any, bucket: str) -> list[str]:
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket)
    return [obj["Key"] for page in pages for obj in page.get("Contents", [])]


def _compacted_keys(client: Any, bucket: str) -> list[str]:
    return [key for key in _keys(client, bucket) if key.rsplit("/", 1)[-1].startswith(_PREFIX)]


def _append(table: Any, start: int, count: int, region: str = "eu") -> None:
    table.append(
        pa.table({"id": list(range(start, start + count)), "region": [region] * count}, _ARROW)
    )


def _small_files_table(catalog: SqlCatalog, name: str, appends: int = 6) -> Any:
    table = catalog.create_table(f"lake.{name}", schema=_SCHEMA)
    for index in range(appends):
        _append(table, index * 10, 10)
    return table


def _ids(table: Any) -> list[int]:
    return sorted(table.scan().to_arrow()["id"].to_pylist())


class TestCompactionOnS3:
    def test_small_files_are_rewritten_through_the_file_io(self, s3: Any) -> None:
        catalog, client, bucket = s3
        table = _small_files_table(catalog, "events")
        assert table.location().startswith(f"s3://{bucket}/")
        old_files = set(table.inspect.data_files()["file_path"].to_pylist())
        assert len(old_files) == 6

        result = compact_small_files_streaming(table, min_file_count=3, io_retry_delay=0)

        assert (result.skipped, result.files_before, result.files_after) == (False, 6, 1)
        assert result.files_rewritten == 6
        (new_file,) = table.inspect.data_files()["file_path"].to_pylist()
        assert new_file.startswith(f"{table.location()}/data/{_PREFIX}")
        assert _ids(table) == list(range(60))
        # The object is in the bucket, and a fresh catalog handle reads the table.
        assert [f"s3://{bucket}/{key}" for key in _compacted_keys(client, bucket)] == [new_file]
        assert _ids(catalog.load_table("lake.events")) == list(range(60))
        # Compaction deletes no data file: the old ones stay for time travel.
        remaining = {f"s3://{bucket}/{key}" for key in _keys(client, bucket)}
        assert old_files <= remaining

    def test_partitioned_table_keeps_the_partition_layout(self, s3: Any) -> None:
        catalog, client, bucket = s3
        table = catalog.create_table(
            "lake.by_region",
            schema=_SCHEMA,
            partition_spec=PartitionSpec(
                PartitionField(
                    source_id=2, field_id=1000, transform=IdentityTransform(), name="region"
                )
            ),
        )
        for index in range(4):
            _append(table, index * 10, 10, region="eu/west")
        _append(table, 100, 5, region="us")

        result = compact_small_files_streaming(table, min_file_count=3, io_retry_delay=0)

        assert result.files_rewritten == 4
        assert result.files_after == 2
        (key,) = _compacted_keys(client, bucket)
        # The value is escaped the way PyIceberg escapes it: one key segment.
        assert "/data/region=eu%2Fwest/" in key
        assert _ids(table) == [*range(40), *range(100, 105)]

    def test_dry_run_uploads_nothing(self, s3: Any) -> None:
        catalog, client, bucket = s3
        table = _small_files_table(catalog, "dry")
        before = _keys(client, bucket)
        result = compact_small_files_streaming(table, min_file_count=3, dry_run=True)
        assert result.files_rewritten == 6
        assert result.files_after == 6
        assert _keys(client, bucket) == before

    def test_throttled_upload_is_retried(self, s3: Any, monkeypatch: pytest.MonkeyPatch) -> None:
        catalog, client, bucket = s3
        table = _small_files_table(catalog, "throttled")
        real_upload = compaction_module._upload_parquet
        attempts: list[str] = []
        waits: list[float] = []

        def slow_down_twice(io: Any, uri: str, arrow: pa.Table) -> None:
            attempts.append(uri)
            if len(attempts) <= 2:
                raise OSError("When uploading: AWS Error SLOW_DOWN (HTTP status 503)")
            real_upload(io, uri, arrow)

        monkeypatch.setattr(compaction_module, "_upload_parquet", slow_down_twice)
        monkeypatch.setattr(compaction_module.time, "sleep", waits.append)

        result = compact_small_files_streaming(table, min_file_count=3, io_retry_delay=0.5)

        assert result.files_after == 1
        assert len(attempts) == 3
        assert len(set(attempts)) == 1
        assert waits == [0.5, 1.0]
        assert len(_compacted_keys(client, bucket)) == 1
        assert _ids(table) == list(range(60))

    def test_failed_upload_leaves_table_and_bucket_unchanged(
        self, s3: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        catalog, client, bucket = s3
        table = catalog.create_table(
            "lake.two_parts",
            schema=_SCHEMA,
            partition_spec=PartitionSpec(
                PartitionField(
                    source_id=2, field_id=1000, transform=IdentityTransform(), name="region"
                )
            ),
        )
        for index in range(3):
            _append(table, index * 10, 10, region="eu")
            _append(table, 100 + index * 10, 10, region="us")
        snapshot_before = table.current_snapshot().snapshot_id
        real_upload = compaction_module._upload_parquet
        uploads: list[str] = []

        def fail_after_first(io: Any, uri: str, arrow: pa.Table) -> None:
            if uploads:
                raise OSError("When uploading: AWS Error SLOW_DOWN (HTTP status 503)")
            uploads.append(uri)
            real_upload(io, uri, arrow)

        monkeypatch.setattr(compaction_module, "_upload_parquet", fail_after_first)

        with pytest.raises(OSError, match="SLOW_DOWN"):
            compact_small_files_streaming(table, min_file_count=3, io_retries=2, io_retry_delay=0)

        # The first partition's file was uploaded, then removed again.
        assert len(uploads) == 1
        assert _compacted_keys(client, bucket) == []
        table.refresh()
        assert table.current_snapshot().snapshot_id == snapshot_before
        assert len(_ids(table)) == 60

    def test_negative_retry_settings_are_refused(self, s3: Any) -> None:
        catalog, _client, _bucket = s3
        table = _small_files_table(catalog, "args", appends=1)
        with pytest.raises(ValueError, match="io_retries"):
            compact_small_files_streaming(table, io_retries=-1)
        with pytest.raises(ValueError, match="io_retry_delay"):
            compact_small_files_streaming(table, io_retry_delay=-0.1)


class TestOrphanCleanupOnS3:
    def test_remote_table_is_refused_before_anything_is_deleted(self, s3: Any) -> None:
        catalog, client, bucket = s3
        table = _small_files_table(catalog, "orphans", appends=2)
        client.put_object(
            Bucket=bucket, Key="warehouse/lake/orphans/data/stray.parquet", Body=b"x"
        )
        before = _keys(client, bucket)
        with pytest.raises(NotImplementedError, match="local filesystem only") as excinfo:
            remove_orphan_files(table, older_than_hours=0, dry_run=False)
        assert "s3://" in str(excinfo.value)
        assert "Nothing was listed or deleted" in str(excinfo.value)
        assert _keys(client, bucket) == before


class TestRetries:
    def test_wait_doubles_and_is_capped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        waits: list[float] = []
        monkeypatch.setattr(compaction_module.time, "sleep", waits.append)
        calls = {"n": 0}

        def action() -> str:
            calls["n"] += 1
            if calls["n"] <= 4:
                raise OSError("AWS Error SLOW_DOWN")
            return "done"

        assert (
            compaction_module._with_retries(action, what="upload", retries=5, delay=20.0) == "done"
        )
        assert waits == [20.0, 40.0, 60.0, 60.0]

    def test_gives_up_after_the_last_retry(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(compaction_module.time, "sleep", lambda _seconds: None)
        calls = {"n": 0}

        def action() -> None:
            calls["n"] += 1
            raise OSError("AWS Error SLOW_DOWN")

        with pytest.raises(OSError, match="SLOW_DOWN"):
            compaction_module._with_retries(action, what="upload", retries=2, delay=0)
        assert calls["n"] == 3

    @pytest.mark.parametrize("error", [PermissionError("denied"), FileNotFoundError("gone")])
    def test_permanent_errors_are_not_retried(self, error: OSError) -> None:
        calls = {"n": 0}

        def action() -> None:
            calls["n"] += 1
            raise error

        with pytest.raises(type(error)):
            compaction_module._with_retries(action, what="upload", retries=5, delay=0)
        assert calls["n"] == 1
