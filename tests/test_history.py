"""Tests for iceberg_ops.history.MigrationHistory."""

from __future__ import annotations

import datetime
import threading
import time
import types
import warnings

import pyarrow as pa
import pytest
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError

from iceberg_ops.core.utils import create_arrow_table
from iceberg_ops.history import (
    APPLIED_BY_ENV,
    DEFAULT_META_NAMESPACE,
    HISTORY_FORMAT,
    HISTORY_FORMAT_PROPERTY,
    ConcurrentMigrationError,
    HistoryFormatError,
    MigrationHistory,
    default_applied_by,
)

HISTORY_ID = f"{DEFAULT_META_NAMESPACE}.migration_history"


def _raw_rows(h: MigrationHistory) -> list[tuple[str, str, str]]:
    """Every physical row in the history table as (version, namespace, status)."""
    tbl = h._load()
    assert tbl is not None
    tbl.refresh()
    return sorted(
        (r["version"], r["namespace"], r["status"]) for r in tbl.scan().to_arrow().to_pylist()
    )


def _two_loaded_handles(catalog) -> tuple[MigrationHistory, MigrationHistory]:
    """Two handles on one catalog, both having read the (existing) history table."""
    h1 = MigrationHistory(catalog)
    h1._load_or_create()
    h2 = MigrationHistory(catalog)
    h1.get_all("s")
    h2.get_all("s")
    return h1, h2


class TestBootstrap:
    def test_first_write_creates_table(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_applied("0001", "sales", "create orders")
        tbl = memory_catalog.load_table(HISTORY_ID)
        names = {f.name for f in tbl.schema().fields}
        assert {
            "version",
            "namespace",
            "description",
            "applied_at",
            "status",
            "error",
        } <= names
        assert h.get_applied_versions("sales") == {"0001"}

    def test_reads_do_not_create_table(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        assert h.get_all("x") == []
        assert h.get_applied_versions("x") == set()
        assert memory_catalog.list_namespaces() == []

    def test_idempotent_bootstrap(self, memory_catalog) -> None:
        MigrationHistory(memory_catalog).record_applied("0001", "a", "x")
        # A second instance reuses the existing table.
        h2 = MigrationHistory(memory_catalog)
        assert h2.get_applied_versions("a") == {"0001"}
        h2.record_applied("0002", "a", "y")
        assert h2.get_applied_versions("a") == {"0001", "0002"}

    def test_custom_meta_namespace(self, memory_catalog) -> None:
        MigrationHistory(memory_catalog, meta_namespace="_custom_ops").record_applied(
            "0001", "a", "x"
        )
        tbl = memory_catalog.load_table("_custom_ops.migration_history")
        assert tbl is not None

    def test_key_columns_keep_full_metrics(self, memory_catalog) -> None:
        MigrationHistory(memory_catalog).record_applied("0001", "a", "x")
        props = memory_catalog.load_table(HISTORY_ID).properties
        assert props["write.metadata.metrics.column.version"] == "full"
        assert props["write.metadata.metrics.column.namespace"] == "full"

    def test_commit_retry_budget_raised(self, memory_catalog) -> None:
        MigrationHistory(memory_catalog).record_applied("0001", "a", "x")
        props = memory_catalog.load_table(HISTORY_ID).properties
        assert props["commit.retry.num-retries"] == "20"
        assert props["commit.retry.max-wait-ms"] == "5000"

    def test_create_race_loads_existing_table(
        self,
        sqlite_catalog,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Another process creates the table between our load and create."""
        MigrationHistory(sqlite_catalog).record_applied("0001", "other", "x")
        real_load = sqlite_catalog.load_table
        calls = {"n": 0}

        def flaky_load(identifier):
            calls["n"] += 1
            if calls["n"] == 1:
                raise NoSuchTableError(identifier)
            return real_load(identifier)

        monkeypatch.setattr(sqlite_catalog, "load_table", flaky_load)
        h = MigrationHistory(sqlite_catalog)
        h.record_applied("0001", "sales", "x")
        assert h.get_applied_versions("sales") == {"0001"}
        assert h.get_applied_versions("other") == {"0001"}


def _unmark(catalog) -> None:
    """Remove the layout property, leaving the table as release 0.1.0 wrote it."""
    with catalog.load_table(HISTORY_ID).transaction() as tx:
        tx.remove_properties(HISTORY_FORMAT_PROPERTY)


def _set_format(catalog, value: str) -> None:
    with catalog.load_table(HISTORY_ID).transaction() as tx:
        tx.set_properties({HISTORY_FORMAT_PROPERTY: value})


class TestLayoutVersion:
    """The ``iceberg-ops.history-format`` table property."""

    def test_new_table_is_marked(self, memory_catalog) -> None:
        MigrationHistory(memory_catalog).record_applied("0001", "a", "x")
        props = memory_catalog.load_table(HISTORY_ID).properties
        assert props[HISTORY_FORMAT_PROPERTY] == str(HISTORY_FORMAT) == "2"

    def test_unmarked_table_is_read_as_layout_1(self, memory_catalog) -> None:
        MigrationHistory(memory_catalog).record_applied("0001", "a", "x")
        _unmark(memory_catalog)
        h = MigrationHistory(memory_catalog)
        assert h.get_applied_versions("a") == {"0001"}
        # Reading never writes: the table stays unmarked.
        assert HISTORY_FORMAT_PROPERTY not in memory_catalog.load_table(HISTORY_ID).properties

    def test_unmarked_table_is_marked_by_the_next_write(self, memory_catalog) -> None:
        MigrationHistory(memory_catalog).record_applied("0001", "a", "x")
        _unmark(memory_catalog)
        h = MigrationHistory(memory_catalog)
        h.record_applied("0002", "a", "y")
        props = memory_catalog.load_table(HISTORY_ID).properties
        assert props[HISTORY_FORMAT_PROPERTY] == "2"
        assert h.get_applied_versions("a") == {"0001", "0002"}
        # The handle still works for further writes after the upgrade.
        h.record_rolled_back("0002", "a", "y")
        assert h.get_applied_versions("a") == {"0001"}

    @pytest.mark.parametrize("value", ["3", "17", "two", "0"])
    def test_newer_or_unreadable_layout_is_refused(self, memory_catalog, value: str) -> None:
        MigrationHistory(memory_catalog).record_applied("0001", "a", "x")
        _set_format(memory_catalog, value)
        h = MigrationHistory(memory_catalog)
        with pytest.raises(HistoryFormatError, match="Upgrade iceberg-ops"):
            h.get_applied_versions("a")
        with pytest.raises(HistoryFormatError, match=HISTORY_FORMAT_PROPERTY):
            h.record_applied("0002", "a", "y")
        # Nothing was written by the refused calls.
        _set_format(memory_catalog, "2")
        assert MigrationHistory(memory_catalog).get_applied_versions("a") == {"0001"}

    def test_layout_raised_while_a_handle_is_open_is_noticed(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_applied("0001", "a", "x")
        _set_format(memory_catalog, "3")
        with pytest.raises(HistoryFormatError):
            h.get_all("a")

    def test_failed_upgrade_fails_the_write_and_writes_nothing(
        self, memory_catalog, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The layout is raised before the row is written, or not at all."""
        MigrationHistory(memory_catalog).record_applied("0001", "a", "x")
        _unmark(memory_catalog)
        h = MigrationHistory(memory_catalog)

        def _refuse(self, *args, **kwargs):
            raise CommitFailedException("property commit refused")

        monkeypatch.setattr("pyiceberg.table.Transaction.set_properties", _refuse)
        with pytest.raises(CommitFailedException, match="property commit refused"):
            h.record_applied("0002", "a", "y")
        monkeypatch.undo()
        assert h.get_applied_versions("a") == {"0001"}
        assert HISTORY_FORMAT_PROPERTY not in memory_catalog.load_table(HISTORY_ID).properties
        # The next write upgrades the table and lands.
        h.record_applied("0002", "a", "y")
        assert memory_catalog.load_table(HISTORY_ID).properties[HISTORY_FORMAT_PROPERTY] == "2"
        assert h.get_applied_versions("a") == {"0001", "0002"}


class TestRecordAndQuery:
    def test_record_applied_then_query(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_applied("0001", "sales", "create orders")
        h.record_applied("0002", "sales", "add sku")
        assert h.get_applied_versions("sales") == {"0001", "0002"}

    def test_record_rolled_back_excludes_from_applied(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_applied("0001", "sales", "x")
        h.record_rolled_back("0001", "sales", "x")
        assert h.get_applied_versions("sales") == set()

    def test_record_failed_excludes_from_applied(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_failed("0001", "sales", "x", "ValueError: bad input")
        assert h.get_applied_versions("sales") == set()
        rows = h.get_all("sales")
        assert len(rows) == 1
        assert rows[0]["status"] == "failed"
        assert "bad input" in rows[0]["error"]

    def test_failed_error_truncated(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        long_msg = "x" * 5000
        h.record_failed("0001", "sales", "x", long_msg)
        rows = h.get_all("sales")
        assert len(rows[0]["error"]) == 2000

    def test_namespace_isolation(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_applied("0001", "sales", "s1")
        h.record_applied("0001", "finance", "f1")
        assert h.get_applied_versions("sales") == {"0001"}
        assert h.get_applied_versions("finance") == {"0001"}
        assert len(h.get_all("sales")) == 1
        assert len(h.get_all("finance")) == 1

    def test_get_all_orders_by_version(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_applied("0003", "sales", "third")
        h.record_applied("0001", "sales", "first")
        h.record_applied("0002", "sales", "second")
        rows = h.get_all("sales")
        assert [r["version"] for r in rows] == ["0001", "0002", "0003"]

    def test_record_applied_after_failed_keeps_both_attempts(self, memory_catalog) -> None:
        """A later attempt decides the status; the earlier row stays."""
        h = MigrationHistory(memory_catalog)
        h.record_failed("0001", "sales", "x", "boom")
        h.record_applied("0001", "sales", "x")
        assert h.get_applied_versions("sales") == {"0001"}
        rows = h.get_all("sales")
        assert len(rows) == 1
        assert rows[0]["status"] == "applied" and rows[0]["attempt"] == 2
        assert _raw_rows(h) == [("0001", "sales", "applied"), ("0001", "sales", "failed")]

    def test_get_all_empty(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        assert h.get_all("nope") == []

    def test_get_applied_versions_empty(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        assert h.get_applied_versions("nope") == set()

    def test_first_write_emits_no_warning(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            h.record_applied("0001", "sales", "x")
        assert h.get_applied_versions("sales") == {"0001"}


class TestDuplicateRowsHeal:
    def _append_raw(self, h: MigrationHistory, status: str, applied_at: str) -> None:
        tbl = h._load_or_create()
        tbl.append(
            create_arrow_table(
                MigrationHistory.SCHEMA,
                [
                    {
                        "version": "0001",
                        "namespace": "sales",
                        "description": "x",
                        "applied_at": applied_at,
                        "status": status,
                        "error": None,
                    }
                ],
            )
        )

    def test_readers_and_next_write_collapse_duplicates(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        now = datetime.datetime.now(datetime.UTC)
        self._append_raw(h, "applied", now.isoformat())
        self._append_raw(h, "applied", (now + datetime.timedelta(seconds=1)).isoformat())
        assert len(_raw_rows(h)) == 2

        rows = h.get_all("sales")
        assert len(rows) == 1
        assert rows[0]["status"] == "applied"

        # The next write keeps one of the duplicates, as attempt 1.
        h.record_rolled_back("0001", "sales", "x")
        assert _raw_rows(h) == [("0001", "sales", "applied"), ("0001", "sales", "rolled_back")]
        assert [(r["attempt"], r["status"]) for r in h.get_attempts("sales")] == [
            (1, "applied"),
            (2, "rolled_back"),
        ]

    def test_latest_row_wins(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        now = datetime.datetime.now(datetime.UTC)
        self._append_raw(h, "applied", now.isoformat())
        self._append_raw(h, "rolled_back", (now + datetime.timedelta(seconds=1)).isoformat())
        assert h.get_applied_versions("sales") == set()
        assert [r["status"] for r in h.get_all("sales")] == ["rolled_back"]


class TestConcurrentWrites:
    """Two handles on one catalog simulate two runner processes."""

    def test_same_key_race_raises_and_keeps_one_row(self, sqlite_catalog) -> None:
        h1, h2 = _two_loaded_handles(sqlite_catalog)
        h1.record_applied("0001", "s", "x")
        with pytest.raises(ConcurrentMigrationError, match="0001"):
            h2.record_applied("0001", "s", "x")
        assert _raw_rows(h1) == [("0001", "s", "applied")]

    def test_stale_failed_does_not_clobber_applied(self, sqlite_catalog) -> None:
        h1, h2 = _two_loaded_handles(sqlite_catalog)
        h1.record_applied("0001", "s", "x")
        with pytest.raises(ConcurrentMigrationError, match="failed"):
            h2.record_failed("0001", "s", "x", "boom")
        assert _raw_rows(h1) == [("0001", "s", "applied")]
        assert h2.get_applied_versions("s") == {"0001"}

    def test_other_namespace_write_retries_and_lands(self, sqlite_catalog) -> None:
        h1, h2 = _two_loaded_handles(sqlite_catalog)
        h1.record_applied("0001", "sales", "x")
        h2.record_applied("0001", "finance", "y")
        assert _raw_rows(h1) == [
            ("0001", "finance", "applied"),
            ("0001", "sales", "applied"),
        ]

    def test_race_after_reading_no_table_raises(self, sqlite_catalog) -> None:
        """A handle whose read found no table still detects a same-key write."""
        h1 = MigrationHistory(sqlite_catalog)
        h2 = MigrationHistory(sqlite_catalog)
        assert h1.get_all("s") == []
        assert h2.get_all("s") == []
        h1.record_applied("0001", "s", "x")
        with pytest.raises(ConcurrentMigrationError):
            h2.record_applied("0001", "s", "x")
        assert _raw_rows(h1) == [("0001", "s", "applied")]

    def test_other_namespace_after_reading_no_table_lands(self, sqlite_catalog) -> None:
        h1 = MigrationHistory(sqlite_catalog)
        h2 = MigrationHistory(sqlite_catalog)
        h1.get_all("sales")
        h2.get_all("finance")
        h1.record_applied("0001", "sales", "x")
        h2.record_applied("0001", "finance", "y")
        assert _raw_rows(h1) == [
            ("0001", "finance", "applied"),
            ("0001", "sales", "applied"),
        ]

    def test_exhausted_retries_report_contention(self, sqlite_catalog) -> None:
        """A lost race against another namespace is not reported as same-key."""
        h1, h2 = _two_loaded_handles(sqlite_catalog)
        tbl = h1._load()
        assert tbl is not None
        with tbl.transaction() as txn:
            txn.set_properties({"commit.retry.num-retries": "0"})
        h2.get_all("finance")  # h2 now reads the zero retry budget
        h1.record_applied("0001", "sales", "x")
        with pytest.raises(ConcurrentMigrationError, match="contended") as info:
            h2.record_applied("0001", "finance", "y")
        assert "migrating this namespace" not in str(info.value)
        assert isinstance(info.value.__cause__, CommitFailedException)
        assert _raw_rows(h1) == [("0001", "sales", "applied")]


class TestManyNamespaceWriters:
    def test_distinct_namespaces_written_at_once_all_land(
        self,
        tmp_path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Ten runners, one namespace each, write history at the same moment.

        Each thread has its own catalog on one SQLite file. A writer can
        lose at most one race per other writer, so every write lands
        within the history table's retry budget. PyIceberg's backoff
        sleeps are skipped to keep the test fast; every commit is real.
        """
        import pyiceberg.table as pyiceberg_table

        from iceberg_ops.core.catalog import CatalogFactory

        monkeypatch.setattr(
            pyiceberg_table,
            "time",
            types.SimpleNamespace(monotonic=time.monotonic, sleep=lambda _seconds: None),
        )
        kwargs = {
            "db_path": str(tmp_path / "catalog.db"),
            "warehouse_dir": str(tmp_path / "warehouse"),
        }
        writers = 10
        namespaces = [f"tenant_{i:02d}" for i in range(writers)]
        setup = CatalogFactory.build("sqlite", **kwargs)
        MigrationHistory(setup).record_applied("0000", "warm", "x")
        barrier = threading.Barrier(writers, timeout=60)
        errors: dict[str, BaseException] = {}

        def write(namespace: str) -> None:
            catalog = CatalogFactory.build("sqlite", **kwargs)
            try:
                history = MigrationHistory(catalog)
                history.get_all(namespace)  # baseline read, as migrate() does
                barrier.wait()
                history.record_applied("0001", namespace, "x")
            except BaseException as exc:  # reported by the assertion below
                errors[namespace] = exc
            finally:
                catalog.close()

        threads = [threading.Thread(target=write, args=(ns,)) for ns in namespaces]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=120)

        try:
            assert errors == {}
            assert _raw_rows(MigrationHistory(setup)) == sorted(
                [("0000", "warm", "applied")] + [("0001", ns, "applied") for ns in namespaces]
            )
        finally:
            setup.close()


class TestAttempts:
    """One row per attempt; the latest attempt decides the status."""

    def test_rows_carry_the_attempt_details(self, memory_catalog) -> None:
        import iceberg_ops

        h = MigrationHistory(memory_catalog, applied_by="deploy-job-7")
        h.record_applied("0001", "s", "create", checksum="abc123")

        (row,) = h.get_attempts("s")

        assert row["attempt"] == 1 and row["operation"] == "upgrade"
        assert row["checksum"] == "abc123"
        assert row["applied_by"] == "deploy-job-7"
        assert row["tool_version"] == iceberg_ops.__version__
        assert row["started_at"] == row["applied_at"]
        assert h.get_all("s") == [row]

    def test_attempts_are_ordered_by_version_then_attempt(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_failed("0002", "s", "b", "boom")
        h.record_applied("0001", "s", "a")
        h.record_applied("0002", "s", "b")
        h.record_rolled_back("0002", "s", "b")

        assert [(r["version"], r["attempt"], r["status"]) for r in h.get_attempts("s")] == [
            ("0001", 1, "applied"),
            ("0002", 1, "failed"),
            ("0002", 2, "applied"),
            ("0002", 3, "rolled_back"),
        ]
        assert [(r["version"], r["status"]) for r in h.get_all("s")] == [
            ("0001", "applied"),
            ("0002", "rolled_back"),
        ]

    def test_applied_by_defaults_to_the_environment_override(
        self, memory_catalog, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(APPLIED_BY_ENV, "  ci/run-42  ")
        assert default_applied_by() == "ci/run-42"
        h = MigrationHistory(memory_catalog)
        h.record_applied("0001", "s", "a")
        assert h.get_all("s")[0]["applied_by"] == "ci/run-42"

    def test_applied_by_falls_back_to_user_and_host(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv(APPLIED_BY_ENV, raising=False)
        value = default_applied_by()
        assert "@" in value and len(value) <= 200

        def _no_user() -> str:
            raise OSError("no user database")

        monkeypatch.setattr("getpass.getuser", _no_user)
        assert default_applied_by().startswith("unknown@")


class TestClaims:
    """claim() before the work, finish() after it."""

    def test_claim_then_finish(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)

        claim = h.claim("0001", "s", "create", checksum="abc")

        assert (claim.version, claim.namespace, claim.operation, claim.attempt) == (
            "0001",
            "s",
            "upgrade",
            1,
        )
        assert [r["status"] for r in h.get_claims("s")] == ["claimed"]
        assert h.get_applied_versions("s") == set()

        h.finish(claim, "applied")

        (row,) = h.get_attempts("s")
        assert row["status"] == "applied" and row["checksum"] == "abc"
        assert row["duration_ms"] is not None and row["duration_ms"] >= 0
        assert row["applied_at"] >= row["started_at"] == claim.started_at
        assert h.get_claims("s") == []

    def test_failed_attempt_then_a_second_claim(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.finish(h.claim("0001", "s", "create"), "failed", "E" * 5000)

        second = h.claim("0001", "s", "create")
        h.finish(second, "applied")

        rows = h.get_attempts("s")
        assert [(r["attempt"], r["status"]) for r in rows] == [(1, "failed"), (2, "applied")]
        assert len(rows[0]["error"]) == 2000 and rows[1]["error"] is None
        assert second.attempt == 2

    def test_second_claimant_is_refused(self, sqlite_catalog) -> None:
        h1, h2 = _two_loaded_handles(sqlite_catalog)
        h1.claim("0001", "s", "x")
        with pytest.raises(ConcurrentMigrationError, match="0001"):
            h2.claim("0001", "s", "x")
        assert _raw_rows(h1) == [("0001", "s", "claimed")]

    def test_second_claimant_that_found_no_table_is_refused(self, sqlite_catalog) -> None:
        h1 = MigrationHistory(sqlite_catalog)
        h2 = MigrationHistory(sqlite_catalog)
        assert h1.get_all("s") == [] and h2.get_all("s") == []
        h1.claim("0001", "s", "x")
        with pytest.raises(ConcurrentMigrationError):
            h2.claim("0001", "s", "x")
        assert _raw_rows(h1) == [("0001", "s", "claimed")]

    def test_a_claimed_version_names_its_holder(self, sqlite_catalog) -> None:
        h1 = MigrationHistory(sqlite_catalog, applied_by="job-a")
        h1.claim("0001", "s", "x")
        h2 = MigrationHistory(sqlite_catalog, applied_by="job-b")
        assert h2.get_claims("s")[0]["applied_by"] == "job-a"
        with pytest.raises(ConcurrentMigrationError, match="claimed by job-a") as info:
            h2.claim("0001", "s", "x")
        assert "repair --release-claims" in str(info.value)
        with pytest.raises(ConcurrentMigrationError, match="claimed by job-a"):
            h2.record_applied("0001", "s", "x")

    def test_upgrade_claim_on_an_applied_version_is_refused(self, sqlite_catalog) -> None:
        h = MigrationHistory(sqlite_catalog)
        h.record_applied("0001", "s", "x")
        with pytest.raises(ConcurrentMigrationError, match="not applying it again"):
            h.claim("0001", "s", "x")

    @pytest.mark.parametrize("prior", ["none", "failed", "rolled_back"])
    def test_downgrade_claim_needs_an_applied_version(self, memory_catalog, prior: str) -> None:
        h = MigrationHistory(memory_catalog)
        if prior == "failed":
            h.record_failed("0001", "s", "x", "boom")
        elif prior == "rolled_back":
            h.record_applied("0001", "s", "x")
            h.record_rolled_back("0001", "s", "x")
        with pytest.raises(ConcurrentMigrationError, match="no longer applied"):
            h.claim("0001", "s", "x", operation="downgrade")

    def test_failed_downgrade_leaves_the_version_applied(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_applied("0001", "s", "x")

        h.finish(h.claim("0001", "s", "x", operation="downgrade"), "failed", "boom")

        assert h.get_applied_versions("s") == {"0001"}
        assert [(r["operation"], r["status"]) for r in h.get_attempts("s")] == [
            ("upgrade", "applied"),
            ("downgrade", "failed"),
        ]
        # It can be rolled back again.
        h.finish(h.claim("0001", "s", "x", operation="downgrade"), "rolled_back")
        assert h.get_applied_versions("s") == set()

    def test_abandon_removes_the_claim(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_failed("0001", "s", "x", "boom")
        claim = h.claim("0001", "s", "x")

        h.abandon(claim)

        assert [(r["attempt"], r["status"]) for r in h.get_attempts("s")] == [(1, "failed")]
        # Abandoning the only row of a key leaves no row at all.
        only = h.claim("0002", "s", "y")
        h.abandon(only)
        assert [r["version"] for r in h.get_attempts("s")] == ["0001"]
        # Abandoning twice is harmless.
        h.abandon(only)

    def test_released_claim_becomes_a_failed_attempt(self, sqlite_catalog) -> None:
        h1 = MigrationHistory(sqlite_catalog)
        claim = h1.claim("0001", "s", "x")
        h2 = MigrationHistory(sqlite_catalog)

        assert h2.release_claim("0001", "s") is True
        assert h2.release_claim("0001", "s") is False
        assert h2.release_claim("0009", "s") is False

        (row,) = h2.get_attempts("s")
        assert row["status"] == "failed" and "released by repair" in row["error"]
        # The process that held the claim cannot record its result any more.
        with pytest.raises(ConcurrentMigrationError):
            h1.finish(claim, "applied")
        assert h2.get_applied_versions("s") == set()

    def test_finish_after_a_refresh_still_needs_the_claim(self, sqlite_catalog) -> None:
        h1 = MigrationHistory(sqlite_catalog)
        claim = h1.claim("0001", "s", "x")
        MigrationHistory(sqlite_catalog).release_claim("0001", "s")
        h1.get_all("s")  # the handle now sees the release
        with pytest.raises(ConcurrentMigrationError, match="released or replaced"):
            h1.finish(claim, "applied")

    def test_rejects_unknown_operation_and_status(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        with pytest.raises(ValueError, match="operation"):
            h.claim("0001", "s", "x", operation="stamp")
        claim = h.claim("0001", "s", "x")
        with pytest.raises(ValueError, match="status"):
            h.finish(claim, "claimed")

    def test_record_checksum_adds_a_repair_attempt(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_applied("0001", "s", "create", checksum="old")

        h.record_checksum("0001", "s", "new")

        rows = h.get_attempts("s")
        assert [(r["operation"], r["status"], r["checksum"]) for r in rows] == [
            ("upgrade", "applied", "old"),
            ("repair", "applied", "new"),
        ]
        assert h.get_all("s")[0]["checksum"] == "new"
        assert h.get_all("s")[0]["description"] == "create"

    def test_record_checksum_needs_an_applied_version(self, memory_catalog) -> None:
        h = MigrationHistory(memory_catalog)
        h.record_failed("0001", "s", "x", "boom")
        with pytest.raises(ValueError, match="not applied"):
            h.record_checksum("0001", "s", "new")
        with pytest.raises(ValueError, match="status: none"):
            h.record_checksum("0002", "s", "new")


def _layout_1_table(catalog, rows: list[tuple[str, str, str]]):
    """Create the history table as releases up to 0.3 wrote it."""
    schema = pa.schema(list(MigrationHistory.SCHEMA)[:6])
    catalog.create_namespace_if_not_exists(DEFAULT_META_NAMESPACE)
    tbl = catalog.create_table(
        HISTORY_ID, schema=schema, properties={HISTORY_FORMAT_PROPERTY: "1"}
    )
    for version, namespace, status in rows:
        tbl.append(
            create_arrow_table(
                schema,
                [
                    {
                        "version": version,
                        "namespace": namespace,
                        "description": f"step {version}",
                        "applied_at": "2026-11-09T07:00:00+00:00",
                        "status": status,
                        "error": "boom" if status == "failed" else None,
                    }
                ],
            )
        )
    return tbl


class TestLayoutUpgrade:
    """A table written by a release up to 0.3 is upgraded by the first write."""

    def test_layout_1_is_read_without_being_changed(self, memory_catalog) -> None:
        _layout_1_table(memory_catalog, [("0001", "s", "applied"), ("0002", "s", "failed")])
        h = MigrationHistory(memory_catalog)

        assert h.get_applied_versions("s") == {"0001"}
        rows = h.get_attempts("s")
        assert [(r["version"], r["attempt"], r["operation"]) for r in rows] == [
            ("0001", 1, None),
            ("0002", 1, None),
        ]
        assert rows[1]["error"] == "boom" and rows[0]["checksum"] is None

        tbl = memory_catalog.load_table(HISTORY_ID)
        assert tbl.properties[HISTORY_FORMAT_PROPERTY] == "1"
        assert len(tbl.schema().fields) == 6

    def test_first_write_upgrades_in_place_and_keeps_the_rows(self, memory_catalog) -> None:
        _layout_1_table(
            memory_catalog,
            [("0001", "s", "applied"), ("0002", "s", "failed"), ("0001", "other", "applied")],
        )
        h = MigrationHistory(memory_catalog)
        h.get_all("s")

        h.finish(h.claim("0002", "s", "step 0002", checksum="abc"), "applied")

        tbl = memory_catalog.load_table(HISTORY_ID)
        assert tbl.properties[HISTORY_FORMAT_PROPERTY] == "2"
        assert [f.name for f in tbl.schema().fields] == [f.name for f in MigrationHistory.SCHEMA]
        assert [(r["version"], r["attempt"], r["status"]) for r in h.get_attempts("s")] == [
            ("0001", 1, "applied"),
            ("0002", 1, "failed"),
            ("0002", 2, "applied"),
        ]
        assert h.get_applied_versions("s") == {"0001", "0002"}
        assert h.get_applied_versions("other") == {"0001"}
        # A second handle, and a second write, need no further upgrade.
        again = MigrationHistory(memory_catalog)
        again.record_rolled_back("0002", "s", "step 0002")
        assert again.get_applied_versions("s") == {"0001"}

    def test_unmarked_layout_1_table_is_upgraded_too(self, memory_catalog) -> None:
        tbl = _layout_1_table(memory_catalog, [("0001", "s", "applied")])
        with tbl.transaction() as tx:
            tx.remove_properties(HISTORY_FORMAT_PROPERTY)
        h = MigrationHistory(memory_catalog)

        h.record_applied("0002", "s", "step 0002")

        assert memory_catalog.load_table(HISTORY_ID).properties[HISTORY_FORMAT_PROPERTY] == "2"
        assert h.get_applied_versions("s") == {"0001", "0002"}

    def test_key_changed_during_the_upgrade_is_a_conflict(self, sqlite_catalog) -> None:
        """The upgrade commit must not hide a same-key write made since the last read."""
        _layout_1_table(sqlite_catalog, [("0001", "s", "applied")])
        stale = MigrationHistory(sqlite_catalog)
        stale.get_all("s")
        # Another process (still on layout 1) rewrites the key after that read.
        other = sqlite_catalog.load_table(HISTORY_ID)
        other.append(
            create_arrow_table(
                pa.schema(list(MigrationHistory.SCHEMA)[:6]),
                [
                    {
                        "version": "0001",
                        "namespace": "s",
                        "description": "step 0001",
                        "applied_at": "2026-12-01T00:00:00+00:00",
                        "status": "rolled_back",
                        "error": None,
                    }
                ],
            )
        )
        with pytest.raises(ConcurrentMigrationError, match="changed concurrently"):
            stale.claim("0001", "s", "step 0001", operation="downgrade")

    def test_two_handles_upgrading_at_once_both_write(self, sqlite_catalog) -> None:
        _layout_1_table(sqlite_catalog, [("0001", "s", "applied")])
        h1 = MigrationHistory(sqlite_catalog)
        h2 = MigrationHistory(sqlite_catalog)
        h1.get_all("a")
        h2.get_all("b")

        h1.record_applied("0001", "a", "x")
        h2.record_applied("0001", "b", "y")  # its handle still says layout 1

        assert h1.get_applied_versions("a") == {"0001"}
        assert h1.get_applied_versions("b") == {"0001"}
        assert h1.get_applied_versions("s") == {"0001"}
