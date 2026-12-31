"""Tests for the Delta Lake reader (src/r2g/cdc/delta_lake.py, r2g-arango#145).

Every test writes real Delta tables with delta-rs into a temporary directory, so the
contract is checked against the library's actual behaviour, not a model of it.
"""

from __future__ import annotations

import glob
import json
import os
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal

import pytest

pa = pytest.importorskip("pyarrow")
deltalake = pytest.importorskip("deltalake")

from r2g.cdc.delta_lake import (  # noqa: E402
    CHANGE_DELETE,
    CHANGE_INSERT,
    CHANGE_POSTIMAGE,
    CHANGE_PREIMAGE,
    COMMIT_ORDER,
    ChangeFeedUnavailable,
    DeltaReadError,
    DeltaRsReader,
    DeltaTableMissing,
)

FEED_ON = {"delta.enableChangeDataFeed": "true"}


def _rows(ids, names):
    return pa.table({
        "id": pa.array(ids, pa.int64()),
        "name": pa.array(names, pa.string()),
        "amount": pa.array([Decimal(f"{i}.50") for i in ids], pa.decimal128(10, 2)),
    })


@pytest.fixture
def table(tmp_path):
    """v0: ids 1, 2. v1: update 2. v2: delete 1. v3: insert 3."""
    path = str(tmp_path / "orders")
    deltalake.write_deltalake(path, _rows([1, 2], ["a", "b"]), configuration=FEED_ON)
    dt = deltalake.DeltaTable(path)
    dt.update(updates={"name": "'b2'"}, predicate="id = 2")
    dt.delete("id = 1")
    deltalake.write_deltalake(path, _rows([3], ["c"]), mode="append")
    return path


def _all(batches):
    return [item for batch in batches for item in batch]


def _logged_commit_times(path):
    """Each version's commit time as the log records it (``commitInfo.timestamp``, ms)."""
    times = {}
    for name in glob.glob(os.path.join(path, "_delta_log", "*.json")):
        version = int(os.path.basename(name).split(".")[0])
        with open(name) as log:
            for line in log:
                action = json.loads(line)
                if "commitInfo" in action:
                    ms = action["commitInfo"]["timestamp"]
                    times[version] = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return times


@pytest.fixture
def local_time_not_utc(monkeypatch):
    """Run under a zone west of UTC, so a naive time read as local time is caught."""
    if not hasattr(time, "tzset"):
        pytest.skip("time.tzset is not available on this platform")
    monkeypatch.setenv("TZ", "America/Los_Angeles")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


needs_unprivileged_user = pytest.mark.skipif(
    hasattr(os, "geteuid") and os.geteuid() == 0,
    reason="root reads files whatever their permissions",
)


# -- describe ------------------------------------------------------------------


def test_describe_reports_the_latest_version(table):
    info = DeltaRsReader().describe(table)
    assert info.version == 3
    assert info.timestamp.tzinfo is not None
    assert info.timestamp.utcoffset().total_seconds() == 0
    assert info.columns == ("id", "name", "amount")
    assert info.change_feed_enabled is True


def test_describe_a_table_without_the_feed(tmp_path):
    path = str(tmp_path / "plain")
    deltalake.write_deltalake(path, _rows([1], ["a"]))
    assert DeltaRsReader().describe(path).change_feed_enabled is False


def test_the_table_id_survives_every_change_but_a_recreate(tmp_path):
    import shutil

    path = str(tmp_path / "t")
    deltalake.write_deltalake(path, _rows([1], ["a"]), configuration=FEED_ON)
    reader = DeltaRsReader()
    first = reader.describe(path).table_id
    assert first
    deltalake.write_deltalake(path, _rows([2], ["b"]), mode="append")
    deltalake.write_deltalake(path, _rows([3], ["c"]), mode="overwrite")
    deltalake.DeltaTable(path).alter.set_table_properties({"delta.appendOnly": "false"})
    deltalake.DeltaTable(path).vacuum(retention_hours=0, enforce_retention_duration=False,
                                      dry_run=False)
    assert reader.describe(path).table_id == first

    shutil.rmtree(path)
    deltalake.write_deltalake(path, _rows([4], ["d"]), configuration=FEED_ON)
    assert reader.describe(path).table_id not in (None, first)


def test_missing_table_is_named(tmp_path):
    reader = DeltaRsReader()
    with pytest.raises(DeltaTableMissing, match="no Delta table at"):
        reader.describe(str(tmp_path / "absent"))
    with pytest.raises(DeltaTableMissing):
        list(reader.read_changes(str(tmp_path / "absent"), 0, 0))


# -- snapshot ------------------------------------------------------------------


def test_snapshot_reads_the_table_as_of_a_version(table):
    reader = DeltaRsReader()
    v0 = _all(reader.read_snapshot(table, 0))
    assert sorted((r["id"], r["name"]) for r in v0) == [(1, "a"), (2, "b")]
    v3 = _all(reader.read_snapshot(table, 3))
    assert sorted((r["id"], r["name"]) for r in v3) == [(2, "b2"), (3, "c")]
    assert {r["amount"] for r in v3} == {Decimal("2.50"), Decimal("3.50")}


def test_snapshot_respects_the_batch_size(tmp_path):
    path = str(tmp_path / "big")
    deltalake.write_deltalake(path, _rows(list(range(1, 8)), ["x"] * 7), configuration=FEED_ON)
    batches = list(DeltaRsReader().read_snapshot(path, 0, batch_size=3))
    assert all(len(b) <= 3 for b in batches)
    assert sorted(r["id"] for r in _all(batches)) == list(range(1, 8))


def test_snapshot_of_a_negative_version_is_refused(table):
    with pytest.raises(ValueError):
        list(DeltaRsReader().read_snapshot(table, -1))


# -- changes -------------------------------------------------------------------


def test_changes_come_in_commit_order_without_feed_columns(table):
    changes = _all(DeltaRsReader().read_changes(table, 1, 3))
    assert [(c.commit_version, c.change_type, c.row["id"]) for c in changes] == [
        (1, CHANGE_PREIMAGE, 2),
        (1, CHANGE_POSTIMAGE, 2),
        (2, CHANGE_DELETE, 1),
        (3, CHANGE_INSERT, 3),
    ]
    assert changes[1].row == {"id": 2, "name": "b2", "amount": Decimal("2.50")}
    for c in changes:
        assert c.commit_timestamp.tzinfo is not None
        assert not any(k.startswith("_c") for k in c.row)


def test_commit_times_are_the_logged_commit_times_in_utc(table, local_time_not_utc):
    logged = _logged_commit_times(table)
    reader = DeltaRsReader()
    for change in _all(reader.read_changes(table, 1, 3)):
        assert change.commit_timestamp.tzinfo == timezone.utc
        assert change.commit_timestamp == logged[change.commit_version]
    assert reader.describe(table).timestamp == logged[3]


def test_an_overwrite_deletes_before_it_inserts(tmp_path):
    path = str(tmp_path / "ow")
    deltalake.write_deltalake(path, _rows([1, 2], ["a", "b"]), configuration=FEED_ON)
    deltalake.write_deltalake(path, _rows([2, 3], ["b2", "c"]), mode="overwrite")
    changes = _all(DeltaRsReader().read_changes(path, 1, 1))
    kinds = [c.change_type for c in changes]
    # Key 2 is both deleted and inserted in one commit: the insert must come last.
    assert kinds == sorted(kinds, key=[CHANGE_DELETE, CHANGE_INSERT].index)
    assert {(c.change_type, c.row["id"]) for c in changes} == {
        (CHANGE_DELETE, 1), (CHANGE_DELETE, 2), (CHANGE_INSERT, 2), (CHANGE_INSERT, 3),
    }


def test_many_keys_rewritten_in_one_commit_come_removals_first(tmp_path):
    # delta-rs returns a version's rows in no fixed order; with 200 keys deleted and
    # re-inserted, an unordered read is all but certain to interleave them.
    path = str(tmp_path / "many")
    ids = list(range(200))
    deltalake.write_deltalake(path, _rows(ids, ["a"] * 200), configuration=FEED_ON)
    deltalake.write_deltalake(path, _rows(ids, ["b"] * 200), mode="overwrite")
    deltalake.DeltaTable(path).update(updates={"name": "'c'"}, predicate="id < 100")
    for version in (1, 2):
        kinds = [c.change_type for c in _all(DeltaRsReader().read_changes(path, version, version))]
        assert kinds == sorted(kinds, key=COMMIT_ORDER.index)
        assert len(kinds) in (400, 200)


def test_an_update_that_changes_the_key_reports_the_old_key_first(tmp_path):
    # The listener removes a preimage's key before it writes postimages (PRD P6.19), so
    # the old document goes when an update moves a row to a new key.
    path = str(tmp_path / "rekey")
    deltalake.write_deltalake(path, _rows([1, 2], ["a", "b"]), configuration=FEED_ON)
    deltalake.DeltaTable(path).update(updates={"id": "id + 10"}, predicate="id = 1")
    changes = _all(DeltaRsReader().read_changes(path, 1, 1))
    assert [(c.change_type, c.row["id"]) for c in changes] == [
        (CHANGE_PREIMAGE, 1), (CHANGE_POSTIMAGE, 11),
    ]


def test_a_feed_off_version_is_refused_whatever_delta_rs_does(tmp_path):
    # Why the reader checks the property itself: with no change files, delta-rs before 1.8
    # reports every row of each removed file as a delete and of each added file as an
    # insert. From 1.8 it raises, but r2g also supports the versions that do not.
    path = str(tmp_path / "plain")
    deltalake.write_deltalake(path, _rows([1, 2, 3], ["a", "b", "c"]))  # v0, feed off
    deltalake.write_deltalake(path, _rows([9], ["z"]), mode="append")  # v1
    deltalake.DeltaTable(path).update(updates={"name": "'a2'"}, predicate="id = 1")  # v2

    def raw():
        stream = deltalake.DeltaTable(path).load_cdf(starting_version=2, ending_version=2)
        return pa.RecordBatchReader.from_stream(stream).read_all().to_pylist()

    if tuple(int(part) for part in deltalake.__version__.split(".")[:2]) < (1, 8):
        assert sorted((r["_change_type"], r["id"], r["name"]) for r in raw()) == [
            ("delete", 1, "a"), ("delete", 2, "b"), ("delete", 3, "c"),
            ("insert", 1, "a2"), ("insert", 2, "b"), ("insert", 3, "c"),
        ]
    else:
        with pytest.raises(deltalake.exceptions.DeltaError, match="change data"):
            raw()
    with pytest.raises(ChangeFeedUnavailable, match="file contents, not row changes"):
        list(DeltaRsReader().read_changes(path, 2, 2))


def test_a_version_written_with_the_feed_off_is_refused(tmp_path):
    path = str(tmp_path / "plain")
    deltalake.write_deltalake(path, _rows([1], ["a"]))
    deltalake.write_deltalake(path, _rows([2], ["b"]), mode="append")
    with pytest.raises(ChangeFeedUnavailable, match="change data feed was off at version 1"):
        list(DeltaRsReader().read_changes(path, 1, 1))


def test_feed_turned_on_later_serves_only_the_versions_after(tmp_path):
    path = str(tmp_path / "late")
    deltalake.write_deltalake(path, _rows([1], ["a"]))  # v0, feed off
    deltalake.DeltaTable(path).alter.set_table_properties(FEED_ON)  # v1
    deltalake.write_deltalake(path, _rows([2], ["b"]), mode="append")  # v2
    reader = DeltaRsReader()
    with pytest.raises(ChangeFeedUnavailable, match="off at version 0"):
        list(reader.read_changes(path, 0, 2))
    assert [(c.change_type, c.row["id"]) for c in _all(reader.read_changes(path, 2, 2))] == [
        (CHANGE_INSERT, 2)
    ]


def test_a_range_past_the_latest_version_is_refused(table):
    with pytest.raises(ChangeFeedUnavailable, match="past the latest version 3"):
        list(DeltaRsReader().read_changes(table, 2, 4))


@pytest.mark.parametrize("start, end", [(-1, 0), (2, 1)])
def test_a_malformed_range_is_refused(table, start, end):
    with pytest.raises(ValueError):
        list(DeltaRsReader().read_changes(table, start, end))


@pytest.mark.parametrize("folder", ["vac", "dir with space/vac", "tablé ü/vac"])
def test_vacuumed_history_is_refused(tmp_path, folder):
    path = str(tmp_path / folder)
    deltalake.write_deltalake(path, _rows([1, 2], ["a", "b"]), configuration=FEED_ON)
    deltalake.write_deltalake(path, _rows([3], ["c"]), mode="overwrite")
    deltalake.DeltaTable(path).vacuum(
        retention_hours=0, enforce_retention_duration=False, dry_run=False,
    )
    with pytest.raises(ChangeFeedUnavailable, match="history is gone"):
        list(DeltaRsReader().read_changes(path, 0, 1))


def test_a_version_whose_log_was_cleaned_up_is_refused(tmp_path):
    path = str(tmp_path / "cleaned")
    deltalake.write_deltalake(path, _rows([1], ["a"]), configuration=FEED_ON)  # v0
    for i in (2, 3, 4):
        deltalake.write_deltalake(path, _rows([i], ["x"]), mode="append")  # v1..v3
    deltalake.DeltaTable(path).create_checkpoint()
    for version in (0, 1):
        os.remove(os.path.join(path, "_delta_log", f"{version:020d}.json"))
    reader = DeltaRsReader()
    with pytest.raises(ChangeFeedUnavailable, match="history is gone"):
        list(reader.read_changes(path, 1, 3))
    assert [c.row["id"] for c in _all(reader.read_changes(path, 3, 3))] == [4]


@needs_unprivileged_user
def test_an_unreadable_change_file_is_an_error_not_a_reason_to_resnapshot(table):
    for name in glob.glob(os.path.join(table, "_change_data", "*")):
        os.chmod(name, 0)
    with pytest.raises(DeltaReadError, match="cannot be read") as raised:
        list(DeltaRsReader().read_changes(table, 1, 1))
    assert not isinstance(raised.value, ChangeFeedUnavailable)


def test_a_corrupt_data_file_is_an_error_not_a_reason_to_resnapshot(table):
    for name in glob.glob(os.path.join(table, "*.parquet")):
        with open(name, "wb") as data:
            data.write(b"not parquet")
    with pytest.raises(DeltaReadError) as raised:
        list(DeltaRsReader().read_changes(table, 0, 0))
    assert not isinstance(raised.value, ChangeFeedUnavailable)


@needs_unprivileged_user
def test_an_unreadable_log_is_a_delta_read_error(table):
    log = os.path.join(table, "_delta_log")
    os.chmod(log, 0)
    try:
        reader = DeltaRsReader()
        for call in (
            lambda: reader.describe(table),
            lambda: list(reader.read_snapshot(table, 0)),
            lambda: list(reader.read_changes(table, 0, 0)),
        ):
            with pytest.raises(DeltaReadError, match="cannot open the table"):
                call()
    finally:
        os.chmod(log, 0o755)


def test_a_snapshot_past_the_latest_version_is_an_error(table):
    with pytest.raises(DeltaReadError, match="at version 99") as raised:
        list(DeltaRsReader().read_snapshot(table, 99))
    assert not isinstance(raised.value, ChangeFeedUnavailable)


def test_changes_stream_one_type_at_a_time(tmp_path, monkeypatch):
    # The first batch arrives before the commit's inserts are read at all, so memory
    # follows batch_size, not the size of the commit.
    path = str(tmp_path / "stream")
    deltalake.write_deltalake(path, _rows(list(range(50)), ["a"] * 50), configuration=FEED_ON)
    deltalake.write_deltalake(path, _rows(list(range(50)), ["b"] * 50), mode="overwrite")
    asked = []
    real = deltalake.DeltaTable.load_cdf

    def recording(self, *args, **kwargs):
        asked.append(kwargs.get("predicate"))
        return real(self, *args, **kwargs)

    monkeypatch.setattr(deltalake.DeltaTable, "load_cdf", recording)
    batches = DeltaRsReader().read_changes(path, 1, 1, batch_size=10)
    first = next(batches)
    assert [c.change_type for c in first] == [CHANGE_DELETE] * 10
    assert asked == ["_change_type = 'delete'"]
    rest = _all(batches)
    assert len(first) + len(rest) == 100
    assert asked == [f"_change_type = '{kind}'" for kind in COMMIT_ORDER]


def test_a_commit_larger_than_the_batch_is_split(tmp_path):
    path = str(tmp_path / "split")
    deltalake.write_deltalake(path, _rows([1], ["a"]), configuration=FEED_ON)
    deltalake.write_deltalake(path, _rows(list(range(2, 9)), ["x"] * 7), mode="append")
    batches = list(DeltaRsReader().read_changes(path, 1, 1, batch_size=3))
    assert [len(b) for b in batches] == [3, 3, 1]


def test_a_batch_never_holds_two_versions(table):
    batches = list(DeltaRsReader().read_changes(table, 0, 3, batch_size=4))
    assert [{c.commit_version for c in b} for b in batches] == [{0}, {1}, {2}, {3}]


# -- configuration ---------------------------------------------------------------


def test_storage_options_reach_every_table_opened(table, monkeypatch):
    seen = []
    real = deltalake.DeltaTable

    def recording(*args, **kwargs):
        seen.append(kwargs.get("storage_options"))
        return real(*args, **kwargs)

    monkeypatch.setattr(deltalake, "DeltaTable", recording)
    reader = DeltaRsReader(storage_options={"AWS_REGION": "eu-west-1"})
    reader.describe(table)
    _all(reader.read_snapshot(table, 0))
    _all(reader.read_changes(table, 1, 1))
    assert seen and all(opts == {"AWS_REGION": "eu-west-1"} for opts in seen)


def test_without_the_extra_the_error_says_how_to_install(monkeypatch):
    monkeypatch.setitem(sys.modules, "deltalake", None)
    with pytest.raises(ImportError, match=r"r2g-arango\[delta\]"):
        DeltaRsReader()
