"""Tests for the Delta Lake reader (src/r2g/cdc/delta_lake.py, r2g-arango#145).

Every test writes real Delta tables with delta-rs into a temporary directory, so the
contract is checked against the library's actual behaviour, not a model of it.
"""

from __future__ import annotations

import sys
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
    ChangeFeedUnavailable,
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


def test_commit_times_are_utc_and_follow_the_versions(table):
    changes = _all(DeltaRsReader().read_changes(table, 1, 3))
    times = [c.commit_timestamp for c in changes]
    assert times == sorted(times)
    assert all(t.tzinfo == timezone.utc for t in times)
    assert abs((times[-1] - datetime.now(timezone.utc)).total_seconds()) < 600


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


def test_a_version_written_with_the_feed_off_is_refused(tmp_path):
    # delta-rs alone would return this append as inserts, and an update as nothing.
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


def test_vacuumed_history_is_refused(tmp_path):
    path = str(tmp_path / "vac")
    deltalake.write_deltalake(path, _rows([1, 2], ["a", "b"]), configuration=FEED_ON)
    deltalake.write_deltalake(path, _rows([3], ["c"]), mode="overwrite")
    deltalake.DeltaTable(path).vacuum(
        retention_hours=0, enforce_retention_duration=False, dry_run=False,
    )
    with pytest.raises(ChangeFeedUnavailable, match="cannot be read"):
        list(DeltaRsReader().read_changes(path, 0, 1))


def test_a_commit_larger_than_the_batch_is_split(tmp_path):
    path = str(tmp_path / "split")
    deltalake.write_deltalake(path, _rows([1], ["a"]), configuration=FEED_ON)
    deltalake.write_deltalake(path, _rows(list(range(2, 9)), ["x"] * 7), mode="append")
    batches = list(DeltaRsReader().read_changes(path, 1, 1, batch_size=3))
    assert [len(b) for b in batches] == [3, 3, 1]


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
