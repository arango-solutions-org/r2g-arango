"""Tests for CDC conflict resolution."""

from __future__ import annotations

from unittest.mock import MagicMock, PropertyMock

import pytest

from r2g.cdc.conflict import (
    ConflictEvent,
    ConflictLog,
    ConflictPolicy,
    ConflictResolver,
    ConflictType,
)
from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import (
    ChangeEvent,
    ChangeOperation,
)
from r2g.connectors.arango_writer import ArangoWriter
from r2g.types import (
    CollectionMapping,
    Column,
    MappingConfig,
    Schema,
    Table,
)


@pytest.fixture
def mock_writer():
    w = MagicMock(spec=ArangoWriter)
    w.insert_document = MagicMock(return_value={"_key": "1"})
    w.replace_document = MagicMock(return_value={"_key": "1"})
    w.get_document = MagicMock(return_value=None)
    w.delete_document = MagicMock(return_value=True)
    w.ensure_collection = MagicMock()
    w.apply_delta = MagicMock()
    mock_db = MagicMock()
    type(w).db = PropertyMock(return_value=mock_db)
    return w


# ======================================================================
# ConflictLog
# ======================================================================


class TestConflictLog:
    def test_empty_log(self):
        log = ConflictLog()
        assert log.total == 0
        assert log.counts() == {}

    def test_record_and_count(self):
        log = ConflictLog()
        log.record(ConflictEvent(
            conflict_type=ConflictType.INSERT_DUPLICATE,
            collection="users",
            key="1",
            policy=ConflictPolicy.SOURCE_WINS,
        ))
        log.record(ConflictEvent(
            conflict_type=ConflictType.INSERT_DUPLICATE,
            collection="users",
            key="2",
            policy=ConflictPolicy.SOURCE_WINS,
        ))
        log.record(ConflictEvent(
            conflict_type=ConflictType.REPLACE_MISSING,
            collection="orders",
            key="5",
            policy=ConflictPolicy.SOURCE_WINS,
        ))
        assert log.total == 3
        assert log.counts() == {
            "insert_duplicate": 2,
            "replace_missing": 1,
        }

    def test_summary(self):
        log = ConflictLog()
        log.record(ConflictEvent(
            conflict_type=ConflictType.DELETE_MISSING,
            collection="users",
            policy=ConflictPolicy.LOG_AND_SKIP,
        ))
        s = log.summary()
        assert s["total_conflicts"] == 1
        assert "delete_missing" in s["by_type"]


# ======================================================================
# ConflictResolver -- SOURCE_WINS
# ======================================================================


class TestSourceWinsInsert:
    def test_clean_insert(self, mock_writer):
        resolver = ConflictResolver(ConflictPolicy.SOURCE_WINS)
        ok = resolver.resolve_insert(mock_writer, "users", {"_key": "1", "name": "Alice"})
        assert ok is True
        mock_writer.insert_document.assert_called_once()
        assert resolver.log.total == 0

    def test_duplicate_insert_upserts(self, mock_writer):
        mock_writer.insert_document.side_effect = Exception("unique constraint violated (1210)")
        resolver = ConflictResolver(ConflictPolicy.SOURCE_WINS)
        ok = resolver.resolve_insert(mock_writer, "users", {"_key": "1", "name": "Alice"})
        assert ok is True
        mock_writer.replace_document.assert_called_once()
        assert resolver.log.total == 1
        assert resolver.log.events[0].conflict_type == ConflictType.INSERT_DUPLICATE
        assert resolver.log.events[0].resolved is True


class TestSourceWinsReplace:
    def test_clean_replace(self, mock_writer):
        resolver = ConflictResolver(ConflictPolicy.SOURCE_WINS)
        ok = resolver.resolve_replace(mock_writer, "users", {"_key": "1", "name": "Bob"})
        assert ok is True
        mock_writer.replace_document.assert_called_once()

    def test_missing_replace_inserts(self, mock_writer):
        mock_writer.replace_document.side_effect = Exception("document not found (1202)")
        resolver = ConflictResolver(ConflictPolicy.SOURCE_WINS)
        ok = resolver.resolve_replace(mock_writer, "users", {"_key": "1", "name": "Bob"})
        assert ok is True
        mock_writer.insert_document.assert_called_once()
        assert resolver.log.total == 1
        assert resolver.log.events[0].conflict_type == ConflictType.REPLACE_MISSING


class TestSourceWinsDelete:
    def test_clean_delete(self, mock_writer):
        resolver = ConflictResolver(ConflictPolicy.SOURCE_WINS)
        ok = resolver.resolve_delete(mock_writer, "users", "1")
        assert ok is True
        mock_writer.delete_document.assert_called_once_with("users", "1")


# ======================================================================
# ConflictResolver -- LOG_AND_SKIP
# ======================================================================


class TestLogAndSkipInsert:
    def test_duplicate_logged_and_skipped(self, mock_writer):
        mock_writer.insert_document.side_effect = Exception("unique constraint violated")
        resolver = ConflictResolver(ConflictPolicy.LOG_AND_SKIP)
        ok = resolver.resolve_insert(mock_writer, "users", {"_key": "1"})
        assert ok is False
        mock_writer.replace_document.assert_not_called()
        assert resolver.log.total == 1
        assert resolver.log.events[0].resolution == "skipped"


class TestLogAndSkipReplace:
    def test_missing_logged_and_skipped(self, mock_writer):
        mock_writer.replace_document.side_effect = Exception("document not found")
        resolver = ConflictResolver(ConflictPolicy.LOG_AND_SKIP)
        ok = resolver.resolve_replace(mock_writer, "users", {"_key": "1"})
        assert ok is False
        mock_writer.insert_document.assert_not_called()
        assert resolver.log.total == 1


# ======================================================================
# ConflictResolver -- FAIL
# ======================================================================


class TestFailPolicy:
    def test_duplicate_raises(self, mock_writer):
        mock_writer.insert_document.side_effect = Exception("unique constraint violated")
        resolver = ConflictResolver(ConflictPolicy.FAIL)
        with pytest.raises(Exception, match="unique constraint"):
            resolver.resolve_insert(mock_writer, "users", {"_key": "1"})
        assert resolver.log.total == 1

    def test_missing_replace_raises(self, mock_writer):
        mock_writer.replace_document.side_effect = Exception("document not found")
        resolver = ConflictResolver(ConflictPolicy.FAIL)
        with pytest.raises(Exception, match="not found"):
            resolver.resolve_replace(mock_writer, "users", {"_key": "1"})


# ======================================================================
# ConflictResolver -- LAST_WRITE_WINS
# ======================================================================


class TestLastWriteWins:
    def test_duplicate_newer_overwrites(self, mock_writer):
        mock_writer.insert_document.side_effect = Exception("unique constraint violated (1210)")
        mock_writer.get_document.return_value = {"_key": "1", "_r2g_lsn": "0/100"}

        resolver = ConflictResolver(ConflictPolicy.LAST_WRITE_WINS)
        ok = resolver.resolve_insert(
            mock_writer, "users", {"_key": "1", "name": "Alice"}, lsn="0/200"
        )
        assert ok is True
        mock_writer.replace_document.assert_called_once()
        assert resolver.log.events[0].resolution == "overwritten (newer LSN)"

    def test_duplicate_stale_skipped(self, mock_writer):
        mock_writer.insert_document.side_effect = Exception("unique constraint violated (1210)")
        mock_writer.get_document.return_value = {"_key": "1", "_r2g_lsn": "0/300"}

        resolver = ConflictResolver(ConflictPolicy.LAST_WRITE_WINS)
        ok = resolver.resolve_insert(
            mock_writer, "users", {"_key": "1", "name": "Alice"}, lsn="0/100"
        )
        assert ok is False
        assert resolver.log.events[0].resolution == "skipped (stale LSN)"

    def test_stored_version_is_read_through_the_writer_by_key(self, mock_writer):
        # The stored LSN is read with the writer's get_document, which sends the
        # key in a bind variable, not in the URL path (r2g-arango#103).
        mock_writer.insert_document.side_effect = Exception("unique constraint violated (1210)")
        mock_writer.get_document.return_value = {"_key": "a%20b", "_r2g_lsn": "0/300"}

        resolver = ConflictResolver(ConflictPolicy.LAST_WRITE_WINS)
        ok = resolver.resolve_insert(mock_writer, "users", {"_key": "a%20b"}, lsn="0/100")

        assert ok is False
        mock_writer.get_document.assert_called_once_with("users", "a%20b")

    def test_replace_stamps_lsn(self, mock_writer):
        resolver = ConflictResolver(ConflictPolicy.LAST_WRITE_WINS)
        ok = resolver.resolve_replace(
            mock_writer, "users", {"_key": "1", "name": "Bob"}, lsn="0/200"
        )
        assert ok is True
        call_args = mock_writer.replace_document.call_args[0]
        assert call_args[1]["_r2g_lsn"] == "0/200"

    def test_missing_replace_inserts(self, mock_writer):
        mock_writer.replace_document.side_effect = Exception("document not found (1202)")
        resolver = ConflictResolver(ConflictPolicy.LAST_WRITE_WINS)
        assert resolver.resolve_replace(mock_writer, "users", {"_key": "1"}, lsn="0/200") is True
        mock_writer.insert_document.assert_called_once_with("users", {"_key": "1", "_r2g_lsn": "0/200"})
        assert resolver.log.events[0].conflict_type == ConflictType.REPLACE_MISSING
        assert resolver.log.events[0].resolution == "inserted (was missing)"

    def test_insert_stamps_lsn(self, mock_writer):
        # Without it, an older update has nothing to be compared with.
        ConflictResolver(ConflictPolicy.LAST_WRITE_WINS).resolve_insert(
            mock_writer, "users", {"_key": "1"}, lsn="0/200")
        assert mock_writer.insert_document.call_args[0][1] == {"_key": "1", "_r2g_lsn": "0/200"}

    @pytest.mark.parametrize("stored, lsn, applied", [
        ("0/300", "0/200", False),
        ("0/300", "0/300", True),  # the same change again
        ("0/300", "0/400", True),
        ("0/9000000", "0/10000000", True),  # as text, 1 sorts before 9
        ("0/10000000", "0/9000000", False),
        ("9/0", "10/0", True),
        ("0/FFFFFFFF", "1/0", True),
        ("0/a0", "0/B0", True),
        ("99", "100", True),  # Debezium's decimal
        ("4294967296", "0/FFFFFFFF", False),  # 1/0 in decimal, read from both
        (None, "0/1", True),  # bulk loaded
        ("0/300", None, True),
        ("0/300", "binlog.000003:154", True),
    ])
    @pytest.mark.parametrize("operation", ["insert", "replace", "delete"])
    def test_only_a_change_older_than_the_document_is_skipped(
            self, mock_writer, operation, stored, lsn, applied):
        mock_writer.get_document.return_value = {"_key": "1"} | ({"_r2g_lsn": stored} if stored else {})
        mock_writer.insert_document.side_effect = Exception("unique constraint violated (1210)")
        resolver = ConflictResolver(ConflictPolicy.LAST_WRITE_WINS)
        subject = "1" if operation == "delete" else {"_key": "1", "name": "Bob"}

        assert getattr(resolver, f"resolve_{operation}")(mock_writer, "users", subject, lsn=lsn) is applied

        write = mock_writer.delete_document if operation == "delete" else mock_writer.replace_document
        assert write.call_count == applied
        if not applied:
            assert resolver.log.events[-1].resolution == "skipped (stale LSN)"
            kind = ConflictType.INSERT_DUPLICATE if operation == "insert" else ConflictType.STALE_OVERWRITE
            assert resolver.log.events[-1].conflict_type == kind

    def test_a_change_without_a_position_is_reported_once(self, mock_writer, monkeypatch):
        seen: list[str] = []
        monkeypatch.setattr("r2g.cdc.conflict.logger.warning", lambda event, **k: seen.append(event))
        resolver = ConflictResolver(ConflictPolicy.LAST_WRITE_WINS)
        for lsn in (None, "x", None):
            assert resolver.resolve_replace(mock_writer, "users", {"_key": "1"}, lsn=lsn)
        assert seen == ["cdc_change_without_position"]

    def test_a_failed_read_does_not_let_the_change_through(self, mock_writer):
        mock_writer.get_document.side_effect = ConnectionError("lost connection")
        with pytest.raises(ConnectionError):
            ConflictResolver(ConflictPolicy.LAST_WRITE_WINS).resolve_replace(
                mock_writer, "users", {"_key": "1"}, lsn="0/200")
        mock_writer.replace_document.assert_not_called()

    def test_other_policies_do_not_read_the_stored_document(self, mock_writer):
        resolver = ConflictResolver(ConflictPolicy.SOURCE_WINS)
        resolver.resolve_replace(mock_writer, "users", {"_key": "1"}, lsn="0/200")
        resolver.resolve_delete(mock_writer, "users", "1", lsn="0/200")
        mock_writer.get_document.assert_not_called()
        assert mock_writer.replace_document.call_args[0][1] == {"_key": "1"}


# ======================================================================
# Non-conflict errors propagate
# ======================================================================


class TestNonConflictErrors:
    def test_connection_error_propagates(self, mock_writer):
        mock_writer.insert_document.side_effect = ConnectionError("lost connection")
        resolver = ConflictResolver(ConflictPolicy.SOURCE_WINS)
        with pytest.raises(ConnectionError):
            resolver.resolve_insert(mock_writer, "users", {"_key": "1"})

    def test_server_error_propagates(self, mock_writer):
        mock_writer.replace_document.side_effect = RuntimeError("server 500")
        resolver = ConflictResolver(ConflictPolicy.SOURCE_WINS)
        with pytest.raises(RuntimeError):
            resolver.resolve_replace(mock_writer, "users", {"_key": "1"})


# ======================================================================
# CDCHandler with conflict policy integration
# ======================================================================


@pytest.fixture
def schema():
    return Schema(tables={
        "users": Table(
            name="users",
            columns=[
                Column(name="id", data_type="integer", is_primary_key=True),
                Column(name="name", data_type="text"),
            ],
            primary_key=["id"],
        ),
    })


@pytest.fixture
def config():
    return MappingConfig(
        collections={
            "users": CollectionMapping(source_table="users", target_collection="users"),
        },
    )


class TestHandlerConflictIntegration:
    def test_default_policy_is_source_wins(self, mock_writer, schema, config):
        handler = CDCHandler(mock_writer, schema, config)
        assert handler.resolver.policy == ConflictPolicy.SOURCE_WINS

    def test_custom_policy(self, mock_writer, schema, config):
        handler = CDCHandler(
            mock_writer, schema, config,
            conflict_policy=ConflictPolicy.LOG_AND_SKIP,
        )
        assert handler.resolver.policy == ConflictPolicy.LOG_AND_SKIP

    @pytest.mark.parametrize("operation, new, old", [
        (ChangeOperation.UPDATE, {"id": 1, "name": "old"}, {"id": 1}),
        (ChangeOperation.DELETE, None, {"id": 1}),
    ])
    def test_a_late_change_is_skipped(self, mock_writer, schema, config, operation, new, old):
        mock_writer.get_document.return_value = {"_key": "1", "_r2g_lsn": "0/300"}
        handler = CDCHandler(mock_writer, schema, config, conflict_policy=ConflictPolicy.LAST_WRITE_WINS)
        handler.handle_event(ChangeEvent(
            operation=operation, table_name="users", new_row=new, old_row=old, lsn="0/200"))
        assert (handler.stats.deltas_skipped, handler.stats.deltas_applied) == (1, 0)
        mock_writer.replace_document.assert_not_called()
        mock_writer.delete_document.assert_not_called()

    def test_handler_tracks_skipped(self, mock_writer, schema, config):
        mock_writer.insert_document.side_effect = Exception("unique constraint violated")
        handler = CDCHandler(
            mock_writer, schema, config,
            conflict_policy=ConflictPolicy.LOG_AND_SKIP,
        )
        evt = ChangeEvent(
            operation=ChangeOperation.INSERT,
            table_name="users",
            new_row={"id": 1, "name": "Alice"},
        )
        handler.handle_event(evt)
        assert handler.stats.deltas_skipped == 1
        assert handler.stats.deltas_applied == 0

    def test_stats_includes_skipped(self, mock_writer, schema, config):
        handler = CDCHandler(mock_writer, schema, config)
        d = handler.stats.as_dict()
        assert "deltas_skipped" in d
