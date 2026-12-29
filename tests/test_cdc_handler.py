"""Tests for the CDC handler."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from r2g.cdc.conflict import ConflictPolicy
from r2g.cdc.handler import CDCHandler, CDCStats
from r2g.cdc.models import (
    ArangoOperation,
    ChangeEvent,
    ChangeOperation,
)
from r2g.connectors.arango_writer import ArangoWriter
from r2g.types import (
    CollectionMapping,
    Column,
    EdgeDefinition,
    ForeignKey,
    MappingConfig,
    Schema,
    Table,
)


@pytest.fixture
def schema() -> Schema:
    return Schema(tables={
        "users": Table(
            name="users",
            columns=[
                Column(name="id", data_type="integer", is_primary_key=True),
                Column(name="name", data_type="text"),
            ],
            primary_key=["id"],
        ),
        "orders": Table(
            name="orders",
            columns=[
                Column(name="id", data_type="integer", is_primary_key=True),
                Column(name="user_id", data_type="integer"),
                Column(name="total", data_type="numeric"),
            ],
            primary_key=["id"],
            foreign_keys=[
                ForeignKey(column="user_id", foreign_table="users", foreign_column="id"),
            ],
        ),
    })


@pytest.fixture
def config() -> MappingConfig:
    return MappingConfig(
        collections={
            "users": CollectionMapping(source_table="users", target_collection="users"),
            "orders": CollectionMapping(source_table="orders", target_collection="orders"),
        },
        edges=[
            EdgeDefinition(
                edge_collection="orders_to_users",
                from_collection="orders",
                to_collection="users",
                from_field="user_id",
                to_field="id",
            ),
        ],
    )


@pytest.fixture
def mock_writer():
    writer = MagicMock(spec=ArangoWriter)
    writer.ensure_collection = MagicMock()
    writer.insert_document = MagicMock(return_value={"_key": "1"})
    writer.replace_document = MagicMock(return_value={"_key": "1"})
    writer.delete_document = MagicMock(return_value=True)
    writer.apply_delta = MagicMock()
    return writer


class TestHandleEvent:
    def test_insert_event(self, schema, config, mock_writer):
        handler = CDCHandler(mock_writer, schema, config)
        evt = ChangeEvent(
            operation=ChangeOperation.INSERT,
            table_name="users",
            new_row={"id": 1, "name": "Alice"},
            lsn="0/ABC",
        )
        deltas = handler.handle_event(evt)
        assert len(deltas) == 1
        assert handler.stats.events_received == 1
        assert handler.stats.deltas_applied == 1
        assert handler.stats.last_lsn == "0/ABC"
        mock_writer.insert_document.assert_called_once()

    def test_insert_with_edge(self, schema, config, mock_writer):
        handler = CDCHandler(mock_writer, schema, config)
        evt = ChangeEvent(
            operation=ChangeOperation.INSERT,
            table_name="orders",
            new_row={"id": 5, "user_id": 1, "total": 99.99},
        )
        deltas = handler.handle_event(evt)
        assert len(deltas) == 2
        assert handler.stats.deltas_applied == 2
        assert mock_writer.insert_document.call_count == 2

    def test_delete_event(self, schema, config, mock_writer):
        handler = CDCHandler(mock_writer, schema, config)
        evt = ChangeEvent(
            operation=ChangeOperation.DELETE,
            table_name="users",
            old_row={"id": 1, "name": "Alice"},
        )
        deltas = handler.handle_event(evt)
        assert len(deltas) == 1
        assert deltas[0].operation == ArangoOperation.DELETE


class TestTemporalMode:
    @pytest.fixture
    def temporal_writer(self):
        w = MagicMock(spec=ArangoWriter)
        w.ensure_collection = MagicMock()
        w.import_batch = MagicMock(return_value={"created": 1, "errors": 0})
        w.execute_aql = MagicMock(return_value=[])
        w.db = MagicMock()
        return w

    def _imports(self, writer):
        out: dict[str, list] = {}
        for call in writer.import_batch.call_args_list:
            out.setdefault(call.args[0], []).extend(call.args[1])
        return out

    def test_insert_routes_through_temporal_applier(self, schema, config, temporal_writer):
        handler = CDCHandler(temporal_writer, schema, config, temporal=True)
        evt = ChangeEvent(
            operation=ChangeOperation.INSERT,
            table_name="users",
            new_row={"id": 1, "name": "Alice"},
        )
        handler.handle_event(evt)
        imports = self._imports(temporal_writer)
        # versioned entity + proxies written
        assert imports["users"][0]["_key"] == "1-0"
        assert "usersProxyIn" in imports
        assert "usersProxyOut" in imports

    def test_edge_upsert_attaches_to_proxies(self, schema, config, temporal_writer):
        handler = CDCHandler(temporal_writer, schema, config, temporal=True)
        evt = ChangeEvent(
            operation=ChangeOperation.INSERT,
            table_name="orders",
            new_row={"id": 5, "user_id": 1, "total": 99.99},
        )
        handler.handle_event(evt)
        imports = self._imports(temporal_writer)
        edges = imports.get("orders_to_users", [])
        assert edges, "expected a topology edge"
        edge = edges[0]
        assert edge["_from"].startswith("ordersProxyOut/")
        assert edge["_to"].startswith("usersProxyIn/")

    def test_edge_delete_is_preserved_not_applied(self, schema, config, temporal_writer):
        handler = CDCHandler(temporal_writer, schema, config, temporal=True)
        evt = ChangeEvent(
            operation=ChangeOperation.DELETE,
            table_name="orders",
            old_row={"id": 5, "user_id": 1, "total": 99.99},
        )
        handler.handle_event(evt)
        # the topology edge must NOT be imported on delete (soft-delete only)
        imports = self._imports(temporal_writer)
        assert "orders_to_users" not in imports
        assert handler.stats.deltas_skipped >= 1


class TestHandleEvents:
    def test_multiple_events(self, schema, config, mock_writer):
        handler = CDCHandler(mock_writer, schema, config)
        events = [
            ChangeEvent(
                operation=ChangeOperation.INSERT,
                table_name="users",
                new_row={"id": 1, "name": "Alice"},
            ),
            ChangeEvent(
                operation=ChangeOperation.INSERT,
                table_name="users",
                new_row={"id": 2, "name": "Bob"},
            ),
        ]
        stats = handler.handle_events(events)
        assert stats.events_received == 2
        assert stats.deltas_applied == 2


class TestHandleTransaction:
    def test_transaction_batch(self, schema, config, mock_writer):
        handler = CDCHandler(mock_writer, schema, config)
        events = [
            ChangeEvent(
                operation=ChangeOperation.INSERT,
                table_name="users",
                new_row={"id": 1, "name": "Alice"},
                transaction_id=42,
                lsn="0/100",
            ),
            ChangeEvent(
                operation=ChangeOperation.INSERT,
                table_name="orders",
                new_row={"id": 10, "user_id": 1, "total": 50.0},
                transaction_id=42,
                lsn="0/101",
            ),
        ]
        batch = handler.handle_transaction(events)
        assert batch.transaction_id == 42
        assert batch.lsn == "0/101"
        assert batch.source_events == 2
        assert len(batch.deltas) == 3
        assert handler.stats.transactions_completed == 1

    def test_the_no_op_check_does_not_stop_a_transaction_either(self, schema, config, mock_writer):
        """It transforms the old row too, and that row may be the one without its identity."""
        config.collections["users"].key_fields = ["id"]
        handler = CDCHandler(mock_writer, schema, config, skip_noop_updates=True)
        batch = handler.handle_transaction([
            ChangeEvent(operation=ChangeOperation.UPDATE, table_name="users", transaction_id=7,
                        old_row={"name": "no key"}, new_row={"id": None, "name": "still none"}),
            ChangeEvent(operation=ChangeOperation.INSERT, table_name="users", transaction_id=7,
                        new_row={"id": 2, "name": "Bob"}),
        ])
        assert [d.key for d in batch.deltas] == ["2"] and handler.stats.deltas_failed == 1


class TestAKeyThatChanged:
    """Checked against PostgreSQL and ArangoDB in tests/integration/test_pg_capture_live.py."""

    @staticmethod
    def _moved(old: int, new: int, **kwargs) -> ChangeEvent:
        return ChangeEvent(operation=ChangeOperation.UPDATE, table_name="users", transaction_id=1,
                           old_row={"id": old, "name": "x"}, new_row={"id": new, "name": "x"}, **kwargs)

    @pytest.mark.parametrize(("held", "deleted"), [({"_key": "2"}, ["1"]), (None, ["1", "2"])],
                             ids=["two-rows", "one-row-twice"])
    def test_a_key_another_row_took_is_not_deleted(self, schema, config, mock_writer, held, deleted):
        mock_writer.get_document.return_value = held
        CDCHandler(mock_writer, schema, config).handle_transaction(
            [self._moved(1, 2), self._moved(2, 3)])
        assert [c.args for c in mock_writer.delete_document.call_args_list] == [
            ("users", k) for k in deleted]

    def test_a_key_that_cannot_be_checked_is_not_deleted(self, schema, config, mock_writer):
        mock_writer.get_document.side_effect = RuntimeError("arango down")
        handler = CDCHandler(mock_writer, schema, config)
        handler.handle_transaction([self._moved(1, 2), self._moved(2, 3)])
        mock_writer.delete_document.assert_called_once_with("users", "1")
        assert handler.stats.deltas_applied == 3

    def test_nothing_is_deleted_when_the_new_row_was_not_written(self, schema, config, mock_writer):
        mock_writer.replace_document.side_effect = RuntimeError("arango down")
        handler = CDCHandler(mock_writer, schema, config)
        handler.handle_event(self._moved(1, 2))
        handler.handle_event(ChangeEvent(operation=ChangeOperation.UPDATE, table_name="orders",
                                         new_row={"id": 1, "user_id": 1, "total": 1}))
        mock_writer.delete_document.assert_not_called()
        mock_writer.edge_keys_from.assert_not_called()
        assert handler.stats.deltas_failed == 3

    @pytest.mark.parametrize("policy", list(ConflictPolicy))
    def test_a_missing_document_is_written_and_is_no_conflict(self, schema, config, mock_writer, policy):
        mock_writer.replace_document.side_effect = RuntimeError("[ERR 1202] document not found")
        mock_writer.get_document.return_value = None
        handler = CDCHandler(mock_writer, schema, config, conflict_policy=policy)
        handler.handle_event(self._moved(1, 2, lsn="0/1"))
        assert mock_writer.insert_document.call_count == 1
        assert handler.stats.deltas_applied == 2 and handler.resolver.log.total == 0

    @pytest.mark.parametrize(("stored", "missing"), [({"name": "long"}, None), (None, ["name"])])
    def test_a_value_the_source_did_not_send_moves_with_it(
            self, schema, config, mock_writer, stored, missing):
        mock_writer.get_document.return_value = stored
        with patch("r2g.cdc.handler.logger") as log:
            CDCHandler(mock_writer, schema, config).handle_event(ChangeEvent(
                operation=ChangeOperation.UPDATE, table_name="users", old_row={"id": 1},
                new_row={"id": 2}, unsent_columns=["name"]))
        mock_writer.replace_document.assert_called_once_with("users", {"_key": "2", "id": 2, **(stored or {})})
        assert missing == (log.warning.call_args.kwargs["missing_fields"] if log.warning.called else None)

    def test_a_late_change_does_not_touch_the_edges(self, schema, config, mock_writer):
        mock_writer.get_document.return_value = {"_key": "1", "_r2g_lsn": "0/9"}
        handler = CDCHandler(mock_writer, schema, config, conflict_policy=ConflictPolicy.LAST_WRITE_WINS)
        handler.handle_event(ChangeEvent(operation=ChangeOperation.UPDATE, table_name="orders", lsn="0/1",
                                         new_row={"id": 1, "user_id": 1, "total": 1}))
        assert handler.stats.deltas_skipped == 3 and handler.stats.deltas_applied == 0
        mock_writer.edge_keys_from.assert_not_called()

    def test_the_graph_is_asked_for_the_edges_the_source_did_not_send(self, schema, config, mock_writer):
        mock_writer.edge_keys_from.return_value = ["1_7", "1_8"]
        handler = CDCHandler(mock_writer, schema, config)
        handler.handle_event(ChangeEvent(operation=ChangeOperation.UPDATE, table_name="orders",
                                         new_row={"id": 1, "user_id": 1, "total": 1}))
        mock_writer.edge_keys_from.assert_called_once_with(
            "orders_to_users", "orders/1", keep=["1_1"], match={})
        assert [c.args[1] for c in mock_writer.delete_document.call_args_list] == ["1_7", "1_8"]
        assert handler.stats.deltas_applied == 4

    def test_temporal_mode_expires_the_old_version_and_keeps_topology(self, schema, config, mock_writer):
        mock_writer.execute_aql.side_effect = lambda query, bind: (
            [{"live": None, "next": 0}] if "LET live" in query else [])
        handler = CDCHandler(mock_writer, schema, config, temporal=True)
        with patch.object(handler._temporal_applier, "apply_delete") as expire:
            handler.handle_event(self._moved(1, 2))
            handler.handle_event(ChangeEvent(operation=ChangeOperation.UPDATE, table_name="orders",
                                             new_row={"id": 1, "user_id": 1, "total": 1}))
        expire.assert_called_once_with("users", "1")
        edges = [c for c in mock_writer.import_batch.call_args_list if c.args[0] == "orders_to_users"]
        assert len(edges) == 1
        mock_writer.edge_keys_from.assert_not_called()


class TestHandleBatch:
    """What a PostgreSQL slot or a Kafka topic hands over is not sent again, so one row
    without its key must not take the rest of the poll with it."""

    @pytest.mark.parametrize("bad_row", [
        pytest.param({"id": None, "name": "no key"}, id="null-key"),
        pytest.param({"name": "no key"}, id="missing-key"),
    ])
    @pytest.mark.parametrize("key_fields", [[], ["id"]], ids=["primary-key", "selected-identity"])
    @pytest.mark.parametrize("bad_txn", [7, 8], ids=["same-transaction", "its-own"])
    def test_one_row_without_its_key_loses_only_itself(
            self, schema, config, mock_writer, key_fields, bad_row, bad_txn):
        config.collections["users"].key_fields = key_fields
        handler = CDCHandler(mock_writer, schema, config)
        handler.handle_batch([
            ChangeEvent(operation=ChangeOperation.INSERT, table_name="users", new_row=row,
                        transaction_id=txn, lsn=lsn)
            for row, txn, lsn in [
                (bad_row, bad_txn, "0/200"),
                ({"id": 2, "name": "Bob"}, 7, "0/201"),
                ({"id": 3, "name": "Cy"}, 9, "0/300"),
            ]
        ])
        written = [c.args[1]["_key"] for c in mock_writer.insert_document.call_args_list]
        assert written == ["2", "3"]
        assert (handler.stats.events_received, handler.stats.deltas_applied,
                handler.stats.deltas_failed) == (3, 2, 1)
        assert handler.stats.last_lsn == "0/300"

    def test_a_source_that_sends_the_change_again_still_gets_the_error(
            self, schema, config, mock_writer):
        """Delta and Snowflake hold their position on it, so nothing is lost by stopping."""
        event = ChangeEvent(operation=ChangeOperation.INSERT, table_name="users",
                            new_row={"id": None, "name": "no key"})
        with pytest.raises(ValueError, match="missing key value"):
            CDCHandler(mock_writer, schema, config).handle_event(event)


class TestGroupByTransaction:
    def test_groups_by_txn_id(self, schema, config, mock_writer):
        handler = CDCHandler(mock_writer, schema, config)
        events = [
            ChangeEvent(operation=ChangeOperation.INSERT, table_name="users", new_row={"id": 1}, transaction_id=1),
            ChangeEvent(operation=ChangeOperation.INSERT, table_name="users", new_row={"id": 2}, transaction_id=2),
            ChangeEvent(operation=ChangeOperation.INSERT, table_name="users", new_row={"id": 3}, transaction_id=1),
        ]
        groups = handler.group_by_transaction(events)
        assert len(groups) == 2
        assert len(groups[0]) == 2
        assert groups[0][0].new_row["id"] == 1
        assert groups[0][1].new_row["id"] == 3
        assert len(groups[1]) == 1

    def test_no_txn_id_individual_groups(self, schema, config, mock_writer):
        handler = CDCHandler(mock_writer, schema, config)
        events = [
            ChangeEvent(operation=ChangeOperation.INSERT, table_name="users", new_row={"id": 1}),
            ChangeEvent(operation=ChangeOperation.INSERT, table_name="users", new_row={"id": 2}),
        ]
        groups = handler.group_by_transaction(events)
        assert len(groups) == 2
        assert all(len(g) == 1 for g in groups)


class TestDeltaFailure:
    def test_failed_delta_increments_counter(self, schema, config):
        writer = MagicMock(spec=ArangoWriter)
        writer.ensure_collection = MagicMock()
        writer.insert_document = MagicMock(side_effect=RuntimeError("connection lost"))
        handler = CDCHandler(writer, schema, config)
        evt = ChangeEvent(
            operation=ChangeOperation.INSERT,
            table_name="users",
            new_row={"id": 1, "name": "Alice"},
        )
        deltas = handler.handle_event(evt)
        assert len(deltas) == 1
        assert handler.stats.deltas_failed == 1
        assert handler.stats.deltas_applied == 0


class TestProgressCallback:
    def test_callback_invoked(self, schema, config, mock_writer):
        calls = []
        handler = CDCHandler(mock_writer, schema, config, on_progress=lambda *a: calls.append(a))
        evt = ChangeEvent(
            operation=ChangeOperation.INSERT,
            table_name="users",
            new_row={"id": 1, "name": "Alice"},
        )
        handler.handle_event(evt)
        assert len(calls) == 1
        assert calls[0] == ("event", 1, 1)


class TestCDCStats:
    def test_as_dict(self):
        stats = CDCStats()
        stats.events_received = 5
        stats.deltas_applied = 10
        stats.last_lsn = "0/ABC"
        d = stats.as_dict()
        assert d["events_received"] == 5
        assert d["deltas_applied"] == 10
        assert d["last_lsn"] == "0/ABC"
