from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from r2g.connectors.arango_writer import ArangoWriter, ImportBatchError


@pytest.fixture
def writer():
    return ArangoWriter(
        endpoint="http://localhost:8529",
        database="test_db",
        username="root",
        password="secret",
    )


class TestInit:
    def test_stores_connection_params(self, writer):
        assert writer.endpoint == "http://localhost:8529"
        assert writer.database_name == "test_db"
        assert writer.username == "root"
        assert writer.password == "secret"

    def test_not_connected_initially(self, writer):
        assert writer._client is None
        assert writer._db is None


class TestConnect:
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_creates_client_and_db(self, mock_client_cls, writer):
        mock_client = MagicMock()
        mock_db = MagicMock()
        mock_client_cls.return_value = mock_client
        mock_client.db.return_value = mock_db

        result = writer.connect()

        mock_client_cls.assert_called_once()
        assert mock_client_cls.call_args.kwargs["hosts"] == "http://localhost:8529"
        mock_client.db.assert_called_once_with("test_db", username="root", password="secret")
        assert result is mock_db
        assert writer._db is mock_db


class TestEnsureCollection:
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_creates_collection_when_missing(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_db.has_collection.return_value = False
        mock_client_cls.return_value.db.return_value = mock_db

        writer.connect()
        writer.ensure_collection("users", edge=False)

        mock_db.create_collection.assert_called_once_with("users", edge=False)

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_skips_existing_collection(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_db.has_collection.return_value = True
        mock_client_cls.return_value.db.return_value = mock_db

        writer.connect()
        writer.ensure_collection("users", edge=False)

        mock_db.create_collection.assert_not_called()


class TestExecuteAql:
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_executes_query_and_returns_list(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_db.aql.execute.return_value = iter([{"slug": "a-b"}, {"slug": "c-d"}])
        mock_client_cls.return_value.db.return_value = mock_db

        writer.connect()
        out = writer.execute_aql("FOR row IN @rows RETURN row", {"rows": [1, 2]})

        assert out == [{"slug": "a-b"}, {"slug": "c-d"}]
        mock_db.aql.execute.assert_called_once_with(
            "FOR row IN @rows RETURN row", bind_vars={"rows": [1, 2]}
        )

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_defaults_bind_vars_to_empty(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_db.aql.execute.return_value = iter([])
        mock_client_cls.return_value.db.return_value = mock_db

        writer.connect()
        writer.execute_aql("RETURN 1")

        mock_db.aql.execute.assert_called_once_with("RETURN 1", bind_vars={})


class TestImportBatch:
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_imports_documents(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_coll = MagicMock()
        mock_coll.import_bulk.return_value = {"created": 3, "errors": 0, "empty": 0, "updated": 0, "ignored": 0}
        mock_db.collection.return_value = mock_coll
        mock_client_cls.return_value.db.return_value = mock_db

        writer.connect()
        docs = [{"_key": "1", "name": "a"}, {"_key": "2", "name": "b"}, {"_key": "3", "name": "c"}]
        result = writer.import_batch("users", docs)

        mock_coll.import_bulk.assert_called_once_with(
            docs, on_duplicate="replace", halt_on_error=False, details=True,
        )
        assert result["created"] == 3

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_empty_batch_returns_zeros(self, mock_client_cls, writer):
        mock_client_cls.return_value.db.return_value = MagicMock()
        writer.connect()
        result = writer.import_batch("users", [])
        assert result["created"] == 0


class TestImportBatchErrors:
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_raises_on_document_errors(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_coll = MagicMock()
        mock_coll.import_bulk.return_value = {
            "created": 1, "errors": 2, "empty": 0, "updated": 0, "ignored": 0,
            "details": ["doc at pos 1: unique constraint violated", "doc at pos 2: invalid key"],
        }
        mock_db.collection.return_value = mock_coll
        mock_client_cls.return_value.db.return_value = mock_db

        writer.connect()
        with pytest.raises(ImportBatchError) as exc_info:
            writer.import_batch("users", [{"_key": "1"}, {"_key": "2"}, {"_key": "3"}])

        assert exc_info.value.error_count == 2
        assert exc_info.value.total_count == 3
        assert exc_info.value.collection == "users"
        assert len(exc_info.value.details) == 2

    def test_import_batch_error_message(self):
        err = ImportBatchError("col", error_count=5, total_count=100, details=["a", "b"])
        assert "5/100" in str(err)
        assert "col" in str(err)


class TestEnsureDatabase:
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_creates_missing_database(self, mock_client_cls, writer):
        mock_client = MagicMock()
        sys_db = MagicMock()
        sys_db.has_database.return_value = False
        mock_client.db.return_value = sys_db
        mock_client_cls.return_value = mock_client

        writer.ensure_database()

        mock_client.db.assert_called_once_with("_system", username="root", password="secret")
        sys_db.has_database.assert_called_once_with("test_db")
        sys_db.create_database.assert_called_once_with("test_db")
        mock_client.close.assert_called_once()

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_noop_when_database_exists(self, mock_client_cls, writer):
        mock_client = MagicMock()
        sys_db = MagicMock()
        sys_db.has_database.return_value = True
        mock_client.db.return_value = sys_db
        mock_client_cls.return_value = mock_client

        writer.ensure_database()

        sys_db.create_database.assert_not_called()
        mock_client.close.assert_called_once()

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_noop_for_system_database(self, mock_client_cls):
        sys_writer = ArangoWriter(database="_system", username="root", password="secret")
        sys_writer.ensure_database()
        mock_client_cls.assert_not_called()


class TestCreateNamedGraph:
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_creates_graph(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_db.has_graph.return_value = False
        mock_client_cls.return_value.db.return_value = mock_db

        writer.connect()
        edge_defs = [
            {"edge_collection": "edges", "from_vertex_collections": ["a"], "to_vertex_collections": ["b"]}
        ]
        writer.create_named_graph("my_graph", edge_defs)

        mock_db.create_graph.assert_called_once_with("my_graph", edge_definitions=edge_defs)

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_drops_existing_graph_first(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_db.has_graph.return_value = True
        mock_client_cls.return_value.db.return_value = mock_db

        writer.connect()
        writer.create_named_graph("my_graph", [])

        mock_db.delete_graph.assert_called_once_with("my_graph", drop_collections=False)
        mock_db.create_graph.assert_called_once()


class TestDropCollection:
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_drops_existing(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_db.has_collection.return_value = True
        mock_client_cls.return_value.db.return_value = mock_db

        writer.connect()
        assert writer.drop_collection("users") is True
        mock_db.delete_collection.assert_called_once_with("users")

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_noop_when_missing(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_db.has_collection.return_value = False
        mock_client_cls.return_value.db.return_value = mock_db

        writer.connect()
        assert writer.drop_collection("users") is False
        mock_db.delete_collection.assert_not_called()


class TestRetryLogic:
    @patch("r2g.connectors.arango_writer.time.sleep")
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_retries_on_connection_error(self, mock_client_cls, mock_sleep):
        mock_db = MagicMock()
        mock_coll = MagicMock()
        mock_coll.import_bulk.side_effect = [
            ConnectionError("timeout"),
            {"created": 2, "errors": 0, "empty": 0, "updated": 0, "ignored": 0},
        ]
        mock_db.collection.return_value = mock_coll
        mock_client_cls.return_value.db.return_value = mock_db

        w = ArangoWriter(max_retries=3, database="graphdb")
        w.connect()
        result = w.import_batch("test", [{"_key": "1"}])

        assert result["created"] == 2
        assert mock_coll.import_bulk.call_count == 2
        mock_sleep.assert_called_once_with(1)

    @patch("r2g.connectors.arango_writer.time.sleep")
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_raises_after_max_retries(self, mock_client_cls, mock_sleep):
        mock_db = MagicMock()
        mock_coll = MagicMock()
        mock_coll.import_bulk.side_effect = ConnectionError("down")
        mock_db.collection.return_value = mock_coll
        mock_client_cls.return_value.db.return_value = mock_db

        w = ArangoWriter(max_retries=2, database="graphdb")
        w.connect()
        with pytest.raises(ConnectionError):
            w.import_batch("test", [{"_key": "1"}])

        assert mock_coll.import_bulk.call_count == 3
        assert mock_sleep.call_count == 2

    @patch("r2g.connectors.arango_writer.time.sleep")
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_exponential_backoff(self, mock_client_cls, mock_sleep):
        mock_db = MagicMock()
        mock_coll = MagicMock()
        mock_coll.import_bulk.side_effect = [
            ConnectionError("1"),
            ConnectionError("2"),
            {"created": 1, "errors": 0, "empty": 0, "updated": 0, "ignored": 0},
        ]
        mock_db.collection.return_value = mock_coll
        mock_client_cls.return_value.db.return_value = mock_db

        w = ArangoWriter(max_retries=3, database="graphdb")
        w.connect()
        w.import_batch("test", [{"_key": "1"}])

        assert mock_sleep.call_args_list[0][0][0] == 1  # 2^0
        assert mock_sleep.call_args_list[1][0][0] == 2  # 2^1

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_no_retry_on_non_retryable_error(self, mock_client_cls):
        mock_db = MagicMock()
        mock_coll = MagicMock()
        mock_coll.import_bulk.side_effect = ValueError("bad data")
        mock_db.collection.return_value = mock_coll
        mock_client_cls.return_value.db.return_value = mock_db

        w = ArangoWriter(max_retries=3, database="graphdb")
        w.connect()
        with pytest.raises(ValueError, match="bad data"):
            w.import_batch("test", [{"_key": "1"}])

        assert mock_coll.import_bulk.call_count == 1


class TestSingleDocumentOps:
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_insert_document(self, mock_client_cls, writer):
        mock_client = MagicMock()
        mock_client_cls.return_value = mock_client
        mock_db = MagicMock()
        mock_client.db.return_value = mock_db
        mock_coll = MagicMock()
        mock_coll.insert.return_value = {"_key": "1", "_id": "users/1"}
        mock_db.collection.return_value = mock_coll

        writer.connect()
        result = writer.insert_document("users", {"_key": "1", "name": "Alice"})

        mock_coll.insert.assert_called_once()
        assert result["_key"] == "1"

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_replace_document_sends_the_key_in_a_bind_variable(self, mock_client_cls, writer):
        # Not coll.replace: python-arango puts the key in the URL path, where a
        # percent-escape in it is decoded by the server (r2g-arango#103).
        mock_db = MagicMock()
        mock_client_cls.return_value.db.return_value = mock_db
        mock_db.aql.execute.return_value = iter([{"_key": "a%20b", "_id": "users/a%20b"}])

        writer.connect()
        doc = {"_key": "a%20b", "name": "Bob"}
        result = writer.replace_document("users", doc)

        query = mock_db.aql.execute.call_args.args[0]
        assert query.startswith("REPLACE @doc IN @@c ")
        assert mock_db.aql.execute.call_args.kwargs["bind_vars"] == {"@c": "users", "doc": doc}
        mock_db.collection.return_value.replace.assert_not_called()
        assert result["_key"] == "a%20b"

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_replace_document_raises_when_the_key_is_missing(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_client_cls.return_value.db.return_value = mock_db
        mock_db.aql.execute.side_effect = RuntimeError("[ERR 1202] document not found")

        writer.connect()
        with pytest.raises(RuntimeError, match="1202"):
            writer.replace_document("users", {"_key": "gone"})
        assert mock_db.aql.execute.call_count == 1

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_delete_document_reports_a_deletion(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_client_cls.return_value.db.return_value = mock_db
        mock_db.aql.execute.return_value = iter(["a%20b"])

        writer.connect()
        assert writer.delete_document("users", "a%20b") is True
        query = mock_db.aql.execute.call_args.args[0]
        assert "REMOVE k IN @@c" in query
        assert mock_db.aql.execute.call_args.kwargs["bind_vars"] == {
            "@c": "users", "keys": ["a%20b"],
        }
        mock_db.collection.return_value.delete.assert_not_called()

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_delete_document_reports_when_nothing_was_deleted(self, mock_client_cls, writer):
        # It used to return True whatever happened (r2g-arango#103).
        mock_db = MagicMock()
        mock_client_cls.return_value.db.return_value = mock_db
        mock_db.aql.execute.return_value = iter([])

        writer.connect()
        assert writer.delete_document("users", "missing") is False

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_get_document_reads_by_key_through_a_bind_variable(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_client_cls.return_value.db.return_value = mock_db
        mock_db.aql.execute.return_value = iter([{"_key": "a%20b", "v": 1}])

        writer.connect()
        assert writer.get_document("users", "a%20b") == {"_key": "a%20b", "v": 1}
        assert mock_db.aql.execute.call_args.kwargs["bind_vars"] == {
            "@c": "users", "key": "a%20b",
        }
        mock_db.collection.return_value.get.assert_not_called()

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_get_document_returns_none_for_a_missing_key(self, mock_client_cls, writer):
        mock_db = MagicMock()
        mock_client_cls.return_value.db.return_value = mock_db
        mock_db.aql.execute.return_value = iter([])

        writer.connect()
        assert writer.get_document("users", "missing") is None

    @patch("r2g.connectors.arango_writer.time.sleep")
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_by_key_operations_retry_transient_errors(self, mock_client_cls, mock_sleep, writer):
        mock_db = MagicMock()
        mock_client_cls.return_value.db.return_value = mock_db
        mock_db.aql.execute.side_effect = [ConnectionError("blip"), iter([{"_key": "1"}])]

        writer.connect()
        assert writer.replace_document("users", {"_key": "1"})["_key"] == "1"
        assert mock_db.aql.execute.call_count == 2
        mock_sleep.assert_called_once_with(1)

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_apply_delta_insert(self, mock_client_cls, writer):
        from r2g.cdc.models import ArangoDelta, ArangoOperation

        mock_client = MagicMock()
        mock_client_cls.return_value = mock_client
        mock_db = MagicMock()
        mock_client.db.return_value = mock_db
        mock_coll = MagicMock()
        mock_coll.insert.return_value = {"_key": "1"}
        mock_db.collection.return_value = mock_coll
        mock_db.has_collection.return_value = True

        writer.connect()
        delta = ArangoDelta(
            operation=ArangoOperation.INSERT,
            collection="users",
            document={"_key": "1", "name": "Alice"},
        )
        writer.apply_delta(delta)
        mock_coll.insert.assert_called_once()

    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_apply_delta_delete(self, mock_client_cls, writer):
        from r2g.cdc.models import ArangoDelta, ArangoOperation

        mock_client = MagicMock()
        mock_client_cls.return_value = mock_client
        mock_db = MagicMock()
        mock_client.db.return_value = mock_db
        mock_coll = MagicMock()
        mock_db.collection.return_value = mock_coll
        mock_db.has_collection.return_value = True

        writer.connect()
        delta = ArangoDelta(
            operation=ArangoOperation.DELETE,
            collection="users",
            key="42",
        )
        mock_db.aql.execute.return_value = iter(["42"])
        writer.apply_delta(delta)
        assert mock_db.aql.execute.call_args.kwargs["bind_vars"]["keys"] == ["42"]
        mock_coll.delete.assert_not_called()


class TestClose:
    @patch("r2g.connectors.arango_writer.ArangoClient")
    def test_closes_client(self, mock_client_cls, writer):
        mock_client = MagicMock()
        mock_client_cls.return_value = mock_client

        writer.connect()
        writer.close()

        mock_client.close.assert_called_once()
        assert writer._client is None
        assert writer._db is None
