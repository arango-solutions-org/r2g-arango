"""Change capture runs for months and its logs are shipped elsewhere, so they must not hold
the rows it carries: not in a parse error, and not in the key of a table with no identity,
which is the whole row."""

from __future__ import annotations

import traceback
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError

from r2g.cdc import conflict, handler, kafka_parser
from r2g.cdc.conflict import ConflictPolicy
from r2g.cdc.delta_transformer import DeltaTransformer, OwnedScope
from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import ArangoDelta, ChangeEvent, ChangeOperation, TransactionBatch
from r2g.cdc.polled_capture import BatchNotAppliedError, sweep_owned
from r2g.connectors import arango_writer
from r2g.types import CollectionMapping, Column, EdgeDefinition, MappingConfig, Schema, Table

SECRET = "111-22-3333"


def _parts(*, keyed: bool, key_fields=()):
    columns = [Column(name="ssn", data_type="text"), Column(name="name", data_type="text")]
    schema = Schema(tables={
        "people": Table(name="people", columns=columns, primary_key=["name"] if keyed else [],
                        unique_constraints=[["name"]]),
        "notes": Table(name="notes", primary_key=["id"], columns=[
            Column(name="id", data_type="integer"), *columns]),
    })
    config = MappingConfig(
        collections={
            "people": CollectionMapping(source_table="people", target_collection="People",
                                        key_fields=list(key_fields)),
            "notes": CollectionMapping(source_table="notes", target_collection="Notes")},
        edges=[EdgeDefinition(edge_collection="about", from_collection="notes",
                              to_collection="people", from_fields=["ssn", "name"],
                              to_fields=["ssn", "name"])],
    )
    return schema, config


def _event(operation, table="people"):
    row = {"id": 1, "ssn": SECRET, "name": "Ann"}
    if table == "people":
        del row["id"]
    return ChangeEvent(operation=operation, table_name=table, old_row=row,
                       new_row=None if operation == "DELETE" else row)


@pytest.mark.parametrize("model, given", [
    (ChangeEvent, {"operation": "INSERT", "table_name": "t", "new_row": [SECRET]}),
    (ChangeEvent, {"operation": SECRET, "table_name": "t"}),
    (ArangoDelta, {"operation": "INSERT", "collection": "c", "document": SECRET}),
    (TransactionBatch, {"deltas": SECRET}),
])
def test_a_message_that_does_not_validate_is_not_repeated(model, given):
    with pytest.raises(ValidationError) as caught:
        model(**given)
    assert SECRET not in str(caught.value)


def test_an_operation_that_is_no_code_is_not_logged(monkeypatch):
    log = MagicMock()
    monkeypatch.setattr(kafka_parser, "logger", log)
    for row_value in (f"the row is {SECRET}", "Ann Smith"):  # a column may be called "op"
        kafka_parser.DebeziumParser().parse({"op": row_value, "after": {}})
        kafka_parser.FlatJsonParser().parse({"operation": row_value, "table_name": "t"})
    assert log.warning.called and log.debug.called
    assert SECRET not in str(log.mock_calls) and "Ann" not in str(log.mock_calls)
    kafka_parser.DebeziumParser().parse({"op": "z"})
    assert "op='z'" in str(log.mock_calls)


@pytest.mark.parametrize("keyed, key_fields, holds", [
    (False, (), True), (True, (), False), (False, ("name",), False)])
@pytest.mark.parametrize("operation", ["INSERT", "UPDATE", "DELETE"])
def test_only_the_key_of_a_table_without_an_identity_is_hidden(keyed, key_fields, holds, operation):
    schema, config = _parts(keyed=keyed, key_fields=key_fields)
    config.edges.clear()
    deltas = DeltaTransformer(schema, config).transform(_event(operation))
    assert deltas and all(d.key_holds_row is holds for d in deltas)
    for d in deltas:
        assert (d.shown_key == d.effective_key) is not holds
        assert not holds or (d.shown_key.startswith("sha256:") and SECRET in d.effective_key)


@pytest.mark.parametrize("operation", ["INSERT", "DELETE"])
def test_an_edge_pointing_at_one_is_hidden_too(operation):
    schema, config = _parts(keyed=False)
    deltas = DeltaTransformer(schema, config).transform(_event(operation, "notes"))
    assert {(d.is_edge, d.key_holds_row) for d in deltas} == {(False, False), (True, True)}


@pytest.mark.parametrize("policy", [ConflictPolicy.SOURCE_WINS, ConflictPolicy.LOG_AND_SKIP])
@pytest.mark.parametrize("says", ["unique constraint violated", "document not found", "lost the server"])
@pytest.mark.parametrize("operation", ["INSERT", "UPDATE", "DELETE"])
def test_no_conflict_or_failure_logs_the_row(monkeypatch, policy, says, operation):
    log = MagicMock()
    monkeypatch.setattr(handler, "logger", log)
    monkeypatch.setattr(conflict, "logger", log)
    schema, config = _parts(keyed=False)
    writer = MagicMock()

    def fails(_collection, given, **_):
        raise RuntimeError(f"{says}: {given if isinstance(given, str) else given['_key']}")

    writer.insert_document.side_effect = fails
    writer.replace_document.side_effect = fails
    writer.delete_document.side_effect = fails
    cdc = CDCHandler(writer, schema, config, conflict_policy=policy)
    for delta in cdc.transformer.transform(_event(operation)):
        assert SECRET in delta.effective_key
        cdc.apply_delta(delta)
    assert log.mock_calls and SECRET not in str(log.mock_calls)


@pytest.mark.parametrize("policy", list(ConflictPolicy))
@pytest.mark.parametrize("table", ["people", "notes"])
def test_an_error_that_names_another_document_is_not_logged_or_raised(monkeypatch, policy, table):
    """A unique index names the document it found, and an edge error an end of the edge.
    Under ``fail`` the listener logs what is raised."""
    log = MagicMock()
    monkeypatch.setattr(handler, "logger", log)
    monkeypatch.setattr(conflict, "logger", log)
    schema, config = _parts(keyed=False)
    writer = MagicMock()
    error = RuntimeError(f"unique constraint violated - conflicting key: {SECRET}_Bob")
    writer.insert_document.side_effect = writer.replace_document.side_effect = error
    cdc = CDCHandler(writer, schema, config, conflict_policy=policy)
    for delta in cdc.transformer.transform(_event("INSERT", table)):
        if not delta.key_holds_row:
            continue  # ArangoDB's error for a table with a key is its own to tell
        try:
            cdc.apply_delta(delta)
        except Exception as exc:  # noqa: BLE001
            assert policy is ConflictPolicy.FAIL
            assert SECRET not in "".join(traceback.format_exception(exc))
            assert delta.shown_key in str(exc)
        else:
            assert policy is not ConflictPolicy.FAIL
    assert SECRET not in str(log.mock_calls)


@pytest.mark.parametrize("lsn", ["0/1", None, "no position"])
@pytest.mark.parametrize("operation", ["INSERT", "UPDATE", "DELETE"])
def test_a_change_that_is_out_of_date_or_has_no_position_does_not_log_the_row(monkeypatch, lsn, operation):
    log = MagicMock()
    monkeypatch.setattr(conflict, "logger", log)
    schema, config = _parts(keyed=False)
    writer = MagicMock()
    writer.insert_document.side_effect = RuntimeError("unique constraint violated")
    writer.get_document.return_value = {"_r2g_lsn": "0/9"}
    cdc = CDCHandler(writer, schema, config, conflict_policy=ConflictPolicy.LAST_WRITE_WINS)
    cdc.handle_event(_event(operation).model_copy(update={"lsn": lsn}))
    assert log.mock_calls or (operation == "INSERT" and lsn == "0/1")
    assert SECRET not in str(log.mock_calls)


def test_arangodbs_own_error_is_raised_for_a_table_with_a_key():
    schema, config = _parts(keyed=True)
    writer, error = MagicMock(), RuntimeError("unique constraint violated - conflicting key: Ann")
    writer.insert_document.side_effect = error
    with pytest.raises(RuntimeError) as caught:
        CDCHandler(writer, schema, config, conflict_policy=ConflictPolicy.FAIL).handle_event(
            _event("INSERT"))
    assert caught.value is error


@pytest.mark.parametrize("lpg", [False, True])
def test_a_resync_that_cannot_delete_an_edge_does_not_log_its_key(monkeypatch, lpg):
    """The table it is from has a key; the one it points at has none."""
    log = MagicMock()
    monkeypatch.setattr(handler, "logger", log)
    schema, config = _parts(keyed=False)
    if lpg:
        config = config.model_copy(update={"graph_layout": "lpg"})
    stale = f"1_{SECRET}_Ann"
    writer = MagicMock()
    writer.db.aql.execute.side_effect = lambda q, bind_vars, **_: iter([stale])
    writer.delete_document.side_effect = lambda _c, key: (_ for _ in ()).throw(RuntimeError(f"no {key}"))
    cdc = CDCHandler(writer, schema, config)
    edges = [s for s in cdc.transformer.owned_scopes("notes") if s.is_edge]
    assert edges and all(s.key_holds_row for s in edges)
    monkeypatch.setattr(cdc.transformer, "owned_scopes", lambda _table: [
        s for s in edges] + [OwnedScope("Notes", False)])
    writer.db.aql.execute.side_effect = lambda q, bind_vars, **_: iter(
        [stale] if bind_vars["@c"] == edges[0].collection else [])
    with pytest.raises(BatchNotAppliedError) as caught:
        sweep_owned(cdc, "notes", {"Notes": {"1"}}, 1)
    assert "cdc_delta_failed" in str(log.mock_calls)
    assert SECRET not in f"{log.mock_calls}{caught.value}"


def test_the_writers_debug_lines_hold_no_key(monkeypatch):
    log = MagicMock()
    monkeypatch.setattr(arango_writer, "logger", log)
    writer = arango_writer.ArangoWriter(endpoint="http://127.0.0.1:9", database="g",
                                        username="u", password="p", max_retries=0)
    writer._db = MagicMock()
    writer._db.aql.execute.side_effect = lambda *_a, **_k: iter([{"_key": SECRET}])
    writer.insert_document("People", {"_key": SECRET})
    writer.replace_document("People", {"_key": SECRET})
    writer.delete_document("People", SECRET)
    assert len(log.debug.mock_calls) >= 3 and SECRET not in str(log.mock_calls)


def test_the_operation_is_still_the_enum():
    assert _event("DELETE").operation is ChangeOperation.DELETE


def _moved(table, old):
    new = {"ssn": SECRET, "name": "Ann B"}
    if table == "notes":
        new["id"] = 1
    return ChangeEvent(operation="UPDATE", table_name=table, old_row=old, new_row=new, lsn="0/1",
                       transaction_id=7)


@pytest.mark.parametrize("table, old", [
    ("people", {"ssn": SECRET, "name": "Ann"}),
    ("notes", {"id": 1, "ssn": SECRET, "name": "Ann"}),
    ("notes", {"id": 1}),  # without REPLICA IDENTITY FULL: the document's other edges go
])
def test_what_an_update_removes_is_hidden_too(table, old):
    schema, config = _parts(keyed=False)
    deltas = DeltaTransformer(schema, config).transform(_moved(table, old))
    removed = [d for d in deltas if d.operation.value.startswith("DELETE")]
    assert removed and all(d.key_holds_row for d in removed)


def test_an_old_edge_that_is_kept_as_newer_is_not_logged_by_its_key(monkeypatch):
    log = MagicMock()
    monkeypatch.setattr(conflict, "logger", log)
    schema, config = _parts(keyed=False)
    writer = MagicMock()
    writer.edge_keys_from.return_value = [f"1_{SECRET}_Ann"]
    writer.get_document.side_effect = lambda _c, key: (
        {"_r2g_lsn": "0/9"} if key == f"1_{SECRET}_Ann" else None)
    cdc = CDCHandler(writer, schema, config, conflict_policy=ConflictPolicy.LAST_WRITE_WINS)
    cdc.handle_event(_moved("notes", {"id": 1}))
    assert "stale_overwrite" in str(log.mock_calls) and "sha256:" in str(log.mock_calls)
    assert SECRET not in str(log.mock_calls)


def test_an_old_key_that_cannot_be_checked_is_not_logged(monkeypatch):
    log = MagicMock()
    monkeypatch.setattr(handler, "logger", log)
    schema, config = _parts(keyed=False)
    writer = MagicMock()
    writer.get_document.side_effect = RuntimeError(f"no answer for {SECRET}")
    cdc = CDCHandler(writer, schema, config)
    first = _moved("people", {"ssn": SECRET, "name": "Ann"})
    second = first.model_copy(update={"old_row": first.new_row,
                                      "new_row": {"ssn": SECRET, "name": "Ann C"}})
    cdc.handle_transaction([first, second])
    assert "cdc_old_key_not_checked" in str(log.mock_calls)
    assert SECRET not in str(log.mock_calls)
