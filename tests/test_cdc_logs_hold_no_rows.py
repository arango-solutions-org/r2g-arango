"""Change capture runs for months and its logs are shipped elsewhere, so they must not hold
the rows it carries: not in a parse error, and not in the key of a table with no identity,
which is the whole row."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError

from r2g.cdc import conflict, handler, kafka_parser
from r2g.cdc.conflict import ConflictPolicy
from r2g.cdc.delta_transformer import DeltaTransformer
from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import ArangoDelta, ChangeEvent, ChangeOperation, TransactionBatch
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
    long = f"the row is {SECRET}"
    kafka_parser.DebeziumParser().parse({"op": long, "after": {}})
    kafka_parser.FlatJsonParser().parse({"operation": long, "table_name": "t"})
    assert log.warning.called and log.debug.called
    assert SECRET not in str(log.mock_calls)
    kafka_parser.DebeziumParser().parse({"op": "zz"})
    assert "zz" in str(log.mock_calls)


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


def test_the_operation_is_still_the_enum():
    assert _event("DELETE").operation is ChangeOperation.DELETE
