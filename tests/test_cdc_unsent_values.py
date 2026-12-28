"""An UPDATE for which the source did not send a large, unchanged value.

PostgreSQL leaves such a (TOAST) value out of the change. Its document must keep the value it
has: never the plugin's placeholder, never nothing. The live half is
tests/integration/test_pg_capture_live.py.
"""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest

from r2g.cdc.delta_transformer import DeltaTransformer
from r2g.cdc.handler import CDCHandler
from r2g.cdc.kafka_parser import DebeziumParser
from r2g.cdc.models import ArangoOperation, ChangeEvent, ChangeOperation
from r2g.cdc.parsers import TestDecodingParser
from r2g.cdc.pg_listener import PGReplicationListener
from r2g.connectors.arango_writer import ArangoWriter
from r2g.temporal.applier import TemporalApplier
from r2g.temporal.models import NEVER_EXPIRES
from r2g.types import (
    CollectionMapping,
    Column,
    FieldExpression,
    MappingConfig,
    Schema,
    Table,
)


def _schema(primary_key: list[str] | None = None) -> Schema:
    keys = ["id"] if primary_key is None else primary_key
    return Schema(tables={"doc": Table(name="doc", primary_key=keys, columns=[
        Column(name=n, data_type=ty, is_primary_key=n in keys)
        for n, ty in [("id", "integer"), ("title", "text"), ("body", "text")]])})


def _config(**mapping) -> MappingConfig:
    return MappingConfig(collections={
        "Doc": CollectionMapping(source_table="doc", target_collection="Doc", **mapping)})


def _update(unsent=("body",), **row) -> ChangeEvent:
    return ChangeEvent(operation=ChangeOperation.UPDATE, table_name="doc",
                       new_row={"id": 1, "title": "new", **row}, unsent_columns=list(unsent))


def _delta(config, event=None):
    (delta,) = DeltaTransformer(_schema(), config).transform(event or _update())
    return delta


class TestWhatTheSourceSaid:
    HEAD = "table public.doc: UPDATE: "
    NEW = "id[integer]:1 title[text]:'new' body[text]:unchanged-toast-datum"

    def test_test_decoding_names_the_column(self):
        evt = TestDecodingParser().parse_message(self.HEAD + self.NEW)
        assert evt.new_row == {"id": 1, "title": "new"} and evt.unsent_columns == ["body"]

    def test_the_same_words_as_text_are_a_value(self):
        evt = TestDecodingParser().parse_message(
            self.HEAD + "id[integer]:1 body[text]:'unchanged-toast-datum'")
        assert evt.new_row["body"] == "unchanged-toast-datum" and evt.unsent_columns == []

    def test_the_old_row_supplies_it_under_replica_identity_full(self):
        evt = TestDecodingParser().parse_message(
            self.HEAD + f"old-key: id[integer]:1 title[text]:'old' body[text]:'long' new-tuple: {self.NEW}")
        assert evt.new_row == {"id": 1, "title": "new", "body": "long"} and evt.unsent_columns == []

    def test_an_old_key_does_not(self):
        evt = TestDecodingParser().parse_message(self.HEAD + f"old-key: id[integer]:0 new-tuple: {self.NEW}")
        assert evt.unsent_columns == ["body"]

    @pytest.mark.parametrize("kind, unsent", [("update", ["body"]), ("insert", [])])
    def test_wal2json_leaves_the_column_out(self, kind, unsent):
        handler = CDCHandler(MagicMock(spec=ArangoWriter), _schema(), _config())
        listener = PGReplicationListener("postgresql://h/d", handler, plugin="wal2json")
        change = {"kind": kind, "schema": "public", "table": "doc", "columnnames": ["id", "title"],
                  "columntypes": ["integer", "text"], "columnvalues": [1, "new"]}
        with patch.object(listener, "_connect") as connect:
            cur = connect.return_value.cursor.return_value.__enter__.return_value
            cur.fetchall.return_value = [("0/1", 5, json.dumps({"change": [change]}))]
            (evt,) = listener.poll_once()
        assert evt.unsent_columns == unsent

    @pytest.mark.parametrize("placeholder", [
        "__debezium_unavailable_value", ["__debezium_unavailable_value"],
        "X19kZWJleml1bV91bmF2YWlsYWJsZV92YWx1ZQ=="], ids=["text", "array", "bytea"])
    @pytest.mark.parametrize("before, unsent", [(None, ["body"]), ({"id": 1, "body": "long"}, [])])
    def test_debezium_writes_a_placeholder(self, placeholder, before, unsent):
        evt = DebeziumParser().parse({
            "op": "u", "source": {"table": "doc"}, "before": before,
            "after": {"id": 1, "title": "new", "body": placeholder}})
        assert evt.unsent_columns == unsent
        assert evt.new_row == {"id": 1, "title": "new", **({} if unsent else {"body": "long"})}


class TestWhatIsKept:
    def test_the_field_is_named_not_written(self):
        delta = _delta(_config())
        assert delta.operation == ArangoOperation.REPLACE
        assert delta.document == {"_key": "1", "id": 1, "title": "new"}
        assert delta.keep_fields == ["body"]

    def test_under_its_mapped_name(self):
        assert _delta(_config(field_mappings={"body": "text"})).keep_fields == ["text"]

    @pytest.mark.parametrize("mapping", [
        {"exclude_fields": ["body"]}, {"include_fields": ["id", "title"]}])
    def test_not_when_the_mapping_leaves_it_out(self, mapping):
        """Keeping it would preserve a field an earlier mapping loaded and this one withholds."""
        assert _delta(_config(**mapping)).keep_fields == []

    def test_a_field_computed_from_it(self):
        delta = _delta(_config(exclude_fields=["body"], field_expressions=[
            FieldExpression(target="digest", expression="MD5(@body)", sources=["body"]),
            FieldExpression(target="shout", expression="UPPER(@title)", sources=["title"])]))
        assert delta.keep_fields == ["digest"]
        assert delta.document == {"_key": "1", "id": 1, "title": "new", "shout": "NEW"}

    def test_a_field_copied_from_it_under_another_name(self):
        delta = _delta(_config(field_expressions=[
            FieldExpression(target="copy", expression="@value", sources=["body"])]))
        assert delta.keep_fields == ["body", "copy"]

    def test_a_field_that_also_reads_another_column_is_kept_and_reported_once(self):
        transformer = DeltaTransformer(_schema(), _config(field_expressions=[
            FieldExpression(target="both", expression="CONCAT(@title, @body)",
                            sources=["title", "body"])]))
        with patch("r2g.cdc.delta_transformer.logger") as log:
            for _ in range(2):
                (delta,) = transformer.transform(_update())
        assert delta.keep_fields == ["body", "both"] and "both" not in delta.document
        (warned,) = log.warning.call_args_list
        assert warned.args == ("cdc_expression_not_recomputed",) and warned.kwargs["field"] == "both"

    def test_an_ordinary_update_keeps_nothing(self):
        delta = _delta(_config(), _update(unsent=(), body="b"))
        assert delta.keep_fields == [] and delta.document["body"] == "b"

    @pytest.mark.parametrize("primary_key, key_fields", [
        (["id", "body"], []), (["id"], ["body"]), ([], [])],
        ids=["primary-key", "selected-identity", "keyless"])
    def test_a_key_is_never_made_without_it(self, primary_key, key_fields):
        """A keyless table is keyed by every column, so the key would silently be another one."""
        config = _config(key_fields=key_fields)
        handler = CDCHandler(MagicMock(spec=ArangoWriter), _schema(primary_key), config)
        with patch("r2g.cdc.handler.logger") as log:
            assert handler.handle_event(_update()) == []
        assert handler.stats.deltas_failed == 1
        assert "REPLICA IDENTITY FULL" in log.error.call_args.kwargs["error"]


class TestHowItIsWritten:
    def _handler(self, writer):
        return CDCHandler(writer, _schema(), _config())

    def test_the_writer_is_told_what_to_keep(self):
        writer = MagicMock(spec=ArangoWriter)
        self._handler(writer).handle_event(_update())
        writer.replace_document.assert_called_once_with(
            "Doc", {"_key": "1", "id": 1, "title": "new"}, keep_fields=["body"])

    def test_a_missing_document_is_inserted_and_reported_incomplete(self):
        writer = MagicMock(spec=ArangoWriter)
        writer.replace_document.side_effect = RuntimeError("[ERR 1202] document not found")
        with patch("r2g.cdc.conflict.logger") as log:
            self._handler(writer).handle_event(_update())
        writer.insert_document.assert_called_once()
        assert log.warning.call_args.args == ("cdc_document_incomplete",)
        assert log.warning.call_args.kwargs["missing_fields"] == ["body"]


def _version(key: str, number: int, **fields) -> dict:
    return {"_key": f"{key}-{number}", "_proxy": key, "_version": number, "expired": NEVER_EXPIRES,
            **fields}


class TestTemporalMode:
    """The live half is test_a_temporal_version_has_the_large_values."""

    def _new_version(self, stored: dict[str, list[dict]], moved_from: str | None = None):
        """What an UPDATE of row 1 without its body writes, and the fields reported missing."""
        docs = {(c, d["_key"]): d for c, ds in stored.items() for d in ds}

        def live_version(query, bind):
            # What the query asks for, not the whole document: returning that hid the defect.
            live = [{"_key": d["_key"], "_version": d["_version"]} for d in stored.get("Doc", [])
                    if d.get("_proxy") == bind.get("pk")]
            return [{"live": live[0], "next": live[0]["_version"] + 1} if live
                    else {"live": None, "next": 0}] if "LET live" in query else []

        writer = MagicMock(spec=ArangoWriter, db=MagicMock())
        writer.execute_aql.side_effect = live_version
        writer.get_document.side_effect = lambda c, key: docs.get((c, key))
        with patch("r2g.temporal.applier.logger") as log:
            TemporalApplier(writer).apply_update(
                "Doc", {"_key": "1", "title": "new"}, keep_fields=["body"], moved_from=moved_from)
        ((new,),) = [c.args[1] for c in writer.import_batch.call_args_list if c.args[0] == "Doc"]
        warned = [c for c in log.warning.call_args_list if c.args == ("cdc_document_incomplete",)]
        return new, [c.kwargs["missing_fields"] for c in warned]

    def test_it_comes_from_the_version_before(self):
        new, missing = self._new_version(
            {"Doc": [_version("1", 0, body="long", title="old")], "DocProxyIn": [{"_key": "1"}]})
        assert (new["_key"], new["title"], new["body"], missing) == ("1-1", "new", "long", [])

    def test_or_from_the_key_the_row_had(self):
        """Key 1 has a live version too: another row's, which this one replaces."""
        new, missing = self._new_version(
            {"Doc": [_version("1", 0, body="other"), _version("9", 3, body="long")]}, moved_from="9")
        assert (new["_key"], new["body"], missing) == ("1-1", "long", [])

    @pytest.mark.parametrize("moved_from", [None, "9"])
    def test_or_from_the_document_a_bulk_load_wrote(self, moved_from):
        new, missing = self._new_version(
            {"Doc": [{"_key": moved_from or "1", "body": "long"}]}, moved_from=moved_from)
        assert (new["_key"], new["body"], missing) == ("1-0", "long", [])

    @pytest.mark.parametrize("stored", [
        {"Doc": [_version("1", 0)]},
        {},
        {"Doc": [{"_key": "1", "body": "old"}], "DocProxyOut": [{"_key": "1"}]},
        {"Doc": [{**_version("x", 0, body="other"), "_key": "1"}]},
    ], ids=["version-lacks-it", "nothing-stored", "versioned-since-the-load", "another-rows-version"])
    def test_what_is_not_known_is_reported_not_guessed(self, stored):
        new, missing = self._new_version(stored)
        assert "body" not in new and missing == [["body"]]
