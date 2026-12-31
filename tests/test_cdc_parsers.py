"""Tests for CDC output plugin parsers."""

from __future__ import annotations

import json
from decimal import Decimal

import pytest

from r2g.cdc.models import ChangeOperation
from r2g.cdc.parsers import TestDecodingParser, Wal2JsonParser

# ======================================================================
# test_decoding parser
# ======================================================================


class TestTestDecodingInsert:
    def test_simple_insert(self):
        p = TestDecodingParser()
        msg = "table public.users: INSERT: id[int4]:1 name[text]:'Alice'"
        evt = p.parse_message(msg, lsn="0/100", xid=42)
        assert evt is not None
        assert evt.operation == ChangeOperation.INSERT
        assert evt.schema_name == "public"
        assert evt.table_name == "users"
        assert evt.new_row == {"id": 1, "name": "Alice"}
        assert evt.lsn == "0/100"
        assert evt.transaction_id == 42

    def test_insert_with_multiple_types(self):
        p = TestDecodingParser()
        msg = (
            "table public.products: INSERT: "
            "id[int4]:42 price[numeric]:19.99 "
            "active[bool]:true name[text]:'Widget'"
        )
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.new_row["id"] == 42
        assert evt.new_row["price"] == Decimal("19.99")  # exact, as a load reads it
        assert evt.new_row["active"] is True
        assert evt.new_row["name"] == "Widget"

    def test_insert_with_null(self):
        p = TestDecodingParser()
        msg = "table public.users: INSERT: id[int4]:1 email[text]:null"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.new_row["email"] is None

    def test_insert_quoted_with_spaces(self):
        p = TestDecodingParser()
        msg = "table public.users: INSERT: id[int4]:1 name[text]:'Alice Smith'"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.new_row["name"] == "Alice Smith"

    def test_insert_quoted_with_escaped_quote(self):
        p = TestDecodingParser()
        msg = "table public.users: INSERT: id[int4]:1 name[text]:'it''s fine'"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.new_row["name"] == "it's fine"

    def test_insert_with_boolean_false(self):
        p = TestDecodingParser()
        msg = "table public.flags: INSERT: id[int4]:1 flag[bool]:false"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.new_row["flag"] is False

    def test_insert_character_varying_type(self):
        p = TestDecodingParser()
        msg = "table public.users: INSERT: id[int4]:1 name[character varying]:'Bob'"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.new_row["name"] == "Bob"


class TestTestDecodingDelete:
    def test_simple_delete(self):
        p = TestDecodingParser()
        msg = "table public.users: DELETE: id[int4]:1"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.operation == ChangeOperation.DELETE
        assert evt.old_row == {"id": 1}
        assert evt.new_row is None

    def test_delete_composite_key(self):
        p = TestDecodingParser()
        msg = "table public.enrollments: DELETE: student_id[int4]:10 course_id[int4]:20"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.old_row == {"student_id": 10, "course_id": 20}


class TestTestDecodingUpdate:
    def test_update_without_old_key(self):
        p = TestDecodingParser()
        msg = "table public.users: UPDATE: id[int4]:1 name[text]:'Bob'"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.operation == ChangeOperation.UPDATE
        assert evt.old_row is None
        assert evt.new_row == {"id": 1, "name": "Bob"}

    def test_update_with_old_key_and_new_tuple(self):
        p = TestDecodingParser()
        msg = (
            "table public.users: UPDATE: "
            "old-key: id[int4]:1 "
            "new-tuple: id[int4]:1 name[text]:'Bob'"
        )
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.operation == ChangeOperation.UPDATE
        assert evt.old_row == {"id": 1}
        assert evt.new_row == {"id": 1, "name": "Bob"}

    def test_update_old_key_only(self):
        p = TestDecodingParser()
        msg = "table public.users: UPDATE: old-key: id[int4]:1"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.old_row == {"id": 1}
        assert evt.new_row is None


class TestTestDecodingSkip:
    def test_begin_skipped(self):
        p = TestDecodingParser()
        assert p.parse_message("BEGIN 685") is None

    def test_commit_skipped(self):
        p = TestDecodingParser()
        assert p.parse_message("COMMIT 685") is None

    def test_garbage_returns_none(self):
        p = TestDecodingParser()
        assert p.parse_message("some random text") is None


class TestTestDecodingEdgeCases:
    def test_empty_string_value(self):
        p = TestDecodingParser()
        msg = "table public.users: INSERT: id[int4]:1 name[text]:''"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.new_row["name"] == ""

    def test_value_with_colon(self):
        p = TestDecodingParser()
        msg = "table public.urls: INSERT: id[int4]:1 url[text]:'http://example.com'"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.new_row["url"] == "http://example.com"

    def test_non_public_schema(self):
        p = TestDecodingParser()
        msg = "table myschema.users: INSERT: id[int4]:1"
        evt = p.parse_message(msg)
        assert evt is not None
        assert evt.schema_name == "myschema"


class TestTestDecodingQuotesAndTypes:
    """Lines as PostgreSQL 16 prints them (tests/integration/test_pg_capture_live.py runs it)."""

    def _row(self, columns: str) -> dict:
        evt = TestDecodingParser().parse_message(f"table public.t: INSERT: {columns}")
        assert evt is not None and evt.new_row is not None
        return evt.new_row

    @pytest.mark.parametrize("printed, name", [
        ('"Order"', "Order"),
        ('"order"', "order"),
        ('"two words"', "two words"),
        ('"dot.ted"', "dot.ted"),
        ('"say ""hi"""', 'say "hi"'),
    ])
    def test_a_quoted_table_name_is_the_name_without_quotes(self, printed, name):
        evt = TestDecodingParser().parse_message(f'table "My Schema".{printed}: DELETE: id[integer]:1')
        assert evt is not None
        assert (evt.schema_name, evt.table_name, evt.old_row) == ("My Schema", name, {"id": 1})

    def test_quoted_column_names(self):
        assert self._row('"Name"[text]:\'a\' "br[a]c]:k"[text]:\'b\' "q""q"[integer]:3') == {
            "Name": "a", "br[a]c]:k": "b", 'q"q': 3}

    def test_arrays_keep_their_element_type(self):
        assert self._row("tags[text[]]:'{a,\"b,c\",NULL}' nums[integer[]]:'{1,2}' id[integer]:7") == {
            "tags": ["a", "b,c", None], "nums": [1, 2], "id": 7}

    def test_text_that_looks_like_an_array_stays_text(self):
        assert self._row("note[text]:'{a,b}'") == {"note": "{a,b}"}

    def test_bits(self):
        assert self._row("b[bit]:B'0101' v[bit varying]:B'' id[integer]:1") == {
            "b": "0101", "v": "", "id": 1}

    def test_a_value_holding_new_tuple_does_not_split_the_rows(self):
        evt = TestDecodingParser().parse_message(
            "table public.t: UPDATE: old-key: id[integer]:1 note[text]:'new-tuple: id[integer]:9' "
            "new-tuple: id[integer]:1 note[text]:'x'")
        assert evt is not None
        assert evt.old_row == {"id": 1, "note": "new-tuple: id[integer]:9"}
        assert evt.new_row == {"id": 1, "note": "x"}

    def test_no_tuple_data(self):
        evt = TestDecodingParser().parse_message("table public.t: DELETE: (no-tuple-data)")
        assert evt is not None and evt.old_row == {}

    def test_a_truncate_is_reported(self, monkeypatch):
        warned = []
        monkeypatch.setattr("r2g.cdc.parsers.logger.warning", lambda event, **k: warned.append((event, k["table"])))
        assert TestDecodingParser().parse_message('table public."Order": TRUNCATE: (no-flags)') is None
        assert warned == [("cdc_truncate_not_carried", "Order")]
        warned.clear()
        several = 'table public.a, public."b, c: d", s.e: TRUNCATE: restart_seqs cascade'
        assert TestDecodingParser().parse_message(several) is None
        assert warned == [("cdc_truncate_not_carried", t) for t in ("a", "b, c: d", "e")]


# ======================================================================
# wal2json parser
# ======================================================================


class TestWal2JsonInsert:
    def test_simple_insert(self):
        p = Wal2JsonParser()
        data = json.dumps({
            "xid": 42,
            "change": [{
                "kind": "insert",
                "schema": "public",
                "table": "users",
                "columnnames": ["id", "name"],
                "columntypes": ["integer", "text"],
                "columnvalues": [1, "Alice"],
            }],
        })
        events = p.parse_message(data, lsn="0/100")
        assert len(events) == 1
        evt = events[0]
        assert evt.operation == ChangeOperation.INSERT
        assert evt.new_row == {"id": 1, "name": "Alice"}
        assert evt.transaction_id == 42
        assert evt.lsn == "0/100"


class TestWal2JsonArrays:
    def test_arrays_keep_their_element_type(self):
        part = {"names": ["id", "nums"], "types": ["integer", "integer[]"], "values": [1, "{1,NULL}"]}
        msg = json.dumps({"change": [{
            "kind": "update", "schema": "public", "table": "t",
            **{f"column{k}": v for k, v in part.items()},
            "oldkeys": {f"key{k}": v for k, v in part.items()},
        }]})
        (evt,) = Wal2JsonParser().parse_message(msg)
        assert evt.new_row == evt.old_row == {"id": 1, "nums": [1, None]}


class TestWal2JsonUpdate:
    def test_update_with_old_keys(self):
        p = Wal2JsonParser()
        data = json.dumps({
            "change": [{
                "kind": "update",
                "schema": "public",
                "table": "users",
                "columnnames": ["id", "name"],
                "columntypes": ["integer", "text"],
                "columnvalues": [1, "Bob"],
                "oldkeys": {
                    "keynames": ["id"],
                    "keytypes": ["integer"],
                    "keyvalues": [1],
                },
            }],
        })
        events = p.parse_message(data)
        assert len(events) == 1
        evt = events[0]
        assert evt.operation == ChangeOperation.UPDATE
        assert evt.new_row == {"id": 1, "name": "Bob"}
        assert evt.old_row == {"id": 1}


class TestWal2JsonDelete:
    def test_delete_with_old_keys(self):
        p = Wal2JsonParser()
        data = json.dumps({
            "change": [{
                "kind": "delete",
                "schema": "public",
                "table": "users",
                "oldkeys": {
                    "keynames": ["id"],
                    "keytypes": ["integer"],
                    "keyvalues": [1],
                },
            }],
        })
        events = p.parse_message(data)
        assert len(events) == 1
        evt = events[0]
        assert evt.operation == ChangeOperation.DELETE
        assert evt.old_row == {"id": 1}
        assert evt.new_row is None


class TestWal2JsonMultipleChanges:
    def test_transaction_with_multiple_changes(self):
        p = Wal2JsonParser()
        data = json.dumps({
            "xid": 100,
            "change": [
                {
                    "kind": "insert",
                    "schema": "public",
                    "table": "users",
                    "columnnames": ["id", "name"],
                    "columntypes": ["integer", "text"],
                    "columnvalues": [1, "Alice"],
                },
                {
                    "kind": "insert",
                    "schema": "public",
                    "table": "orders",
                    "columnnames": ["id", "user_id", "total"],
                    "columntypes": ["integer", "integer", "numeric"],
                    "columnvalues": [10, 1, 99.99],
                },
            ],
        })
        events = p.parse_message(data)
        assert len(events) == 2
        assert events[0].table_name == "users"
        assert events[1].table_name == "orders"
        assert all(e.transaction_id == 100 for e in events)


class TestWal2JsonEdgeCases:
    def test_invalid_json(self):
        p = Wal2JsonParser()
        events = p.parse_message("not json")
        assert events == []

    def test_unknown_kind_skipped(self):
        p = Wal2JsonParser()
        data = json.dumps({
            "change": [{"kind": "message", "transactional": True, "prefix": "p", "content": "hello"}],
        })
        events = p.parse_message(data)
        assert events == []

    def test_empty_change_list(self):
        p = Wal2JsonParser()
        data = json.dumps({"change": []})
        events = p.parse_message(data)
        assert events == []


class TestWal2JsonFormat2:
    """Messages wal2json 2.7 sent from PostgreSQL 16, shortened."""

    COLUMNS = (
        '{"name":"id","type":"integer","value":1},{"name":"n","type":"numeric(10,2)","value":12.50},'
        '{"name":"by","type":"bytea","value":"00ff"},{"name":"a","type":"integer[]","value":"{1,NULL}"},'
        '{"name":"Weird \\"N","type":"text","value":"w"},{"name":"nn","type":"text","value":null}')
    ROW = {"id": 1, "n": Decimal("12.50"), "by": b"\x00\xff", "a": [1, None], 'Weird "N': "w", "nn": None}
    IDENTITY = '"identity":[{"name":"id","type":"integer","value":1}]'

    @pytest.mark.parametrize("message, operation, new, old", [
        (f'{{"action":"I","schema":"public","table":"ty","columns":[{COLUMNS}]}}',
         ChangeOperation.INSERT, ROW, None),
        (f'{{"action":"U","schema":"public","table":"ty","columns":[{COLUMNS}],{IDENTITY}}}',
         ChangeOperation.UPDATE, ROW, {"id": 1}),
        (f'{{"action":"D","schema":"public","table":"ty",{IDENTITY}}}',
         ChangeOperation.DELETE, None, {"id": 1}),
    ], ids=["insert", "update", "delete"])
    def test_a_change(self, message, operation, new, old):
        (evt,) = Wal2JsonParser().parse_message(message, lsn="0/1")
        assert (evt.operation, evt.table_name, evt.schema_name, evt.lsn) == (operation, "ty", "public", "0/1")
        assert repr(evt.new_row) == repr(new) and evt.old_row == old

    @pytest.mark.parametrize("message, warned", [
        ('{"action":"T","schema":"public","table":"a"}', [("cdc_truncate_not_carried", "a")]),
        ('{"action":"B"}', []),
        ('{"action":"C"}', []),
        ('{"action":"M","transactional":true,"prefix":"p","content":"hello"}', []),
    ], ids=["truncate", "begin", "commit", "message"])
    def test_what_is_not_a_row(self, monkeypatch, message, warned):
        seen: list[tuple[str, str]] = []
        monkeypatch.setattr("r2g.cdc.parsers.logger.warning", lambda event, **k: seen.append((event, k["table"])))
        assert Wal2JsonParser().parse_message(message) == []
        assert seen == warned
