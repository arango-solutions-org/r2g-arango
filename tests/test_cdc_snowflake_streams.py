"""Tests for Snowflake change capture through standard streams (PRD P6.16)."""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from arango.exceptions import DocumentInsertError

from r2g.cdc.conflict import ConflictPolicy
from r2g.cdc.delta_transformer import OwnedScope
from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import ChangeEvent, ChangeOperation
from r2g.cdc.polled_capture import (
    STREAM_STATE_COLLECTION,
    FreshnessRecorder,
    StreamWatermark,
    state_key,
)
from r2g.cdc.snowflake_streams import (
    BASIS_DT_DATA_TIMESTAMP,
    BASIS_SERVER_TIME,
    CHANGES_FIELD,
    KIND_DYNAMIC_TABLE,
    KIND_TABLE,
    KIND_VIEW,
    BatchNotAppliedError,
    ChangesHistoryLostError,
    SnowflakeStreamError,
    SnowflakeStreamListener,
    StreamStaleError,
    StreamTarget,
    rows_to_events,
)
from r2g.connectors.arango_writer import ArangoWriter
from r2g.freshness import FRESHNESS_COLLECTION
from r2g.types import (
    CollectionMapping,
    Column,
    EdgeDefinition,
    ForeignKey,
    MappingConfig,
    Schema,
    Table,
)

T0 = datetime(2026, 11, 14, 12, 0, tzinfo=timezone.utc)
URL = "snowflake://svc:pw@acct/CRM/CORE?warehouse=WH"


@pytest.fixture
def schema() -> Schema:
    return Schema(tables={
        "ACCOUNT": Table(
            name="ACCOUNT",
            columns=[
                Column(name="ID", data_type="NUMBER", is_primary_key=True),
                Column(name="NAME", data_type="TEXT"),
                Column(name="NOTES", data_type="TEXT"),
            ],
            primary_key=["ID"],
        ),
        "CASES": Table(
            name="CASES",
            columns=[
                Column(name="ID", data_type="NUMBER", is_primary_key=True),
                Column(name="ACCOUNT_ID", data_type="NUMBER"),
                Column(name="STATUS", data_type="TEXT"),
            ],
            primary_key=["ID"],
            foreign_keys=[ForeignKey(column="ACCOUNT_ID", foreign_table="ACCOUNT", foreign_column="ID")],
        ),
    })


@pytest.fixture
def mapping() -> MappingConfig:
    return MappingConfig(
        collections={
            "ACCOUNT": CollectionMapping(
                source_table="ACCOUNT", target_collection="Account",
                exclude_fields=["NOTES"],
            ),
            "CASES": CollectionMapping(source_table="CASES", target_collection="Case"),
        },
        edges=[EdgeDefinition(
            edge_collection="caseOf", from_collection="CASES", to_collection="ACCOUNT",
            from_field="ACCOUNT_ID", to_field="ID",
        )],
    )


@pytest.fixture
def writer():
    w = MagicMock(spec=ArangoWriter)
    w.insert_document = MagicMock(return_value={"_key": "1"})
    w.replace_document = MagicMock(return_value={"_key": "1"})
    w.delete_document = MagicMock(return_value=True)
    return w


# ── fake Snowflake ──────────────────────────────────────────────────────────


class FakeCursor:
    def __init__(self, conn: "FakeConn") -> None:
        self.conn = conn
        self.description: list[tuple[str]] | None = None
        self._rows: list[tuple] = []

    def execute(self, sql: str, params: Any = None) -> None:
        self.conn.log.append(sql)
        cols, rows = self.conn.respond(sql, params)
        self.description = [(c,) for c in cols] if cols else None
        self._rows = list(rows)

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows

    def fetchmany(self, n):
        rows, self._rows = self._rows[:n], self._rows[n:]
        return rows

    def close(self):
        pass


class FakeConn:
    """Answers the listener's queries from a small in-memory model."""

    def __init__(self, objects: dict[str, tuple[str, str]], stream_rows: dict[str, list[dict]]):
        self.objects = objects  # name -> (TABLE_TYPE, IS_DYNAMIC)
        self.stream_rows = stream_rows  # stream name -> pending rows
        self.streams: dict[str, str] = {}  # stream name -> table_name
        self.modes: dict[str, str] = {}  # stream name -> mode, where not DEFAULT
        self.log: list[str] = []
        self.now = T0
        self.dt_info: dict[str, dict] = {}
        self.stale: set[str] = set()
        self.dropped: set[str] = set()
        self.read_errors: dict[str, Exception] = {}  # stream name -> what reading it raises
        self._tx_reads: dict[str, list[dict]] | None = None
        self._consumed: set[str] = set()
        self.source_rows: dict[str, list[dict]] = {}  # object name -> current rows
        self.changes: dict[str, list[dict]] = {}  # object -> what a CHANGES query returns
        self.changes_reads: list[tuple[str, str, Any]] = []  # (object, INFORMATION, params)
        self.changes_errors: dict[str, Exception] = {}  # object -> what CHANGES raises
        self.untracked: set[str] = set()  # objects whose change tracking is off
        self.snapshots: list[tuple[str, Any]] = []  # (object, AT params) of Time Travel reads
        self.create_error: Exception | None = None  # what CREATE STREAM raises

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        pass

    def _stream_of(self, sql: str) -> str:
        return sql.split('"CORE".')[-1].split('"')[1] if '"CORE".' in sql else ""

    def respond(self, sql: str, params: Any):
        s = sql.strip()
        if s.startswith("SELECT TABLE_NAME"):
            names = params[1:]
            return (["TABLE_NAME", "TABLE_TYPE", "IS_DYNAMIC"],
                    [(n, *self.objects[n]) for n in names if n in self.objects])
        if s.startswith("SHOW DYNAMIC TABLES"):
            rows = [{"name": n, **info} for n, info in self.dt_info.items()]
            cols = sorted({k for r in rows for k in r}) or ["name"]
            return cols, [tuple(r.get(c) for c in cols) for r in rows]
        if s.startswith("SHOW STREAMS"):
            return (["name", "table_name", "stale", "mode"],
                    [(n, t, "false", self.modes.get(n, "DEFAULT"))
                     for n, t in self.streams.items()])
        if s.startswith(("CREATE STREAM", "CREATE OR REPLACE STREAM")) and self.create_error:
            raise self.create_error
        if " CHANGES(INFORMATION => " in s:
            obj = s.split('"CORE".')[1].split('"')[1]
            info = s.split("CHANGES(INFORMATION => ")[1].split(")")[0]
            if obj in self.untracked:
                raise _snowflake_error(
                    91930, "SQL compilation error: Change tracking is not enabled or has been "
                    f"missing for the time range requested on table 'CRM.CORE.{obj}'.")
            if s.startswith("SELECT 1 FROM"):
                return ["1"], []
            if obj in self.changes_errors:
                raise self.changes_errors[obj]
            self.changes_reads.append((obj, info, params))
            rows = self.changes.pop(obj, [])
            cols = list(rows[0]) if rows else ["ID"]
            return cols, [tuple(r.get(c) for c in cols) for r in rows]
        if s.startswith("SELECT * FROM") and " AT(TIMESTAMP => " in s:
            obj = self._stream_of(s)
            self.snapshots.append((obj, params))
            rows = list(self.source_rows.get(obj, []))
            cols = list(rows[0]) if rows else ["ID"]
            return cols, [tuple(r.get(c) for c in cols) for r in rows]
        if s.startswith(("CREATE STREAM", "CREATE OR REPLACE STREAM")):
            name = s.split('"CORE".')[1].split('"')[1]
            obj = s.split(" ON ")[1].split('"')[-2]
            self.streams[name] = f"CRM.CORE.{obj}"
            if " APPEND_ONLY = TRUE " in s:
                self.modes[name] = "APPEND_ONLY"
            else:
                self.modes.pop(name, None)
            if s.startswith("CREATE OR REPLACE"):
                # A new stream: readable again, offset at now, nothing pending.
                self.stale.discard(name)
                self.dropped.discard(name)
                self.stream_rows[name] = []
            return [], []
        if s.startswith("CREATE TEMPORARY TABLE"):
            return [], []
        if s == "SELECT CURRENT_TIMESTAMP()":
            return ["CURRENT_TIMESTAMP()"], [(self.now,)]
        if s.startswith("SELECT SYSTEM$STREAM_HAS_DATA"):
            name = params[0].split(".")[-1].strip('"')
            if name in self.read_errors:
                raise self.read_errors[name]
            if name in self.stale:
                raise RuntimeError(f"Stream {name} is stale")
            if name in self.dropped:
                # Observed verbatim from Snowflake after CREATE OR REPLACE of the source.
                err = RuntimeError(
                    "091901 (01000): Base table 'CRM.CORE.CASES' dropped, cannot read "
                    f"from stream '{name}' in line {{3}} position {{4}}."
                )
                err.errno = 91901  # type: ignore[attr-defined]
                raise err
            return ["HAS"], [(bool(self.stream_rows.get(name)),)]
        if s == "BEGIN":
            self._tx_reads = {}
            return [], []
        if s.startswith("SELECT * FROM") and self._stream_of(s) in self.source_rows:
            rows = list(self.source_rows[self._stream_of(s)])
            cols = list(rows[0]) if rows else ["ID"]
            return cols, [tuple(r.get(c) for c in cols) for r in rows]
        if s.startswith("SELECT * FROM"):
            name = self._stream_of(s)
            rows = list(self.stream_rows.get(name, []))
            assert self._tx_reads is not None, "stream read outside a transaction"
            self._tx_reads[name] = rows
            cols = list(rows[0]) if rows else ["ID"]
            return cols, [tuple(r.get(c) for c in cols) for r in rows]
        if s.startswith("INSERT INTO"):
            assert self._tx_reads is not None, "offset advanced outside a transaction"
            self._consumed.add(self._stream_of(s.split(" FROM ")[1]))
            return [], []
        if s == "COMMIT":
            for name in self._consumed:
                self.stream_rows[name] = []
            self._consumed, self._tx_reads = set(), None
            return [], []
        if s == "ROLLBACK":
            self._consumed, self._tx_reads = set(), None
            return [], []
        raise AssertionError(f"unexpected SQL: {s}")


def _snowflake_error(errno: int, message: str, sqlstate: str = "02000") -> RuntimeError:
    """An error as the Snowflake connector raises it: ``errno`` and ``sqlstate`` set."""
    err = RuntimeError(f"{errno:06d} ({sqlstate}): {message}")
    err.errno = errno  # type: ignore[attr-defined]
    err.sqlstate = sqlstate  # type: ignore[attr-defined]
    return err


def _row(action: str, update: bool, row_id: str, **cols) -> dict:
    return {**cols, "METADATA$ACTION": action, "METADATA$ISUPDATE": update, "METADATA$ROW_ID": row_id}


#: What ArangoDB accepts as a document key (checked against 3.12): these
#: characters only, 1 to 254 of them. A space, ``/`` or a non-ASCII character
#: is refused with error 1221, "illegal document key".
_LEGAL_ARANGO_KEY = re.compile(r"[A-Za-z0-9_\-:.@()+,=;$!*'%]{1,254}")


def _illegal_key_error() -> DocumentInsertError:
    err = DocumentInsertError.__new__(DocumentInsertError)
    err.error_code = 1221
    return err


class FakeDB:
    def __init__(self, docs: dict[str, dict[str, dict]] | None = None):
        self.docs: dict[str, dict[str, dict]] = docs or {}
        self.created: list[tuple[str, bool]] = []
        self.queries: list[tuple[str, dict]] = []
        db = self

        class _Aql:
            def execute(self, query, bind_vars, stream=False):
                db.queries.append((query, bind_vars))
                docs = db.docs.get(bind_vars["@c"], {})
                if "f" in bind_vars:
                    return iter(k for k, d in docs.items() if d.get(bind_vars["f"]) == bind_vars["v"])
                return iter(list(docs))

        self.aql = _Aql()

    def has_collection(self, name):
        return name in self.docs

    def create_collection(self, name, system=False):
        self.created.append((name, system))
        self.docs[name] = {}

    def collection(self, name):
        db = self

        class _C:
            def insert_many(self, docs, overwrite, raise_on_document_error):
                assert overwrite and raise_on_document_error
                for d in docs:
                    if not _LEGAL_ARANGO_KEY.fullmatch(d["_key"]):
                        raise _illegal_key_error()
                    db.docs[name][d["_key"]] = d

            def get(self, key):
                return db.docs.get(name, {}).get(key)

        return _C()


def _listener(
    schema, mapping, writer, conn, db=None, conflict_policy=ConflictPolicy.SOURCE_WINS, **kw,
):
    handler = CDCHandler(
        writer, schema, mapping, conflict_policy=conflict_policy, skip_noop_updates=True,
    )
    lst = SnowflakeStreamListener(URL, handler, schema, mapping, connect=lambda **_: conn, **kw)
    lst.recorder.db = db or FakeDB()
    return lst


def _one_object(name: str, collection: str) -> tuple[Schema, MappingConfig]:
    """A schema and mapping with a single keyed object called *name*."""
    schema = Schema(tables={name: Table(
        name=name,
        columns=[Column(name="ID", data_type="NUMBER", is_primary_key=True)],
        primary_key=["ID"],
    )})
    mapping = MappingConfig(collections={name: CollectionMapping(
        source_table=name, target_collection=collection,
    )})
    return schema, mapping


# ── rows_to_events ──────────────────────────────────────────────────────────


class TestRowsToEvents:
    def test_update_pair_becomes_one_update_with_both_rows(self):
        events = rows_to_events([
            _row("DELETE", True, "r1", ID=1, NAME="Old"),
            _row("INSERT", True, "r1", ID=1, NAME="New"),
        ], "ACCOUNT", ["ID"])
        assert len(events) == 1
        e = events[0]
        assert e.operation == ChangeOperation.UPDATE
        assert e.old_row == {"ID": 1, "NAME": "Old"}
        assert e.new_row == {"ID": 1, "NAME": "New"}

    def test_insert_and_delete_stay_separate(self):
        events = rows_to_events([
            _row("INSERT", False, "r1", ID=1, NAME="A"),
            _row("DELETE", False, "r2", ID=2, NAME="B"),
        ], "ACCOUNT", ["ID"])
        assert [e.operation for e in events] == [ChangeOperation.INSERT, ChangeOperation.DELETE]
        assert events[1].old_row == {"ID": 2, "NAME": "B"}

    def test_pairs_by_key_even_when_isupdate_is_false(self):
        # A reinitialised dynamic table reports updates as DELETE + INSERT
        # pairs with METADATA$ISUPDATE = FALSE.
        events = rows_to_events([
            _row("INSERT", False, "x9", ID=7, NAME="New"),
            _row("DELETE", False, "x8", ID=7, NAME="Old"),
        ], "ACCOUNT", ["ID"])
        assert [e.operation for e in events] == [ChangeOperation.UPDATE]

    def test_a_key_change_is_a_delete_and_an_insert(self):
        events = rows_to_events([
            _row("DELETE", True, "r1", ID=1, NAME="A"),
            _row("INSERT", True, "r1", ID=2, NAME="A"),
        ], "ACCOUNT", ["ID"])
        assert sorted(e.operation.value for e in events) == ["DELETE", "INSERT"]

    def test_object_without_key_pairs_by_row_id(self):
        events = rows_to_events([
            _row("DELETE", True, "r1", NAME="Old"),
            _row("INSERT", True, "r1", NAME="New"),
        ], "V", [])
        assert [e.operation for e in events] == [ChangeOperation.UPDATE]

    def test_metadata_columns_are_stripped(self):
        (e,) = rows_to_events([_row("INSERT", False, "r1", ID=1)], "ACCOUNT", ["ID"])
        assert e.new_row == {"ID": 1}

    def test_unknown_action_is_refused(self):
        with pytest.raises(SnowflakeStreamError):
            rows_to_events([{"METADATA$ACTION": "MERGE", "ID": 1}], "ACCOUNT", ["ID"])


# ── no-op updates ───────────────────────────────────────────────────────────


class TestNoopUpdates:
    def _update(self, old, new):
        return ChangeEvent(operation=ChangeOperation.UPDATE, table_name="ACCOUNT",
                           old_row=old, new_row=new)

    def test_change_to_unmapped_column_writes_nothing(self, schema, mapping, writer):
        handler = CDCHandler(writer, schema, mapping, skip_noop_updates=True)
        deltas = handler.handle_event(self._update(
            {"ID": 1, "NAME": "A", "NOTES": "x"}, {"ID": 1, "NAME": "A", "NOTES": "y"},
        ))
        assert deltas == []
        assert handler.stats.noop_updates_skipped == 1
        writer.replace_document.assert_not_called()

    def test_change_to_mapped_column_is_written(self, schema, mapping, writer):
        handler = CDCHandler(writer, schema, mapping, skip_noop_updates=True)
        handler.handle_event(self._update({"ID": 1, "NAME": "A"}, {"ID": 1, "NAME": "B"}))
        assert handler.stats.noop_updates_skipped == 0
        writer.replace_document.assert_called_once()

    def test_edge_endpoint_change_is_not_a_noop(self, schema, mapping, writer):
        handler = CDCHandler(writer, schema, mapping, skip_noop_updates=True)
        evt = ChangeEvent(operation=ChangeOperation.UPDATE, table_name="CASES",
                          old_row={"ID": 5, "ACCOUNT_ID": 1, "STATUS": "open"},
                          new_row={"ID": 5, "ACCOUNT_ID": 2, "STATUS": "open"})
        assert not handler.is_noop_update(evt)

    def test_the_same_edge_is_a_noop(self, schema, mapping, writer):
        handler = CDCHandler(writer, schema, mapping, skip_noop_updates=True)
        row = {"ID": 5, "ACCOUNT_ID": 1, "STATUS": "open"}
        assert handler.is_noop_update(ChangeEvent(
            operation=ChangeOperation.UPDATE, table_name="CASES", old_row=row, new_row=dict(row)))

    def test_off_by_default(self, schema, mapping, writer):
        handler = CDCHandler(writer, schema, mapping)
        handler.handle_event(self._update({"ID": 1, "NOTES": "x"}, {"ID": 1, "NOTES": "y"}))
        writer.replace_document.assert_called_once()

    def test_update_without_old_row_is_never_a_noop(self, schema, mapping, writer):
        handler = CDCHandler(writer, schema, mapping, skip_noop_updates=True)
        assert not handler.is_noop_update(self._update(None, {"ID": 1}))

    def test_transaction_path_skips_too(self, schema, mapping, writer):
        handler = CDCHandler(writer, schema, mapping, skip_noop_updates=True)
        batch = handler.handle_transaction([
            self._update({"ID": 1, "NAME": "A", "NOTES": "x"}, {"ID": 1, "NAME": "A", "NOTES": "y"}),
        ])
        assert batch.deltas == []
        assert handler.stats.noop_updates_skipped == 1


# ── discovery and setup ─────────────────────────────────────────────────────


class TestDiscovery:
    def test_kinds(self, schema, mapping, writer):
        conn = FakeConn({"ACCOUNT": ("BASE TABLE", "YES"), "CASES": ("VIEW", "NO")}, {})
        conn.dt_info = {"ACCOUNT": {"refresh_mode": "INCREMENTAL"}}
        lst = _listener(schema, mapping, writer, conn)
        targets = lst.discover()
        assert targets == [
            StreamTarget("ACCOUNT", KIND_DYNAMIC_TABLE, "R2G_ACCOUNT"),
            StreamTarget("CASES", KIND_VIEW, "R2G_CASES"),
        ]

    def test_full_refresh_dynamic_table_is_refused(self, schema, mapping, writer):
        conn = FakeConn({"ACCOUNT": ("BASE TABLE", "YES"), "CASES": ("BASE TABLE", "NO")}, {})
        conn.dt_info = {"ACCOUNT": {"refresh_mode": "FULL"}}
        with pytest.raises(SnowflakeStreamError, match="incrementally"):
            _listener(schema, mapping, writer, conn).discover()

    def test_like_wildcards_do_not_pick_another_dynamic_table(self, schema, mapping, writer):
        conn = FakeConn({"ACCOUNT": ("BASE TABLE", "YES"), "CASES": ("BASE TABLE", "NO")}, {})
        conn.dt_info = {"ACCOUNTX": {"refresh_mode": "INCREMENTAL"}}
        with pytest.raises(SnowflakeStreamError, match="did not list ACCOUNT"):
            _listener(schema, mapping, writer, conn).discover()

    def test_materialized_view_is_refused(self, schema, mapping, writer):
        conn = FakeConn({"ACCOUNT": ("MATERIALIZED VIEW", "NO"), "CASES": ("BASE TABLE", "NO")}, {})
        with pytest.raises(SnowflakeStreamError, match="materialized view"):
            _listener(schema, mapping, writer, conn).discover()

    def test_missing_object_is_named(self, schema, mapping, writer):
        conn = FakeConn({"CASES": ("BASE TABLE", "NO")}, {})
        with pytest.raises(SnowflakeStreamError, match="CRM.CORE.ACCOUNT"):
            _listener(schema, mapping, writer, conn).discover()

    def test_setup_creates_missing_streams_on_the_right_kind(self, schema, mapping, writer):
        conn = FakeConn({"ACCOUNT": ("BASE TABLE", "NO"), "CASES": ("VIEW", "NO")}, {})
        conn.streams = {"R2G_ACCOUNT": "CRM.CORE.ACCOUNT"}
        outcome = _listener(schema, mapping, writer, conn).setup()
        assert outcome == {"R2G_ACCOUNT": "exists", "R2G_CASES": "created"}
        (create,) = [s for s in conn.log if s.startswith("CREATE STREAM")]
        assert ' ON VIEW "CRM"."CORE"."CASES"' in create

    def test_setup_refuses_a_stream_reading_another_object(self, schema, mapping, writer):
        conn = FakeConn({"ACCOUNT": ("BASE TABLE", "NO"), "CASES": ("BASE TABLE", "NO")}, {})
        conn.streams = {"R2G_ACCOUNT": "CRM.CORE.SOMETHING_ELSE"}
        with pytest.raises(SnowflakeStreamError, match="already exists but reads"):
            _listener(schema, mapping, writer, conn).setup()

    def test_stream_schema_defaults_to_source_schema(self, schema, mapping, writer):
        conn = FakeConn({}, {})
        lst = _listener(schema, mapping, writer, conn)
        assert (lst.database, lst.source_schema, lst.stream_schema) == ("CRM", "CORE", "CORE")
        assert lst._connect_params["schema"] == "CORE"


# ── insert-only objects (P6.21) ─────────────────────────────────────────────


def _insert_only(mapping: MappingConfig, *names: str) -> MappingConfig:
    for name in names:
        mapping.collections[name].insert_only = True
    return mapping


class TestInsertOnly:
    def test_a_table_or_view_is_read_through_an_append_only_stream(self, schema, mapping, writer):
        conn = FakeConn({"ACCOUNT": ("BASE TABLE", "NO"), "CASES": ("VIEW", "NO")}, {})
        lst = _listener(schema, _insert_only(mapping, "ACCOUNT", "CASES"), writer, conn)
        assert [t.append_only for t in lst.discover()] == [True, True]
        lst.setup()
        creates = [s for s in conn.log if s.startswith("CREATE STREAM")]
        assert creates == [
            'CREATE STREAM IF NOT EXISTS "CRM"."CORE"."R2G_ACCOUNT" ON TABLE '
            '"CRM"."CORE"."ACCOUNT" APPEND_ONLY = TRUE COMMENT = \'r2g change capture\'',
            'CREATE STREAM IF NOT EXISTS "CRM"."CORE"."R2G_CASES" ON VIEW '
            '"CRM"."CORE"."CASES" APPEND_ONLY = TRUE COMMENT = \'r2g change capture\'',
        ]

    def test_a_dynamic_table_keeps_a_standard_stream(self, schema, mapping, writer):
        """Snowflake refuses APPEND_ONLY on a dynamic table (091942)."""
        conn = FakeConn({"ACCOUNT": ("BASE TABLE", "YES"), "CASES": ("BASE TABLE", "NO")}, {})
        conn.dt_info = {"ACCOUNT": {"refresh_mode": "INCREMENTAL"}}
        lst = _listener(schema, _insert_only(mapping, "ACCOUNT"), writer, conn)
        lst.setup()
        (create,) = [s for s in conn.log if "R2G_ACCOUNT" in s and s.startswith("CREATE")]
        assert "APPEND_ONLY" not in create
        assert lst.discover()[0] == StreamTarget("ACCOUNT", KIND_DYNAMIC_TABLE, "R2G_ACCOUNT")

    def test_only_the_insert_only_object_is_append_only(self, schema, mapping, writer):
        conn = FakeConn({"ACCOUNT": ("BASE TABLE", "NO"), "CASES": ("BASE TABLE", "NO")}, {})
        lst = _listener(schema, _insert_only(mapping, "CASES"), writer, conn)
        assert [(t.source_object, t.mode) for t in lst.discover()] == [
            ("ACCOUNT", "DEFAULT"), ("CASES", "APPEND_ONLY")]

    @pytest.mark.parametrize(("insert_only", "existing", "why"), [
        (True, "DEFAULT", "its mapping is insert-only"),
        (False, "APPEND_ONLY", "its mapping is not insert-only"),
    ])
    def test_an_existing_stream_of_the_other_mode_is_refused(
        self, schema, mapping, writer, insert_only, existing, why,
    ):
        conn = _tables_conn()
        if existing != "DEFAULT":
            conn.modes["R2G_ACCOUNT"] = existing
        if insert_only:
            _insert_only(mapping, "ACCOUNT")
        with pytest.raises(SnowflakeStreamError) as err:
            _listener(schema, mapping, writer, conn).setup()
        assert str(err.value).startswith(f"Stream R2G_ACCOUNT is {existing}, but r2g reads "
                                         f"ACCOUNT through a ")
        assert why in str(err.value) and "resync the copy" in str(err.value)
        assert not any(s.startswith("CREATE STREAM") for s in conn.log)

    def test_an_append_only_stream_on_a_dynamic_table_is_refused(self, schema, mapping, writer):
        conn = FakeConn({"ACCOUNT": ("BASE TABLE", "YES"), "CASES": ("BASE TABLE", "NO")}, {})
        conn.dt_info = {"ACCOUNT": {"refresh_mode": "INCREMENTAL"}}
        conn.streams = {"R2G_ACCOUNT": "CRM.CORE.ACCOUNT"}
        conn.modes = {"R2G_ACCOUNT": "APPEND_ONLY"}
        with pytest.raises(SnowflakeStreamError, match="it is a dynamic table"):
            _listener(schema, _insert_only(mapping, "ACCOUNT"), writer, conn).setup()

    def test_a_matching_stream_is_kept(self, schema, mapping, writer):
        conn = _tables_conn()
        conn.modes["R2G_ACCOUNT"] = "APPEND_ONLY"
        outcome = _listener(schema, _insert_only(mapping, "ACCOUNT"), writer, conn).setup()
        assert outcome == {"R2G_ACCOUNT": "exists", "R2G_CASES": "exists"}

    def test_updates_and_deletes_reported_by_a_standard_stream_are_not_carried(
        self, schema, mapping, writer,
    ):
        """What a dynamic table's standard stream reports for an insert-only mapping."""
        conn = _tables_conn(account_rows=[
            _row("INSERT", False, "a", ID=1, NAME="Acme"),
            _row("DELETE", True, "b", ID=2, NAME="Old"),
            _row("INSERT", True, "b", ID=2, NAME="New"),
            _row("DELETE", False, "c", ID=3, NAME="Gone"),
        ])
        lst = _listener(schema, _insert_only(mapping, "ACCOUNT"), writer, conn)
        lst.poll_once()
        assert [c.args[1]["NAME"] for c in writer.insert_document.call_args_list] == ["Acme"]
        writer.replace_document.assert_not_called()
        writer.delete_document.assert_not_called()
        assert lst.handler.stats.insert_only_skipped == 2
        assert conn.stream_rows["R2G_ACCOUNT"] == []  # consumed all the same

    def test_a_recreated_stream_keeps_its_mode_and_the_resync_sweeps_nothing(
        self, schema, mapping, writer,
    ):
        conn = _broken_cases_conn()
        conn.modes["R2G_CASES"] = "APPEND_ONLY"
        writer.db = _arango_with_a_deleted_case()
        lst = _listener(schema, _insert_only(mapping, "CASES"), writer, conn)

        result = lst.poll_once()

        assert ('CREATE OR REPLACE STREAM "CRM"."CORE"."R2G_CASES" ON TABLE "CRM"."CORE"."CASES" '
                "APPEND_ONLY = TRUE COMMENT = 'r2g change capture'") in conn.log
        writer.delete_document.assert_not_called()  # case 9 is kept
        wm = result.watermarks["R2G_CASES"]
        assert (wm.resynced, wm.swept, wm.rows_read) == (True, 0, 2)
        assert wm.not_swept == [
            "Case: CASES is insert-only, so rows deleted at the source keep their documents",
            "caseOf: CASES is insert-only, so rows deleted at the source keep their documents",
        ]


# ── consuming ───────────────────────────────────────────────────────────────


def _tables_conn(account_rows=None, case_rows=None) -> FakeConn:
    conn = FakeConn(
        {"ACCOUNT": ("BASE TABLE", "NO"), "CASES": ("BASE TABLE", "NO")},
        {"R2G_ACCOUNT": account_rows or [], "R2G_CASES": case_rows or []},
    )
    conn.streams = {"R2G_ACCOUNT": "CRM.CORE.ACCOUNT", "R2G_CASES": "CRM.CORE.CASES"}
    return conn


class TestConsume:
    def test_changes_reach_arango_and_offset_advances_inside_the_transaction(
        self, schema, mapping, writer,
    ):
        conn = _tables_conn(account_rows=[
            _row("INSERT", False, "a", ID=1, NAME="Acme"),
            _row("DELETE", True, "b", ID=2, NAME="Old"),
            _row("INSERT", True, "b", ID=2, NAME="New"),
            _row("DELETE", False, "c", ID=3, NAME="Gone"),
        ])
        lst = _listener(schema, mapping, writer, conn)
        lst.poll_once()

        writer.insert_document.assert_called_once()
        assert writer.insert_document.call_args.args[1]["NAME"] == "Acme"
        assert writer.replace_document.call_args.args[1]["NAME"] == "New"
        writer.delete_document.assert_called_once_with("Account", "3")

        tx = conn.log[conn.log.index("BEGIN"):conn.log.index("COMMIT") + 1]
        assert tx[1].startswith('SELECT * FROM "CRM"."CORE"."R2G_ACCOUNT"')
        assert tx[-2] == 'INSERT INTO "R2G_OFFSET_SINK" SELECT 1 FROM "CRM"."CORE"."R2G_ACCOUNT" WHERE 0 = 1'
        assert conn.stream_rows["R2G_ACCOUNT"] == []
        # The sink exists before any transaction opens (DDL would commit it).
        sink = 'CREATE TEMPORARY TABLE IF NOT EXISTS "R2G_OFFSET_SINK" (CONSUMED INTEGER)'
        assert conn.log.index(sink) < conn.log.index("BEGIN")

    def test_unmapped_column_update_writes_nothing_but_still_consumes(self, schema, mapping, writer):
        conn = _tables_conn(account_rows=[
            _row("DELETE", True, "a", ID=1, NAME="Acme", NOTES="x"),
            _row("INSERT", True, "a", ID=1, NAME="Acme", NOTES="y"),
        ])
        lst = _listener(schema, mapping, writer, conn)
        result = lst.poll_once()
        writer.replace_document.assert_not_called()
        assert lst.handler.stats.noop_updates_skipped == 1
        assert conn.stream_rows["R2G_ACCOUNT"] == []
        assert result.watermarks["R2G_ACCOUNT"].events == 1

    @pytest.mark.parametrize("read_with", ["stream", "changes"])
    def test_rows_that_trade_a_selected_key_keep_their_documents(
        self, schema, mapping, writer, read_with,
    ):
        """The rows of one read come in any order, so a key may be taken before it is left."""
        mapping.collections["ACCOUNT"].key_fields = ["NAME"]
        rows = [_row("DELETE", True, "a", ID=1, NAME="A"), _row("INSERT", True, "a", ID=1, NAME="B"),
                _row("DELETE", True, "b", ID=2, NAME="B"), _row("INSERT", True, "b", ID=2, NAME="A")]
        conn = _tables_conn(account_rows=rows)
        lst = _listener(schema, mapping, writer, conn,
                        changes_objects=["ACCOUNT"] if read_with == "changes" else [])
        if read_with == "changes":
            lst.poll_once()  # the first cycle records where to start
            conn.changes["ACCOUNT"] = rows
        lst.poll_once()
        assert [c.args[1]["_key"] for c in writer.replace_document.call_args_list] == ["B", "A"]
        writer.delete_document.assert_called_once_with("Account", "A")  # before "A" is written again

    def test_failed_delta_rolls_back_and_keeps_the_changes(self, schema, mapping, writer):
        writer.insert_document.side_effect = RuntimeError("arango down")
        conn = _tables_conn(account_rows=[_row("INSERT", False, "a", ID=1, NAME="Acme")])
        lst = _listener(schema, mapping, writer, conn)
        with pytest.raises(BatchNotAppliedError):
            lst.poll_once()
        assert "ROLLBACK" in conn.log and "COMMIT" not in conn.log
        assert not any(s.startswith("INSERT INTO") for s in conn.log)
        assert len(conn.stream_rows["R2G_ACCOUNT"]) == 1

    def test_empty_stream_is_not_read_but_its_watermark_advances(self, schema, mapping, writer):
        conn = _tables_conn()
        lst = _listener(schema, mapping, writer, conn)
        result = lst.poll_once()
        assert "BEGIN" not in conn.log
        assert result.watermarks["R2G_ACCOUNT"] == StreamWatermark(T0, BASIS_SERVER_TIME)

    def test_stale_stream_is_reported_by_name(self, schema, mapping, writer):
        conn = _tables_conn()
        conn.stale = {"R2G_CASES"}
        lst = _listener(schema, mapping, writer, conn, recover_streams=False)
        with pytest.raises(StreamStaleError, match="R2G_CASES"):
            lst.poll_once()

    def test_stream_whose_source_was_recreated_is_reported_as_unreadable(
        self, schema, mapping, writer,
    ):
        conn = _tables_conn()
        conn.dropped = {"R2G_CASES"}
        db = FakeDB()
        lst = _listener(schema, mapping, writer, conn, db=db, recover_streams=False)
        with pytest.raises(StreamStaleError, match="R2G_CASES"):
            lst.poll_once()
        # The readable stream's progress is still recorded; the broken one's
        # collections are not stamped.
        assert set(db.docs[FRESHNESS_COLLECTION]) == {"Account"}

    @pytest.mark.parametrize("named", [
        "'CRM.CORE.R2G_STALE_LEADS'",
        '"CRM"."CORE"."R2G_STALE_LEADS"',
        "CRM.CORE.R2G_STALE_LEADS",
        "R2G_STALE_LEADS",
    ])
    def test_error_naming_an_object_called_stale_is_not_an_unreadable_stream(self, writer, named):
        # Snowflake's messages carry object names; a name is not a diagnosis.
        schema, mapping = _one_object("STALE_LEADS", "Lead")
        conn = FakeConn({"STALE_LEADS": ("BASE TABLE", "NO")}, {})
        conn.read_errors["R2G_STALE_LEADS"] = RuntimeError(
            f"002003 (42S02): SQL compilation error:\nObject {named} does not exist or not authorized."
        )
        with pytest.raises(RuntimeError, match="does not exist or not authorized") as caught:
            _listener(schema, mapping, writer, conn).poll_once()
        assert not isinstance(caught.value, StreamStaleError)

    @pytest.mark.parametrize("message", [
        "Stream R2G_STALE_LEADS is stale",
        "Stream 'CRM.CORE.R2G_STALE_LEADS' is stale",
        "Base table 'CRM.CORE.STALE_LEADS' dropped, cannot read from stream 'R2G_STALE_LEADS'",
    ])
    def test_object_called_stale_whose_stream_is_unreadable_is_still_reported(
        self, writer, message,
    ):
        schema, mapping = _one_object("STALE_LEADS", "Lead")
        conn = FakeConn({"STALE_LEADS": ("BASE TABLE", "NO")}, {})
        conn.read_errors["R2G_STALE_LEADS"] = RuntimeError(message)
        with pytest.raises(StreamStaleError, match="R2G_STALE_LEADS"):
            _listener(schema, mapping, writer, conn, recover_streams=False).poll_once()

    @pytest.mark.parametrize(("message", "unreadable"), [
        ("Stream 'CRM.CORE.R2G_STALE' is stale", True),
        ("Stream R2G_STALE is stale", True),
        ("Object 'CRM.CORE.STALE' does not exist or not authorized.", False),
    ])
    def test_object_named_exactly_stale(self, writer, message, unreadable):
        schema, mapping = _one_object("STALE", "Thing")
        conn = FakeConn({"STALE": ("BASE TABLE", "NO")}, {})
        conn.read_errors["R2G_STALE"] = RuntimeError(message)
        with pytest.raises(RuntimeError) as caught:
            _listener(schema, mapping, writer, conn, recover_streams=False).poll_once()
        assert isinstance(caught.value, StreamStaleError) is unreadable

    def test_object_named_like_a_word_of_the_wording_does_not_hide_it(self, writer):
        schema, mapping = _one_object("STREAM", "Thing")
        conn = FakeConn({"STREAM": ("BASE TABLE", "NO")}, {})
        conn.read_errors["R2G_STREAM"] = RuntimeError(
            "Base table CRM.CORE.STREAM dropped, cannot read from stream R2G_STREAM"
        )
        with pytest.raises(StreamStaleError, match="R2G_STREAM"):
            _listener(schema, mapping, writer, conn, recover_streams=False).poll_once()

    def test_known_error_number_decides_whatever_the_wording(self, writer):
        schema, mapping = _one_object("ACCOUNT", "Account")
        conn = FakeConn({"ACCOUNT": ("BASE TABLE", "NO")}, {})
        err = RuntimeError("091901 (01000): wording r2g has never seen")
        err.errno = 91901  # type: ignore[attr-defined]
        conn.read_errors["R2G_ACCOUNT"] = err
        with pytest.raises(StreamStaleError, match="R2G_ACCOUNT"):
            _listener(schema, mapping, writer, conn, recover_streams=False).poll_once()

    def test_unreadable_stream_is_reported_ahead_of_a_batch_that_will_be_retried(
        self, schema, mapping, writer,
    ):
        # ACCOUNT is read first and fails to apply; CASES cannot be read at
        # all. The run loop retries on the first and stops on the second, so
        # the second is the one it must be told about.
        conn = _tables_conn(account_rows=[_row("INSERT", False, "a", ID=1, NAME="Acme")])
        conn.dropped = {"R2G_CASES"}
        writer.insert_document.side_effect = RuntimeError("arango down")
        lst = _listener(schema, mapping, writer, conn, recover_streams=False)
        with pytest.raises(StreamStaleError, match="R2G_CASES"):
            lst.poll_once()
        assert conn.stream_rows["R2G_ACCOUNT"], "the failed batch stays in its stream"

    def test_run_stops_on_an_unreadable_stream_behind_a_failing_batch(
        self, schema, mapping, writer,
    ):
        conn = _tables_conn(account_rows=[_row("INSERT", False, "a", ID=1, NAME="Acme")])
        conn.dropped = {"R2G_CASES"}
        writer.insert_document.side_effect = RuntimeError("arango down")
        lst = _listener(schema, mapping, writer, conn, poll_interval=0.0, recover_streams=False)
        cycles = 0
        poll_once = lst.poll_once

        def counted():
            nonlocal cycles
            cycles += 1
            if cycles > 3:
                lst.stop()  # without the fix the loop never ends on its own
            return poll_once()

        lst.poll_once = counted  # type: ignore[method-assign]
        with pytest.raises(StreamStaleError, match="R2G_CASES"):
            lst.run()
        assert cycles == 1

    def test_watermark_is_read_before_the_stream(self, schema, mapping, writer):
        conn = _tables_conn(account_rows=[_row("INSERT", False, "a", ID=1, NAME="Acme")])
        _listener(schema, mapping, writer, conn).poll_once()
        before_tx = conn.log[:conn.log.index("BEGIN")]
        clock = max(i for i, s in enumerate(before_tx) if s == "SELECT CURRENT_TIMESTAMP()")
        has_data = max(i for i, s in enumerate(before_tx) if s.startswith("SELECT SYSTEM$STREAM_HAS_DATA"))
        assert clock < has_data

    def test_dynamic_table_claims_its_data_timestamp_when_older(self, schema, mapping, writer):
        conn = _tables_conn()
        conn.objects["ACCOUNT"] = ("BASE TABLE", "YES")
        data_ts = T0 - timedelta(minutes=3)
        conn.dt_info = {"ACCOUNT": {"refresh_mode": "INCREMENTAL", "data_timestamp": data_ts}}
        result = _listener(schema, mapping, writer, conn).poll_once()
        assert result.watermarks["R2G_ACCOUNT"] == StreamWatermark(data_ts, BASIS_DT_DATA_TIMESTAMP)

    def test_dynamic_table_without_readable_data_timestamp_uses_server_time(self, schema, mapping, writer):
        conn = _tables_conn()
        conn.objects["ACCOUNT"] = ("BASE TABLE", "YES")
        conn.dt_info = {"ACCOUNT": {"refresh_mode": "INCREMENTAL", "data_timestamp": None}}
        result = _listener(schema, mapping, writer, conn).poll_once()
        assert result.watermarks["R2G_ACCOUNT"].basis == BASIS_SERVER_TIME


# ── freshness ───────────────────────────────────────────────────────────────


class TestFreshness:
    def test_stamps_name_the_snowflake_listener(self, schema, mapping, writer):
        state = FakeDB()
        _listener(schema, mapping, writer, _tables_conn(), db=state).poll_once()
        assert {d["written_by"] for d in state.docs[FRESHNESS_COLLECTION].values()} == {
            "r2g cdc-start (Snowflake streams)",
        }

    def test_each_collection_gets_the_oldest_watermark_of_its_streams(self):
        db = FakeDB()
        rec = FreshnessRecorder(db, {"ACCOUNT": {"nodes"}, "CASES": {"nodes", "edges"}})
        targets = [StreamTarget("ACCOUNT", KIND_TABLE, "R2G_ACCOUNT"),
                   StreamTarget("CASES", KIND_TABLE, "R2G_CASES")]
        stamps = rec.record(targets, {
            "R2G_ACCOUNT": StreamWatermark(T0, BASIS_SERVER_TIME),
            "R2G_CASES": StreamWatermark(T0 - timedelta(minutes=5), BASIS_SERVER_TIME),
        })
        assert stamps == {"nodes": "2026-11-14T11:55:00+00:00", "edges": "2026-11-14T11:55:00+00:00"}
        assert db.docs[FRESHNESS_COLLECTION]["nodes"]["ingested_at"] == "2026-11-14T11:55:00+00:00"
        assert (FRESHNESS_COLLECTION, True) in db.created
        assert db.docs[STREAM_STATE_COLLECTION]["R2G_ACCOUNT"]["applied_through"] == "2026-11-14T12:00:00+00:00"

    def test_a_collection_with_a_failed_stream_is_not_stamped(self):
        db = FakeDB()
        rec = FreshnessRecorder(db, {"ACCOUNT": {"Account"}, "CASES": {"Case", "caseOf"}})
        targets = [StreamTarget("ACCOUNT", KIND_TABLE, "R2G_ACCOUNT"),
                   StreamTarget("CASES", KIND_TABLE, "R2G_CASES")]
        stamps = rec.record(targets, {"R2G_ACCOUNT": StreamWatermark(T0, BASIS_SERVER_TIME)})
        assert stamps == {"Account": "2026-11-14T12:00:00+00:00"}

    def test_poll_stamps_mapped_collections_with_utc_iso(self, schema, mapping, writer):
        conn = _tables_conn()
        db = FakeDB()
        result = _listener(schema, mapping, writer, conn, db=db).poll_once()
        assert result.collections_stamped == {
            "Account": "2026-11-14T12:00:00+00:00",
            "Case": "2026-11-14T12:00:00+00:00",
            "caseOf": "2026-11-14T12:00:00+00:00",
        }

    def test_stamp_is_readable_by_the_fabric_parser(self):
        # contextual-data-fabric parses ingested_at with fromisoformat and
        # refuses a stamp without a time zone.
        db = FakeDB()
        rec = FreshnessRecorder(db, {"ACCOUNT": {"Account"}})
        rec.record([StreamTarget("ACCOUNT", KIND_TABLE, "R2G_ACCOUNT")],
                   {"R2G_ACCOUNT": StreamWatermark(T0.astimezone(timezone(timedelta(hours=-8))), BASIS_SERVER_TIME)})
        stamp = db.docs[FRESHNESS_COLLECTION]["Account"]["ingested_at"]
        assert datetime.fromisoformat(stamp) == T0
        assert datetime.fromisoformat(stamp).tzinfo is not None


class TestMappingProvenance:
    """``--r2rml``: the run is checked against it, and its hash goes on the stamps (#144)."""

    @staticmethod
    def _reference(tmp_path, text: str):
        from r2g.mapping_provenance import read_r2rml

        path = tmp_path / "mapping.ttl"
        path.write_text(text, encoding="utf-8")
        return read_r2rml(path)

    @staticmethod
    def _stamps(sha=None, names=("Account", "Case", "caseOf")):
        """Stamps as a checked bulk load (``stream --r2rml``) leaves them."""
        return {FRESHNESS_COLLECTION: {
            n: {"_key": n, "_id": f"{FRESHNESS_COLLECTION}/{n}", "_rev": "x",
                "ingested_at": "2026-11-14T11:00:00+00:00", "written_by": "r2g stream",
                **({"mapping_sha256": sha} if sha else {})}
            for n in names
        }}

    def test_a_covered_collection_keeps_the_hash_its_stamp_already_has(
        self, schema, mapping, writer, tmp_path,
    ):
        from r2g.r2rml import mapping_to_r2rml

        ref = self._reference(tmp_path, mapping_to_r2rml(mapping, schema))
        db = FakeDB(self._stamps(ref.sha256))
        lst = _listener(schema, mapping, writer, _tables_conn(), db=db, r2rml=ref)
        assert lst.hashed == {"Account", "Case", "caseOf"}
        lst.poll_once()
        for coll in ("Account", "Case", "caseOf"):
            assert db.docs[FRESHNESS_COLLECTION][coll]["mapping_sha256"] == ref.sha256
            assert db.docs[FRESHNESS_COLLECTION][coll]["ingested_at"] == "2026-11-14T12:00:00+00:00"

    def test_change_capture_never_grants_a_hash(self, schema, mapping, writer, tmp_path):
        # A copy whose stamps carry no hash (loaded without --r2rml) does not get one
        # from the first cycle: nothing checked what that load wrote.
        from r2g.r2rml import mapping_to_r2rml

        ref = self._reference(tmp_path, mapping_to_r2rml(mapping, schema))
        db = FakeDB(self._stamps())
        lst = _listener(schema, mapping, writer, _tables_conn(), db=db, r2rml=ref)
        lst.poll_once()
        assert all("mapping_sha256" not in d for d in db.docs[FRESHNESS_COLLECTION].values())
        assert lst.recorder.not_granted == {"Account", "Case", "caseOf"}

    def test_a_resync_does_not_grant_a_hash_either(self, schema, mapping, writer, tmp_path):
        # Unlike Delta Lake capture (r2g-arango#193): Snowflake capture only keeps.
        from r2g.r2rml import mapping_to_r2rml

        ref = self._reference(tmp_path, mapping_to_r2rml(mapping, schema))
        db = FakeDB(self._stamps())
        lst = _listener(schema, mapping, writer, _tables_conn(), db=db, r2rml=ref)
        lst.poll_once()
        resynced = {t.stream_name: StreamWatermark(datetime(2026, 11, 14, 13, tzinfo=timezone.utc),
                                                   "stream", resynced=True)
                    for t in lst.targets}
        lst.recorder.record(lst.targets, resynced)
        assert all("mapping_sha256" not in d for d in db.docs[FRESHNESS_COLLECTION].values())
        assert lst.recorder.granted == frozenset()

    def test_another_hash_is_removed_before_any_stream_is_read(
        self, schema, mapping, writer, tmp_path,
    ):
        from r2g.r2rml import mapping_to_r2rml

        ref = self._reference(tmp_path, mapping_to_r2rml(mapping, schema))
        db = FakeDB(self._stamps("cd" * 32))
        conn = _tables_conn()
        lst = _listener(schema, mapping, writer, conn, db=db, r2rml=ref)
        lst.recorder.settle_mapping_hashes()
        stamps = db.docs[FRESHNESS_COLLECTION]
        assert all("mapping_sha256" not in d for d in stamps.values())
        # The rest of each stamp survives; the server's own fields are not re-sent.
        assert stamps["Account"]["written_by"] == "r2g stream"
        assert "_rev" not in stamps["Account"]
        assert lst.recorder.cleared == {"Account", "Case", "caseOf"}

    def test_a_hash_another_writer_removed_is_not_written_back(
        self, schema, mapping, writer, tmp_path,
    ):
        # Kept at the first poll; an unchecked reload then replaces the record without
        # it. The next cycle must not grant it back.
        from r2g.r2rml import mapping_to_r2rml

        ref = self._reference(tmp_path, mapping_to_r2rml(mapping, schema))
        db = FakeDB(self._stamps(ref.sha256))
        lst = _listener(schema, mapping, writer, _tables_conn(), db=db, r2rml=ref)
        lst.poll_once()
        assert db.docs[FRESHNESS_COLLECTION]["Account"]["mapping_sha256"] == ref.sha256
        db.docs[FRESHNESS_COLLECTION]["Account"] = {
            "_key": "Account", "ingested_at": "2026-12-02T00:00:00+00:00", "written_by": "r2g stream",
        }
        lst.poll_once()
        assert "mapping_sha256" not in db.docs[FRESHNESS_COLLECTION]["Account"]
        assert db.docs[FRESHNESS_COLLECTION]["Case"]["mapping_sha256"] == ref.sha256
        assert "Account" in lst.recorder.not_granted
        # A record another checked load replaced with a different fingerprint is not
        # overwritten with this one either.
        db.docs[FRESHNESS_COLLECTION]["Case"] = {"_key": "Case", "mapping_sha256": "cd" * 32}
        lst.poll_once()
        assert db.docs[FRESHNESS_COLLECTION]["Case"].get("mapping_sha256") != ref.sha256
        assert "Case" in lst.recorder.not_granted

    def test_this_runs_own_hash_leaves_a_collection_it_does_not_cover(self):
        db = FakeDB(self._stamps("ab" * 32))
        rec = FreshnessRecorder(
            db, {"ACCOUNT": {"Account"}, "CASES": {"Case", "caseOf"}},
            mapping_sha256="ab" * 32, hashed={"Account", "Case"},
        )
        rec.settle_mapping_hashes()
        assert rec.kept == {"Account", "Case"}
        assert "mapping_sha256" not in db.docs[FRESHNESS_COLLECTION]["caseOf"]

    def test_the_listener_refuses_a_temporal_handler_with_an_r2rml(
        self, schema, mapping, writer, tmp_path,
    ):
        from r2g.mapping_provenance import MappingProvenanceError
        from r2g.r2rml import mapping_to_r2rml

        ref = self._reference(tmp_path, mapping_to_r2rml(mapping, schema))
        handler = CDCHandler(writer, schema, mapping, temporal=True)
        with pytest.raises(MappingProvenanceError, match="temporal copy"):
            SnowflakeStreamListener(URL, handler, schema, mapping, connect=lambda **_: None, r2rml=ref)

    def test_clear_mapping_fingerprints_removes_every_hash_the_mapping_could_write(
        self, schema, mapping,
    ):
        from r2g.cdc.polled_capture import clear_mapping_fingerprints

        db = FakeDB(self._stamps("ab" * 32, names=("Account", "Case", "caseOf", "Other")))
        assert clear_mapping_fingerprints(db, schema, mapping) == {"Account", "Case", "caseOf"}
        stamps = db.docs[FRESHNESS_COLLECTION]
        assert all("mapping_sha256" not in stamps[n] for n in ("Account", "Case", "caseOf"))
        assert stamps["Other"]["mapping_sha256"] == "ab" * 32  # not this mapping's

    def test_hashes_are_settled_before_any_stream_is_read(self, schema, mapping, writer):
        db = FakeDB(self._stamps("ab" * 32))
        conn = _tables_conn(account_rows=[_row("INSERT", False, "r1", ID=1, NAME="Acme", NOTES="x")])
        lst = _listener(schema, mapping, writer, conn, db=db)
        lst.discover()
        reads_before = []
        real = lst.recorder.settle_mapping_hashes

        def spy():
            reads_before.append([q for q in conn.log if "R2G_ACCOUNT" in q or "R2G_CASES" in q])
            return real()

        lst.recorder.settle_mapping_hashes = spy
        lst.poll_once()
        assert reads_before and reads_before[0] == []

    def test_a_run_without_r2rml_removes_an_old_hash_even_if_its_batch_fails(
        self, schema, mapping, writer,
    ):
        # The case the review of #147 reproduced: a later run writes into the
        # collection, its batch fails, and its stamp is not rewritten.
        db = FakeDB(self._stamps("ab" * 32))
        writer.insert_document.side_effect = RuntimeError("arango down")
        conn = _tables_conn(account_rows=[_row("INSERT", False, "r1", ID=1, NAME="Acme", NOTES="x")])
        lst = _listener(schema, mapping, writer, conn, db=db)
        with pytest.raises(BatchNotAppliedError):
            lst.poll_once()
        assert all("mapping_sha256" not in d for d in db.docs[FRESHNESS_COLLECTION].values())

    def test_without_an_r2rml_stamps_carry_no_hash(self, schema, mapping, writer):
        db = FakeDB()
        _listener(schema, mapping, writer, _tables_conn(), db=db).poll_once()
        assert all("mapping_sha256" not in d for d in db.docs[FRESHNESS_COLLECTION].values())

    def test_an_r2rml_missing_a_table_stops_the_run_before_any_stream(
        self, schema, mapping, writer, tmp_path,
    ):
        from r2g.mapping_provenance import MappingProvenanceError

        ref = self._reference(tmp_path, (
            "@prefix rr: <http://www.w3.org/ns/r2rml#> .\n"
            '<#A> rr:logicalTable [ rr:tableName "ACCOUNT" ] ;\n'
            '    rr:subjectMap [ rr:template "http://r/A/{ID}" ] ;\n'
            '    rr:predicateObjectMap [ rr:predicate <urn:p:name> ; rr:objectMap [ rr:column "NAME" ] ] .\n'
        ))
        conn = _tables_conn()
        with pytest.raises(MappingProvenanceError) as exc:
            _listener(schema, mapping, writer, conn, r2rml=ref)
        assert "collection Case: table CASES is not in the R2RML" in str(exc.value)
        assert "edge collection caseOf" in str(exc.value)
        assert conn.log == []  # refused before any SQL reached Snowflake

    def test_recorder_writes_the_hash_only_where_kept(self):
        db = FakeDB(self._stamps("ab" * 32, names=("Account", "Case", "caseOf")))
        rec = FreshnessRecorder(
            db, {"ACCOUNT": {"Account"}, "CASES": {"Case", "caseOf"}},
            mapping_sha256="ab" * 32, hashed={"Account", "Case"},
        )
        targets = [StreamTarget("ACCOUNT", KIND_TABLE, "R2G_ACCOUNT"),
                   StreamTarget("CASES", KIND_TABLE, "R2G_CASES")]
        rec.record(targets, {
            "R2G_ACCOUNT": StreamWatermark(T0, BASIS_SERVER_TIME),
            "R2G_CASES": StreamWatermark(T0, BASIS_SERVER_TIME),
        })  # recording settles first, so it never runs on unsettled state
        stamps = db.docs[FRESHNESS_COLLECTION]
        assert stamps["Account"]["mapping_sha256"] == "ab" * 32
        assert stamps["Case"]["mapping_sha256"] == "ab" * 32
        assert "mapping_sha256" not in stamps["caseOf"]
        assert stamps["caseOf"]["ingested_at"] == "2026-11-14T12:00:00+00:00"

    def test_hashed_without_a_hash_writes_nothing(self):
        db = FakeDB()
        rec = FreshnessRecorder(db, {"ACCOUNT": {"Account"}}, hashed={"Account"})
        rec.record([StreamTarget("ACCOUNT", KIND_TABLE, "R2G_ACCOUNT")],
                   {"R2G_ACCOUNT": StreamWatermark(T0, BASIS_SERVER_TIME)})
        assert "mapping_sha256" not in db.docs[FRESHNESS_COLLECTION]["Account"]


class TestStreamStateKey:
    """A stream is named after its object, and a quoted Snowflake identifier
    may hold characters an ArangoDB key may not."""

    @pytest.mark.parametrize("stream", [
        "R2G_ACCOUNT",
        "R2G_Order Items",
        "R2G_A/B",
        "R2G_KÜNDEN",
        "R2G_顧客",
        "R2G_A$B",
        "R2G_" + "X" * 400,
        "R2G_" + "顧" * 200,
    ])
    def test_key_is_legal_in_arangodb(self, stream):
        assert _LEGAL_ARANGO_KEY.fullmatch(state_key(stream))

    @pytest.mark.parametrize("stream", ["R2G_Order Items", "R2G_A%20B", "R2G_顧客", "R2G_50%"])
    def test_key_holds_no_percent_sign(self, stream):
        # ArangoDB accepts "%" in a key, but python-arango (8.3.7) sends a key
        # in the request path as it is and the server reads "%20" there as a
        # space: get("a%20b") finds nothing, replace says not found, and
        # delete removes nothing. A state document must be reachable by key.
        assert "%" not in state_key(stream)

    def test_a_plain_name_is_its_own_key(self):
        assert state_key("R2G_ACCOUNT") == "R2G_ACCOUNT"

    @pytest.mark.parametrize(("one", "other"), [
        ("R2G_A$B", "R2G_A_B"),
        ("R2G_A B", "R2G_A%20B"),
        ("R2G_Order Items", "R2G_Order_Items"),
        ("R2G_A B", "R2G_A/B"),
        ("R2G_" + "X" * 400, "R2G_" + "X" * 401),
        ("R2G_" + "顧" * 200, "R2G_" + "顧" * 199 + "客"),
    ])
    def test_two_streams_never_share_a_key(self, one, other):
        assert state_key(one) != state_key(other)

    def test_object_whose_name_needs_quoting_is_recorded_and_stamped(self, writer):
        # The state write comes after Snowflake has committed, so a key
        # ArangoDB refuses would fail every cycle and stamp nothing.
        schema, mapping = _one_object("Order Items", "OrderItem")
        conn = FakeConn({"Order Items": ("BASE TABLE", "NO")}, {})
        db = FakeDB()
        result = _listener(schema, mapping, writer, conn, db=db).poll_once()
        assert result.collections_stamped == {"OrderItem": "2026-11-14T12:00:00+00:00"}
        (doc,) = db.docs[STREAM_STATE_COLLECTION].values()
        assert doc["stream"] == "R2G_Order Items"
        assert doc["_key"] == state_key("R2G_Order Items")
        assert doc["_key"].startswith("R2G_Order_Items.")


class TestCollectionsForTable:
    def test_lpg_layout_reports_shared_collections(self, schema, mapping, writer):
        lpg = mapping.model_copy(update={"graph_layout": "lpg"})
        handler = CDCHandler(writer, schema, lpg)
        assert handler.transformer.collections_for_table("CASES") == {
            lpg.lpg.node_collection, lpg.lpg.edge_collection,
        }

    def test_unmapped_table(self, schema, mapping, writer):
        assert CDCHandler(writer, schema, mapping).transformer.collections_for_table("NOPE") == set()


class TestOwnedScopes:
    def test_pg_layout_owns_its_collections_outright(self, schema, mapping, writer):
        scopes = CDCHandler(writer, schema, mapping).transformer.owned_scopes("CASES")
        assert scopes == [
            OwnedScope("Case", False),
            OwnedScope("caseOf", True),
        ]

    def test_pg_layout_names_other_tables_sharing_a_collection(self, schema, mapping, writer):
        shared = mapping.model_copy(update={"collections": {
            **mapping.collections,
            "ACCOUNT": CollectionMapping(source_table="ACCOUNT", target_collection="Case"),
        }})
        scopes = CDCHandler(writer, schema, shared).transformer.owned_scopes("CASES")
        assert scopes[0] == OwnedScope("Case", False, shared_with=("ACCOUNT",))

    def test_lpg_layout_matches_on_the_source_table_field(self, schema, mapping, writer):
        lpg = mapping.model_copy(update={"graph_layout": "lpg"})
        scopes = CDCHandler(writer, schema, lpg).transformer.owned_scopes("CASES")
        field = lpg.lpg.source_field
        assert scopes == [
            OwnedScope(lpg.lpg.node_collection, False, field, "CASES"),
            OwnedScope(lpg.lpg.edge_collection, True, field, "CASES"),
        ]


# ── recovery ────────────────────────────────────────────────────────────────


def _broken_cases_conn() -> FakeConn:
    """CASES was recreated under its stream; rows 1 and 2 exist now, 9 is gone."""
    conn = _tables_conn()
    conn.dropped = {"R2G_CASES"}
    conn.source_rows = {"CASES": [
        {"ID": 1, "ACCOUNT_ID": 10, "STATUS": "open"},
        {"ID": 2, "ACCOUNT_ID": 20, "STATUS": "open"},
    ]}
    return conn


def _arango_with_a_deleted_case() -> FakeDB:
    return FakeDB({
        "Case": {"1": {}, "2": {}, "9": {}},
        "caseOf": {"1_10": {}, "2_20": {}, "9_90": {}},
    })


class TestRecovery:
    def test_unreadable_stream_is_recreated_resynced_and_swept(self, schema, mapping, writer):
        conn = _broken_cases_conn()
        writer.db = _arango_with_a_deleted_case()
        state = FakeDB()
        lst = _listener(schema, mapping, writer, conn, db=state)

        result = lst.poll_once()

        assert 'CREATE OR REPLACE STREAM "CRM"."CORE"."R2G_CASES" ON TABLE "CRM"."CORE"."CASES" ' \
            "COMMENT = 'r2g change capture'" in conn.log
        inserted = sorted(c.args[1]["_key"] for c in writer.insert_document.call_args_list
                          if c.args[0] == "Case")
        assert inserted == ["1", "2"]
        deleted = sorted(c.args for c in writer.delete_document.call_args_list)
        assert deleted == [("Case", "9"), ("caseOf", "9_90")]

        wm = result.watermarks["R2G_CASES"]
        assert (wm.resynced, wm.swept, wm.rows_read, wm.not_swept) == (True, 2, 2, [])
        assert set(result.collections_stamped) == {"Account", "Case", "caseOf"}
        doc = state.docs[STREAM_STATE_COLLECTION]["R2G_CASES"]
        assert doc["last_resync_swept"] == 2 and "resync_pending" not in doc

    def test_stream_is_recreated_before_the_watermark_and_the_read(self, schema, mapping, writer):
        conn = _broken_cases_conn()
        writer.db = _arango_with_a_deleted_case()
        _listener(schema, mapping, writer, conn).poll_once()
        recreate = conn.log.index(next(s for s in conn.log if s.startswith("CREATE OR REPLACE")))
        read = conn.log.index('SELECT * FROM "CRM"."CORE"."CASES"')
        clock = max(i for i, s in enumerate(conn.log[:read]) if s == "SELECT CURRENT_TIMESTAMP()")
        assert recreate < clock < read

    def test_stale_stream_is_recovered_the_same_way(self, schema, mapping, writer):
        conn = _broken_cases_conn()
        conn.dropped, conn.stale = set(), {"R2G_CASES"}
        writer.db = _arango_with_a_deleted_case()
        result = _listener(schema, mapping, writer, conn).poll_once()
        assert result.watermarks["R2G_CASES"].resynced

    def test_a_failed_sweep_delete_is_a_snowflake_batch_error_and_stays_pending(
        self, schema, mapping, writer,
    ):
        from r2g.cdc import polled_capture

        conn = _broken_cases_conn()
        writer.db = _arango_with_a_deleted_case()
        state = FakeDB()
        lst = _listener(schema, mapping, writer, conn, db=state)
        writer.delete_document.side_effect = RuntimeError("arango down")

        with pytest.raises(BatchNotAppliedError, match="failed sweeping CASES") as caught:
            lst.poll_once()

        # This module's contract is unchanged: a SnowflakeStreamError, and also the
        # shared class the Delta Lake listener raises.
        assert isinstance(caught.value, SnowflakeStreamError)
        assert isinstance(caught.value, polled_capture.BatchNotAppliedError)
        assert state.docs[STREAM_STATE_COLLECTION]["R2G_CASES"]["resync_pending"] is True

    def test_failed_resync_stays_pending_and_resumes_next_cycle(self, schema, mapping, writer):
        conn = _broken_cases_conn()
        writer.db = _arango_with_a_deleted_case()
        state = FakeDB()
        lst = _listener(schema, mapping, writer, conn, db=state)

        writer.insert_document.side_effect = RuntimeError("arango down")
        with pytest.raises(BatchNotAppliedError, match="stays pending"):
            lst.poll_once()
        assert state.docs[STREAM_STATE_COLLECTION]["R2G_CASES"]["resync_pending"] is True
        assert "Case" not in state.docs[FRESHNESS_COLLECTION]
        writer.delete_document.assert_not_called()  # no sweep after a failed resync

        # The stream is readable now, but the copy is still missing changes:
        # the next cycle resyncs instead of reading on.
        writer.insert_document.side_effect = None
        result = lst.poll_once()
        assert result.watermarks["R2G_CASES"].resynced
        assert "Case" in state.docs[FRESHNESS_COLLECTION]

    def test_a_pending_resync_from_an_earlier_run_is_resumed(self, schema, mapping, writer):
        conn = _broken_cases_conn()
        conn.dropped = set()
        writer.db = _arango_with_a_deleted_case()
        state = FakeDB({STREAM_STATE_COLLECTION: {
            "R2G_CASES": {"_key": "R2G_CASES", "resync_pending": True},
        }})
        result = _listener(schema, mapping, writer, conn, db=state).poll_once()
        assert result.watermarks["R2G_CASES"].resynced
        assert not any("R2G_CASES" in s for s in conn.log if s.startswith("SELECT SYSTEM$"))

    def test_a_pending_resync_without_recovery_stops_the_run(self, schema, mapping, writer):
        conn = _broken_cases_conn()
        conn.dropped = set()
        state = FakeDB({STREAM_STATE_COLLECTION: {
            "R2G_CASES": {"_key": "R2G_CASES", "resync_pending": True},
        }})
        lst = _listener(schema, mapping, writer, conn, db=state, recover_streams=False)
        with pytest.raises(StreamStaleError, match="unfinished"):
            lst.poll_once()

    @pytest.mark.parametrize("policy", [ConflictPolicy.LOG_AND_SKIP, ConflictPolicy.FAIL])
    def test_policy_that_does_not_replace_is_not_recovered(self, schema, mapping, writer, policy):
        # A resync applies each row as an insert. Only source_wins turns the
        # insert of a document the copy already holds into a replace:
        # log_and_skip skips it and fail raises. Against a real ArangoDB the
        # first finished "resynced" with every changed row as it was, and the
        # second raised a duplicate-key error on every cycle.
        conn = _broken_cases_conn()
        writer.db = _arango_with_a_deleted_case()
        state = FakeDB()
        lst = _listener(schema, mapping, writer, conn, db=state, conflict_policy=policy)

        with pytest.raises(StreamStaleError, match="needs --conflict-policy source_wins") as caught:
            lst.poll_once()

        assert caught.value.stream == "R2G_CASES"
        assert policy.value in caught.value.not_recovered
        assert not any(s.startswith("CREATE OR REPLACE") for s in conn.log)
        writer.insert_document.assert_not_called()
        writer.delete_document.assert_not_called()
        # Nothing was started, so nothing is left pending; the readable
        # stream's progress is still recorded.
        assert set(state.docs[STREAM_STATE_COLLECTION]) == {"R2G_ACCOUNT"}

    def test_run_stops_when_recovery_is_refused(self, schema, mapping, writer):
        conn = _broken_cases_conn()
        lst = _listener(
            schema, mapping, writer, conn, conflict_policy=ConflictPolicy.FAIL, poll_interval=0,
        )
        cycles = 0
        poll_once = lst.poll_once

        def counted():
            nonlocal cycles
            cycles += 1
            if cycles > 3:
                lst.stop()  # without the refusal the loop would not end on its own
            return poll_once()

        lst.poll_once = counted  # type: ignore[method-assign]
        with pytest.raises(StreamStaleError, match="It is not recovered"):
            lst.run()
        assert cycles == 1

    def test_a_pending_resync_is_not_resumed_where_recovery_is_refused(
        self, schema, mapping, writer,
    ):
        conn = _broken_cases_conn()
        conn.dropped = set()
        state = FakeDB({STREAM_STATE_COLLECTION: {
            "R2G_CASES": {"_key": "R2G_CASES", "resync_pending": True},
        }})
        lst = _listener(
            schema, mapping, writer, conn, db=state, conflict_policy=ConflictPolicy.LOG_AND_SKIP,
        )
        with pytest.raises(StreamStaleError, match="unfinished resync"):
            lst.poll_once()
        assert not any(s.startswith("CREATE OR REPLACE") for s in conn.log)
        assert state.docs[STREAM_STATE_COLLECTION]["R2G_CASES"]["resync_pending"] is True

    def test_a_shared_collection_is_reported_not_swept(self, schema, mapping, writer):
        shared = mapping.model_copy(update={"collections": {
            **mapping.collections,
            "ACCOUNT": CollectionMapping(source_table="ACCOUNT", target_collection="Case"),
        }})
        conn = _broken_cases_conn()
        writer.db = _arango_with_a_deleted_case()
        result = _listener(schema, shared, writer, conn).poll_once()
        wm = result.watermarks["R2G_CASES"]
        assert writer.delete_document.call_args_list == [(("caseOf", "9_90"),)]
        assert wm.not_swept and wm.not_swept[0].startswith("Case: also written by ACCOUNT")

    def test_lpg_sweep_only_touches_the_tables_own_documents(self, schema, mapping, writer):
        lpg = mapping.model_copy(update={"graph_layout": "lpg"})
        conn = _broken_cases_conn()
        writer.db = FakeDB({"nodes": {
            "Case_1": {"sourceTable": "CASES"},
            "Case_9": {"sourceTable": "CASES"},
            "Account_9": {"sourceTable": "ACCOUNT"},
        }})
        _listener(schema, lpg, writer, conn).poll_once()
        assert writer.delete_document.call_args_list == [(("nodes", "Case_9"),)]

    def test_temporal_mode_is_not_recovered(self, schema, mapping, writer):
        # In temporal mode an insert writes version 0 and ignores a duplicate.
        # Against a real ArangoDB a resync left the one existing version as it
        # was, deleted nothing, and the collection was stamped as current.
        conn = _broken_cases_conn()
        writer.db = _arango_with_a_deleted_case()
        state = FakeDB()
        lst = _listener(schema, mapping, writer, conn, db=state)
        lst.handler.temporal = True
        lst.handler._apply_delta = MagicMock(return_value=True)  # type: ignore[method-assign]

        with pytest.raises(StreamStaleError, match="in temporal mode an insert never replaces"):
            lst.poll_once()

        assert not any(s.startswith("CREATE OR REPLACE") for s in conn.log)
        lst.handler._apply_delta.assert_not_called()
        assert "Case" not in state.docs.get(FRESHNESS_COLLECTION, {})
        assert set(state.docs[STREAM_STATE_COLLECTION]) == {"R2G_ACCOUNT"}

    def test_object_without_a_primary_key_is_not_recovered(self, writer):
        # Its documents carry keys ArangoDB generated. Against a real ArangoDB
        # each attempt inserted every row again (2 documents, then 4, then 6)
        # before the mapping-fault guard refused the sweep.
        schema = Schema(tables={"EVENTS": Table(
            name="EVENTS", columns=[Column(name="WHAT", data_type="TEXT")], primary_key=[],
        )})
        mapping = MappingConfig(collections={"EVENTS": CollectionMapping(
            source_table="EVENTS", target_collection="Event",
        )})
        conn = FakeConn({"EVENTS": ("BASE TABLE", "NO")}, {"R2G_EVENTS": []})
        conn.streams = {"R2G_EVENTS": "CRM.CORE.EVENTS"}
        conn.dropped = {"R2G_EVENTS"}
        conn.source_rows = {"EVENTS": [{"WHAT": "a"}, {"WHAT": "b"}]}
        writer.db = FakeDB({"Event": {"101": {}, "102": {}}})

        with pytest.raises(StreamStaleError, match="EVENTS has no primary key") as caught:
            _listener(schema, mapping, writer, conn).poll_once()

        assert caught.value.stream == "R2G_EVENTS"
        assert not any(s.startswith("CREATE OR REPLACE") for s in conn.log)
        writer.insert_document.assert_not_called()
        writer.delete_document.assert_not_called()

    def test_rows_that_write_no_document_refuse_the_sweep(self, schema, mapping, writer):
        conn = _broken_cases_conn()
        writer.db = _arango_with_a_deleted_case()
        lst = _listener(schema, mapping, writer, conn)
        lst.handler.handle_event = MagicMock(return_value=[])  # type: ignore[method-assign]
        with pytest.raises(SnowflakeStreamError, match="refusing to delete"):
            lst.poll_once()
        writer.delete_document.assert_not_called()

    def test_a_recreated_dynamic_table_must_still_refresh_incrementally(
        self, schema, mapping, writer,
    ):
        conn = _broken_cases_conn()
        lst = _listener(schema, mapping, writer, conn)
        lst.discover()
        conn.objects["CASES"] = ("BASE TABLE", "YES")
        conn.dt_info = {"CASES": {"refresh_mode": "FULL"}}
        with pytest.raises(SnowflakeStreamError, match="FULL mode"):
            lst.poll_once()
        assert not any(s.startswith("CREATE OR REPLACE") for s in conn.log)

    def test_fault_recovery_cannot_fix_is_reported_ahead_of_a_failing_batch(
        self, schema, mapping, writer,
    ):
        # ACCOUNT's batch fails to apply and is read again next cycle; CASES
        # is gone for good. The run loop retries on the first kind of error
        # and stops on the second, so the second is the one it must be given.
        conn = _broken_cases_conn()
        conn.stream_rows["R2G_ACCOUNT"] = [_row("INSERT", False, "a", ID=1, NAME="Acme")]
        lst = _listener(schema, mapping, writer, conn)
        lst.discover()
        del conn.objects["CASES"]
        writer.insert_document.side_effect = RuntimeError("arango down")
        with pytest.raises(SnowflakeStreamError, match="CASES") as caught:
            lst.poll_once()
        assert not isinstance(caught.value, BatchNotAppliedError)

    def test_run_stops_on_a_fault_recovery_cannot_fix(self, schema, mapping, writer):
        conn = _broken_cases_conn()
        lst = _listener(schema, mapping, writer, conn, poll_interval=0)
        lst.discover()
        del conn.objects["CASES"]
        cycles = 0
        poll_once = lst.poll_once

        def counted():
            nonlocal cycles
            cycles += 1
            if cycles > 3:
                lst.stop()  # if the run retried this fault, it would not end on its own
            return poll_once()

        lst.poll_once = counted  # type: ignore[method-assign]
        with pytest.raises(SnowflakeStreamError, match="does not exist"):
            lst.run()
        assert cycles == 1


# ── names operators see ────────────────────────────────────────────────────


def _events(log) -> list[str]:
    return [c.args[0] for m in (log.info, log.warning, log.error) for c in m.call_args_list]


class TestLogEventNames:
    """The event names Snowflake capture logged before the shared module, unchanged."""

    def test_the_r2rml_check_and_the_fingerprint_settling(self, schema, mapping, writer, tmp_path):
        from r2g.r2rml import mapping_to_r2rml

        ref = TestMappingProvenance._reference(tmp_path, mapping_to_r2rml(mapping, schema))
        db = FakeDB(TestMappingProvenance._stamps(ref.sha256))
        with patch("r2g.cdc.polled_capture.logger") as log:
            lst = _listener(schema, mapping, writer, _tables_conn(), db=db, r2rml=ref)
            lst.poll_once()
        assert "snowflake_cdc_mapping_checked" in _events(log)
        assert "snowflake_cdc_mapping_hashes_settled" in _events(log)

        db.docs[FRESHNESS_COLLECTION]["Account"] = {"_key": "Account", "written_by": "r2g stream"}
        with patch("r2g.cdc.polled_capture.logger") as log:
            lst.poll_once()
        assert "snowflake_cdc_mapping_hash_dropped" in _events(log)

    def test_a_collection_a_resync_cannot_sweep(self, schema, mapping, writer):
        shared = mapping.model_copy(update={"collections": {
            **mapping.collections,
            "ACCOUNT": CollectionMapping(source_table="ACCOUNT", target_collection="Case"),
        }})
        writer.db = _arango_with_a_deleted_case()
        with patch("r2g.cdc.polled_capture.logger") as log:
            _listener(schema, shared, writer, _broken_cases_conn()).poll_once()
        assert "snowflake_resync_not_swept" in _events(log)


class TestSharedErrorClasses:
    """Snowflake's errors are the shared ones too, and the shared ones are handled as
    Snowflake's are, whichever raised them (r2g.cdc.polled_capture)."""

    def test_every_snowflake_error_is_a_change_capture_error(self):
        from r2g.cdc import polled_capture

        assert issubclass(SnowflakeStreamError, polled_capture.ChangeCaptureError)
        assert issubclass(StreamStaleError, polled_capture.ChangeCaptureError)
        assert issubclass(BatchNotAppliedError, polled_capture.BatchNotAppliedError)

    def test_a_shared_batch_failure_is_reported_after_a_fault_no_retry_fixes(
        self, schema, mapping, writer,
    ):
        from r2g.cdc import polled_capture

        lst = _listener(schema, mapping, writer, _tables_conn())
        lst.discover()
        raised = iter([
            polled_capture.BatchNotAppliedError("read again next cycle"),
            polled_capture.ChangeCaptureError("refused"),
        ])

        def cycle(target):
            raise next(raised)

        lst._cycle = cycle  # type: ignore[method-assign]
        with pytest.raises(polled_capture.ChangeCaptureError, match="refused") as caught:
            lst.poll_once()
        assert not isinstance(caught.value, polled_capture.BatchNotAppliedError)

    @pytest.mark.parametrize("error, stops", [
        ("ChangeCaptureError", True),
        ("BatchNotAppliedError", False),
    ])
    def test_a_shared_error_from_a_cycle_is_handled_like_snowflakes(
        self, schema, mapping, writer, error, stops,
    ):
        from r2g.cdc import polled_capture

        lst = _listener(schema, mapping, writer, _tables_conn(), poll_interval=0.0)
        lst.discover()
        cycles = 0

        def cycle(target):
            nonlocal cycles
            cycles += 1
            if cycles > 2:
                lst.stop()  # a retried error would otherwise loop for ever
            raise getattr(polled_capture, error)("from a shared helper")

        lst._cycle = cycle  # type: ignore[method-assign]
        with patch("r2g.cdc.snowflake_streams.logger") as log:
            if stops:
                with pytest.raises(polled_capture.ChangeCaptureError):
                    lst.run()
            else:
                lst.run()
        # Each failure is reported per stream; none is a cycle error that reconnects.
        assert "snowflake_cdc_cycle_error" not in _events(log)
        streams = len(lst.targets)
        if stops:
            assert cycles == streams  # one poll, then the run stopped
        else:
            assert cycles > streams  # the next poll ran: the error was retried


class _RunawayLoop(BaseException):
    """A cycle the loop should never reach; a ``BaseException`` so the loop cannot log
    it away and go on."""


class TestPollInterval:
    def test_a_poll_interval_set_after_construction_paces_the_loop(self, schema, mapping, writer):
        lst = _listener(schema, mapping, writer, _tables_conn(), poll_interval=0.0)
        lst.poll_interval = 2.5
        slept: list[float] = []
        cycles = 0

        def poll_once():
            nonlocal cycles
            cycles += 1
            if cycles > 2:
                raise _RunawayLoop("the loop ran on after stop()")
            if cycles == 2:
                lst.stop()  # the sleeps recorded are the first cycle's

        lst.poll_once = poll_once  # type: ignore[method-assign]
        with patch("r2g.cdc.polled_capture.time.sleep", side_effect=slept.append):
            lst.run()
        assert lst.poll_interval == 2.5
        assert slept[0] == 1.0 and 2.0 < sum(slept) <= 2.5  # none at 0.0


# ── objects read with CHANGES (P6.16) ───────────────────────────────────────

T1 = T0 + timedelta(minutes=1)
T2 = T0 + timedelta(minutes=2)
CASES_CHANGES = "CHANGES(CRM.CORE.CASES)"


def _changes_listener(schema, mapping, writer, conn, db=None, **kw):
    return _listener(schema, mapping, writer, conn, db=db, changes_objects=["CASES"], **kw)


def _mark(db: FakeDB) -> str | None:
    return db.docs[STREAM_STATE_COLLECTION].get(CASES_CHANGES, {}).get(CHANGES_FIELD)


class TestChanges:
    def test_only_a_named_object_is_read_with_changes(self, schema, mapping, writer):
        conn = _tables_conn()
        targets = _changes_listener(schema, mapping, writer, conn).discover()
        assert targets == [
            StreamTarget("ACCOUNT", KIND_TABLE, "R2G_ACCOUNT"),
            StreamTarget("CASES", KIND_TABLE, CASES_CHANGES, changes=True),
        ]

    def test_an_object_not_mapped_is_refused(self, schema, mapping, writer):
        with pytest.raises(SnowflakeStreamError, match="--changes names LEADS, which is not "
                           "mapped from this schema; the mapped objects are ACCOUNT, CASES"):
            _listener(schema, mapping, writer, _tables_conn(), changes_objects=["LEADS"])

    def test_setup_creates_no_stream_for_it_and_checks_its_change_tracking(
        self, schema, mapping, writer,
    ):
        conn = _tables_conn()
        conn.streams = {}
        outcome = _changes_listener(schema, mapping, writer, conn).setup()
        assert outcome == {"R2G_ACCOUNT": "created", CASES_CHANGES: "change tracking on"}
        assert [s for s in conn.log if s.startswith("CREATE STREAM")] == [
            'CREATE STREAM IF NOT EXISTS "CRM"."CORE"."R2G_ACCOUNT" ON TABLE '
            '"CRM"."CORE"."ACCOUNT" COMMENT = \'r2g change capture\'']
        (check,) = [s for s in conn.log if s.startswith("SELECT 1 FROM")]
        assert check == ('SELECT 1 FROM "CRM"."CORE"."CASES" CHANGES(INFORMATION => DEFAULT) '
                         "AT(TIMESTAMP => %s::TIMESTAMP_TZ) LIMIT 0")

    @pytest.mark.parametrize(("table_type", "under"), [
        ("BASE TABLE", ""), ("VIEW", " and on every table it reads"),
    ])
    def test_setup_refuses_it_while_change_tracking_is_off(
        self, schema, mapping, writer, table_type, under,
    ):
        conn = _tables_conn()
        conn.objects["CASES"] = (table_type, "NO")
        conn.untracked = {"CASES"}
        kind = "VIEW" if table_type == "VIEW" else "TABLE"
        with pytest.raises(SnowflakeStreamError) as err:
            _changes_listener(schema, mapping, writer, conn).setup()
        assert str(err.value).startswith(
            f"Change tracking is not on for CRM.CORE.CASES{under}, so a CHANGES query cannot "
            f"read it. Its owner can turn it on: ALTER {kind} CRM.CORE.CASES SET "
            "CHANGE_TRACKING = TRUE")

    def test_a_first_cycle_reads_nothing_and_records_the_mark(self, schema, mapping, writer):
        conn, state = _tables_conn(), FakeDB()
        result = _changes_listener(schema, mapping, writer, conn, db=state).poll_once()
        assert conn.changes_reads == []
        assert _mark(state) == "2026-11-14T12:00:00+00:00"
        wm = result.watermarks[CASES_CHANGES]
        assert (wm.applied_through, wm.basis, wm.events) == (T0, BASIS_SERVER_TIME, 0)

    def test_later_cycles_read_from_the_mark_to_the_clock_and_move_the_mark(
        self, schema, mapping, writer,
    ):
        conn, state = _tables_conn(), FakeDB()
        lst = _changes_listener(schema, mapping, writer, conn, db=state)
        lst.poll_once()
        conn.now = T1
        conn.changes["CASES"] = [
            _row("DELETE", True, "a", ID=1, ACCOUNT_ID=10, STATUS="open"),
            _row("INSERT", True, "a", ID=1, ACCOUNT_ID=10, STATUS="closed"),
            _row("INSERT", False, "b", ID=2, ACCOUNT_ID=10, STATUS="open"),
            _row("DELETE", False, "c", ID=3, ACCOUNT_ID=10, STATUS="open"),
        ]

        result = lst.poll_once()

        assert conn.changes_reads == [
            ("CASES", "DEFAULT", ("2026-11-14T12:00:00+00:00", "2026-11-14T12:01:00+00:00"))]
        assert writer.replace_document.call_args_list[0].args[1]["STATUS"] == "closed"
        assert [c.args[1]["_key"] for c in writer.insert_document.call_args_list
                if c.args[0] == "Case"] == ["2"]
        assert ("Case", "3") in [c.args for c in writer.delete_document.call_args_list]
        assert _mark(state) == "2026-11-14T12:01:00+00:00"
        wm = result.watermarks[CASES_CHANGES]
        assert (wm.applied_through, wm.events, wm.rows_read) == (T1, 3, 4)
        # The query is the read: nothing is consumed or advanced in Snowflake.
        assert not any(s in ("BEGIN", "COMMIT") or s.startswith("INSERT INTO")
                       for s in conn.log[conn.log.index("SELECT CURRENT_TIMESTAMP()"):]
                       if "R2G_ACCOUNT" not in s)
        conn.now = T2
        lst.poll_once()
        assert conn.changes_reads[-1][2] == ("2026-11-14T12:01:00+00:00",
                                             "2026-11-14T12:02:00+00:00")

    def test_a_failed_change_keeps_the_mark_so_it_is_read_again(self, schema, mapping, writer):
        conn, state = _tables_conn(), FakeDB()
        lst = _changes_listener(schema, mapping, writer, conn, db=state)
        lst.poll_once()
        conn.now = T1
        conn.changes["CASES"] = [_row("INSERT", False, "b", ID=2, ACCOUNT_ID=10, STATUS="open")]
        writer.insert_document.side_effect = RuntimeError("arango down")
        with pytest.raises(BatchNotAppliedError, match="high-water mark stays at "
                           r"2026-11-14T12:00:00\+00:00"):
            lst.poll_once()
        assert _mark(state) == "2026-11-14T12:00:00+00:00"

    def test_an_insert_only_table_reads_appended_rows_but_a_dynamic_table_cannot(
        self, schema, mapping, writer,
    ):
        """Snowflake refuses APPEND_ONLY CHANGES on a dynamic table (091943)."""
        mapping.collections["CASES"].insert_only = True
        mapping.collections["ACCOUNT"].insert_only = True
        conn = _tables_conn()
        conn.objects["ACCOUNT"] = ("BASE TABLE", "YES")
        conn.dt_info = {"ACCOUNT": {"refresh_mode": "INCREMENTAL"}}
        lst = _listener(schema, mapping, writer, conn, changes_objects=["ACCOUNT", "CASES"])
        lst.poll_once()
        conn.now = T1
        lst.poll_once()
        assert sorted((o, info) for o, info, _ in conn.changes_reads) == [
            ("ACCOUNT", "DEFAULT"), ("CASES", "APPEND_ONLY")]

    @pytest.mark.parametrize("error", [
        _snowflake_error(707, "Time travel data is not available for table CASES. The requested "
                         "time is either beyond the allowed time travel period or before the "
                         "object creation time."),
        _snowflake_error(91930, "SQL compilation error: Change tracking is not enabled or has "
                         "been missing for the time range requested on table "
                         "'CRM.CORE.CASES'.", "2F003"),
    ])
    def test_lost_history_is_resynced_from_a_snapshot_at_the_new_mark(
        self, schema, mapping, writer, error,
    ):
        conn, state = _tables_conn(), FakeDB()
        conn.source_rows = {"CASES": [{"ID": 1, "ACCOUNT_ID": 10, "STATUS": "open"},
                                      {"ID": 2, "ACCOUNT_ID": 20, "STATUS": "open"}]}
        writer.db = _arango_with_a_deleted_case()
        lst = _changes_listener(schema, mapping, writer, conn, db=state)
        lst.poll_once()
        conn.now = T1
        conn.changes_errors["CASES"] = error

        result = lst.poll_once()

        assert conn.snapshots == [("CASES", ("2026-11-14T12:01:00+00:00",))]
        assert not any(s.startswith("CREATE OR REPLACE") for s in conn.log)
        deleted = sorted(c.args for c in writer.delete_document.call_args_list)
        assert deleted == [("Case", "9"), ("caseOf", "9_90")]
        wm = result.watermarks[CASES_CHANGES]
        assert (wm.resynced, wm.swept, wm.applied_through) == (True, 2, T1)
        assert _mark(state) == "2026-11-14T12:01:00+00:00"
        assert "resync_pending" not in state.docs[STREAM_STATE_COLLECTION][CASES_CHANGES]

    def test_change_tracking_turned_off_is_refused_not_resynced(self, schema, mapping, writer):
        conn = _tables_conn()
        lst = _changes_listener(schema, mapping, writer, conn)
        lst.poll_once()
        conn.now = T1
        conn.untracked = {"CASES"}
        with pytest.raises(SnowflakeStreamError, match="Change tracking is not on for "
                           "CRM.CORE.CASES"):
            lst.poll_once()
        assert conn.snapshots == []

    def test_change_tracking_turned_off_is_named_with_recovery_off_too(
        self, schema, mapping, writer,
    ):
        conn = _tables_conn()
        lst = _changes_listener(schema, mapping, writer, conn, recover_streams=False)
        lst.poll_once()
        conn.now = T1
        conn.untracked = {"CASES"}
        with pytest.raises(SnowflakeStreamError) as err:
            lst.poll_once()
        assert not isinstance(err.value, ChangesHistoryLostError)
        assert str(err.value).startswith("Change tracking is not on for CRM.CORE.CASES")

    def test_a_pending_resync_is_not_resumed_while_change_tracking_is_off(
        self, schema, mapping, writer,
    ):
        conn, state = _tables_conn(), FakeDB()
        conn.untracked = {"CASES"}
        state.docs[STREAM_STATE_COLLECTION] = {CASES_CHANGES: {
            "_key": CASES_CHANGES, "stream": CASES_CHANGES, "resync_pending": True}}
        with pytest.raises(SnowflakeStreamError, match="Change tracking is not on"):
            _changes_listener(schema, mapping, writer, conn, db=state).poll_once()
        assert conn.snapshots == []

    def test_any_other_failure_of_the_query_is_left_as_it_is(self, schema, mapping, writer):
        conn = _tables_conn()
        lst = _changes_listener(schema, mapping, writer, conn)
        lst.poll_once()
        conn.now = T1
        conn.changes_errors["CASES"] = _snowflake_error(2003, "Object does not exist")
        with pytest.raises(RuntimeError, match="^002003 ") as err:
            lst.poll_once()
        assert not isinstance(err.value, SnowflakeStreamError)
        assert conn.snapshots == []

    def test_any_other_failure_of_the_tracking_check_is_left_as_it_is(
        self, schema, mapping, writer,
    ):
        conn = _tables_conn()
        lst = _changes_listener(schema, mapping, writer, conn)
        real = conn.respond

        def respond(sql, params):
            if sql.startswith("SELECT 1 FROM"):
                raise _snowflake_error(2003, "Object does not exist")
            return real(sql, params)

        conn.respond = respond  # type: ignore[method-assign]
        with pytest.raises(RuntimeError, match="^002003 ") as err:
            lst.setup()
        assert not isinstance(err.value, SnowflakeStreamError)

    def test_a_pending_resync_with_recovery_off_names_the_high_water_mark(
        self, schema, mapping, writer,
    ):
        conn, state = _tables_conn(), FakeDB()
        state.docs[STREAM_STATE_COLLECTION] = {CASES_CHANGES: {
            "_key": CASES_CHANGES, "stream": CASES_CHANGES, "resync_pending": True}}
        lst = _changes_listener(schema, mapping, writer, conn, db=state, recover_streams=False)
        with pytest.raises(ChangesHistoryLostError, match="an earlier run left its resync"):
            lst.poll_once()

    def test_a_refused_recovery_names_the_high_water_mark(self, schema, mapping, writer):
        """No primary key: a resync could not tell identical rows apart."""
        schema.tables["CASES"].primary_key = []
        conn = _tables_conn()
        lst = _changes_listener(schema, mapping, writer, conn)
        lst.poll_once()
        conn.now = T1
        conn.changes_errors["CASES"] = _snowflake_error(707, "Time travel data is not available")
        with pytest.raises(ChangesHistoryLostError, match="It is not recovered: "):
            lst.poll_once()

    def test_without_recovery_the_run_stops_naming_it(self, schema, mapping, writer):
        conn = _tables_conn()
        lst = _changes_listener(schema, mapping, writer, conn, recover_streams=False)
        lst.poll_once()
        conn.now = T1
        conn.changes_errors["CASES"] = _snowflake_error(707, "Time travel data is not available")
        with pytest.raises(ChangesHistoryLostError) as err:
            lst.poll_once()
        assert str(err.value).startswith(
            f"{CASES_CHANGES} can no longer be read from its high-water mark: Snowflake no "
            "longer holds the changes since it")
        assert "it is off with --no-recover-streams" in str(err.value)
        assert "since 2026-11-14T12:00:00+00:00" in str(err.value)

    def test_a_resync_left_pending_is_resumed(self, schema, mapping, writer):
        conn, state = _tables_conn(), FakeDB()
        conn.source_rows = {"CASES": [{"ID": 1, "ACCOUNT_ID": 10, "STATUS": "open"}]}
        state.docs[STREAM_STATE_COLLECTION] = {CASES_CHANGES: {
            "_key": CASES_CHANGES, "stream": CASES_CHANGES, "resync_pending": True}}
        writer.db = FakeDB({"Case": {}, "caseOf": {}})
        result = _changes_listener(schema, mapping, writer, conn, db=state).poll_once()
        assert result.watermarks[CASES_CHANGES].resynced
        assert conn.snapshots and conn.changes_reads == []


class TestTableFilter:
    """``--include-tables`` / ``--exclude-tables`` (P6.23, r2g-arango#214)."""

    def test_only_the_chosen_table_is_looked_up_streamed_read_and_recorded(
        self, schema, mapping, writer,
    ):
        conn = _tables_conn()
        conn.streams = {}
        conn.stream_rows = {
            "R2G_ACCOUNT": [_row("INSERT", False, "a", ID=1, NAME="Ann", NOTES="")],
            "R2G_CASES": [_row("INSERT", False, "c", ID=7, ACCOUNT_ID=1, STATUS="open")],
        }
        # Records of collections the run does not write, one with a fingerprint.
        other = {"_key": "Case", "ingested_at": "old", "mapping_sha256": "ab" * 32}
        db = FakeDB({FRESHNESS_COLLECTION: {"Case": dict(other)}})
        lst = _listener(schema, mapping, writer, conn, db=db, include_tables=["ACCOUNT"])
        lst.setup()
        lst.poll_once()
        assert list(conn.streams) == ["R2G_ACCOUNT"]
        assert {c.args[0] for c in writer.insert_document.call_args_list} == {"Account"}
        assert {c.args[0] for c in writer.ensure_collection.call_args_list} == {"Account"}
        assert list(db.docs[STREAM_STATE_COLLECTION]) == ["R2G_ACCOUNT"]
        assert db.docs[FRESHNESS_COLLECTION]["Case"] == other
        assert set(db.docs[FRESHNESS_COLLECTION]) == {"Account", "Case"}

    def test_an_r2rml_is_checked_for_the_chosen_tables_only(
        self, schema, mapping, writer, tmp_path,
    ):
        # The copy `r2g stream --include-tables ACCOUNT --r2rml` left keeps its hash.
        from r2g.r2rml import mapping_to_r2rml

        ref = TestMappingProvenance._reference(tmp_path, mapping_to_r2rml(mapping, schema))
        db = FakeDB(TestMappingProvenance._stamps(ref.sha256, names=("Account",)))
        lst = _listener(schema, mapping, writer, _tables_conn(), db=db, r2rml=ref,
                        exclude_tables=["CASES"])
        assert lst.hashed == {"Account"} == set(lst.coverage.covered)
        lst.poll_once()
        assert db.docs[FRESHNESS_COLLECTION]["Account"]["mapping_sha256"] == ref.sha256
        assert set(db.docs[FRESHNESS_COLLECTION]) == {"Account"}

    def test_changes_cannot_name_a_table_the_filter_left_out(self, schema, mapping, writer):
        with pytest.raises(SnowflakeStreamError, match="left out by a table filter; the "
                           "objects this run reads are ACCOUNT"):
            _listener(schema, mapping, writer, _tables_conn(), include_tables=["ACCOUNT"],
                      changes_objects=["CASES"])


class TestStreamPrivileges:
    def test_a_role_that_may_not_create_a_stream_is_told_about_changes(
        self, schema, mapping, writer,
    ):
        conn = _tables_conn()
        conn.streams = {}
        conn.create_error = _snowflake_error(3001, "SQL access control error: Insufficient "
                                             "privileges to operate on schema 'CORE'", "42501")
        with pytest.raises(SnowflakeStreamError) as err:
            _listener(schema, mapping, writer, conn).setup()
        assert str(err.value).startswith("This role may not create stream R2G_ACCOUNT on ACCOUNT")
        assert ("name the object with --changes ACCOUNT to read it with a CHANGES query"
                in str(err.value))

    def test_any_other_failure_is_left_as_it_is(self, schema, mapping, writer):
        conn = _tables_conn()
        conn.streams = {}
        conn.create_error = _snowflake_error(2003, "Object does not exist", "02000")
        with pytest.raises(RuntimeError, match="^002003 ") as err:
            _listener(schema, mapping, writer, conn).setup()
        assert not isinstance(err.value, SnowflakeStreamError)
