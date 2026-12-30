"""Tests for what polled change-capture listeners share (``r2g.cdc.polled_capture``).

The Snowflake listener's behaviour through these helpers is covered in
``tests/test_cdc_snowflake_streams.py``; these call the helpers directly, as the Delta
Lake listener (PRD P6.19, r2g-arango#145) will.
"""

from __future__ import annotations

import signal
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest

from r2g.cdc.conflict import ConflictPolicy
from r2g.cdc.handler import CDCHandler
from r2g.cdc.polled_capture import (
    STREAM_STATE_COLLECTION,
    BatchNotAppliedError,
    ChangeCaptureError,
    CycleLoop,
    FreshnessRecorder,
    StreamWatermark,
    apply_rows_as_inserts,
    captured_objects,
    collections_replaced_by_resync,
    iso_utc,
    plan_r2rml,
    state_key,
    sweep_owned,
    why_not_resyncable,
)
from r2g.connectors.arango_writer import ArangoWriter
from r2g.freshness import FRESHNESS_COLLECTION
from r2g.types import CollectionMapping, Column, EdgeDefinition, MappingConfig, Schema, Table

T0 = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)


def _table(name: str, *, keyed: bool = True) -> Table:
    return Table(
        name=name,
        columns=[
            Column(name="ID", data_type="NUMBER", is_primary_key=keyed),
            Column(name="NAME", data_type="TEXT"),
        ],
        primary_key=["ID"] if keyed else [],
    )


@pytest.fixture
def schema() -> Schema:
    return Schema(tables={"ACCOUNT": _table("ACCOUNT")})


@pytest.fixture
def mapping() -> MappingConfig:
    return MappingConfig(collections={
        "ACCOUNT": CollectionMapping(source_table="ACCOUNT", target_collection="Account"),
    })


class _Target:
    """A :class:`~r2g.cdc.polled_capture.CaptureTarget` that is not a Snowflake stream."""

    def __init__(self, source_object: str, kind: str, stream_name: str) -> None:
        self.source_object = source_object
        self.kind = kind
        self.stream_name = stream_name


class FakeDB:
    """The slice of python-arango's ``StandardDatabase`` the recorder and sweep use."""

    def __init__(self, docs: dict[str, dict[str, dict]] | None = None) -> None:
        self.docs: dict[str, dict[str, dict]] = docs or {}
        db = self

        class _Aql:
            def execute(self, query, bind_vars, stream=False):
                return iter(list(db.docs.get(bind_vars["@c"], {})))

        self.aql = _Aql()

    def has_collection(self, name):
        return name in self.docs

    def create_collection(self, name, system=False):
        self.docs[name] = {}

    def collection(self, name):
        db = self

        class _C:
            def insert_many(self, docs, overwrite, raise_on_document_error):
                for d in docs:
                    db.docs[name][d["_key"]] = d

            def get(self, key):
                return db.docs.get(name, {}).get(key)

        return _C()


def _handler(schema, mapping, db=None, **kw) -> CDCHandler:
    writer = MagicMock(spec=ArangoWriter)
    writer.insert_document = MagicMock(return_value={"_key": "1"})
    writer.replace_document = MagicMock(return_value={"_key": "1"})
    writer.delete_document = MagicMock(return_value=True)
    writer.db = db or FakeDB()
    return CDCHandler(writer, schema, mapping, **kw)


# ── resync ──────────────────────────────────────────────────────────────────


class TestApplyRowsAsInserts:
    def test_returns_the_rows_read_and_the_keys_written_per_collection(self, schema, mapping):
        handler = _handler(schema, mapping)
        rows = iter([{"ID": 1, "NAME": "a"}, {"ID": 2, "NAME": "b"}])

        read = apply_rows_as_inserts(handler, "ACCOUNT", "PUBLIC", rows)

        assert (read.rows_read, read.written, read.soft_deleted) == (2, {"Account": {"1", "2"}}, 0)
        keys = sorted(c.args[1]["_key"] for c in handler.writer.insert_document.call_args_list)
        assert keys == ["1", "2"]

    def test_no_rows_reads_nothing_and_writes_nothing(self, schema, mapping):
        handler = _handler(schema, mapping)
        assert apply_rows_as_inserts(handler, "ACCOUNT", "PUBLIC", []) == (0, {}, 0)
        handler.writer.insert_document.assert_not_called()

    def test_a_failed_write_is_counted_for_the_caller(self, schema, mapping):
        handler = _handler(schema, mapping)
        handler.writer.insert_document.side_effect = RuntimeError("arango down")
        rows_read, written, _ = apply_rows_as_inserts(handler, "ACCOUNT", "PUBLIC", [{"ID": 1}])
        assert rows_read == 1
        assert handler.stats.deltas_failed == 1
        # The key is listed even though its write failed: a caller checks the
        # failure count and never sweeps after a failed write.
        assert written == {"Account": {"1"}}


class TestSweepOwned:
    def test_deletes_what_no_current_row_produced(self, schema, mapping):
        db = FakeDB({"Account": {"1": {}, "2": {}, "9": {}}})
        handler = _handler(schema, mapping, db)

        swept, not_swept = sweep_owned(handler, "ACCOUNT", {"Account": {"1", "2"}}, 2)

        assert (swept, not_swept) == (1, [])
        handler.writer.delete_document.assert_called_once_with("Account", "9")

    def test_rows_that_map_to_no_document_refuse_the_sweep(self, schema, mapping):
        db = FakeDB({"Account": {"1": {}}})
        handler = _handler(schema, mapping, db)
        with pytest.raises(ChangeCaptureError, match="refusing to delete") as caught:
            sweep_owned(handler, "ACCOUNT", {}, 3)
        assert not isinstance(caught.value, BatchNotAppliedError)
        handler.writer.delete_document.assert_not_called()

    def test_an_empty_object_empties_what_it_owns(self, schema, mapping):
        # No rows read is a table that is empty now, not a mapping fault.
        db = FakeDB({"Account": {"1": {}}})
        handler = _handler(schema, mapping, db)
        assert sweep_owned(handler, "ACCOUNT", {}, 0) == (1, [])

    def test_a_failed_delete_leaves_the_resync_pending(self, schema, mapping):
        db = FakeDB({"Account": {"9": {}}})
        handler = _handler(schema, mapping, db)
        handler.writer.delete_document.side_effect = RuntimeError("arango down")
        with pytest.raises(BatchNotAppliedError, match="failed sweeping ACCOUNT; the resync stays pending"):
            sweep_owned(handler, "ACCOUNT", {}, 0)

    def test_a_shared_collection_is_not_swept_and_is_logged_under_the_callers_event(self):
        schema = Schema(tables={"A": _table("A"), "B": _table("B")})
        mapping = MappingConfig(collections={
            "A": CollectionMapping(source_table="A", target_collection="Thing"),
            "B": CollectionMapping(source_table="B", target_collection="Thing"),
        })
        db = FakeDB({"Thing": {"1": {}, "9": {}}})
        handler = _handler(schema, mapping, db)

        with patch("r2g.cdc.polled_capture.logger") as log:
            swept, not_swept = sweep_owned(
                handler, "A", {"Thing": {"1"}}, 1, not_swept_event="delta_cdc_resync_not_swept",
            )

        assert swept == 0
        assert len(not_swept) == 1 and not_swept[0].startswith("Thing: also written by B")
        handler.writer.delete_document.assert_not_called()
        assert log.warning.call_args.args == ("delta_cdc_resync_not_swept",)


class TestWhyNotResyncable:
    def test_source_wins_on_a_keyed_object_can_be_resynced(self, schema, mapping):
        assert why_not_resyncable(_handler(schema, mapping), schema, "ACCOUNT") == ""

    def test_temporal_mode_is_refused(self, schema, mapping):
        handler = _handler(schema, mapping, temporal=True)
        assert why_not_resyncable(handler, schema, "ACCOUNT").startswith("in temporal mode")

    @pytest.mark.parametrize("policy", [ConflictPolicy.LOG_AND_SKIP, ConflictPolicy.FAIL])
    def test_a_policy_other_than_source_wins_is_refused(self, schema, mapping, policy):
        handler = _handler(schema, mapping, conflict_policy=policy)
        assert f"this run uses {policy.value}" in why_not_resyncable(handler, schema, "ACCOUNT")

    def test_an_object_without_a_primary_key_is_refused(self, mapping):
        schema = Schema(tables={"ACCOUNT": _table("ACCOUNT", keyed=False)})
        reason = why_not_resyncable(_handler(schema, mapping), schema, "ACCOUNT")
        assert reason.startswith("ACCOUNT has no primary key")


# ── freshness ───────────────────────────────────────────────────────────────


class TestRecorderLabels:
    def test_stamps_name_the_writer_the_listener_gives(self):
        db = FakeDB()
        rec = FreshnessRecorder(db, {"ACCOUNT": {"Account"}}, written_by="r2g cdc-start (Delta Lake)")
        rec.record([_Target("ACCOUNT", "DELTA TABLE", "delta:ACCOUNT")],
                   {"delta:ACCOUNT": StreamWatermark(T0, "reader_clock_before_listing")})
        assert db.docs[FRESHNESS_COLLECTION]["Account"]["written_by"] == "r2g cdc-start (Delta Lake)"
        assert db.docs[FRESHNESS_COLLECTION]["Account"]["streams"] == ["delta:ACCOUNT"]
        state = db.docs[STREAM_STATE_COLLECTION][state_key("delta:ACCOUNT")]
        assert (state["object_kind"], state["applied_through"]) == ("DELTA TABLE", iso_utc(T0))

    def test_a_recorder_with_no_label_says_change_capture(self):
        db = FakeDB()
        rec = FreshnessRecorder(db, {"ACCOUNT": {"Account"}})
        rec.record([_Target("ACCOUNT", "TABLE", "s")], {"s": StreamWatermark(T0, "b")})
        assert db.docs[FRESHNESS_COLLECTION]["Account"]["written_by"] == "r2g change capture"

    def test_settling_logs_under_the_listeners_prefix(self):
        db = FakeDB({FRESHNESS_COLLECTION: {"Account": {
            "_key": "Account", "ingested_at": iso_utc(T0), "mapping_sha256": "old",
        }}})
        rec = FreshnessRecorder(db, {"ACCOUNT": {"Account"}}, log_prefix="delta_cdc")
        with patch("r2g.cdc.polled_capture.logger") as log:
            rec.settle_mapping_hashes()
        assert log.info.call_args.args == ("delta_cdc_mapping_hashes_settled",)
        assert rec.cleared == {"Account"}
        assert "mapping_sha256" not in db.docs[FRESHNESS_COLLECTION]["Account"]

    def test_a_fingerprint_another_writer_removed_is_logged_under_the_listeners_prefix(self):
        db = FakeDB({FRESHNESS_COLLECTION: {"Account": {
            "_key": "Account", "ingested_at": iso_utc(T0), "mapping_sha256": "ab" * 32,
        }}})
        rec = FreshnessRecorder(db, {"ACCOUNT": {"Account"}}, mapping_sha256="ab" * 32,
                                hashed={"Account"}, log_prefix="delta_cdc")
        assert rec.settle_mapping_hashes() == {"Account"}
        db.docs[FRESHNESS_COLLECTION]["Account"] = {"_key": "Account", "ingested_at": iso_utc(T0)}
        with patch("r2g.cdc.polled_capture.logger") as log:
            rec.record([_Target("ACCOUNT", "TABLE", "s")], {"s": StreamWatermark(T0, "b")})
        assert log.warning.call_args.args == ("delta_cdc_mapping_hash_dropped",)
        assert "mapping_sha256" not in db.docs[FRESHNESS_COLLECTION]["Account"]


class TestGrantOnResync:
    """Delta Lake capture grants the fingerprint after a resync (decided 2026-12-08)."""

    SHA = "ab" * 32
    #: ACCOUNT writes Account and the edge collection ownedBy; CASES writes Case and ownedBy.
    WRITES = {"ACCOUNT": {"Account", "ownedBy"}, "CASES": {"Case", "ownedBy"}}
    #: What ``collections_replaced_by_resync`` gives for WRITES: ownedBy has two writers.
    WHOLE = ("Account", "Case")
    ACCOUNT = _Target("ACCOUNT", "DELTA TABLE", "a")
    CASES = _Target("CASES", "DELTA TABLE", "c")

    def _recorder(self, db=None, *, grant=WHOLE, sha=SHA, hashed=("Account", "Case", "ownedBy")):
        return FreshnessRecorder(db or FakeDB(), self.WRITES, mapping_sha256=sha,
                                 hashed=set(hashed), grant_on_resync=set(grant))

    @staticmethod
    def _marks(*, resynced=(), failed=()):
        return {
            name: StreamWatermark(T0, "b", resynced=name in resynced)
            for name in ("a", "c") if name not in failed
        }

    @staticmethod
    def _sha(db, coll):
        return db.docs.get(FRESHNESS_COLLECTION, {}).get(coll, {}).get("mapping_sha256")

    def test_a_collection_its_one_writer_resynced_is_granted_and_a_shared_one_is_not(self):
        db = FakeDB()
        rec = self._recorder(db)
        rec.settle_mapping_hashes()
        assert rec.not_granted == {"Account", "Case", "ownedBy"}
        rec.record([self.ACCOUNT, self.CASES], self._marks(resynced=("a", "c")))
        assert rec.granted == rec.kept == {"Account", "Case"}
        assert rec.not_granted == {"ownedBy"}  # both writers resynced; neither sweeps it
        assert self._sha(db, "Account") == self._sha(db, "Case") == self.SHA
        assert self._sha(db, "ownedBy") is None

    def test_only_the_collections_of_a_table_resynced_this_cycle_are_granted(self):
        db = FakeDB()
        rec = self._recorder(db)
        rec.record([self.ACCOUNT, self.CASES], self._marks(resynced=("a",)))
        assert rec.granted == {"Account"}
        assert self._sha(db, "Case") is None

    def test_a_collection_is_granted_only_in_a_cycle_that_stamps_it(self):
        # Given ownedBy as replaceable (the listener never says so for a shared
        # collection), the recorder still grants only with the cycle's stamp: CASES
        # has no watermark, so ownedBy is not stamped and must not be kept.
        db = FakeDB()
        rec = self._recorder(db, grant=("Account", "Case", "ownedBy"))
        rec.record([self.ACCOUNT, self.CASES], self._marks(resynced=("a",), failed=("c",)))
        assert rec.granted == rec.kept == {"Account"}
        assert "ownedBy" not in db.docs[FRESHNESS_COLLECTION]

    def test_a_cycle_without_a_resync_grants_nothing(self):
        db = FakeDB()
        rec = self._recorder(db)
        rec.record([self.ACCOUNT, self.CASES], self._marks())
        assert rec.granted == frozenset()
        assert all(self._sha(db, c) is None for c in ("Account", "Case", "ownedBy"))

    def test_a_collection_the_r2rml_does_not_cover_is_not_granted(self):
        db = FakeDB()
        rec = self._recorder(db, hashed=("Account",))
        rec.record([self.ACCOUNT, self.CASES], self._marks(resynced=("a", "c")))
        assert rec.granted == {"Account"}
        assert self._sha(db, "Case") is None

    def test_without_an_r2rml_nothing_is_granted(self):
        db = FakeDB()
        rec = self._recorder(db, sha=None)
        rec.record([self.ACCOUNT, self.CASES], self._marks(resynced=("a", "c")))
        assert rec.granted == frozenset()
        assert all(self._sha(db, c) is None for c in ("Account", "Case", "ownedBy"))

    def test_a_recorder_that_does_not_grant_only_keeps(self):
        # Snowflake capture: a resync there does not grant (r2g-arango#144).
        db = FakeDB()
        rec = self._recorder(db, grant=())
        rec.record([self.ACCOUNT, self.CASES], self._marks(resynced=("a", "c")))
        assert rec.granted == frozenset() and rec.kept == frozenset()
        assert all(self._sha(db, c) is None for c in ("Account", "Case", "ownedBy"))

    def test_a_grant_another_writer_removed_is_dropped_until_the_next_resync(self):
        db = FakeDB()
        rec = self._recorder(db)
        rec.record([self.ACCOUNT, self.CASES], self._marks(resynced=("a", "c")))
        # An unchecked reload replaces Account's record without the fingerprint.
        db.docs[FRESHNESS_COLLECTION]["Account"] = {"_key": "Account", "ingested_at": iso_utc(T0)}
        rec.record([self.ACCOUNT, self.CASES], self._marks())
        assert self._sha(db, "Account") is None and "Account" in rec.not_granted
        assert rec.granted == {"Case"}  # no longer reported as granted
        assert self._sha(db, "Case") == self.SHA  # untouched
        rec.record([self.ACCOUNT, self.CASES], self._marks())  # still no resync: still none
        assert self._sha(db, "Account") is None
        rec.record([self.ACCOUNT, self.CASES], self._marks(resynced=("a",)))
        assert self._sha(db, "Account") == self.SHA and rec.granted == {"Account", "Case"}

    def test_a_grant_whose_stamp_is_not_written_is_not_granted(self):
        db = FakeDB()
        rec = self._recorder(db)
        rec.settle_mapping_hashes()
        db.create_collection(FRESHNESS_COLLECTION)
        failing = MagicMock()
        failing.insert_many.side_effect = RuntimeError("write failed")
        real = db.collection
        with patch.object(db, "collection",
                          side_effect=lambda n: failing if n == FRESHNESS_COLLECTION else real(n)), \
                patch("r2g.cdc.polled_capture.logger") as log, pytest.raises(RuntimeError):
            rec.record([self.ACCOUNT, self.CASES], self._marks(resynced=("a", "c")))
        assert rec.granted == rec.kept == frozenset()
        assert rec.not_granted == {"Account", "Case", "ownedBy"}
        assert not [c for c in log.info.call_args_list if c.args[0].endswith("_granted")]
        # The next cycle writes its stamps without the hash, and says nothing was removed.
        with patch("r2g.cdc.polled_capture.logger") as log:
            rec.record([self.ACCOUNT, self.CASES], self._marks())
        assert self._sha(db, "Account") is None
        assert not log.warning.called

    def test_a_grant_is_logged_under_the_listeners_prefix(self):
        rec = FreshnessRecorder(FakeDB(), {"ACCOUNT": {"Account"}}, mapping_sha256=self.SHA,
                                hashed={"Account"}, log_prefix="delta_cdc",
                                grant_on_resync={"Account"})
        with patch("r2g.cdc.polled_capture.logger") as log:
            rec.record([self.ACCOUNT], {"a": StreamWatermark(T0, "b", resynced=True)})
        names = [c.args[0] for c in log.info.call_args_list]
        assert "delta_cdc_mapping_hash_granted" in names


class TestCollectionsReplacedByResync:
    """Which collections one table's resync replaces whole (r2g-arango#193)."""

    @staticmethod
    def _schema(*names):
        cols = [Column(name="id", data_type="BIGINT", is_primary_key=True),
                Column(name="ref_id", data_type="BIGINT")]
        return Schema(tables={n: Table(name=n, columns=cols, primary_key=["id"]) for n in names})

    def _whole(self, mapping, *tables):
        return collections_replaced_by_resync(
            _handler(self._schema(*tables), mapping), tables)

    def test_a_collection_one_table_writes_is_replaced_by_its_resync(self):
        mapping = MappingConfig(collections={
            "a": CollectionMapping(source_table="a", target_collection="A"),
            "b": CollectionMapping(source_table="b", target_collection="B"),
        }, edges=[EdgeDefinition(edge_collection="aToB", from_collection="a",
                                 to_collection="b", from_field="ref_id", to_field="id")])
        assert self._whole(mapping, "a", "b") == {"A", "B", "aToB"}

    def test_a_collection_two_tables_write_is_not(self):
        mapping = MappingConfig(collections={
            "a": CollectionMapping(source_table="a", target_collection="Thing"),
            "b": CollectionMapping(source_table="b", target_collection="Thing"),
        })
        assert self._whole(mapping, "a", "b") == frozenset()

    def test_an_edge_collection_two_tables_write_is_not(self):
        mapping = MappingConfig(collections={
            "a": CollectionMapping(source_table="a", target_collection="A"),
            "b": CollectionMapping(source_table="b", target_collection="B"),
            "c": CollectionMapping(source_table="c", target_collection="C"),
        }, edges=[
            EdgeDefinition(edge_collection="to", from_collection="a", to_collection="c",
                           from_field="ref_id", to_field="id"),
            EdgeDefinition(edge_collection="to", from_collection="b", to_collection="c",
                           from_field="ref_id", to_field="id"),
        ])
        assert self._whole(mapping, "a", "b", "c") == {"A", "B", "C"}

    def test_a_collection_a_mapped_table_outside_the_run_writes_is_not(self):
        # b is mapped into Thing but not read by this run; its documents would survive.
        mapping = MappingConfig(collections={
            "a": CollectionMapping(source_table="a", target_collection="Thing"),
            "b": CollectionMapping(source_table="b", target_collection="Thing"),
        })
        assert collections_replaced_by_resync(_handler(self._schema("a", "b"), mapping),
                                              ["a"]) == frozenset()

    def test_an_edge_collection_a_join_table_and_a_foreign_key_both_write_is_not(self):
        # The join table's own scope names no other writer, but the foreign-key edge
        # from a names the join table: one sweep cannot clear what the other wrote.
        mapping = MappingConfig(collections={
            "a": CollectionMapping(source_table="a", target_collection="A"),
            "b": CollectionMapping(source_table="b", target_collection="B"),
            "ab": CollectionMapping(source_table="ab", target_collection="link",
                                    collection_type="edge", is_join_table=True),
        }, edges=[EdgeDefinition(edge_collection="link", from_collection="a",
                                 to_collection="b", from_field="ref_id", to_field="id")])
        assert self._whole(mapping, "a", "b", "ab") == {"A", "B"}

    def test_the_lpg_layouts_shared_collections_are_not(self):
        mapping = MappingConfig(collections={
            "a": CollectionMapping(source_table="a", target_collection="A"),
            "b": CollectionMapping(source_table="b", target_collection="B"),
        }, edges=[EdgeDefinition(edge_collection="aToB", from_collection="a",
                                 to_collection="b", from_field="ref_id", to_field="id")],
            graph_layout="lpg")
        assert self._whole(mapping, "a", "b") == frozenset()

    def test_a_table_mapped_to_two_collections_replaces_both(self):
        mapping = MappingConfig(collections={
            "a": CollectionMapping(source_table="a", target_collection="A"),
            "a2": CollectionMapping(source_table="a", target_collection="AlsoA"),
        })
        assert self._whole(mapping, "a") == {"A", "AlsoA"}


class TestCapturedObjects:
    """The tables a run reads, with ``--include-tables`` / ``--exclude-tables`` (P6.23)."""

    @pytest.fixture
    def estate(self) -> tuple[Schema, MappingConfig]:
        """ACCOUNT and CASES (with an edge to ACCOUNT) apart; LEADS and CONTACTS in one
        collection; GONE mapped but not in the schema."""
        tables = ("ACCOUNT", "CASES", "LEADS", "CONTACTS")
        schema = Schema(tables={n: _table(n) for n in tables})
        targets = {"ACCOUNT": "Account", "CASES": "Case", "LEADS": "Person",
                   "CONTACTS": "Person", "GONE": "Gone"}
        mapping = MappingConfig(
            collections={n: CollectionMapping(source_table=n, target_collection=c)
                         for n, c in targets.items()},
            edges=[EdgeDefinition(edge_collection="caseOf", from_collection="CASES",
                                  to_collection="ACCOUNT", from_field="NAME", to_field="ID")],
        )
        return schema, mapping

    @pytest.mark.parametrize(("include", "exclude", "expected"), [
        (None, None, ["ACCOUNT", "CASES", "CONTACTS", "LEADS"]),
        (["CASES"], None, ["CASES"]),  # its edge collection is its own
        (None, ["CASES"], ["ACCOUNT", "CONTACTS", "LEADS"]),
        (["ACCOUNT", "CASES"], ["CASES"], ["ACCOUNT"]),  # excluded wins, as for stream
        (["LEADS", "CONTACTS"], None, ["CONTACTS", "LEADS"]),  # every writer of Person
        (None, [], ["ACCOUNT", "CASES", "CONTACTS", "LEADS"]),
    ])
    def test_the_filters_choose_among_the_mapped_tables(self, estate, include, exclude, expected):
        assert captured_objects(*estate, include=include, exclude=exclude) == expected

    @pytest.mark.parametrize("option", ["include", "exclude"])
    @pytest.mark.parametrize("name", ["ORDERS", "account", "GONE"])
    def test_a_name_the_run_would_not_read_anyway_is_refused(self, estate, option, name):
        # A mistyped --exclude-tables would otherwise capture the table meant to be left out.
        with pytest.raises(ChangeCaptureError, match=(
            f"--{option}-tables names '{name}', which is not mapped from this schema; "
            "the mapped tables are ACCOUNT, CASES, CONTACTS, LEADS"
        )):
            captured_objects(*estate, **{option: [name, "CASES"]})

    @pytest.mark.parametrize("kw", [
        {"include": []}, {"include": ["CASES"], "exclude": ["CASES"]},
        {"exclude": ["ACCOUNT", "CASES", "CONTACTS", "LEADS"]},
    ])
    def test_filters_that_leave_nothing_are_refused(self, estate, kw):
        with pytest.raises(ChangeCaptureError, match="leave no table"):
            captured_objects(*estate, **kw)

    @pytest.mark.parametrize("kw", [{"include": ["LEADS"]}, {"exclude": ["CONTACTS"]}])
    def test_a_collection_a_left_out_table_also_writes_is_refused_by_name(self, estate, kw):
        with pytest.raises(ChangeCaptureError, match=r"Person \(from CONTACTS\)"):
            captured_objects(*estate, **kw)

    def test_an_edge_collection_a_left_out_table_also_writes_is_refused(self, estate):
        schema, mapping = estate
        mapping.edges.append(EdgeDefinition(
            edge_collection="caseOf", from_collection="ACCOUNT", to_collection="CASES",
            from_field="NAME", to_field="ID"))
        with pytest.raises(ChangeCaptureError, match=r"caseOf \(from ACCOUNT\)"):
            captured_objects(schema, mapping, include=["CASES"])

    def test_under_lpg_any_table_left_out_is_refused(self, estate):
        schema, mapping = estate
        lpg = mapping.model_copy(update={"graph_layout": "lpg"})
        with pytest.raises(ChangeCaptureError, match=r"\(from CASES\)"):
            captured_objects(schema, lpg, exclude=["CASES"])
        assert len(captured_objects(schema, lpg)) == 4


class TestPlanR2rmlLogPrefix:
    def test_the_check_is_logged_under_the_callers_prefix(self, tmp_path, schema, mapping):
        from r2g.mapping_provenance import read_r2rml
        from r2g.r2rml import mapping_to_r2rml

        path = tmp_path / "mapping.ttl"
        path.write_text(mapping_to_r2rml(mapping, schema), encoding="utf-8")
        with patch("r2g.cdc.polled_capture.logger") as log:
            _, hashed, writes = plan_r2rml(schema, mapping, read_r2rml(path), log_prefix="delta_cdc")
        assert log.info.call_args.args == ("delta_cdc_mapping_checked",)
        assert (hashed, writes) == ({"Account"}, {"ACCOUNT": {"Account"}})


# ── positions ───────────────────────────────────────────────────────────────


class TestPositions:
    def test_a_target_has_no_state_before_its_first_cycle(self):
        assert FreshnessRecorder(FakeDB(), {}).state(_Target("T", "DELTA TABLE", "loc")) is None

    def test_a_watermark_position_goes_into_the_state_document(self):
        db = FakeDB()
        rec = FreshnessRecorder(db, {"T": {"Thing"}})
        target = _Target("T", "DELTA TABLE", "s3://lake/T")
        rec.record([target], {"s3://lake/T": StreamWatermark(T0, "b", position={"cursor_version": 7})})
        assert rec.state(target)["cursor_version"] == 7

    def test_saving_a_position_keeps_the_rest_of_the_state_and_ends_a_pending_resync(self):
        db = FakeDB()
        rec = FreshnessRecorder(db, {"T": {"Thing"}})
        target = _Target("T", "DELTA TABLE", "s3://lake/T")
        rec.record([target], {"s3://lake/T": StreamWatermark(T0, "b", events=3)})
        db.docs[STREAM_STATE_COLLECTION][state_key("s3://lake/T")].update(
            {"_id": "x/y", "_rev": "r1"},
        )
        rec.mark_resync_pending(target, "history vacuumed")
        rec.save_position(target, {"cursor_version": 12})

        doc = rec.state(target)
        assert doc["cursor_version"] == 12
        assert (doc["stream"], doc["source_object"], doc["object_kind"]) == (
            "s3://lake/T", "T", "DELTA TABLE",
        )
        assert "resync_pending" not in doc and "resync_reason" not in doc
        assert "_id" not in doc and "_rev" not in doc

    def test_saving_a_position_keeps_fields_an_earlier_cycle_wrote(self):
        db = FakeDB()
        rec = FreshnessRecorder(db, {"T": {"Thing"}})
        target = _Target("T", "DELTA TABLE", "loc")
        rec.record([target], {"loc": StreamWatermark(T0, "b", events=3, position={"cursor_version": 1})})
        rec.save_position(target, {"cursor_version": 2})
        doc = rec.state(target)
        assert (doc["cursor_version"], doc["last_cycle_events"], doc["applied_through"]) == (
            2, 3, iso_utc(T0),
        )


# ── the poll loop ───────────────────────────────────────────────────────────


class RunawayLoop(BaseException):
    """Raised by a test cycle the loop should never have reached.

    A ``BaseException``, so the loop's own handling of unexpected errors (log,
    reconnect, go on) cannot swallow it: a loop that ignores :meth:`stop` fails
    the test instead of hanging it.
    """


class TestCycleLoop:
    def _loop(self, outcomes, closed):
        """A loop whose cycles return or raise *outcomes* in turn, then stop it."""
        calls = iter(outcomes)
        stopped = False

        def poll_once():
            nonlocal stopped
            if stopped:
                raise RunawayLoop("a cycle ran after stop()")
            outcome = next(calls, None)
            if outcome is None:
                stopped = True
                loop.stop()
                return None
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome

        loop = CycleLoop(poll_once, lambda: closed.append(True), poll_interval=0.0,
                         log_prefix="delta_cdc")
        return loop

    def test_once_runs_one_cycle_and_closes(self):
        closed: list[bool] = []
        ran = []
        CycleLoop(lambda: ran.append(1), lambda: closed.append(True), poll_interval=0.0,
                  log_prefix="x").run(once=True)
        assert (ran, closed) == ([1], [True])

    def test_once_closes_even_when_the_cycle_fails(self):
        closed: list[bool] = []

        def fail():
            raise ChangeCaptureError("refused")

        with pytest.raises(ChangeCaptureError):
            CycleLoop(fail, lambda: closed.append(True), poll_interval=0.0,
                      log_prefix="x").run(once=True)
        assert closed == [True]

    def test_a_batch_not_applied_is_retried(self):
        closed: list[bool] = []
        loop = self._loop([BatchNotAppliedError("again"), "ok"], closed)
        loop.run()
        assert closed == [True]  # only the final close

    def test_any_other_capture_error_stops_the_loop(self):
        closed: list[bool] = []
        loop = self._loop([ChangeCaptureError("feed is off"), "never"], closed)
        with pytest.raises(ChangeCaptureError, match="feed is off"):
            loop.run()
        assert closed == [True]

    def test_an_unexpected_error_is_logged_and_the_connection_reopened(self):
        closed: list[bool] = []
        loop = self._loop([OSError("network"), "ok"], closed)
        with patch("r2g.cdc.polled_capture.logger") as log:
            loop.run()
        assert log.error.call_args.args == ("delta_cdc_cycle_error",)
        assert closed == [True, True]  # after the error, and at the end

    def test_the_retried_classes_are_the_listeners_to_choose(self):
        class Transient(Exception):
            pass

        closed: list[bool] = []
        calls = iter([Transient(), None])

        def poll_once():
            outcome = next(calls, RunawayLoop("a cycle ran after stop()"))
            if isinstance(outcome, RunawayLoop):
                raise outcome
            if outcome is None:
                loop.stop()
                return
            raise outcome

        loop = CycleLoop(poll_once, lambda: closed.append(True), poll_interval=0.0,
                         log_prefix="x", retry=(Transient,))
        with patch("r2g.cdc.polled_capture.logger") as log:
            loop.run()
        log.error.assert_not_called()
        assert closed == [True]

    def test_a_signal_ends_the_loop_and_the_previous_handlers_come_back(self):
        def previous(signum, frame):  # pragma: no cover - never called
            raise AssertionError("the loop's own handler should be in place")

        closed: list[bool] = []
        cycles = 0

        def poll_once():
            nonlocal cycles
            cycles += 1
            if cycles > 1:
                raise RunawayLoop("SIGTERM did not end the loop")
            handler = signal.getsignal(signal.SIGTERM)
            assert callable(handler) and handler is not previous
            handler(signal.SIGTERM, None)  # as the interpreter would on SIGTERM

        old_int = signal.signal(signal.SIGINT, previous)
        old_term = signal.signal(signal.SIGTERM, previous)
        try:
            with patch("r2g.cdc.polled_capture.logger") as log:
                CycleLoop(poll_once, lambda: closed.append(True), poll_interval=0.0,
                          log_prefix="delta_cdc").run()
            assert signal.getsignal(signal.SIGINT) is previous
            assert signal.getsignal(signal.SIGTERM) is previous
        finally:
            signal.signal(signal.SIGINT, old_int)
            signal.signal(signal.SIGTERM, old_term)
        assert (cycles, closed) == (1, [True])
        assert log.info.call_args.args == ("delta_cdc_signal",)
