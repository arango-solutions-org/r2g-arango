"""End-to-end validation for temporal graph mode (PRD Phase 5).

Exercises the immutable-proxy time-travel pattern against a **live ArangoDB**:
INSERT → UPDATE → DELETE through :class:`TemporalApplier`, then runs the
point-in-time / version-history / interval AQL templates and asserts correct
results. This is the "field validation against a live temporal workload" the PRD
flagged as pending; it is skipped automatically when ArangoDB is unreachable.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest

from r2g.connectors.arango_writer import ArangoWriter
from r2g.temporal import queries
from r2g.temporal.applier import TemporalApplier
from r2g.temporal.models import (
    FIELD_CREATED,
    FIELD_EXPIRED,
    FIELD_TTL,
    FIELD_VERSION,
    NEVER_EXPIRES,
    TemporalConfig,
)

from .conftest import (
    ARANGO_ENDPOINT,
    ARANGO_PASSWORD,
    ARANGO_USER,
    requires_arango,
)

ENTITY = "Person"
# Deterministic timestamps well apart so point-in-time windows are unambiguous.
T_INSERT = 1_000_000.0
T_BETWEEN_01 = 1_500_000.0
T_UPDATE = 2_000_000.0
T_BETWEEN_12 = 2_500_000.0
T_DELETE = 3_000_000.0
T_NOW = 4_000_000.0
TTL_RETAIN = 60


def _links(db) -> dict[tuple[str, str], tuple]:
    """The hasVersion edges by their ends, with created, expired and ttlExpireAt."""
    links = [((e["_from"], e["_to"]), (e[FIELD_CREATED], e[FIELD_EXPIRED], e.get(FIELD_TTL)))
             for e in db.collection("hasVersion").all()]
    assert len(dict(links)) == len(links), "an edge is there twice"
    return dict(links)


@requires_arango
class TestTemporalEndToEnd:
    def _writer(self, db_name: str) -> ArangoWriter:
        return ArangoWriter(
            endpoint=ARANGO_ENDPOINT,
            database=db_name,
            username=ARANGO_USER,
            password=ARANGO_PASSWORD,
        )

    def test_full_versioned_lifecycle(self, arango_test_db):
        db_name, db = arango_test_db
        writer = self._writer(db_name)
        applier = TemporalApplier(writer, TemporalConfig(ttl_retain_seconds=TTL_RETAIN))

        # ── INSERT (P5.1): proxies + entity v0 + two hasVersion edges ──────
        applier.apply_insert(ENTITY, {"_key": "1", "name": "Ada", "city": "NYC"}, now=T_INSERT)

        assert db.has_collection(ENTITY)
        assert db.has_collection("PersonProxyIn")
        assert db.has_collection("PersonProxyOut")
        assert db.has_collection("hasVersion")

        assert db.collection("PersonProxyIn").get("1") is not None
        assert db.collection("PersonProxyOut").get("1") is not None

        v0 = db.collection(ENTITY).get("1-0")
        assert v0 is not None
        assert v0[FIELD_VERSION] == 0
        assert v0[FIELD_CREATED] == T_INSERT
        assert v0[FIELD_EXPIRED] == NEVER_EXPIRES
        assert v0["name"] == "Ada"

        # Both version edges exist and are live.
        assert _links(db) == {("PersonProxyIn/1", "Person/1-0"): (T_INSERT, NEVER_EXPIRES, None),
                              ("Person/1-0", "PersonProxyOut/1"): (T_INSERT, NEVER_EXPIRES, None)}

        current = writer.execute_aql(queries.current_version(ENTITY), {"never": NEVER_EXPIRES})
        assert [e["_key"] for e in current] == ["1-0"]

        # ── UPDATE (P5.1): expire v0, insert v1 ────────────────────────────
        applier.apply_update(
            ENTITY, {"_key": "1", "name": "Ada Lovelace", "city": "London"}, now=T_UPDATE
        )

        v0 = db.collection(ENTITY).get("1-0")
        assert v0[FIELD_EXPIRED] == T_UPDATE
        assert v0[FIELD_TTL] == T_UPDATE + TTL_RETAIN  # P5.5: ttlExpireAt stamped
        v1 = db.collection(ENTITY).get("1-1")
        assert v1[FIELD_VERSION] == 1
        assert v1[FIELD_CREATED] == T_UPDATE
        assert v1[FIELD_EXPIRED] == NEVER_EXPIRES
        assert v1["name"] == "Ada Lovelace"

        # The v0 version edges were closed too.
        closed = (T_INSERT, T_UPDATE, T_UPDATE + TTL_RETAIN)
        assert _links(db)["PersonProxyIn/1", "Person/1-0"] == closed
        assert _links(db)["Person/1-0", "PersonProxyOut/1"] == closed

        current = writer.execute_aql(queries.current_version(ENTITY), {"never": NEVER_EXPIRES})
        assert [e["_key"] for e in current] == ["1-1"]

        # ── Point-in-time snapshots (P5.7) ─────────────────────────────────
        snap_before = writer.execute_aql(queries.snapshot_at(ENTITY), {"t": T_BETWEEN_01})
        assert [e["_key"] for e in snap_before] == ["1-0"]
        assert snap_before[0]["city"] == "NYC"

        snap_after = writer.execute_aql(queries.snapshot_at(ENTITY), {"t": T_BETWEEN_12})
        assert [e["_key"] for e in snap_after] == ["1-1"]
        assert snap_after[0]["city"] == "London"

        # ── Version history via ProxyIn traversal (P5.7) ───────────────────
        history = writer.execute_aql(queries.version_history(ENTITY, "1"), {})
        assert [e["_key"] for e in history] == ["1-1", "1-0"]  # newest first

        # ── Interval overlap (P5.7) ────────────────────────────────────────
        overlap = writer.execute_aql(
            queries.interval_overlap(ENTITY), {"start": T_INSERT, "end": T_BETWEEN_01}
        )
        assert {e["_key"] for e in overlap} == {"1-0"}

        # ── DELETE (P5.1): soft-delete the live version ────────────────────
        applier.apply_delete(ENTITY, "1", now=T_DELETE)

        assert writer.execute_aql(queries.current_version(ENTITY), {"never": NEVER_EXPIRES}) == []
        assert writer.execute_aql(queries.snapshot_at(ENTITY), {"t": T_NOW}) == []
        # History is preserved: the entity is still queryable at a past instant.
        past = writer.execute_aql(queries.snapshot_at(ENTITY), {"t": T_BETWEEN_12})
        assert [e["_key"] for e in past] == ["1-1"]
        assert len(writer.execute_aql(queries.version_history(ENTITY, "1"), {})) == 2

    def test_indexes_created(self, arango_test_db):
        db_name, db = arango_test_db
        writer = self._writer(db_name)
        applier = TemporalApplier(writer, TemporalConfig(ttl_retain_seconds=TTL_RETAIN))
        applier.apply_insert(ENTITY, {"_key": "1", "name": "Ada"}, now=T_INSERT)

        by_name = {ix.get("name"): ix for ix in db.collection(ENTITY).indexes()}
        assert "temporal_interval" in by_name
        assert by_name["temporal_interval"]["type"] in ("mdi", "zkd", "persistent")
        assert by_name["temporal_interval"]["fields"] == [FIELD_CREATED, FIELD_EXPIRED]
        assert "temporal_ttl" in by_name
        assert by_name["temporal_ttl"]["type"] == "ttl"
        assert by_name["temporal_ttl"]["sparse"] is True

    def test_replayed_insert_does_not_create_phantom(self, arango_test_db):
        # last_write_wins / at-least-once: a duplicated INSERT must be a no-op.
        db_name, db = arango_test_db
        writer = self._writer(db_name)
        applier = TemporalApplier(writer, TemporalConfig(ttl_retain_seconds=TTL_RETAIN))
        doc = {"_key": "7", "name": "Grace"}
        applier.apply_insert(ENTITY, doc, now=T_INSERT)
        applier.apply_insert(ENTITY, doc, now=T_UPDATE)  # replay

        current = writer.execute_aql(queries.current_version(ENTITY), {"never": NEVER_EXPIRES})
        assert [e["_key"] for e in current] == ["7-0"]
        # The replay did not overwrite the original interval.
        assert db.collection(ENTITY).get("7-0")[FIELD_CREATED] == T_INSERT

    @pytest.mark.parametrize("back", ["insert", "update"])
    @pytest.mark.parametrize("aged_out", [0, 2, 3], ids=["none", "some", "all"])
    def test_a_deleted_row_that_comes_back_is_live(self, arango_test_db, back, aged_out):
        """Its new version was numbered 0, which the old version 0 already had, so nothing was
        written. With version 0 aged out it was written, below versions that were still there."""
        db_name, db = arango_test_db
        writer = self._writer(db_name)
        applier = TemporalApplier(writer, TemporalConfig(ttl_retain_seconds=TTL_RETAIN))
        applier.apply_insert(ENTITY, {"_key": "1", "name": "a"}, now=10.0)
        applier.apply_update(ENTITY, {"_key": "1", "name": "b"}, now=20.0)
        applier.apply_update(ENTITY, {"_key": "1", "name": "c"}, now=30.0)
        applier.apply_delete(ENTITY, "1", now=40.0)
        for number in range(aged_out):  # what the TTL index does, oldest first
            db.collection(ENTITY).delete(f"1-{number}")
            for end in ("_from", "_to"):
                db.collection("hasVersion").delete_match({end: f"{ENTITY}/1-{number}"})

        apply = applier.apply_insert if back == "insert" else applier.apply_update
        apply(ENTITY, {"_key": "1", "name": "back"}, now=50.0)
        applier.apply_update(ENTITY, {"_key": "1", "name": "later"}, now=60.0)

        def names_at(t: float) -> list[str]:
            return [e["name"] for e in writer.execute_aql(queries.snapshot_at(ENTITY), {"t": t})]

        assert [names_at(t) for t in (45.0, 55.0, 65.0)] == [[], ["back"], ["later"]]
        history = writer.execute_aql(queries.version_history(ENTITY, "1"), {})
        assert [v["name"] for v in history] == ["later", "back", "c", "b", "a"][:5 - aged_out]

    def test_a_replayed_insert_after_version_0_aged_out(self, arango_test_db):
        """It wrote version 0 again, so the row had two live versions."""
        db_name, db = arango_test_db
        writer = self._writer(db_name)
        applier = TemporalApplier(writer, TemporalConfig(ttl_retain_seconds=TTL_RETAIN))
        applier.apply_insert(ENTITY, {"_key": "1", "name": "a"}, now=10.0)
        applier.apply_update(ENTITY, {"_key": "1", "name": "b"}, now=20.0)
        db.collection(ENTITY).delete("1-0")
        applier.apply_insert(ENTITY, {"_key": "1", "name": "a"}, now=30.0)
        assert [d["name"] for d in db.collection(ENTITY).all()] == ["b"]

    def test_a_live_version_below_expired_ones(self, arango_test_db):
        """An earlier r2g could leave this. The next version was numbered after the live one,
        which an expired version already had."""
        db_name, db = arango_test_db
        writer = self._writer(db_name)
        applier = TemporalApplier(writer, TemporalConfig(ttl_retain_seconds=TTL_RETAIN))
        applier.apply_insert(ENTITY, {"_key": "1", "name": "live"}, now=30.0)
        db.collection(ENTITY).insert({"_key": "1-1", "_proxy": "1", FIELD_VERSION: 1, "name": "old",
                                      FIELD_CREATED: 10.0, FIELD_EXPIRED: 20.0})
        applier.apply_update(ENTITY, {"_key": "1", "name": "new"}, now=40.0)
        current = writer.execute_aql(queries.current_version(ENTITY), {"never": NEVER_EXPIRES})
        assert [(d["_key"], d["name"]) for d in current] == [("1-2", "new")]

    def test_the_versions_of_a_row_are_found_by_index(self, arango_test_db):
        """The lookup read every live version, so a write took longer the larger the table."""
        db_name, db = arango_test_db
        writer = self._writer(db_name)
        applier = TemporalApplier(writer)
        applier.apply_insert(ENTITY, {"_key": "1"})
        with patch.object(writer, "execute_aql", wraps=writer.execute_aql) as aql:
            assert applier.has_current(ENTITY, "1")
        ((query, binds),) = [c.args for c in aql.call_args_list]
        nodes = db.aql.explain(query, bind_vars=binds)["nodes"]
        read = [n["indexes"][0]["name"] if n["type"] == "IndexNode" else n["type"] for n in nodes
                if n["type"] in ("IndexNode", "EnumerateCollectionNode", "SortNode")]
        assert read == ["temporal_version", "temporal_version"]


@requires_arango
class TestVersionLinksOfSeveralTables:
    """All tables' version edges share hasVersion. Their keys left out the table, so of two
    tables with a row 1 only the first got edges, and the other's history was empty."""

    TABLES = ("Person", "City")

    def _written(self, db_name: str) -> TemporalApplier:
        writer = ArangoWriter(endpoint=ARANGO_ENDPOINT, database=db_name,
                              username=ARANGO_USER, password=ARANGO_PASSWORD)
        writer.ensure_collection("City")
        writer.import_batch("City", [{"_key": "9", "name": "bulk-loaded, never versioned"}])
        applier = TemporalApplier(writer, TemporalConfig(ttl_retain_seconds=TTL_RETAIN))
        for table in self.TABLES:
            applier.apply_insert(table, {"_key": "1", "name": "a"}, now=10.0)
            applier.apply_update(table, {"_key": "1", "name": "b"}, now=20.0)
            applier.apply_insert(table, {"_key": "2", "name": "c"}, now=20.0)
            applier.apply_delete(table, "2", now=30.0)
        return applier

    def _complete(self, db) -> dict:
        links = _links(db)
        assert len(links) == 12  # two for each of a table's three versions
        return links

    def _as_0_26_left_it(self, db) -> None:
        """The keys it gave the edges, those City then lacks, and no temporal_version index."""
        links = db.collection("hasVersion")
        old = [{k: v for k, v in e.items() if k not in ("_id", "_rev")} for e in links.all()]
        links.truncate()
        for e in old:
            version, end = ((e["_to"], "in") if "ProxyIn/" in e["_from"] else (e["_from"], "out"))
            table, key = version.split("/")
            if table == "Person":
                links.insert({**e, "_key": f"{key}-{end}"})
        for table in self.TABLES:
            coll = db.collection(table)
            for index in coll.indexes():
                if index["name"] == "temporal_version":
                    coll.delete_index(index["id"])

    def _histories(self, applier: TemporalApplier) -> dict[str, list[str]]:
        return {t: [v["_id"] for v in applier.writer.execute_aql(queries.version_history(t, "1"), {})]
                for t in self.TABLES}

    def test_each_table_has_its_own(self, arango_test_db):
        db_name, db = arango_test_db
        applier = self._written(db_name)
        assert self._histories(applier) == {t: [f"{t}/1-1", f"{t}/1-0"] for t in self.TABLES}
        self._complete(db)

    @pytest.mark.parametrize("batch", [1, 5000])
    def test_the_first_write_after_an_upgrade_adds_the_missing_ones(
        self, arango_test_db, monkeypatch, batch
    ):
        db_name, db = arango_test_db
        writer = self._written(db_name).writer
        complete = self._complete(db)
        self._as_0_26_left_it(db)
        db.collection("hasVersion").delete("1-0-in")
        assert len(_links(db)) == 5
        monkeypatch.setattr(TemporalApplier, "_LINK_BATCH", batch)
        applier = TemporalApplier(writer, TemporalConfig(ttl_retain_seconds=TTL_RETAIN))
        for table in self.TABLES:  # a replay, which writes nothing itself
            applier.apply_insert(table, {"_key": "1", "name": "b"}, now=40.0)
        assert _links(db) == complete

        with patch.object(TemporalApplier, "_link_missing") as again:
            TemporalApplier(writer).ensure_temporal_collections("City")
        again.assert_not_called()

    def test_it_tries_again_if_adding_them_failed(self, arango_test_db):
        db_name, db = arango_test_db
        writer = self._written(db_name).writer
        complete = self._complete(db)
        self._as_0_26_left_it(db)
        with patch.object(writer, "import_batch", side_effect=OSError("down")):
            TemporalApplier(writer).ensure_temporal_collections("City")
        assert len(_links(db)) == 6
        TemporalApplier(writer).ensure_temporal_collections("City")
        assert _links(db) == complete

    def test_a_replayed_insert_adds_the_ones_a_crash_left_out(self, arango_test_db):
        db_name, db = arango_test_db
        applier = self._written(db_name)
        complete = self._complete(db)
        db.collection("hasVersion").delete_match({"_to": "City/1-1"})
        applier.apply_insert("City", {"_key": "1", "name": "b"}, now=40.0)
        assert _links(db) == complete
