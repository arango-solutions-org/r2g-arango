"""End-to-end validation for temporal graph mode (PRD Phase 5).

Exercises the immutable-proxy time-travel pattern against a **live ArangoDB**:
INSERT → UPDATE → DELETE through :class:`TemporalApplier`, then runs the
point-in-time / version-history / interval AQL templates and asserts correct
results. This is the "field validation against a live temporal workload" the PRD
flagged as pending; it is skipped automatically when ArangoDB is unreachable.
"""

from __future__ import annotations

import time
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
# The times above are long past, so with a short one ArangoDB's TTL thread, which runs every 30
# seconds, could delete a version in the middle of a test.
TTL_RETAIN = 10_000_000_000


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

    @pytest.mark.parametrize("earlier", [False, True], ids=["", "index-of-an-earlier-r2g"])
    def test_a_bulk_load_after_capture_started(self, arango_test_db, earlier):
        """The interval index refused the documents, which have no interval, so the load failed."""
        db_name, db = arango_test_db
        writer = self._writer(db_name)
        applier = TemporalApplier(writer, TemporalConfig(ttl_retain_seconds=TTL_RETAIN))
        if earlier:
            for name, edge in ((ENTITY, False), ("hasVersion", True)):
                db.create_collection(name, edge=edge)
                db.collection(name).add_index({
                    "type": "mdi", "fields": [FIELD_CREATED, FIELD_EXPIRED],
                    "fieldValueTypes": "double", "name": "temporal_interval"})
        applier.apply_insert(ENTITY, {"_key": "1", "name": "Ada"}, now=T_INSERT)
        writer.import_batch(ENTITY, [{"_key": "2", "name": "loaded"}])
        for name in (ENTITY, "hasVersion"):
            (index,) = [i for i in db.collection(name).indexes() if i["name"] == "temporal_interval"]
            assert (index["type"], index["sparse"]) == ("mdi", True)
        # Point-in-time queries do not return it, and still use the index.
        query, at = queries.snapshot_at(ENTITY), {"t": T_NOW}
        assert [d["_key"] for d in writer.execute_aql(query, at)] == ["1-0"]
        assert [i["name"] for n in db.aql.explain(query, bind_vars=at)["nodes"]
                for i in n.get("indexes", [])] == ["temporal_interval"]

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

    def test_a_row_whose_key_looks_like_a_version(self, arango_test_db):
        """Row 1's version 0 has the key that row 1-0 has already, and was not written."""
        writer = self._writer(arango_test_db[0])
        writer.ensure_collection(ENTITY)
        writer.import_batch(ENTITY, [{"_key": "1-0", "name": "loaded"}])
        applier = TemporalApplier(writer)
        for name in ("a", "b"):
            applier.apply_update(ENTITY, {"_key": "1", "name": name})
        assert [d["name"] for d in writer.execute_aql(
            queries.current_version(ENTITY), {"never": NEVER_EXPIRES})] == ["b"]
        assert [v["_key"] for v in writer.execute_aql(queries.version_history(ENTITY, "1"))] == [
            "1-2", "1-1"]
        assert writer.get_document(ENTITY, "1-0")["name"] == "loaded"

    def test_a_version_written_twice_after_a_lost_answer_is_one(self, arango_test_db):
        applier = TemporalApplier(self._writer(arango_test_db[0]))
        send = applier.writer.import_batch
        with patch.object(applier.writer, "import_batch",
                          side_effect=lambda *a, **k: (send(*a, **k), send(*a, **k))[1]):
            applier.apply_insert(ENTITY, {"_key": "1"})
        assert arango_test_db[1].collection(ENTITY).count() == 1

    def test_the_versions_of_a_row_are_found_by_index(self, arango_test_db):
        """The lookup read every live version, so a write took longer the larger the table."""
        db_name, db = arango_test_db
        writer = self._writer(db_name)
        applier = TemporalApplier(writer)
        applier.apply_insert(ENTITY, {"_key": "1"})
        with patch.object(writer, "execute_aql", wraps=writer.execute_aql) as aql:
            assert applier.has_current(ENTITY, "1")
        read = [n["indexes"][0]["name"] if n["type"] == "IndexNode" else n["type"]
                for c in aql.call_args_list
                for n in db.aql.explain(c.args[0], bind_vars=c.args[1])["nodes"]
                if n["type"] in ("IndexNode", "EnumerateCollectionNode", "SortNode")]
        assert read == ["primary", "temporal_version", "temporal_version"]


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

    def test_a_row_that_comes_back_before_its_old_edges_age_out(self, arango_test_db):
        """The TTL index removes the versions and their edges separately. The new version 0
        had the edges of the old one, which had expired."""
        db_name, db = arango_test_db
        applier = self._written(db_name)
        applier.apply_delete("City", "1", now=30.0)
        db.collection("City").delete_match({"_proxy": "1"})
        applier.apply_insert("City", {"_key": "1", "name": "back"}, now=40.0)
        assert _links(db)["CityProxyIn/1", "City/1-0"] == (40.0, NEVER_EXPIRES, None)
        assert _links(db)["City/1-0", "CityProxyOut/1"] == (40.0, NEVER_EXPIRES, None)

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


@requires_arango
class TestARowThatABulkLoadWrote:
    """It has no version. Deleting it changed nothing, so it stayed in the graph. Changing it
    wrote a version beside its document, which then stayed when the row was deleted. A new
    relationship to it led to a proxy that was not there. The live half is
    test_a_temporal_graph_of_loaded_rows."""

    @pytest.fixture(params=[None, "tenant"], ids=["", "smart-field"])
    def applier(self, arango_test_db, request):
        writer = ArangoWriter(endpoint=ARANGO_ENDPOINT, database=arango_test_db[0],
                              username=ARANGO_USER, password=ARANGO_PASSWORD)
        writer.ensure_collection(ENTITY)
        writer.ensure_collection("knows", edge=True)
        writer.import_batch(ENTITY, [{"_key": k, "tenant": "acme", "name": "loaded"} for k in "123"])
        writer.import_batch("knows", [
            {"_key": f"{a}_{b}", "_from": f"{ENTITY}/{a}", "_to": f"{ENTITY}/{b}"} for a, b in ("12", "23")])
        return self._applier(writer, request.param)

    def _applier(self, writer, smart_field) -> TemporalApplier:
        return TemporalApplier(
            writer, TemporalConfig(ttl_retain_seconds=TTL_RETAIN, smart_field=smart_field),
            [("knows", ENTITY, ENTITY)])

    def _proxy(self, applier, key: str) -> str:
        return f"acme:{key}" if applier.config.smart_field else key

    def _row(self, applier, key: str) -> list[tuple]:
        """Its versions, newest first, by the history query: name, number, whether live."""
        versions = applier.writer.execute_aql(
            queries.version_history(ENTITY, self._proxy(applier, key), applier.config))
        ends = [v[FIELD_CREATED] for v in versions][:-1]
        assert ends == [v[FIELD_EXPIRED] for v in versions][1:], "there is a gap or an overlap"
        assert all((FIELD_TTL in v) == (v[FIELD_EXPIRED] < NEVER_EXPIRES) for v in versions)
        return [(v["name"], v[FIELD_VERSION], v[FIELD_EXPIRED] >= NEVER_EXPIRES) for v in versions]

    def _unversioned(self, applier) -> list[str]:
        return [d["_key"] for d in applier.writer.db.collection(ENTITY).all() if "_proxy" not in d]

    def _edges(self, applier) -> dict[str, tuple[str, str]]:
        return {e["_key"]: (e["_from"], e["_to"]) for e in applier.writer.db.collection("knows").all()}

    def test_a_delete_expires_it(self, applier):
        applier.apply_delete(ENTITY, "2")
        assert self._row(applier, "2") == [("loaded", 0, False)]
        assert self._unversioned(applier) == ["1", "3"]
        two = self._proxy(applier, "2")
        assert self._edges(applier) == {"1_2": (f"{ENTITY}/1", f"{ENTITY}ProxyIn/{two}"),
                                        "2_3": (f"{ENTITY}ProxyOut/{two}", f"{ENTITY}/3")}

    def test_an_update_supersedes_it(self, applier):
        applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "new"})
        assert self._row(applier, "2") == [("new", 1, True), ("loaded", 0, False)]
        applier.apply_delete(ENTITY, "2")
        assert self._row(applier, "2") == [("new", 1, False), ("loaded", 0, False)]
        assert self._unversioned(applier) == ["1", "3"]

    def test_so_does_an_insert(self, applier):
        """The row may have been deleted and inserted again before capture started."""
        applier.apply_insert(ENTITY, {"_key": "2", "tenant": "acme", "name": "again"})
        assert self._row(applier, "2") == [("again", 1, True), ("loaded", 0, False)]

    def test_it_was_valid_from_when_it_was_loaded(self, applier):
        before = applier.writer.execute_aql("RETURN DATE_NOW() / 1000")[0]
        applier.apply_delete(ENTITY, "2", now=before + 100)
        (version,) = [d for d in applier.writer.db.collection(ENTITY).all() if "_proxy" in d]
        assert before - 60 < version[FIELD_CREATED] <= before
        assert version[FIELD_EXPIRED] == before + 100

    def test_an_edge_to_it_leads_to_it(self, applier):
        applier.write_edge("knows", {"_key": "9_3", "_from": f"{ENTITY}/9", "_to": f"{ENTITY}/3"})
        three = f"{ENTITY}ProxyIn/{self._proxy(applier, '3')}"
        assert {e: to for e, (_, to) in self._edges(applier).items()} == {
            "1_2": f"{ENTITY}/2", "2_3": three, "9_3": three}
        assert self._row(applier, "3") == [("loaded", 0, True)]

    def _fails(self, applier, fails_at: int, write) -> bool:
        """Whether *write* fails, when the import with this number does."""
        writer, real = applier.writer, applier.writer.import_batch
        calls = iter(range(100))

        def send(*args, **kwargs):
            if next(calls) == fails_at:
                raise OSError("down")
            return real(*args, **kwargs)

        applier.ensure_temporal_collections(ENTITY)
        with patch.object(writer, "import_batch", side_effect=send):
            try:
                write()
            except OSError:
                return True
        return False

    @pytest.mark.parametrize("fails_at", range(6))
    def test_a_write_that_fails_part_way_is_done_again(self, applier, fails_at):
        writer = applier.writer
        failed = self._fails(applier, fails_at, lambda: applier.apply_delete(ENTITY, "2"))
        assert failed == (fails_at < 4)
        applier.apply_delete(ENTITY, "2")
        assert self._row(applier, "2") == [("loaded", 0, False)]
        assert writer.get_document(f"{ENTITY}ProxyOut", self._proxy(applier, "2"))
        assert self._edges(applier)["1_2"][1] == f"{ENTITY}ProxyIn/{self._proxy(applier, '2')}"

    @pytest.mark.parametrize("fails_at", range(4))
    def test_a_row_stays_live_when_a_write_fails_part_way(self, applier, fails_at):
        """The next change took the row for one that an earlier r2g had versioned, and expired
        it, if only the last write had failed."""
        def refer():
            applier.write_edge("knows", {"_key": "3_2", "_from": f"{ENTITY}/3", "_to": f"{ENTITY}/2"})

        assert applier.has_current(ENTITY, "3")  # so that the writes are those for row 2
        assert self._fails(applier, fails_at, refer)
        refer()
        assert self._row(applier, "2") == [("loaded", 0, True)]
        assert self._edges(applier)["3_2"][1] == f"{ENTITY}ProxyIn/{self._proxy(applier, '2')}"

    @pytest.mark.parametrize("fails_at", range(4))
    def test_an_update_after_a_write_that_failed_leaves_no_gap(self, applier, fails_at):
        """The document was expired at the time of the write that failed, not of the update."""
        def update():
            applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "new"})

        assert self._fails(applier, fails_at, update)
        update()
        assert self._row(applier, "2") == [("new", 1, True), ("loaded", 0, False)]

    @pytest.mark.parametrize("batch", [1, 2, 5000])
    def test_all_its_relationships_move(self, applier, monkeypatch, batch):
        monkeypatch.setattr(TemporalApplier, "_LINK_BATCH", batch)
        applier.writer.import_batch("knows", [
            {"_key": f"x{n}", "_from": f"{ENTITY}/{n}", "_to": f"{ENTITY}/2"} for n in range(4)])
        applier.apply_delete(ENTITY, "2")
        assert f"{ENTITY}/2" not in {to for _, to in self._edges(applier).values()}

    @pytest.mark.parametrize("then", ["delete", "update", "insert"])
    @pytest.mark.parametrize("deleted", [False, True], ids=["live", "deleted"])
    @pytest.mark.parametrize("aged_out", [False, True], ids=["", "aged-out"])
    def test_a_document_an_earlier_r2g_left_beside_the_versions(
        self, applier, then, deleted, aged_out
    ):
        """It is the row's state before its first version, never the current one."""
        if aged_out and not deleted:
            pytest.skip("a live version does not age out")
        with patch.object(TemporalApplier, "_adopt_loaded", return_value=set()):
            applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "v0"})
            if deleted:
                applier.apply_delete(ENTITY, "2")
        if aged_out:
            applier.writer.execute_aql(f"FOR e IN {ENTITY} FILTER e._proxy != null REMOVE e IN {ENTITY}")
        document = {"_key": "2", "tenant": "acme", "name": "v1"}
        if then == "delete":
            applier.apply_delete(ENTITY, "2")
        else:
            getattr(applier, f"apply_{then}")(ENTITY, document)
        assert self._unversioned(applier) == ["1", "3"]
        live = [d["name"] for d in applier.writer.execute_aql(
            queries.current_version(ENTITY), {"never": NEVER_EXPIRES})]
        assert live == ([] if then == "delete" else ["v0"] if then == "insert" and not deleted
                        else ["v1"])
        loaded = applier.writer.get_document(ENTITY, "2")
        assert loaded[FIELD_CREATED] <= loaded[FIELD_EXPIRED] < NEVER_EXPIRES
        assert loaded[FIELD_VERSION] == (0 if aged_out else -1)

    def test_a_row_loaded_again_after_it_was_deleted_is_live(self, applier):
        applier.apply_delete(ENTITY, "2")
        applier.writer.import_batch(ENTITY, [{"_key": "2", "tenant": "acme", "name": "reloaded"}])
        applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "new"})
        live = applier.writer.execute_aql(queries.current_version(ENTITY), {"never": NEVER_EXPIRES})
        assert [d["name"] for d in live] == ["new"]
        assert self._unversioned(applier) == ["1", "3"]

    def _reload(self, applier, **names: str) -> None:
        """Load rows 1 to 3 again over what is there, with these names, and their edges."""
        applier.writer.import_batch(ENTITY, [
            {"_key": k, "tenant": "acme", "name": names.get(f"row{k}", "loaded")} for k in "123"])
        applier.writer.import_batch("knows", [
            {"_key": f"{a}_{b}", "_from": f"{ENTITY}/{a}", "_to": f"{ENTITY}/{b}"} for a, b in ("12", "23")])

    def _live(self, applier) -> dict[str, str]:
        live = applier.writer.execute_aql(queries.current_version(ENTITY), {"never": NEVER_EXPIRES})
        assert len({d["_proxy"] for d in live}) == len(live), "a row is live twice"
        return {d["_proxy"].removeprefix("acme:"): d["name"] for d in live}

    # The clock of the machine that captures may be ahead of ArangoDB's, or behind it.
    @pytest.mark.parametrize("clock", [-1000, 0, 1000])
    @pytest.mark.parametrize("batch", [1, 1000])
    def test_a_table_loaded_again_is_up_to_date(self, applier, monkeypatch, clock, batch):
        """A row that had changed kept its old values, and lost the new ones to its history as
        soon as a change referred to it."""
        monkeypatch.setattr(TemporalApplier, "_ADOPT_BATCH", batch)
        now = applier.writer.execute_aql("RETURN DATE_NOW() / 1000")[0] + clock
        for key in "12":
            applier.apply_update(ENTITY, {"_key": key, "tenant": "acme", "name": "captured"}, now=now)
        self._reload(applier, row1="missed", row2="captured", row3="missed")
        again = self._applier(applier.writer, applier.config.smart_field)
        assert again.adopt_reloaded(ENTITY) == 2
        assert self._live(again) == {"1": "missed", "2": "captured"}
        assert self._row(again, "1")[:2] == [("missed", 2, True), ("captured", 1, False)]
        assert self._row(again, "2")[0] == ("captured", 1, True), "nothing had changed"
        assert self._unversioned(again) == ["3"]
        one, two = self._proxy(again, "1"), self._proxy(again, "2")
        assert self._edges(again) == {
            "1_2": (f"{ENTITY}ProxyOut/{one}", f"{ENTITY}ProxyIn/{two}"),
            "2_3": (f"{ENTITY}ProxyOut/{two}", f"{ENTITY}/3")}
        assert again.adopt_reloaded(ENTITY) == 0
        again.apply_update(ENTITY, {"_key": "1", "tenant": "acme", "name": "next"}, now=now + 5000)
        assert self._row(again, "1")[:2] == [("next", 3, True), ("missed", 2, False)]

    @pytest.mark.parametrize("clock", [0, 1000])
    @pytest.mark.parametrize("fails_at", range(4))
    def test_so_it_is_when_a_write_fails_part_way(self, applier, clock, fails_at):
        now = applier.writer.execute_aql("RETURN DATE_NOW() / 1000")[0] + clock
        applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "captured"}, now=now)
        self._reload(applier, row2="missed")
        failed = self._fails(applier, fails_at, lambda: applier.adopt_reloaded(ENTITY))
        assert failed == (fails_at < (3 if applier.config.smart_field else 4))
        assert applier.adopt_reloaded(ENTITY) == int(failed)
        assert self._live(applier) == {"2": "missed"}
        assert self._row(applier, "2")[:2] == [("missed", 2, True), ("captured", 1, False)]

    @pytest.mark.parametrize("clock", [-1000, 0, 1000])
    def test_a_table_loaded_into_new_collections_is_live(self, applier, monkeypatch, clock):
        """With the capturing machine's clock behind ArangoDB's, its rows were taken for what an
        earlier r2g had left."""
        monkeypatch.setattr("r2g.temporal.applier.now_ts", lambda: time.time() + clock)
        for key in "12":
            applier.apply_update(ENTITY, {"_key": key, "tenant": "acme", "name": "captured"})
        applier.apply_delete(ENTITY, "2")
        applier.writer.db.collection(ENTITY).truncate()
        self._reload(applier, row1="missed", row2="back")
        assert applier.adopt_reloaded(ENTITY) == 2
        assert self._live(applier) == {"1": "missed", "2": "back"}

    @pytest.mark.parametrize("then", ["update", "delete"])
    @pytest.mark.parametrize("fails_at", range(2))
    def test_a_version_not_quite_expired_is_expired_again(self, applier, then, fails_at):
        """Its hasVersion edges stayed live for good, if only the write to them had failed."""
        applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "first"})
        real, calls = applier.writer.execute_aql, iter(range(100))

        def query(aql, binds=None):
            if "UPDATE" in aql and next(calls) == fails_at:
                raise OSError("down")
            return real(aql, binds)

        def change():
            if then == "delete":
                applier.apply_delete(ENTITY, "2")
            else:
                applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "second"})

        with patch.object(applier.writer, "execute_aql", side_effect=query), pytest.raises(OSError):
            change()
        change()
        self._assert_links_match(applier)

    def test_a_version_written_without_its_edges_gets_them(self, applier):
        applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "first"})
        real = applier.writer.import_batch

        def send(collection, *args, **kwargs):
            if collection == "hasVersion":
                raise OSError("down")
            return real(collection, *args, **kwargs)

        with patch.object(applier.writer, "import_batch", side_effect=send), pytest.raises(OSError):
            applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "second"})
        applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "third"})
        self._assert_links_match(applier)
        assert [name for name, *_ in self._row(applier, "2")] == ["third", "second", "first", "loaded"]

    def _assert_links_match(self, applier) -> None:
        """Every version has both its edges, and they have its interval."""
        db = applier.writer.db
        links = _links(db)
        versions = [d for d in db.collection(ENTITY).all() if "_proxy" in d]
        assert len(links) == 2 * len(versions)
        for d in versions:
            interval = (d[FIELD_CREATED], d[FIELD_EXPIRED], d.get(FIELD_TTL))
            assert links[f"{ENTITY}ProxyIn/{d['_proxy']}", d["_id"]] == interval
            assert links[d["_id"], f"{ENTITY}ProxyOut/{d['_proxy']}"] == interval

    def test_a_change_to_a_row_loaded_again_finds_it_too(self, applier):
        """If the load ran while capture did."""
        applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "captured"})
        self._reload(applier, row2="missed")
        applier.write_edge("knows", {"_key": "9_2", "_from": f"{ENTITY}/9", "_to": f"{ENTITY}/2"})
        assert self._live(applier) == {"2": "missed"}

    def test_a_document_an_earlier_r2g_left_is_not_one_loaded_again(self, applier):
        """Though something else has written to every document since."""
        with patch.object(TemporalApplier, "_adopt_loaded", return_value=set()):
            applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "captured"})
        applier.writer.execute_aql(f"FOR d IN {ENTITY} UPDATE d WITH {{ embedding: [1] }} IN {ENTITY}")
        assert applier.adopt_reloaded(ENTITY) == 1
        assert self._live(applier) == {"2": "captured"}

    def test_the_rows_of_a_collection_never_captured_are_left(self, applier):
        assert applier.adopt_reloaded(ENTITY) == 0
        assert self._unversioned(applier) == ["1", "2", "3"]
        assert not applier.writer.db.has_collection(f"{ENTITY}ProxyIn")

    def test_no_query_of_it_reads_a_whole_collection(self, applier):
        applier.apply_update(ENTITY, {"_key": "2", "tenant": "acme", "name": "captured"})
        self._reload(applier, row2="missed")
        with patch.object(applier.writer, "execute_aql", wraps=applier.writer.execute_aql) as aql:
            applier.adopt_reloaded(ENTITY)
        for call in aql.call_args_list:
            nodes = applier.writer.db.aql.explain(call.args[0], bind_vars=call.args[1])["nodes"]
            assert "EnumerateCollectionNode" not in {n["type"] for n in nodes}, call.args[0]
            # In a nested query ArangoDB 3.12.12 can lose rows with this kind of index.
            assert "mdi" not in {i["type"] for n in nodes for i in n.get("indexes", [])}

    @pytest.mark.parametrize("key, moved_from", [("2", None), ("20", "2")])
    @pytest.mark.parametrize("out_of_date", [False, True])
    def test_values_not_sent_come_from_it(self, applier, key, moved_from, out_of_date):
        """Unless an earlier r2g versioned the row since, and all its versions aged out."""
        two = {"_key": "2", "tenant": "acme"}
        applier.writer.execute_aql(f"UPDATE '2' WITH {{ body: 'long' }} IN {ENTITY}")
        if out_of_date:
            applier.ensure_temporal_collections(ENTITY)
            applier._write_proxies(ENTITY, "2", two)
        applier.apply_update(ENTITY, {**two, "_key": key}, keep_fields=["body"],
                             moved_from=moved_from)
        if moved_from:
            applier.apply_delete(ENTITY, moved_from)
        live = applier.writer.execute_aql(queries.current_version(ENTITY), {"never": NEVER_EXPIRES})
        assert [(d["_proxy"], d.get("body")) for d in live] == [
            (self._proxy(applier, key), None if out_of_date else "long")]


@requires_arango
class TestSmartField:
    """A delete and a foreign key do not say their row's tenant, which its proxies' key starts
    with. The live half is test_a_temporal_graph_with_a_smart_field."""

    CONFIG = TemporalConfig(ttl_retain_seconds=TTL_RETAIN, smart_field="tenant")

    @pytest.fixture
    def applier(self, arango_test_db):
        writer = ArangoWriter(endpoint=ARANGO_ENDPOINT, database=arango_test_db[0],
                              username=ARANGO_USER, password=ARANGO_PASSWORD)
        return TemporalApplier(writer, self.CONFIG)

    def _live(self, applier) -> list[tuple[str, str]]:
        return [(d["_key"], d["_proxy"]) for d in applier.writer.execute_aql(
            queries.current_version(ENTITY), {"never": NEVER_EXPIRES})]

    def test_a_row_keeps_its_proxies_and_history(self, applier):
        """Its version's key starts with the tenant it has, as a SmartGraph requires."""
        for number, tenant in enumerate(["acme", "globex", None, "acme"]):
            applier.apply_update(ENTITY, {"_key": "1", "tenant": tenant}, now=10.0 + number)
        assert self._live(applier) == [("acme:1-3", "acme:1")]
        assert applier.has_current(ENTITY, "1")
        applier.apply_delete(ENTITY, "1", now=20.0)
        assert self._live(applier) == [] and not applier.has_current(ENTITY, "1")
        applier.apply_insert(ENTITY, {"_key": "1", "tenant": "globex"}, now=30.0)
        assert self._live(applier) == [("globex:1-4", "acme:1")]
        history = applier.writer.execute_aql(queries.version_history(ENTITY, "acme:1", self.CONFIG))
        assert [v["_key"] for v in history] == [
            "globex:1-4", "acme:1-3", "1-2", "globex:1-1", "acme:1-0"]

    def test_a_row_whose_key_changed_keeps_the_values_not_sent(self, applier):
        applier.apply_insert(ENTITY, {"_key": "1", "tenant": "acme", "body": "long"}, now=10.0)
        applier.apply_update(ENTITY, {"_key": "2", "tenant": "globex"}, now=20.0,
                             keep_fields=["body"], moved_from="1")
        assert applier.writer.get_document(ENTITY, "globex:2-0")["body"] == "long"

    @pytest.mark.parametrize("loaded, proxy, number", [
        ({"_key": "1", "tenant": "acme", "body": "long"}, "acme:1", 1),
        (None, "1", 0),
        ({"_key": "1", "tenant": "acme", "body": "another row's", "_proxy": "x"}, "1", 0),
    ], ids=["loaded", "not-there", "another-rows-version"])
    def test_an_edge_to_a_row_not_written_yet(self, applier, loaded, proxy, number):
        """The row then takes the proxy that the edge names, and if a bulk load wrote it, the
        value its first change does not have."""
        writer = applier.writer
        writer.connect()
        if loaded:
            writer.ensure_collection(ENTITY)
            writer.import_batch(ENTITY, [loaded])
        applier.write_edge("knows", {"_key": "2_1", "_from": "Person/2", "_to": "Person/1"})
        assert writer.get_document("knows", "2_1")["_to"] == f"PersonProxyIn/{proxy}"
        applier.apply_update(ENTITY, {"_key": "1", "tenant": "acme"}, keep_fields=["body"])
        assert self._live(applier) == [(f"acme:1-{number}", proxy)]
        assert writer.get_document(ENTITY, f"acme:1-{number}").get("body") == (
            "long" if number else None)

    def test_the_proxy_is_found_by_index(self, applier):
        applier.apply_insert(ENTITY, {"_key": "1", "tenant": "acme"})
        with patch.object(applier.writer, "execute_aql", wraps=applier.writer.execute_aql) as aql:
            assert applier._proxy_key(ENTITY, "1", None) == ("acme:1", True)
        ((query, binds),) = [c.args for c in aql.call_args_list]
        plan = applier.writer.db.aql.explain(query, bind_vars=binds)
        assert [n["indexes"][0]["name"] for n in plan["nodes"] if n["type"] == "IndexNode"] == [
            "temporal_row"]

    @pytest.mark.parametrize("edge_first", [False, True])
    def test_a_graph_an_earlier_r2g_wrote_is_right_once_its_rows_are_written_again(
        self, applier, edge_first
    ):
        """Its proxies had no ``_row``, and its edges' ends no tenant. An edge written first
        gives its rows other proxies than their old versions have."""
        writer = applier.writer
        for key in ("1", "2"):
            applier.apply_insert(ENTITY, {"_key": key, "tenant": "acme"}, now=10.0)
        for end in ("In", "Out"):
            writer.execute_aql(f"FOR p IN PersonProxy{end} REPLACE p WITH {{ tenant: p.tenant }} "
                               f"IN PersonProxy{end}")
        edge = {"_key": "2_1", "_from": "Person/2", "_to": "Person/1"}
        writer.ensure_collection("knows", edge=True)
        writer.import_batch("knows", [{**edge, "_from": "PersonProxyOut/2", "_to": "PersonProxyIn/1"}])
        if edge_first:
            applier.write_edge("knows", edge)
        for key in ("1", "2"):
            applier.apply_update(ENTITY, {"_key": key, "tenant": "acme"}, now=20.0)
        applier.write_edge("knows", edge)
        shard = "" if edge_first else "acme:"
        written = writer.get_document("knows", "2_1")
        assert (written["_from"], written["_to"]) == (
            f"PersonProxyOut/{shard}2", f"PersonProxyIn/{shard}1")
        applier.apply_delete(ENTITY, "1", now=30.0)
        left_over = [("acme:1-0", "acme:1"), ("acme:2-0", "acme:2")] if edge_first else []
        assert sorted(self._live(applier)) == [*left_over, ("acme:2-1", f"{shard}2")]
