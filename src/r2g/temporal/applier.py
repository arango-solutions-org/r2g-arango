"""Temporal write strategy (P5.1-P5.5): immutable-proxy versioned writes.

The :class:`TemporalApplier` translates logical INSERT / UPDATE / DELETE
operations on an entity collection into the immutable-proxy time-travel
pattern, applied through an :class:`~r2g.connectors.arango_writer.ArangoWriter`:

- **INSERT** creates ``ProxyIn`` + ``ProxyOut`` documents and entity version 0
  (``created=now``, ``expired=NEVER_EXPIRES``) plus the two ``hasVersion``
  edges. A row that was deleted and comes back takes the next version number.
- **UPDATE** expires the current entity version and its version edges
  (``expired=now``, ``ttlExpireAt=now+retain``) and inserts a fresh version.
- **DELETE** soft-deletes by expiring the current version and its edges;
  proxies and topology edges are preserved (queryable at any past time).

A replayed INSERT of a row that has a live version changes nothing.

A row that a bulk load wrote gets its first version from that document, when a change first
writes it, deletes it or refers to it (:meth:`TemporalApplier._adopt_loaded`).

Every table's version edges share one collection, so an edge's key is made from both of its
ends. Earlier releases left the table out of it, and only the first table to have a row 1 got
edges for that row; the first write to a collection adds the ones that are missing.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Sequence
from itertools import islice
from typing import Any, cast

from arango.cursor import Cursor

from r2g.connectors.arango_writer import ArangoWriter
from r2g.keys import shown_key
from r2g.log import get_logger
from r2g.temporal.models import (
    FIELD_CREATED,
    FIELD_EXPIRED,
    FIELD_PROXY,
    FIELD_ROW,
    FIELD_TTL,
    FIELD_VERSION,
    NEVER_EXPIRES,
    TemporalConfig,
    TemporalNaming,
    now_ts,
)

logger = get_logger(__name__)


class TemporalApplier:
    """Applies versioned (temporal) writes for one logical operation at a time."""

    def __init__(
        self,
        writer: ArangoWriter,
        config: TemporalConfig | None = None,
        relationships: Iterable[tuple[str, str, str]] = (),
    ) -> None:
        """*relationships* are the mapping's, each as the names of its edge collection and of
        the collections its edges lead from and to."""
        self.writer = writer
        self._ends = {
            (end, collection, edges) for edges, start, to in relationships
            for end, collection in (("_from", start), ("_to", to))
        }
        self.config = config or TemporalConfig()
        self.naming = TemporalNaming(self.config)
        self._ensured: set[str] = set()

    # ── Collection / index management (P5.2, P5.3, P5.5, P5.6) ─────────

    def ensure_temporal_collections(self, entity_collection: str) -> None:
        """Create the entity, proxy, and ``hasVersion`` collections (idempotent)."""
        if entity_collection in self._ensured:
            return
        self.writer.ensure_collection(entity_collection, edge=False)
        self.writer.ensure_collection(self.naming.proxy_in(entity_collection), edge=False)
        self.writer.ensure_collection(self.naming.proxy_out(entity_collection), edge=False)
        self.writer.ensure_collection(self.naming.has_version, edge=True)
        self.ensure_temporal_indexes(entity_collection)
        self._ensure_row_index(self.naming.proxy_in(entity_collection))
        self._ensured.add(entity_collection)

    # Index types tried, in order, for the temporal interval index. ``mdi`` is
    # the 3.12+ name for the multi-dimensional index (formerly ``zkd``);
    # ``persistent`` is the universal fallback.
    _INTERVAL_INDEX_TYPES = ("mdi", "zkd", "persistent")
    _INTERVAL_INDEX_NAME = "temporal_interval"
    _TTL_INDEX_NAME = "temporal_ttl"
    _VERSION_INDEX_NAME = "temporal_version"
    _ROW_INDEX_NAME = "temporal_row"
    _LINK_BATCH = 5000

    def ensure_temporal_indexes(self, entity_collection: str) -> None:
        """Add interval + TTL indexes on the entity and version collections.

        - Interval index (P5.6): a multi-dimensional ``mdi`` index on
          ``[created, expired]`` (falling back to ``zkd`` then ``persistent``)
          to accelerate point-in-time and interval-intersection queries.
        - TTL index (P5.5): sparse on ``ttlExpireAt`` so only expired
          documents (which carry that field) are aged out; current versions
          are skipped.
        - Version index, on the entity collection: finds a row's versions, which every
          write but a new row's needs. It also marks that no version lacks its edges
          (:meth:`_link_missing`), so it is added only once that is so.

        Failures are logged and swallowed so a missing index never blocks a
        load (e.g. against an ArangoDB build lacking a given index type).
        """
        for name in (entity_collection, self.naming.has_version):
            self._ensure_interval_index(name)
            self._ensure_ttl_index(name)
        try:
            indexes = cast("list[dict[str, Any]]",
                           self.writer.db.collection(entity_collection).indexes())
            if any(index["name"] == self._VERSION_INDEX_NAME for index in indexes):
                return
            self._link_missing(entity_collection)
        except Exception as exc:  # noqa: BLE001
            logger.warning("temporal_links_failed", collection=entity_collection, error=str(exc),
                           detail="some versions may have no hasVersion edges; the next run "
                                  "tries again")
            return
        self._ensure_version_index(entity_collection)

    def _ensure_interval_index(self, collection: str) -> str | None:
        coll = self.writer.db.collection(collection)
        last_exc: Exception | None = None
        for idx_type in self._INTERVAL_INDEX_TYPES:
            payload: dict[str, Any] = {
                "type": idx_type,
                "fields": [FIELD_CREATED, FIELD_EXPIRED],
                "name": self._INTERVAL_INDEX_NAME,
            }
            if idx_type in ("mdi", "zkd"):
                payload["fieldValueTypes"] = "double"
            try:
                coll.add_index(payload)
                logger.info("temporal_interval_index", collection=collection, type=idx_type)
                return idx_type
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
        logger.warning(
            "temporal_interval_index_failed", collection=collection, error=str(last_exc)
        )
        return None

    def _ensure_ttl_index(self, collection: str) -> bool:
        coll = self.writer.db.collection(collection)
        try:
            coll.add_index({
                "type": "ttl",
                "fields": [FIELD_TTL],
                "expireAfter": 0,
                "sparse": True,
                "name": self._TTL_INDEX_NAME,
            })
            return True
        except Exception as exc:  # noqa: BLE001
            logger.warning("temporal_ttl_index_failed", collection=collection, error=str(exc))
            return False

    def _ensure_version_index(self, collection: str) -> bool:
        try:
            self.writer.db.collection(collection).add_index({
                "type": "persistent",
                "fields": [FIELD_PROXY, FIELD_VERSION],
                "inBackground": True,
                "name": self._VERSION_INDEX_NAME,
            })
            return True
        except Exception as exc:  # noqa: BLE001
            logger.warning("temporal_version_index_failed", collection=collection, error=str(exc))
            return False

    def _ensure_row_index(self, proxy_in: str) -> None:
        """With a smart field, index the key each proxy's row has (see :meth:`_proxy_key`)."""
        if not self.config.smart_field or proxy_in in self._ensured:
            return
        self.writer.ensure_collection(proxy_in, edge=False)
        try:
            self.writer.db.collection(proxy_in).add_index({
                "type": "persistent",
                "fields": [FIELD_ROW],
                "inBackground": True,
                "name": self._ROW_INDEX_NAME,
            })
        except Exception as exc:  # noqa: BLE001
            logger.warning("temporal_row_index_failed", collection=proxy_in, error=str(exc))
        self._ensured.add(proxy_in)

    # ── Public operations (P5.1) ──────────────────────────────────────

    def apply_insert(
        self,
        entity_collection: str,
        document: dict[str, Any],
        now: float | None = None,
    ) -> None:
        now = now if now is not None else now_ts()
        self.ensure_temporal_collections(entity_collection)
        base_key = self._base_key(document)
        if base_key is None:
            logger.warning("temporal_insert_no_key", collection=entity_collection)
            return
        if self._adopt_loaded(entity_collection, base_key, now):
            # Not a replay for certain, so the row may differ from what was loaded.
            self.apply_update(entity_collection, document, now)
            return
        number = 0
        proxy_key, new = self._write_proxies(entity_collection, base_key, document)
        if not new:
            # Seen before: a replay, or a row that was deleted and is back.
            current, number = self._versions(entity_collection, proxy_key)
            if current is not None:
                # Written already, but perhaps not its edges, if that run was cut short.
                self._link_missing(entity_collection, current["_key"])
                return
        self._write_version(
            entity_collection, base_key, document, proxy_key, version=number, now=now)

    def apply_update(
        self,
        entity_collection: str,
        document: dict[str, Any],
        now: float | None = None,
        keep_fields: Sequence[str] = (),
        moved_from: str | None = None,
    ) -> None:
        """Write a new version. It takes *keep_fields*, which the source did not send,
        from the version the row had: the one this supersedes, or if the row's key changed,
        the one under *moved_from*."""
        now = now if now is not None else now_ts()
        self.ensure_temporal_collections(entity_collection)
        base_key = self._base_key(document)
        if base_key is None:
            logger.warning("temporal_update_no_key", collection=entity_collection)
            return
        self._adopt_loaded(entity_collection, base_key, now)
        proxy_key, known = self._proxy_key(entity_collection, base_key, document)
        current, number = self._versions(entity_collection, proxy_key)
        if keep_fields:
            had = current
            if moved_from is not None:
                self._adopt_loaded(entity_collection, moved_from, now)
                had_proxy = self._proxy_key(entity_collection, moved_from, document)[0]
                had, _ = self._versions(entity_collection, had_proxy)
            document = {
                **self._unsent_values(entity_collection, document, keep_fields, had),
                **document,
            }
        if current is None or (self.config.smart_field and not known):
            # Nothing live to supersede, as for an insert; or an earlier r2g wrote its proxies.
            self._write_proxies(entity_collection, base_key, document)
        if current is not None:
            self._expire_version(entity_collection, current["_key"], now)
        self._write_version(
            entity_collection, base_key, document, proxy_key, version=number, now=now)

    def apply_delete(
        self,
        entity_collection: str,
        base_key: str,
        now: float | None = None,
        document: dict[str, Any] | None = None,
    ) -> None:
        now = now if now is not None else now_ts()
        self.ensure_temporal_collections(entity_collection)
        self._adopt_loaded(entity_collection, base_key, now)
        proxy_key = self._proxy_key(entity_collection, base_key, document)[0]
        current, _ = self._versions(entity_collection, proxy_key)
        if current is None:
            logger.debug("temporal_delete_no_current", collection=entity_collection,
                         key=shown_key(base_key, holds_row=True))
            return
        self._expire_version(entity_collection, current["_key"], now)

    def has_current(self, entity_collection: str, base_key: str) -> bool:
        """Whether the entity with this key has a live version, or was loaded and gets one."""
        self.ensure_temporal_collections(entity_collection)
        self._adopt_loaded(entity_collection, base_key, now_ts())
        proxy_key = self._proxy_key(entity_collection, base_key, None)[0]
        return self._versions(entity_collection, proxy_key)[0] is not None

    def write_edge(self, edge_collection: str, edge: dict[str, Any]) -> None:
        """Write a relationship between two rows as one between their proxies, so that it
        survives new versions: from the source's ``ProxyOut`` to the target's ``ProxyIn``."""
        self.writer.ensure_collection(edge_collection, edge=True)
        out = dict(edge)
        for field, proxies in (("_from", self.naming.proxy_out), ("_to", self.naming.proxy_in)):
            collection, slash, key = edge.get(field, "").partition("/")
            if slash:
                out[field] = f"{proxies(collection)}/{self._referenced_proxy(collection, key)}"
        # An earlier r2g gave these edges ends that do not exist, if there is a smart field.
        self._put(edge_collection, [out], "replace" if self.config.smart_field else "ignore")

    # ── Internals ─────────────────────────────────────────────────────

    @staticmethod
    def _base_key(document: dict[str, Any]) -> str | None:
        key = document.get("_key")
        return str(key) if key is not None and key != "" else None

    def _put(
        self, collection: str, docs: list[dict[str, Any]], on_duplicate: str
    ) -> dict[str, int]:
        return self.writer.import_batch(collection, docs, on_duplicate=on_duplicate)

    def _proxy_key(
        self, entity_collection: str, base_key: str, document: dict[str, Any] | None
    ) -> tuple[str, bool]:
        """The key of the proxies of the row *base_key*, and whether it was looked up.

        With a smart field only the row's first write says what it is. Until then it is the
        one that write would give, if it is *document*.
        """
        if self.config.smart_field:
            found = self.writer.execute_aql(
                f"FOR p IN @@proxies FILTER p.{FIELD_ROW} == @row LIMIT 1 RETURN p._key",
                {"@proxies": self.naming.proxy_in(entity_collection), "row": base_key},
            )
            if found:
                return found[0], True
        return self.naming.proxy_key(base_key, document), False

    def _referenced_proxy(self, entity_collection: str, base_key: str) -> str:
        """The key of the proxies of a row that an edge names. With a smart field, a row not
        written yet gets its ``ProxyIn`` now, since the edge has to say its key."""
        self.ensure_temporal_collections(entity_collection)
        self._adopt_loaded(entity_collection, base_key, now_ts())
        if not self.config.smart_field:
            return base_key
        proxy_key, known = self._proxy_key(entity_collection, base_key, None)
        if not known:
            self._put(self.naming.proxy_in(entity_collection), [self._proxy(base_key, {})],
                      "update")
        return proxy_key

    def _adopt_loaded(self, entity_collection: str, base_key: str, now: float) -> bool:
        """Make the document that a bulk load wrote for the row, if it has one, a version of
        it, valid from when it was loaded. Returns True if that is now its live version.

        The document keeps its key. Its relationships move to the row's proxies, because
        the document is removed some time after it expires.
        """
        written_at = "DATE_TIMESTAMP(DECODE_REV({}._rev).date) / 1000"
        found = self.writer.execute_aql(
            f"FOR d IN @@coll FILTER d._key == @row AND d.{FIELD_PROXY} == null "
            f"RETURN {{ document: d, at: {written_at.format('d')} }}",
            {"@coll": entity_collection, "row": base_key},
        )
        if not found:
            return False
        loaded, loaded_at = found[0]["document"], min(found[0]["at"], now)
        proxy_key, known = self._proxy_key(entity_collection, base_key, loaded)
        proxy_out = self.naming.proxy_out(entity_collection)
        (row,) = self.writer.execute_aql(
            f"LET versions = (FOR e IN @@coll OPTIONS {{ indexHint: '{self._VERSION_INDEX_NAME}' }}"
            f" FILTER e.{FIELD_PROXY} == @pk RETURN KEEP(e, '{FIELD_VERSION}', '{FIELD_CREATED}', "
            f"'{FIELD_EXPIRED}')) "
            f"RETURN {{ first: MIN(versions[*].{FIELD_VERSION}), "
            f"last: MAX(versions[*].{FIELD_VERSION}), start: MIN(versions[*].{FIELD_CREATED}), "
            f"end: MAX(versions[*].{FIELD_EXPIRED}), versioned_at: "
            f"FIRST(FOR p IN @@out FILTER p._key == @pk RETURN {written_at.format('p')}), "
            f"linked: FIRST(FOR l IN @@hv FILTER l._to == @document AND l.{FIELD_EXPIRED} >= @never "
            "LIMIT 1 RETURN true) }",
            {"@coll": entity_collection, "@out": proxy_out, "pk": proxy_key,
             "@hv": self.naming.has_version, "document": loaded["_id"], "never": NEVER_EXPIRES},
        )
        version = {"_key": loaded["_key"], FIELD_PROXY: proxy_key}
        versioned_at = row["versioned_at"]
        # Its edges as a live version, but no version: a run that did this was cut short before
        # its last write, so the ProxyOut is that run's, and not an earlier r2g's.
        cut_short = row["linked"] and row["last"] is None
        live = (versioned_at is None or cut_short
                or loaded_at >= max(versioned_at, row["end"] or 0))
        if live:  # not versioned before, or loaded again after its last version expired
            version |= {FIELD_VERSION: 0 if row["last"] is None else row["last"] + 1,
                        FIELD_CREATED: loaded_at, FIELD_EXPIRED: NEVER_EXPIRES}
        else:  # an earlier r2g wrote the row's first version and left this beside it
            until = versioned_at if row["start"] is None else row["start"]
            version |= {FIELD_VERSION: 0 if row["first"] is None else row["first"] - 1,
                        FIELD_CREATED: min(loaded_at, until), FIELD_EXPIRED: until,
                        FIELD_TTL: until + self.config.ttl_retain_seconds}
        proxy = {**self._proxy(base_key, loaded), "_key": proxy_key}
        self._put(self.naming.proxy_in(entity_collection), [proxy],
                  "update" if self.config.smart_field and not known else "ignore")
        self._move_relationships(entity_collection, loaded["_id"], proxy_key)
        self._put(self.naming.has_version, self._links(entity_collection, version), "replace")
        # These two last: until the document is a version the next change does all of it again,
        # and a ProxyOut without those edges says that the document is out of date.
        self._put(proxy_out, [proxy], "ignore")
        self._put(entity_collection, [version], "update")
        return live

    def _move_relationships(self, entity_collection: str, document_id: str, proxy_key: str) -> None:
        """Attach the edges that a bulk load attached to a document to its row's proxies."""
        proxies = {"_from": self.naming.proxy_out, "_to": self.naming.proxy_in}
        for end, collection, edges in sorted(self._ends):
            if collection != entity_collection:
                continue
            self.writer.ensure_collection(edges, edge=True)
            query = (f"FOR e IN @@edges FILTER e.{end} == @document LIMIT {self._LINK_BATCH} "
                     f"UPDATE e WITH {{ {end}: @proxy }} IN @@edges RETURN 1")
            binds = {"@edges": edges, "document": document_id,
                     "proxy": f"{proxies[end](entity_collection)}/{proxy_key}"}
            while len(self.writer.execute_aql(query, binds)) == self._LINK_BATCH:
                pass

    def _proxy(self, base_key: str, document: dict[str, Any]) -> dict[str, Any]:
        proxy = {"_key": self.naming.proxy_key(base_key, document)}
        if self.config.smart_field:
            proxy[FIELD_ROW] = base_key
            if self.config.smart_field in document:
                proxy[self.config.smart_field] = document[self.config.smart_field]
        return proxy

    def _write_proxies(
        self, entity_collection: str, base_key: str, document: dict[str, Any]
    ) -> tuple[str, bool]:
        """Write the row's proxies. Returns their key, and True if it had none, so it has
        no version either."""
        proxy_key, known = self._proxy_key(entity_collection, base_key, document)
        proxy = {**self._proxy(base_key, document), "_key": proxy_key}
        # Proxies are stable; never overwrite an existing one (replay-safe). Except that one
        # not found by its row, which an earlier r2g wrote, has to be from now on.
        self._put(self.naming.proxy_in(entity_collection), [proxy],
                  "update" if self.config.smart_field and not known else "ignore")
        result = self._put(self.naming.proxy_out(entity_collection), [proxy], "ignore")
        return proxy_key, result.get("created") == 1

    def _write_version(
        self,
        entity_collection: str,
        base_key: str,
        document: dict[str, Any],
        proxy_key: str,
        version: int,
        now: float,
    ) -> None:
        entity_key = self.naming.entity_key(base_key, version, document)
        entity: dict[str, Any] = {
            **document,
            "_key": entity_key,
            FIELD_PROXY: proxy_key,
            FIELD_VERSION: version,
            FIELD_CREATED: now,
            FIELD_EXPIRED: NEVER_EXPIRES,
        }
        while self._put(entity_collection, [entity], "ignore").get("created") == 0:
            taken = self.writer.get_document(entity_collection, entity["_key"])
            if taken is None or taken.get(FIELD_PROXY) == proxy_key:
                break  # not a taken key, or taken by this version, sent again after a lost answer
            # By a row whose key looks the same, or by what an earlier r2g wrote for this one
            # under other proxies, before its smart field changed.
            entity[FIELD_VERSION] += 1
            entity["_key"] = self.naming.entity_key(base_key, entity[FIELD_VERSION], document)

        # Any that are there are an aged-out version's with the same number, not yet removed.
        self._put(self.naming.has_version, self._links(entity_collection, entity), "replace")

    def _links(self, entity_collection: str, version: dict[str, Any]) -> list[dict[str, Any]]:
        """The ``hasVersion`` edges into and out of *version*, which carry its interval."""
        entity_id, proxy_key = f"{entity_collection}/{version['_key']}", version[FIELD_PROXY]
        ends = [(f"{self.naming.proxy_in(entity_collection)}/{proxy_key}", entity_id),
                (entity_id, f"{self.naming.proxy_out(entity_collection)}/{proxy_key}")]
        interval = {f: version[f] for f in (FIELD_CREATED, FIELD_EXPIRED, FIELD_TTL)
                    if version.get(f) is not None}
        return [{"_key": hashlib.sha256(f"{start} {end}".encode()).hexdigest(),
                 "_from": start, "_to": end, **interval} for start, end in ends]

    def _link_missing(self, entity_collection: str, key: str | None = None) -> None:
        """Add the edges that the version *key*, or any version in the collection, lacks.

        It looks for them by their ends: an earlier r2g gave them other keys.
        """
        has = "LENGTH(FOR l IN @@hv FILTER l.{} == e._id LIMIT 1 RETURN 1) == 1"
        # Every document gets a result, null if it lacks none, and they are streamed: so each
        # request ends in time however large the collection is.
        cursor = self.writer.db.aql.execute(
            f"FOR e IN @@coll {'' if key is None else 'FILTER e._key == @key '}"
            f"LET linked = e.{FIELD_PROXY} == null ? [true, true] "  # a row a bulk load wrote
            f": [{has.format('_to')}, {has.format('_from')}] "
            "RETURN linked == [true, true] ? null : { linked, version: KEEP(e, '_key', "
            f"'{FIELD_PROXY}', '{FIELD_CREATED}', '{FIELD_EXPIRED}', '{FIELD_TTL}') }}",
            bind_vars={"@coll": entity_collection, "@hv": self.naming.has_version,
                       **({} if key is None else {"key": key})},
            batch_size=self._LINK_BATCH, stream=True, ttl=cast("Any", 600),
        )
        lacking = (
            link for found in cast("Cursor", cursor) if found is not None
            for link, there in zip(
                self._links(entity_collection, found["version"]), found["linked"])
            if not there
        )
        added = 0
        while batch := list(islice(lacking, self._LINK_BATCH)):
            self._put(self.naming.has_version, batch, "ignore")
            added += len(batch)
        if added:
            logger.info("temporal_links_added", collection=entity_collection, edges=added)

    def _versions(
        self, entity_collection: str, proxy_key: str
    ) -> tuple[dict[str, Any] | None, int]:
        """The key and number of the row's live version, or None, and the number for its next.

        That is one more than the highest there is. An earlier r2g could leave a live
        version below expired ones, so the live one's number does not give it.
        """
        # Named, because on a small table the optimizer reads all live versions instead.
        versions = (f"FOR e IN @@coll OPTIONS {{ indexHint: '{self._VERSION_INDEX_NAME}' }} "
                    f"FILTER e.{FIELD_PROXY} == @pk")
        highest_first = f"SORT e.{FIELD_VERSION} DESC LIMIT 1"
        query = (
            f"LET live = FIRST({versions} AND e.{FIELD_EXPIRED} >= @never {highest_first} "
            f"RETURN {{ _key: e._key, {FIELD_VERSION}: e.{FIELD_VERSION} }}) "
            f"LET last = FIRST({versions} {highest_first} RETURN e.{FIELD_VERSION}) "
            "RETURN { live, next: last == null ? 0 : last + 1 }"
        )
        (found,) = self.writer.execute_aql(
            query,
            {"@coll": entity_collection, "pk": proxy_key, "never": NEVER_EXPIRES},
        )
        return found["live"], int(found["next"])

    def _unsent_values(
        self, entity_collection: str, document: dict[str, Any], fields: Sequence[str],
        version: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """*fields* as *version*, the row's live one if it has one, has them, less any it
        does not have."""
        stored: dict[str, Any] = {}
        if version is not None:
            stored = self.writer.get_document(entity_collection, version["_key"]) or {}
        values = {f: stored[f] for f in fields if f in stored}
        missing = [f for f in fields if f not in values]
        if missing:
            # Not a key that holds a whole row (see shown_key): that needs every column sent.
            logger.warning(
                "cdc_document_incomplete", collection=entity_collection,
                key=document.get("_key"), missing_fields=missing,
                detail="the version before it does not hold these large values, which the "
                       "source did not send; an UPDATE of the row under REPLICA IDENTITY FULL "
                       "supplies them",
            )
        return values

    def _expire_version(self, entity_collection: str, entity_key: str, now: float) -> None:
        """Close the interval on an entity version and its two version edges."""
        ttl_at = now + self.config.ttl_retain_seconds
        entity_query = (
            "FOR e IN @@coll FILTER e._key == @key "
            f"UPDATE e WITH {{ {FIELD_EXPIRED}: @now, {FIELD_TTL}: @ttl }} IN @@coll"
        )
        self.writer.execute_aql(
            entity_query,
            {"@coll": entity_collection, "key": entity_key, "now": now, "ttl": ttl_at},
        )
        entity_id = f"{entity_collection}/{entity_key}"
        edge_query = (
            "FOR ed IN @@hv "
            f"FILTER (ed._to == @eid OR ed._from == @eid) AND ed.{FIELD_EXPIRED} >= @never "
            f"UPDATE ed WITH {{ {FIELD_EXPIRED}: @now, {FIELD_TTL}: @ttl }} IN @@hv"
        )
        self.writer.execute_aql(
            edge_query,
            {
                "@hv": self.naming.has_version,
                "eid": entity_id,
                "never": NEVER_EXPIRES,
                "now": now,
                "ttl": ttl_at,
            },
        )
