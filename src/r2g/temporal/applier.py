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
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from r2g.connectors.arango_writer import ArangoWriter
from r2g.keys import shown_key
from r2g.log import get_logger
from r2g.temporal.models import (
    FIELD_CREATED,
    FIELD_EXPIRED,
    FIELD_PROXY,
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
    ) -> None:
        self.writer = writer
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
        self._ensured.add(entity_collection)

    # Index types tried, in order, for the temporal interval index. ``mdi`` is
    # the 3.12+ name for the multi-dimensional index (formerly ``zkd``);
    # ``persistent`` is the universal fallback.
    _INTERVAL_INDEX_TYPES = ("mdi", "zkd", "persistent")
    _INTERVAL_INDEX_NAME = "temporal_interval"
    _TTL_INDEX_NAME = "temporal_ttl"
    _VERSION_INDEX_NAME = "temporal_version"

    def ensure_temporal_indexes(self, entity_collection: str) -> None:
        """Add interval + TTL indexes on the entity and version collections.

        - Interval index (P5.6): a multi-dimensional ``mdi`` index on
          ``[created, expired]`` (falling back to ``zkd`` then ``persistent``)
          to accelerate point-in-time and interval-intersection queries.
        - TTL index (P5.5): sparse on ``ttlExpireAt`` so only expired
          documents (which carry that field) are aged out; current versions
          are skipped.
        - Version index, on the entity collection: finds a row's versions, which every
          write but a new row's needs.

        Failures are logged and swallowed so a missing index never blocks a
        load (e.g. against an ArangoDB build lacking a given index type).
        """
        for name in (entity_collection, self.naming.has_version):
            self._ensure_interval_index(name)
            self._ensure_ttl_index(name)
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
        number = 0
        if not self._write_proxies(entity_collection, base_key, document):
            # Seen before: a replay, or a row that was deleted and is back.
            current, number = self._versions(
                entity_collection, self.naming.proxy_key(base_key, document))
            if current is not None:
                number = current[FIELD_VERSION]  # already written, so this changes nothing
        self._write_version(entity_collection, base_key, document, version=number, now=now)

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
        proxy_key = self.naming.proxy_key(base_key, document)
        current, number = self._versions(entity_collection, proxy_key)
        if keep_fields:
            had = current
            if moved_from is not None:
                had, _ = self._versions(
                    entity_collection, self.naming.proxy_key(moved_from, document))
            document = {
                **self._unsent_values(
                    entity_collection, moved_from or base_key, document, keep_fields, had),
                **document,
            }
        if current is None:
            # Nothing live to supersede -- treat as an insert.
            self._write_proxies(entity_collection, base_key, document)
        else:
            self._expire_version(entity_collection, current["_key"], now)
        self._write_version(entity_collection, base_key, document, version=number, now=now)

    def apply_delete(
        self,
        entity_collection: str,
        base_key: str,
        now: float | None = None,
        document: dict[str, Any] | None = None,
    ) -> None:
        now = now if now is not None else now_ts()
        self.ensure_temporal_collections(entity_collection)
        proxy_key = self.naming.proxy_key(base_key, document)
        current, _ = self._versions(entity_collection, proxy_key)
        if current is None:
            logger.debug("temporal_delete_no_current", collection=entity_collection,
                         key=shown_key(base_key, holds_row=True))
            return
        self._expire_version(entity_collection, current["_key"], now)

    def has_current(self, entity_collection: str, base_key: str) -> bool:
        """Whether the entity with this key has a live version."""
        self.ensure_temporal_collections(entity_collection)
        proxy_key = self.naming.proxy_key(base_key, None)
        return self._versions(entity_collection, proxy_key)[0] is not None

    # ── Internals ─────────────────────────────────────────────────────

    @staticmethod
    def _base_key(document: dict[str, Any]) -> str | None:
        key = document.get("_key")
        return str(key) if key is not None and key != "" else None

    def _put(
        self, collection: str, docs: list[dict[str, Any]], on_duplicate: str
    ) -> dict[str, int]:
        return self.writer.import_batch(collection, docs, on_duplicate=on_duplicate)

    def _write_proxies(
        self, entity_collection: str, base_key: str, document: dict[str, Any]
    ) -> bool:
        """Write the row's proxies. True if it had none, so it has no version either."""
        proxy_key = self.naming.proxy_key(base_key, document)
        proxy_doc: dict[str, Any] = {"_key": proxy_key}
        if self.config.smart_field and self.config.smart_field in document:
            proxy_doc[self.config.smart_field] = document[self.config.smart_field]
        # Proxies are stable; never overwrite an existing one (replay-safe).
        result = self._put(self.naming.proxy_in(entity_collection), [proxy_doc], "ignore")
        self._put(self.naming.proxy_out(entity_collection), [proxy_doc], "ignore")
        return result.get("created") == 1

    def _write_version(
        self,
        entity_collection: str,
        base_key: str,
        document: dict[str, Any],
        version: int,
        now: float,
    ) -> None:
        proxy_key = self.naming.proxy_key(base_key, document)
        entity_key = self.naming.entity_key(base_key, version, document)
        entity = {
            **document,
            "_key": entity_key,
            FIELD_PROXY: proxy_key,
            FIELD_VERSION: version,
            FIELD_CREATED: now,
            FIELD_EXPIRED: NEVER_EXPIRES,
        }
        self._put(entity_collection, [entity], "ignore")

        entity_id = f"{entity_collection}/{entity_key}"
        in_edge = {
            "_key": f"{entity_key}-in",
            "_from": f"{self.naming.proxy_in(entity_collection)}/{proxy_key}",
            "_to": entity_id,
            FIELD_CREATED: now,
            FIELD_EXPIRED: NEVER_EXPIRES,
        }
        out_edge = {
            "_key": f"{entity_key}-out",
            "_from": entity_id,
            "_to": f"{self.naming.proxy_out(entity_collection)}/{proxy_key}",
            FIELD_CREATED: now,
            FIELD_EXPIRED: NEVER_EXPIRES,
        }
        self._put(self.naming.has_version, [in_edge, out_edge], "ignore")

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
        self, entity_collection: str, base_key: str, document: dict[str, Any],
        fields: Sequence[str], version: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """*fields* as the row under *base_key* has them, less any it does not have.
        *version* is its live version, if it has one."""
        proxy_in = self.naming.proxy_in(entity_collection)
        stored: dict[str, Any] = {}
        if version is not None:
            stored = self.writer.get_document(entity_collection, version["_key"]) or {}
        elif self.writer.get_document(
            proxy_in, self.naming.proxy_key(base_key, document)
        ) is None:
            # Never versioned, so its values are still the ones a bulk load wrote.
            stored = self.writer.get_document(entity_collection, base_key) or {}
            if FIELD_PROXY in stored:  # another row's version, whose key looks the same
                stored = {}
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
