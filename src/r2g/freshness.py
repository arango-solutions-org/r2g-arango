"""Freshness records in ``_cdf_ingest``: how current each loaded collection is.

One document per ArangoDB collection, keyed by the collection's name:

* ``ingested_at`` — ISO 8601 with offset: the source time the collection is current
  through. A consumer (the contextual data fabric) cites it as an answer's as-of time.
* ``mapping_sha256`` — present only when the load was checked against an R2RML file
  (``--r2rml``) that covers every write into the collection: the file's SHA-256
  (r2g-arango#144, PRD P6.18).
* ``written_by``, ``updated_at`` and loader-specific fields, for operators.

Change capture (``cdc-start``) writes these after each cycle
(:class:`r2g.cdc.snowflake_streams.FreshnessRecorder`); a bulk load (``stream --r2rml``)
writes them with :func:`write_load_stamps`. A record is always replaced whole, never
merged: a field a later writer does not know about must not outlive the load that
justified it.
"""

from __future__ import annotations

from collections.abc import Iterable
from collections.abc import Set as AbstractSet
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from r2g.log import get_logger

logger = get_logger(__name__)

#: The system collection a consumer reads freshness from.
FRESHNESS_COLLECTION = "_cdf_ingest"


def iso_utc(ts: datetime) -> str:
    """``ts`` as ISO 8601 in UTC, with its offset (a consumer refuses a naive time)."""
    if ts.tzinfo is None:
        raise ValueError(f"a freshness time needs a time zone, got {ts.isoformat()}")
    return ts.astimezone(timezone.utc).isoformat()


def ensure_system_collection(db: Any, name: str) -> Any:
    """Return collection ``name``, creating it as a system collection if missing."""
    if not db.has_collection(name):
        try:
            db.create_collection(name, system=True)
        except Exception:
            # Another writer may have created it in between; anything else is real.
            if not db.has_collection(name):
                raise
    return db.collection(name)


def clear_stamps(db: Any, collections: Iterable[str]) -> list[str]:
    """Delete the freshness records of ``collections``; return those that existed.

    A bulk reload calls this before it writes anything, so a collection being
    reloaded, or left half-loaded by a failed run, has no record and reads as not
    current, rather than keeping the record of the load it is replacing.
    """
    names = sorted({c for c in collections if c})
    if not names or not db.has_collection(FRESHNESS_COLLECTION):
        return []
    coll = db.collection(FRESHNESS_COLLECTION)
    removed = [name for name in names if coll.delete(name, ignore_missing=True)]
    if removed:
        logger.info("freshness_stamps_cleared", collections=removed)
    return removed


def strip_fingerprints(db: Any, collections: Iterable[str]) -> list[str]:
    """Remove ``mapping_sha256`` from the records of ``collections``; keep the rest.

    For any write not checked against an R2RML: a fingerprint a checked load left
    must not vouch for what this write adds (r2g-arango#144). Each record is replaced
    whole without the fingerprint, keeping ``_key`` and its own fields and dropping
    the server's ``_id`` and ``_rev``. Returns the collections it removed one from.
    """
    names = sorted({c for c in collections if c})
    if not names or not db.has_collection(FRESHNESS_COLLECTION):
        return []
    coll = db.collection(FRESHNESS_COLLECTION)
    stripped = []
    for name in names:
        doc = coll.get(name)
        if doc is not None and "mapping_sha256" in doc:
            stripped.append({
                k: v for k, v in doc.items()
                if k == "_key" or (k != "mapping_sha256" and not k.startswith("_"))
            })
    if stripped:
        coll.insert_many(stripped, overwrite=True, raise_on_document_error=True)
        logger.info("freshness_fingerprints_removed", collections=[d["_key"] for d in stripped])
    return [d["_key"] for d in stripped]


def write_load_stamps(
    db: Any,
    collections: Iterable[str],
    *,
    ingested_at: datetime,
    written_by: str,
    mapping_sha256: Optional[str] = None,
    hashed: AbstractSet[str] = frozenset(),
) -> Dict[str, str]:
    """Write one freshness record per collection; return ``{collection: ingested_at}``.

    Args:
        collections: the collections the load finished without error.
        ingested_at: when the load began reading the source, timezone-aware. Rows
            read later may be newer, so this is a lower bound, which is what a
            freshness time must be.
        written_by: names the loader, for operators.
        mapping_sha256: SHA-256 of the R2RML the load was checked against.
        hashed: the collections whose every write that R2RML covers; only these
            carry ``mapping_sha256``.
    """
    names = sorted({c for c in collections if c})
    if not names:
        return {}
    stamp = iso_utc(ingested_at)
    now = iso_utc(datetime.now(timezone.utc))
    docs = []
    for name in names:
        doc: Dict[str, Any] = {
            "_key": name,
            "ingested_at": stamp,
            "written_by": written_by,
            "updated_at": now,
        }
        if mapping_sha256 is not None and name in hashed:
            doc["mapping_sha256"] = mapping_sha256
        docs.append(doc)
    ensure_system_collection(db, FRESHNESS_COLLECTION).insert_many(
        docs, overwrite=True, raise_on_document_error=True,
    )
    logger.info(
        "freshness_stamps_written", collections=names, ingested_at=stamp,
        hashed=sorted(n for n in names if mapping_sha256 is not None and n in hashed),
    )
    return {name: stamp for name in names}
