"""Conventions and configuration for temporal graph mode (Phase 5).

The immutable-proxy time-travel pattern stores three kinds of records per
mapped collection ``C``:

- ``{C}ProxyIn`` / ``{C}ProxyOut`` -- stable proxy documents that hold only the
  shard key and a stable ``_key``. Topology edges attach here (P5.2).
- ``C`` -- versioned entity documents. Each version carries an interval
  ``[created, expired)`` (P5.4). The current version has ``expired ==
  NEVER_EXPIRES``; historical versions have a finite ``expired``.
- ``hasVersion`` -- an edge collection linking ``ProxyIn -> Entity`` (inbound)
  and ``Entity -> ProxyOut`` (outbound), each edge mirroring the entity's
  interval (P5.3).

Keys
----
- Proxy ``_key`` == the base document key derived from the source primary key.
- Entity ``_key`` == ``{proxyKey}-{version}`` (version is a 0-based integer), except that
  a document a bulk load wrote keeps its key when it becomes its row's first version.
- With a smart field set (P5.8), keys are prefixed ``{shard}:{key}`` and
  ``{shard}:{key}-{version}``, which does not make a SmartGraph. A version's prefix is
  its own value of the field. A proxy's is the value its row had when it was first written,
  and does not change with it, so the row keeps its history and relationships. A delete and
  a foreign key do not say the value, so ``ProxyIn`` holds the row's own key (``_row``) and
  the proxy is looked up by that.
"""

from __future__ import annotations

import sys
import time

from pydantic import BaseModel, Field

from r2g.keys import sanitize_key_component

# Sentinel "expired" value marking a currently-live version (P5.4).
NEVER_EXPIRES: int = sys.maxsize  # 9223372036854775807

# Field names carried on temporal documents/edges.
FIELD_CREATED = "created"
FIELD_EXPIRED = "expired"
FIELD_VERSION = "_version"
FIELD_PROXY = "_proxy"
FIELD_ROW = "_row"
FIELD_TTL = "ttlExpireAt"


def now_ts() -> float:
    """Current wall-clock time as a unix timestamp (float seconds)."""
    return time.time()


def is_current(expired: float | int | None) -> bool:
    """True when an ``expired`` value denotes a live (non-historical) version."""
    if expired is None:
        return True
    return int(expired) >= NEVER_EXPIRES


class TemporalConfig(BaseModel):
    """Tunables for temporal write strategy.

    Attributes:
        ttl_retain_seconds: How long historical versions are retained before
            TTL garbage collection (P5.5). Default 30 days.
        has_version_collection: Name of the shared version edge collection.
        smart_field: Optional column, such as a tenant, that starts every key
            (P5.8). When set, the value is read from each entity document and
            prefixed onto proxy/entity keys.
        exclude_collections: Collections treated as static reference data;
            excluded from TTL aging and (optionally) versioning.
    """

    ttl_retain_seconds: int = Field(default=30 * 24 * 60 * 60, ge=0)
    has_version_collection: str = "hasVersion"
    smart_field: str | None = None
    exclude_collections: set[str] = Field(default_factory=set)


class TemporalNaming:
    """Derives temporal collection names and document keys for a config."""

    def __init__(self, config: TemporalConfig | None = None) -> None:
        self.config = config or TemporalConfig()

    # ── Collection names ──────────────────────────────────────────────
    @staticmethod
    def proxy_in(entity_collection: str) -> str:
        return f"{entity_collection}ProxyIn"

    @staticmethod
    def proxy_out(entity_collection: str) -> str:
        return f"{entity_collection}ProxyOut"

    @property
    def has_version(self) -> str:
        return self.config.has_version_collection

    # ── Keys ──────────────────────────────────────────────────────────
    def proxy_key(self, base_key: str, document: dict | None = None) -> str:
        """Proxy key for a base document key: ``{shard:}{base_key}`` with a smart field.

        The first colon always ends the shard value, so no other row's key can look the
        same: one in the value is encoded, as is one in a key that gets no prefix.
        """
        field = self.config.smart_field
        if not field:
            return base_key
        value = (document or {}).get(field)
        if value is None or value == "":
            return base_key.replace(":", "%3A")
        return f"{sanitize_key_component(value).replace(':', '%3A')}:{base_key}"

    def entity_key(self, base_key: str, version: int, document: dict | None = None) -> str:
        """Versioned entity key: ``{shard:}{base_key}-{version}``."""
        return f"{self.proxy_key(base_key, document)}-{version}"
