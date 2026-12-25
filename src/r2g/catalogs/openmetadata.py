"""OpenMetadata catalog provider (PRD Phase 8a).

Talks to the OpenMetadata REST API directly with ``httpx`` rather than the
heavyweight ``openmetadata-ingestion`` SDK: the backend is REST, the calls we
need are simple reads, and a thin client is trivial to mock in tests and pulls
no large transitive dependency tree.

Hierarchy (relational): ``databaseService → database → databaseSchema → table``.
Messaging: ``messagingService → topic`` (Kafka). The provider maps an
OpenMetadata ``serviceType`` to an r2g ``source_type`` and resolves a selected
database / schema / topic into a connectable :class:`~r2g.catalogs.base.ResolvedSource`.

Credentials are intentionally NOT read from the catalog (OpenMetadata encrypts
them on read). ``resolve_source`` emits ``$R2G_DB_USER`` / ``$R2G_DB_PASSWORD``
placeholders that r2g resolves from the environment at connect time, once both are
listed in ``R2G_ENV_REFS``.
"""

from __future__ import annotations

from typing import Any, Optional

from r2g.catalogs.base import (
    ASSET_DATABASE,
    ASSET_SCHEMA,
    ASSET_SERVICE,
    ASSET_TABLE,
    ASSET_TOPIC,
    CatalogAsset,
    ResolvedSource,
)
from r2g.log import get_logger
from r2g.security import connection_error, header_secret, secrets_in, without_userinfo
from r2g.types import Classification

logger = get_logger(__name__)

# Field selector requesting per-column tags + table owners (PRD Phase 9a).
_TABLE_GOVERNANCE_FIELDS = "columns,tags,owners"


def _split_tags(tag_objs: Any) -> tuple[list[str], list[str], Optional[str]]:
    """Split OpenMetadata tag objects into (classification tags, glossary terms, tier FQN).

    OpenMetadata represents glossary terms as tags with ``source == "Glossary"``
    and confidentiality tiers as mutually-exclusive tags under the ``Tier.*``
    classification. Everything else is a plain classification tag.
    """
    tags: list[str] = []
    glossary: list[str] = []
    tier: Optional[str] = None
    for t in tag_objs or []:
        fqn = t.get("tagFQN") or ""
        if not fqn:
            continue
        source = (t.get("source") or "").lower()
        if source == "glossary":
            glossary.append(fqn)
        elif fqn.lower().startswith("tier."):
            if tier is None:
                tier = fqn
        else:
            tags.append(fqn)
    return tags, glossary, tier


def _classification_from_tags(tag_objs: Any) -> Classification:
    tags, glossary, tier = _split_tags(tag_objs)
    return Classification(tags=tags, tier=tier, glossary_terms=glossary, source="catalog")


def _owners_of(entity: dict[str, Any]) -> list[str]:
    """Extract owner display names from an entity (handles list + legacy single)."""
    out: list[str] = []
    owners = entity.get("owners")
    if isinstance(owners, list):
        for o in owners:
            if isinstance(o, dict):
                name = o.get("displayName") or o.get("name")
                if name:
                    out.append(str(name))
    owner = entity.get("owner")
    if isinstance(owner, dict):
        name = owner.get("displayName") or owner.get("name")
        if name:
            out.append(str(name))
    return out


# Page size of list calls; every page is read (``paging.after``).
_PAGE_LIMIT = 1000


def _more_restrictive_tier(a: Optional[str], b: Optional[str]) -> Optional[str]:
    """Of two tier FQNs, the one at the higher sensitivity level (``a`` on a tie)."""
    from r2g.classification import sensitivity_rank, tier_of

    if a is None or b is None:
        return a or b
    rank = {t: sensitivity_rank(tier_of(Classification(tier=t))) for t in (a, b)}
    return b if rank[b] > rank[a] else a

def _column_classifications(entity: dict[str, Any]) -> dict[str, Classification]:
    """Per-column classifications from a table entity's ``columns`` field."""
    out: dict[str, Classification] = {}
    for col in entity.get("columns") or []:
        name = col.get("name")
        if not name:
            continue
        clf = _classification_from_tags(col.get("tags"))
        if not clf.is_empty:
            out[str(name)] = clf
    return out

# OpenMetadata serviceType (lower-cased) -> r2g source_type.
_SERVICETYPE_TO_R2G: dict[str, str] = {
    "postgres": "postgresql",
    "postgresql": "postgresql",
    "mysql": "mysql",
    "mariadb": "mysql",
    "mssql": "sqlserver",
    "sqlserver": "sqlserver",
    "snowflake": "snowflake",
    "kafka": "kafka",
    "redpanda": "kafka",
}

_DEFAULT_PORT: dict[str, int] = {
    "postgresql": 5432,
    "mysql": 3306,
    "sqlserver": 1433,
}


def _load_httpx() -> Any:
    try:
        import httpx
    except ImportError as err:
        raise ImportError(
            "OpenMetadata catalog support requires httpx. "
            "Install with: pip install 'r2g-arango[openmetadata]'"
        ) from err
    return httpx


def _api_base(endpoint: str) -> str:
    """Normalize a configured endpoint to the ``…/api/v1`` REST base."""
    root = endpoint.rstrip("/")
    for suffix in ("/api/v1", "/api"):
        if root.endswith(suffix):
            root = root[: -len(suffix)]
    return f"{root}/api/v1"


def _split_host_port(host_port: str, default_port: int | None) -> tuple[str, int | None]:
    if not host_port:
        return "", default_port
    if ":" in host_port:
        host, _, port = host_port.rpartition(":")
        try:
            return host, int(port)
        except ValueError:
            return host_port, default_port
    return host_port, default_port


class OpenMetadataProvider:
    """Read-only OpenMetadata discovery provider."""

    provider_type = "openmetadata"

    def __init__(
        self,
        endpoint: str,
        *,
        name: str = "openmetadata",
        token: str | None = None,
        params: dict[str, Any] | None = None,
    ) -> None:
        self.endpoint = endpoint
        self.name = name
        self.token = token
        self.params = params or {}
        self._api = _api_base(endpoint)
        self._client: Any = None

    # ── HTTP seam (mocked in unit tests) ────────────────────────────────

    def _http(self) -> Any:
        if self._client is None:
            httpx = _load_httpx()
            token = header_secret(self.token, "the catalog's token")
            headers = {"Authorization": f"Bearer {token}"} if token else {}
            # httpx logs the URL of every request, so an endpoint's user:pass@ goes beside it.
            base_url, auth = without_userinfo(self._api)
            self._client = httpx.Client(
                base_url=base_url, headers=headers, auth=auth, timeout=30.0
            )
        return self._client

    def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """GET ``path`` (relative to the API base) and return parsed JSON."""
        try:
            resp = self._http().get(path, params=params or {})
            resp.raise_for_status()
            return resp.json()
        except ImportError:
            raise
        except Exception as err:
            raise connection_error(
                "OpenMetadata request failed", err,
                secrets_in(self.endpoint, {"token": self.token or ""}),
            ) from None

    def _get_all(self, path: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        """Every entity of a list endpoint, following ``paging.after`` past the first page."""
        out: list[dict[str, Any]] = []
        page = {**params, "limit": _PAGE_LIMIT}
        seen: set[str] = set()
        while True:
            data = self._get(path, page)
            out.extend(data.get("data", []))
            after = (data.get("paging") or {}).get("after")
            if not after:
                return out
            if after in seen:  # a cursor that repeats would never end; fail, don't truncate
                raise RuntimeError(f"OpenMetadata {path} repeated page cursor {after!r}")
            seen.add(after)
            page = {**page, "after": after}

    def close(self) -> None:
        if self._client is not None:
            try:
                self._client.close()
            except Exception:  # noqa: BLE001
                pass
            self._client = None

    def __enter__(self) -> "OpenMetadataProvider":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    # ── Asset construction helpers ──────────────────────────────────────

    def _service_asset(self, entity: dict[str, Any], *, messaging: bool) -> CatalogAsset:
        stype = (entity.get("serviceType") or "").lower()
        r2g_type = _SERVICETYPE_TO_R2G.get(stype)
        config = (entity.get("connection") or {}).get("config") or {}
        hint: dict[str, Any] = {"serviceType": entity.get("serviceType")}
        if messaging:
            if config.get("bootstrapServers"):
                hint["bootstrapServers"] = config["bootstrapServers"]
            if config.get("schemaRegistryURL"):
                hint["schemaRegistryURL"] = config["schemaRegistryURL"]
        else:
            if config.get("hostPort"):
                hint["hostPort"] = config["hostPort"]
            if config.get("account"):
                hint["account"] = config["account"]
        return CatalogAsset(
            provider=self.name,
            provider_type=self.provider_type,
            fqn=entity.get("fullyQualifiedName") or entity.get("name", ""),
            kind=ASSET_SERVICE,
            name=entity.get("name", ""),
            source_type=r2g_type,
            connection_hint=hint,
        )

    def _child_asset(
        self,
        entity: dict[str, Any],
        kind: str,
        parent: CatalogAsset,
        *,
        hint_updates: dict[str, Any] | None = None,
    ) -> CatalogAsset:
        hint = dict(parent.connection_hint)
        if hint_updates:
            hint.update(hint_updates)
        return CatalogAsset(
            provider=self.name,
            provider_type=self.provider_type,
            fqn=entity.get("fullyQualifiedName") or entity.get("name", ""),
            kind=kind,
            name=entity.get("name", ""),
            source_type=parent.source_type,
            parent_fqn=parent.fqn,
            connection_hint=hint,
            tags=[t.get("tagFQN", "") for t in (entity.get("tags") or []) if t.get("tagFQN")],
        )

    # ── Discovery ───────────────────────────────────────────────────────

    def list_data_sources(self) -> list[CatalogAsset]:
        assets: list[CatalogAsset] = []
        for e in self._get_all("/services/databaseServices", {"fields": "connection"}):
            assets.append(self._service_asset(e, messaging=False))
        for e in self._get_all("/services/messagingServices", {"fields": "connection"}):
            assets.append(self._service_asset(e, messaging=True))
        return assets

    def list_children(self, asset: CatalogAsset) -> list[CatalogAsset]:
        out: list[CatalogAsset] = []
        if asset.kind == ASSET_SERVICE and asset.source_type == "kafka":
            for e in self._get_all("/topics", {"service": asset.fqn}):
                out.append(self._child_asset(e, ASSET_TOPIC, asset))
        elif asset.kind == ASSET_SERVICE:
            for e in self._get_all("/databases", {"service": asset.fqn}):
                out.append(
                    self._child_asset(
                        e, ASSET_DATABASE, asset, hint_updates={"database": e.get("name", "")}
                    )
                )
        elif asset.kind == ASSET_DATABASE:
            for e in self._get_all("/databaseSchemas", {"database": asset.fqn}):
                out.append(
                    self._child_asset(
                        e, ASSET_SCHEMA, asset, hint_updates={"schema": e.get("name", "")}
                    )
                )
        elif asset.kind == ASSET_SCHEMA:
            for e in self._get_all("/tables", {"databaseSchema": asset.fqn}):
                out.append(self._child_asset(e, ASSET_TABLE, asset))
        return out

    def search(self, query: str, *, limit: int = 50) -> list[CatalogAsset]:
        data = self._get(
            "/search/query",
            {"q": query, "index": "table_search_index", "size": limit},
        )
        hits = (data.get("hits") or {}).get("hits", [])
        out: list[CatalogAsset] = []
        for h in hits:
            src = h.get("_source") or {}
            stype = (
                src.get("serviceType") or (src.get("service") or {}).get("serviceType") or ""
            ).lower()
            out.append(
                CatalogAsset(
                    provider=self.name,
                    provider_type=self.provider_type,
                    fqn=src.get("fullyQualifiedName", ""),
                    kind=ASSET_TABLE,
                    name=src.get("name", ""),
                    source_type=_SERVICETYPE_TO_R2G.get(stype),
                    connection_hint={
                        "service": (src.get("service") or {}).get("name"),
                        "database": (src.get("database") or {}).get("name"),
                        "schema": (src.get("databaseSchema") or {}).get("name"),
                    },
                )
            )
        return out

    # ── Discover-then-connect bridge ────────────────────────────────────

    def _fetch_service_config(self, service_name: str, *, messaging: bool) -> dict[str, Any]:
        kind = "messagingServices" if messaging else "databaseServices"
        entity = self._get(f"/services/{kind}/name/{service_name}", {"fields": "connection"})
        return (entity.get("connection") or {}).get("config") or {}

    def _service_name(self, asset: CatalogAsset) -> str:
        svc = asset.connection_hint.get("service")
        if svc:
            return str(svc)
        # Fall back to the first FQN segment (common case: dot-free names).
        return asset.fqn.split(".")[0] if asset.fqn else ""

    def resolve_source(self, asset: CatalogAsset) -> ResolvedSource:
        if asset.source_type == "kafka":
            return self._resolve_kafka(asset)
        return self._resolve_relational(asset)

    def _resolve_relational(self, asset: CatalogAsset) -> ResolvedSource:
        r2g_type = asset.source_type
        if r2g_type not in ("postgresql", "mysql", "sqlserver", "snowflake"):
            raise ValueError(
                f"Cannot resolve asset '{asset.fqn}' to a relational source "
                f"(unsupported or unknown source_type {r2g_type!r})."
            )
        config = self._fetch_service_config(self._service_name(asset), messaging=False)

        database = asset.connection_hint.get("database")
        schema = asset.connection_hint.get("schema")
        if asset.kind == ASSET_DATABASE:
            database = asset.name
        notes = (
            "Credentials are not read from the catalog; set $R2G_DB_USER / "
            "$R2G_DB_PASSWORD and list both in R2G_ENV_REFS (or edit the connection string)."
        )
        complete, capture_error = True, None
        try:
            classifications = self._capture_relational_classifications(asset)
        except Exception as err:  # noqa: BLE001 — the caller decides; resolving still succeeds
            logger.warning(
                "openmetadata_capture_classifications_failed", fqn=asset.fqn, error=str(err)
            )
            classifications, complete, capture_error = {}, False, str(err)

        if r2g_type == "snowflake":
            account = config.get("account") or config.get("hostPort") or ""
            conn = f"snowflake://$R2G_DB_USER:$R2G_DB_PASSWORD@{account}/{database or ''}"
            return ResolvedSource(
                source_type=r2g_type,
                connection_string=conn,
                schema_name=schema,
                notes=notes,
                column_classifications=classifications,
                classifications_complete=complete,
                classifications_error=capture_error,
                owners=asset.owners,
                tier=asset.tier,
            )

        host, port = _split_host_port(
            config.get("hostPort", ""), _DEFAULT_PORT.get(r2g_type)
        )
        scheme = {"postgresql": "postgresql", "mysql": "mysql", "sqlserver": "mssql"}[r2g_type]
        hostspec = f"{host}:{port}" if port else host
        conn = f"{scheme}://$R2G_DB_USER:$R2G_DB_PASSWORD@{hostspec}/{database or ''}"
        return ResolvedSource(
            source_type=r2g_type,
            connection_string=conn,
            schema_name=schema,
            notes=notes,
            column_classifications=classifications,
            classifications_complete=complete,
            classifications_error=capture_error,
            owners=asset.owners,
            tier=asset.tier,
        )

    def _capture_relational_classifications(
        self, asset: CatalogAsset
    ) -> dict[str, dict[str, Classification]]:
        """Capture ``table → column → Classification`` for a relational asset.

        For a table asset this is just that table's columns; for a schema or
        database asset we list its tables (one paginated call) requesting column
        tags. A failure raises; the caller records the capture as incomplete.
        """
        if asset.kind == ASSET_TABLE:
            if asset.column_classifications:
                return {asset.name: dict(asset.column_classifications)}
            # Not get_asset: it swallows a failed read, which would pass for "nothing tagged".
            entity = self._get(f"/tables/name/{asset.fqn}", {"fields": _TABLE_GOVERNANCE_FIELDS})
            cols = _column_classifications(entity)
            return {asset.name: cols} if cols else {}
        params: dict[str, Any]
        if asset.kind == ASSET_SCHEMA:
            params = {"databaseSchema": asset.fqn}
        elif asset.kind == ASSET_DATABASE:
            params = {"database": asset.fqn}
        else:
            return {}
        params["fields"] = _TABLE_GOVERNANCE_FIELDS
        out: dict[str, dict[str, Classification]] = {}
        for entity in self._get_all("/tables", params):
            name = entity.get("name")
            if not name:
                continue
            cols = _column_classifications(entity)
            # Two schemas of one database can hold tables of the same name, and the map is
            # keyed by bare name: merge their tags so neither table's columns read as public.
            for col, cls in cols.items():
                held = out.setdefault(str(name), {}).get(col)
                out[str(name)][col] = cls if held is None else held.model_copy(update={
                    "tags": list(dict.fromkeys([*held.tags, *cls.tags])),
                    "glossary_terms": list(
                        dict.fromkeys([*held.glossary_terms, *cls.glossary_terms])
                    ),
                    "tier": _more_restrictive_tier(held.tier, cls.tier),
                })
        return out

    def _resolve_kafka(self, asset: CatalogAsset) -> ResolvedSource:
        config = self._fetch_service_config(self._service_name(asset), messaging=True)
        brokers = (
            asset.connection_hint.get("bootstrapServers")
            or config.get("bootstrapServers")
            or ""
        )
        params: dict[str, Any] = {}
        if asset.kind == ASSET_TOPIC:
            params["topic"] = asset.name
        registry = asset.connection_hint.get("schemaRegistryURL") or config.get(
            "schemaRegistryURL"
        )
        if registry:
            params["schema_registry_url"] = registry
        return ResolvedSource(
            source_type="kafka",
            connection_string=brokers,
            source_params=params,
            notes="Kafka brokers resolved from the catalog; set credentials/SASL via env if needed.",
        )

    def get_asset(self, fqn: str) -> Optional[CatalogAsset]:
        """Fetch a single asset by FQN, inferring its kind from segment count.

        Used by ``catalog import-source`` which takes an FQN string. Quoted
        FQN segments containing dots are not handled in V1 (dot-free names are
        the common case).
        """
        segments = [s for s in fqn.split(".") if s]
        n = len(segments)
        try:
            if n <= 1:
                entity = self._try_service(fqn)
                if entity is None:
                    return None
                messaging = (entity.get("serviceType") or "").lower() in ("kafka", "redpanda")
                return self._service_asset(entity, messaging=messaging)
            if n == 2:
                entity = self._get(f"/databases/name/{fqn}", {"fields": "tags,owners"})
                return self._asset_from_entity(entity, ASSET_DATABASE)
            if n == 3:
                entity = self._get(f"/databaseSchemas/name/{fqn}", {"fields": "tags,owners"})
                return self._asset_from_entity(entity, ASSET_SCHEMA)
            entity = self._get(f"/tables/name/{fqn}", {"fields": _TABLE_GOVERNANCE_FIELDS})
            return self._asset_from_entity(entity, ASSET_TABLE)
        except Exception as err:  # noqa: BLE001
            logger.warning("openmetadata_get_asset_failed", fqn=fqn, error=str(err))
            return None

    def _try_service(self, name: str) -> Optional[dict[str, Any]]:
        for kind in ("databaseServices", "messagingServices"):
            try:
                return self._get(f"/services/{kind}/name/{name}", {"fields": "connection"})
            except Exception:  # noqa: BLE001
                continue
        return None

    def _asset_from_entity(self, entity: dict[str, Any], kind: str) -> CatalogAsset:
        """Build an asset from a database/schema/table entity using its
        reference fields (service / database / schema names), avoiding fragile
        FQN string-splitting."""
        service_ref = entity.get("service") or {}
        db_ref = entity.get("database") or {}
        schema_ref = entity.get("databaseSchema") or {}
        # database/schema/table entities carry serviceType at the top level;
        # the service reference's `type` is just "databaseService".
        stype = (entity.get("serviceType") or "").lower()
        hint: dict[str, Any] = {"service": service_ref.get("name")}
        if kind == ASSET_DATABASE:
            hint["database"] = entity.get("name")
        if kind in (ASSET_SCHEMA, ASSET_TABLE):
            hint["database"] = db_ref.get("name")
        if kind == ASSET_SCHEMA:
            hint["schema"] = entity.get("name")
        if kind == ASSET_TABLE:
            hint["schema"] = schema_ref.get("name")
        _, _, tier = _split_tags(entity.get("tags"))
        return CatalogAsset(
            provider=self.name,
            provider_type=self.provider_type,
            fqn=entity.get("fullyQualifiedName") or entity.get("name", ""),
            kind=kind,
            name=entity.get("name", ""),
            source_type=_SERVICETYPE_TO_R2G.get(stype),
            connection_hint=hint,
            tags=[t.get("tagFQN", "") for t in (entity.get("tags") or []) if t.get("tagFQN")],
            owners=_owners_of(entity),
            tier=tier,
            column_classifications=(
                _column_classifications(entity) if kind == ASSET_TABLE else {}
            ),
        )


__all__ = ["OpenMetadataProvider"]
