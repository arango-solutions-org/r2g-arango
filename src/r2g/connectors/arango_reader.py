"""ArangoDB schema introspection for target graph discovery."""

from __future__ import annotations

from typing import Any, cast

from arango import ArangoClient
from arango.database import StandardDatabase

from r2g.connectors.arango_client import open_client
from r2g.log import get_logger
from r2g.security import require_database

logger = get_logger(__name__)


class ArangoIntrospector:
    """Connects to ArangoDB and discovers the existing schema."""

    def __init__(
        self,
        endpoint: str = "http://localhost:8529",
        database: str | None = None,
        username: str = "root",
        password: str = "",
    ) -> None:
        self.endpoint = endpoint
        self.database_name = require_database(database)
        self.username = username
        self.password = password

    def introspect(self) -> dict[str, Any]:
        """Return the full graph schema of the target database.

        Returns a dict with:
        - document_collections: list of {name, count, properties: list[str]}
        - edge_collections: list of {name, count, properties: list[str]}
        - graphs: list of {name, edge_definitions}
        """
        client = open_client(ArangoClient, self.endpoint, self.password)
        db = client.db(self.database_name, username=self.username, password=self.password)
        try:
            return self._build_schema(db)
        finally:
            client.close()

    def _build_schema(self, db: StandardDatabase) -> dict[str, Any]:
        """Build schema by inspecting all collections and graphs."""
        doc_collections: list[dict[str, Any]] = []
        edge_collections: list[dict[str, Any]] = []

        # casts below: the sync database returns results directly
        # (python-arango's Result union covers async/batch execution).
        for coll_info in cast("list[dict[str, Any]]", db.collections()):
            if coll_info["system"]:
                continue
            name = coll_info["name"]
            is_edge = coll_info["type"] == 3
            coll = db.collection(name)
            count = coll.count()

            properties = self._sample_properties(coll)

            entry: dict[str, Any] = {
                "name": name,
                "count": count,
                "properties": properties,
            }

            if is_edge:
                edge_collections.append(entry)
            else:
                doc_collections.append(entry)

        graphs: list[dict[str, Any]] = []
        for graph in cast("list[dict[str, Any]]", db.graphs()):
            graph_name = graph["name"]
            g = db.graph(graph_name)
            edge_defs = []
            for ed in cast("list[dict[str, Any]]", g.edge_definitions()):
                edge_defs.append({
                    "edge_collection": ed["edge_collection"],
                    "from_vertex_collections": ed["from_vertex_collections"],
                    "to_vertex_collections": ed["to_vertex_collections"],
                })
            graphs.append({"name": graph_name, "edge_definitions": edge_defs})

        return {
            "document_collections": doc_collections,
            "edge_collections": edge_collections,
            "graphs": graphs,
        }

    @staticmethod
    def _sample_properties(coll: Any, limit: int = 5) -> list[str]:
        """Sample documents to discover property names (excluding system attrs)."""
        try:
            cursor = coll.find({}, limit=limit)
            props: set[str] = set()
            for doc in cursor:
                for key in doc:
                    if not key.startswith("_"):
                        props.add(key)
            return sorted(props)
        except Exception:
            logger.debug("sample_properties_failed", collection=coll.name)
            return []
