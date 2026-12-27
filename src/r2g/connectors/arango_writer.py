"""ArangoDB HTTP API writer for streaming bulk imports.

Uses python-arango to batch-insert documents and edges
without writing intermediate files to disk.
"""

from __future__ import annotations

import time
from typing import Any, Mapping, Sequence, cast

from arango import ArangoClient
from arango.cursor import Cursor
from arango.database import StandardDatabase
from arango.exceptions import (
    ArangoServerError,
    ServerConnectionError,
)

from r2g.connectors.arango_client import open_client
from r2g.log import get_logger
from r2g.security import redact_connection_string, require_database

logger = get_logger(__name__)

RETRYABLE_HTTP_CODES = {408, 429, 500, 502, 503, 504}


class ImportBatchError(Exception):
    """Raised when an ``import_bulk`` call returns document-level errors."""

    def __init__(
        self,
        collection: str,
        error_count: int,
        total_count: int,
        details: list[str] | None = None,
    ) -> None:
        self.collection = collection
        self.error_count = error_count
        self.total_count = total_count
        self.details = details or []
        super().__init__(
            f"{error_count}/{total_count} documents failed to import "
            f"into '{collection}'"
        )


class ArangoWriter:
    """Connects to ArangoDB and bulk-imports documents via the HTTP API.

    Batch imports are retried with exponential backoff on transient
    server errors (408, 429, 5xx) and connection failures.
    """

    def __init__(
        self,
        endpoint: str = "http://localhost:8529",
        database: str | None = None,
        username: str = "root",
        password: str = "",
        max_retries: int = 3,
    ) -> None:
        self.endpoint = endpoint
        self.database_name = require_database(database)
        self.username = username
        self.password = password
        self.max_retries = max_retries
        self._client: ArangoClient | None = None
        self._db: StandardDatabase | None = None

    def ensure_database(self) -> None:
        """Create the target database if it does not already exist.

        Connects to the ``_system`` database with the same credentials to
        check for and, if necessary, create the target database. No-op when
        the target is ``_system`` itself (which always exists).
        """
        if self.database_name == "_system":
            return
        client = open_client(ArangoClient, self.endpoint, self.password)
        try:
            sys_db = client.db(
                "_system",
                username=self.username,
                password=self.password,
            )
            if not sys_db.has_database(self.database_name):
                sys_db.create_database(self.database_name)
                logger.info("arango_database_created", name=self.database_name)
        finally:
            client.close()

    def connect(self) -> StandardDatabase:
        self._client = open_client(ArangoClient, self.endpoint, self.password)
        self._db = self._client.db(
            self.database_name,
            username=self.username,
            password=self.password,
        )
        logger.info(
            "arango_connected",
            endpoint=redact_connection_string(self.endpoint),
            database=self.database_name,
        )
        return self._db

    @property
    def db(self) -> StandardDatabase:
        if self._db is None:
            return self.connect()
        return self._db

    def drop_collection(self, name: str) -> bool:
        """Drop a collection if it exists. Returns True if dropped."""
        if self.db.has_collection(name):
            self.db.delete_collection(name)
            logger.info("arango_collection_dropped", name=name)
            return True
        return False

    def ensure_collection(
        self, name: str, edge: bool = False
    ) -> None:
        if not self.db.has_collection(name):
            self.db.create_collection(name, edge=edge)
            logger.info("arango_collection_created", name=name, edge=edge)

    @staticmethod
    def _is_retryable(exc: Exception) -> bool:
        if isinstance(exc, (ServerConnectionError, ConnectionError, OSError)):
            return True
        if isinstance(exc, ArangoServerError):
            return getattr(exc, "http_code", 0) in RETRYABLE_HTTP_CODES
        return False

    def import_batch(
        self,
        collection_name: str,
        documents: Sequence[dict[str, Any]],
        on_duplicate: str = "replace",
    ) -> dict[str, int]:
        """Bulk-import a batch of documents into a collection.

        Retries up to ``max_retries`` times on transient server errors
        with exponential backoff (1s, 2s, 4s, ...).

        Returns a dict with keys 'created', 'errors', 'empty', 'updated', 'ignored'.

        Raises :class:`ImportBatchError` if the result contains document-level
        errors (``errors > 0``), wrapping the details from ArangoDB.
        """
        if not documents:
            return {"created": 0, "errors": 0, "empty": 0, "updated": 0, "ignored": 0}

        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                coll = self.db.collection(collection_name)
                # cast: the sync database returns the result dict directly
                # (python-arango's Result union covers async/batch execution).
                result = cast(
                    "dict[str, Any]",
                    coll.import_bulk(
                        documents,
                        on_duplicate=on_duplicate,
                        halt_on_error=False,
                        details=True,
                    ),
                )
                error_count = result.get("errors", 0)
                logger.debug(
                    "arango_batch_imported",
                    collection=collection_name,
                    count=len(documents),
                    created=result.get("created", 0),
                    errors=error_count,
                )
                if error_count > 0:
                    details = result.get("details", [])
                    raise ImportBatchError(
                        collection=collection_name,
                        error_count=error_count,
                        total_count=len(documents),
                        details=details,
                    )
                return result
            except ImportBatchError:
                raise
            except Exception as exc:
                last_exc = exc
                if attempt < self.max_retries and self._is_retryable(exc):
                    wait = 2**attempt
                    logger.warning(
                        "arango_batch_retry",
                        collection=collection_name,
                        attempt=attempt + 1,
                        wait_seconds=wait,
                        error=str(exc),
                    )
                    time.sleep(wait)
                else:
                    raise
        raise last_exc  # type: ignore[misc]

    def insert_document(
        self,
        collection_name: str,
        document: dict[str, Any],
    ) -> dict[str, Any]:
        """Insert a single document. Retries on transient errors."""
        return self._insert_with_retry(collection_name, document)

    def replace_document(
        self,
        collection_name: str,
        document: dict[str, Any],
        *,
        keep_fields: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Replace a single document (by _key). Retries on transient errors.

        *keep_fields* are fields *document* does not have: the stored values stay.

        Raises when no document has that key, as python-arango's replace does
        (ERR 1202, "document not found"), and returns the same metadata.

        The key travels in an AQL bind variable, not the URL. This works around
        python-arango putting the key into the URL path unescaped, which the
        server then decodes: a key holding a percent-escape, as
        :func:`r2g.keys.sanitize_key_component` writes for a space, ``/`` or
        any non-ASCII character, names a different document there
        (r2g-arango#103; python-arango#100, arangodb/arangodb#5885).
        """
        returning = "RETURN { _id: NEW._id, _key: NEW._key, _rev: NEW._rev, _old_rev: OLD._rev }"
        rows: list[Any] = []
        if keep_fields:
            rows = self._aql_with_retry(
                "FOR d IN @@c FILTER d._key == @doc._key "
                f"REPLACE d WITH MERGE(KEEP(d, @keep), @doc) IN @@c {returning}",
                {"@c": collection_name, "doc": document, "keep": list(keep_fields)},
                "replace",
                collection_name,
            )
        if not rows:  # with nothing to keep it from, this raises ERR 1202
            rows = self._aql_with_retry(
                f"REPLACE @doc IN @@c {returning}",
                {"@c": collection_name, "doc": document},
                "replace",
                collection_name,
            )
        logger.debug("arango_doc_replace", collection=collection_name,
                     key=document.get("_key"))
        return cast("dict[str, Any]", rows[0])

    def get_document(
        self,
        collection_name: str,
        key: str,
    ) -> dict[str, Any] | None:
        """Return the document with this key, or None if there is none.

        Read through AQL with the key in a bind variable, for the reason
        :meth:`replace_document` gives.
        """
        rows = self._aql_with_retry(
            "FOR d IN @@c FILTER d._key == @key LIMIT 1 RETURN d",
            {"@c": collection_name, "key": key},
            "get",
            collection_name,
        )
        return cast("dict[str, Any]", rows[0]) if rows else None

    def edge_keys_from(
        self,
        collection_name: str,
        from_ref: str,
        *,
        keep: Sequence[str] = (),
        match: Mapping[str, str] | None = None,
    ) -> list[str]:
        """The keys of the edges whose ``_from`` is *from_ref* and whose fields equal
        *match*, except those in *keep*. The edge index answers it."""
        return cast("list[str]", self._aql_with_retry(
            "FOR e IN @@c FILTER e._from == @from AND e._key NOT IN @keep "
            "FILTER MATCHES(e, @match) RETURN e._key",
            {"@c": collection_name, "from": from_ref, "keep": list(keep),
             "match": dict(match or {})},
            "edge_keys_from",
            collection_name,
        ))

    def delete_document(
        self,
        collection_name: str,
        key: str,
    ) -> bool:
        """Delete a single document by _key.

        Returns True if a document was deleted and False if none had that key.
        Deletes through :meth:`delete_keys`, so the key travels in a bind
        variable, for the reason :meth:`replace_document` gives.
        """
        deleted = self.delete_keys(collection_name, [key]) > 0
        logger.debug("arango_doc_deleted", collection=collection_name, key=key,
                     deleted=deleted)
        return deleted

    def delete_keys(self, collection_name: str, keys: Sequence[str]) -> int:
        """Delete the documents with these keys, ignoring any that are missing.

        Returns how many were deleted. Retries on transient errors; deleting is
        idempotent, so a retry after a partial success is harmless.
        """
        if not keys:
            return 0
        rows = self._aql_with_retry(
            "FOR k IN @keys REMOVE k IN @@c OPTIONS { ignoreErrors: true } "
            "RETURN OLD._key",
            {"@c": collection_name, "keys": list(keys)},
            "delete_keys",
            collection_name,
        )
        deleted = sum(1 for k in rows if k is not None)
        logger.debug("arango_keys_deleted", collection=collection_name,
                     requested=len(keys), deleted=deleted)
        return deleted

    def _aql_with_retry(
        self,
        query: str,
        bind_vars: dict[str, Any],
        op: str,
        collection_name: str,
    ) -> list[Any]:
        """Run one AQL statement and return its results, retrying transient errors."""
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                cursor = self.db.aql.execute(query, bind_vars=bind_vars)
                return list(cast("Cursor", cursor))
            except Exception as exc:
                last_exc = exc
                if attempt < self.max_retries and self._is_retryable(exc):
                    wait = 2**attempt
                    logger.warning(f"arango_{op}_retry", collection=collection_name,
                                   attempt=attempt + 1, wait_seconds=wait)
                    time.sleep(wait)
                else:
                    raise
        raise last_exc  # type: ignore[misc]

    def _insert_with_retry(
        self,
        collection_name: str,
        document: dict[str, Any],
    ) -> dict[str, Any]:
        """Insert a single document, retrying transient errors.

        Insert sends the key in the request body, so it reaches any key; replace
        and delete go through AQL instead (see :meth:`replace_document`).
        """
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                coll = self.db.collection(collection_name)
                result = coll.insert(document, overwrite=False, silent=False)
                logger.debug(
                    "arango_doc_insert",
                    collection=collection_name,
                    key=document.get("_key"),
                )
                return result  # type: ignore[return-value]
            except Exception as exc:
                last_exc = exc
                if attempt < self.max_retries and self._is_retryable(exc):
                    wait = 2**attempt
                    logger.warning(
                        "arango_insert_retry",
                        collection=collection_name,
                        attempt=attempt + 1,
                        wait_seconds=wait,
                    )
                    time.sleep(wait)
                else:
                    raise
        raise last_exc  # type: ignore[misc]

    def apply_delta(
        self,
        delta: Any,
    ) -> None:
        """Apply a single ArangoDelta to ArangoDB.

        Dispatches to insert_document, replace_document, or delete_document
        based on the delta's operation field.
        """
        from r2g.cdc.models import ArangoOperation

        self.ensure_collection(delta.collection, edge=delta.is_edge)

        if delta.operation == ArangoOperation.INSERT:
            self.insert_document(delta.collection, delta.document)
        elif delta.operation == ArangoOperation.REPLACE:
            self.replace_document(delta.collection, delta.document, keep_fields=delta.keep_fields)
        elif delta.operation == ArangoOperation.DELETE:
            if delta.effective_key:
                self.delete_document(delta.collection, delta.effective_key)

    def execute_aql(
        self,
        query: str,
        bind_vars: dict[str, Any] | None = None,
    ) -> list[Any]:
        """Execute a read-only AQL query and return all results as a list.

        Used by the streaming pipeline to delegate per-row field expressions
        that fall outside the local evaluator's subset (P5c.1.5).
        """
        cursor = self.db.aql.execute(query, bind_vars=bind_vars or {})
        return list(cast("Cursor", cursor))

    def named_graph_edge_definitions(self, graph_name: str) -> list[dict[str, Any]] | None:
        """The named graph's edge definitions, or ``None`` when it does not exist."""
        if not self.db.has_graph(graph_name):
            return None
        # cast: the sync database returns the list directly (see _should_skip_collection).
        return list(cast(list[dict[str, Any]], self.db.graph(graph_name).edge_definitions()))

    def drop_named_graph(self, graph_name: str) -> bool:
        """Drop a named graph definition, keeping its collections intact.

        Returns True if a graph was dropped. This must run *before* dropping
        any vertex/edge collections that belong to it: ArangoDB refuses to
        delete a collection while it is part of a graph (ERR 1942).
        """
        if self.db.has_graph(graph_name):
            self.db.delete_graph(graph_name, drop_collections=False)
            logger.info("arango_graph_dropped", name=graph_name)
            return True
        return False

    def ensure_indexes(
        self,
        collection: str,
        specs: list[dict[str, Any]],
        *,
        edge: bool = False,
    ) -> None:
        """Create the given indexes on ``collection``, idempotently.

        The collection is ensured first, and an edge collection **must** be
        created with ``edge=True``: creating it as a document collection
        succeeds quietly, then ``create_graph`` fails with ERR 1944 and
        traversals return nothing — a failure that surfaces far from its cause.

        Named specs make re-provisioning a no-op: ArangoDB returns the existing
        index when one with the same definition is already present.
        """
        self.ensure_collection(collection, edge=edge)
        coll = self.db.collection(collection)
        if edge:
            # An array-expansion field on an EDGE collection makes traversals
            # return each edge once per element — inflated counts, no error.
            # Warn rather than refuse: it is a legitimate choice for the
            # pattern-match access path, and the caller may have opted in.
            for spec in specs:
                expanded = [f for f in spec.get("fields", []) if "[*]" in f]
                if expanded:
                    logger.warning(
                        "arango_edge_array_index",
                        collection=collection,
                        name=spec.get("name"),
                        fields=expanded,
                        hint=(
                            "array-expansion index on an edge collection: "
                            "traversals will return each edge once per element. "
                            "Intended for pattern-match queries only."
                        ),
                    )
        for spec in specs:
            try:
                coll.add_index(spec)
                logger.info(
                    "arango_index_ensured",
                    collection=collection,
                    name=spec.get("name"),
                    fields=spec.get("fields"),
                )
            except Exception as err:  # noqa: BLE001 — surfaced, never silent
                logger.warning(
                    "arango_index_failed",
                    collection=collection,
                    name=spec.get("name"),
                    fields=spec.get("fields"),
                    error=str(err),
                )
                raise

    def create_named_graph(
        self,
        graph_name: str,
        edge_definitions: list[dict[str, Any]],
    ) -> None:
        """Create a named graph with the given edge definitions.

        Each edge_definition dict should have keys:
          edge_collection, from_vertex_collections, to_vertex_collections
        """
        self.drop_named_graph(graph_name)
        self.db.create_graph(graph_name, edge_definitions=edge_definitions)
        logger.info("arango_graph_created", name=graph_name)

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None
            self._db = None
