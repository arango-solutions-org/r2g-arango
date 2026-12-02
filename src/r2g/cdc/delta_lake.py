"""Read Delta Lake tables for change capture: a snapshot, then their change data feed.

First slice of Delta Lake change capture (r2g-arango#145, PRD P6.19): the reader and
its contract, with no loader wired to it yet. A change-capture source snapshots a
table once at its latest version, then reads only the commits after the version it
last applied, from the table's change data feed.

:class:`DeltaTableReader` is the contract the listener will use, so a second backend
(Databricks SQL, ``table_changes()``) can implement it and pass the same tests.
:class:`DeltaRsReader` implements it with delta-rs (``deltalake``), on a local path or
any URI delta-rs opens (``s3://``, ``abfss://``, ``gs://``) given ``storage_options``.

What the backend must guarantee, because delta-rs alone does not:

* **Changes come in commit order, deletes first within a commit.** delta-rs returns a
  range's changes in no particular order, and an overwrite both deletes and re-inserts
  a key in one commit; applying that insert before its delete would lose the row. The
  reader reads one version at a time and orders each commit's rows ``delete``,
  ``update_preimage``, ``update_postimage``, ``insert``.
* **A version without the feed is refused, not read.** For a version written while
  ``delta.enableChangeDataFeed`` was off, delta-rs returns that commit's added rows as
  inserts and nothing for its updates or deletes, with no error. The reader checks the
  property at every version it reads and raises :class:`ChangeFeedUnavailable`.
* **A range past the latest version is refused.** delta-rs silently accepts an end
  beyond the table's latest version.
* **History that is gone is refused.** After ``VACUUM`` the change files are missing,
  and delta-rs reports it only when the rows are read, as an Arrow error.

Row values are plain Python values as pyarrow gives them (``int``, ``str``,
``Decimal``, ``datetime``, ``date``, ``bytes``, ``list``, ``dict``, ``None``); the
change-feed metadata columns are removed from each row. Commit times are
timezone-aware UTC.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Protocol, Tuple

from r2g.log import get_logger

logger = get_logger(__name__)

#: The table property that turns on the change data feed.
CHANGE_FEED_PROPERTY = "delta.enableChangeDataFeed"

CHANGE_DELETE = "delete"
CHANGE_PREIMAGE = "update_preimage"
CHANGE_POSTIMAGE = "update_postimage"
CHANGE_INSERT = "insert"

#: Within one commit, the order changes must be applied in (see the module docstring).
_COMMIT_ORDER = {CHANGE_DELETE: 0, CHANGE_PREIMAGE: 1, CHANGE_POSTIMAGE: 2, CHANGE_INSERT: 3}

#: Columns delta-rs adds to each change row.
_FEED_COLUMNS = ("_change_type", "_commit_version", "_commit_timestamp")

DEFAULT_BATCH_SIZE = 10_000


@dataclass(frozen=True)
class DeltaTableInfo:
    """A table as of its latest version."""

    version: int
    #: Commit time of ``version``, timezone-aware UTC.
    timestamp: datetime
    columns: Tuple[str, ...]
    change_feed_enabled: bool


@dataclass(frozen=True)
class DeltaChange:
    """One row of the change data feed."""

    #: Data columns only; the feed's metadata columns are removed.
    row: Dict[str, Any]
    #: ``delete`` | ``update_preimage`` | ``update_postimage`` | ``insert``.
    change_type: str
    commit_version: int
    #: Timezone-aware UTC.
    commit_timestamp: datetime


class DeltaReadError(RuntimeError):
    """Base for every error a :class:`DeltaTableReader` raises."""


class DeltaTableMissing(DeltaReadError):
    """No Delta table at the location (or it is not readable)."""


class ChangeFeedUnavailable(DeltaReadError):
    """The change feed cannot serve the range: off at some version in it, history
    vacuumed, or the range outside the table's versions. The caller takes a fresh
    snapshot instead."""


class DeltaTableReader(Protocol):
    """The table operations Delta change capture needs."""

    def describe(self, location: str) -> DeltaTableInfo: ...

    def read_snapshot(
        self, location: str, version: int, batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> Iterator[List[Dict[str, Any]]]:
        """Yield batches of every row of the table as of ``version``."""
        ...

    def read_changes(
        self, location: str, start_version: int, end_version: int,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> Iterator[List[DeltaChange]]:
        """Yield the changes of ``start_version..end_version`` inclusive, in commit
        order, deletes first within a commit."""
        ...

    def close(self) -> None: ...


def _load_deltalake() -> Any:
    """Import ``deltalake`` lazily with a helpful error."""
    try:
        import deltalake
    except ImportError as err:
        raise ImportError(
            "Delta Lake support requires deltalake and pyarrow. "
            "Install with: pip install 'r2g-arango[delta]'"
        ) from err
    return deltalake


def _load_pyarrow() -> Any:
    try:
        import pyarrow
    except ImportError as err:
        raise ImportError(
            "Delta Lake support requires pyarrow. Install with: pip install 'r2g-arango[delta]'"
        ) from err
    return pyarrow


def _utc(value: datetime) -> datetime:
    """A commit time as aware UTC; delta-rs gives the feed's commit time without a zone."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _feed_enabled(configuration: Mapping[str, Optional[str]]) -> bool:
    return str(configuration.get(CHANGE_FEED_PROPERTY) or "").strip().lower() == "true"


class DeltaRsReader:
    """:class:`DeltaTableReader` on delta-rs.

    Args:
        storage_options: passed to every ``DeltaTable`` opened (object-store
            credentials and settings, as delta-rs names them). Never logged.
    """

    def __init__(self, storage_options: Optional[Mapping[str, str]] = None) -> None:
        self._deltalake = _load_deltalake()
        self._pa = _load_pyarrow()
        self._storage_options = dict(storage_options) if storage_options else None

    # -- opening -------------------------------------------------------------

    def _open(self, location: str, version: Optional[int] = None) -> Any:
        exceptions = self._deltalake.exceptions
        try:
            return self._deltalake.DeltaTable(
                location, version=version, storage_options=self._storage_options,
            )
        except exceptions.TableNotFoundError as err:
            raise DeltaTableMissing(f"no Delta table at {location}: {err}") from err
        except exceptions.DeltaError as err:
            if version is not None:
                raise ChangeFeedUnavailable(
                    f"{location}: version {version} cannot be loaded: {err}"
                ) from err
            raise DeltaReadError(f"{location}: cannot open the table: {err}") from err

    # -- contract ------------------------------------------------------------

    def describe(self, location: str) -> DeltaTableInfo:
        table = self._open(location)
        version = int(table.version())
        history = list(table.history(1))
        if not history or "timestamp" not in history[0]:
            raise DeltaReadError(f"{location}: version {version} has no commit time in its history")
        timestamp = datetime.fromtimestamp(int(history[0]["timestamp"]) / 1000, tz=timezone.utc)
        columns = tuple(field.name for field in table.schema().fields)
        return DeltaTableInfo(
            version=version,
            timestamp=timestamp,
            columns=columns,
            change_feed_enabled=_feed_enabled(table.metadata().configuration),
        )

    def read_snapshot(
        self, location: str, version: int, batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> Iterator[List[Dict[str, Any]]]:
        if version < 0:
            raise ValueError(f"version must be >= 0, got {version}")
        table = self._open(location, version=version)
        dataset = table.to_pyarrow_dataset()
        try:
            for batch in dataset.to_batches(batch_size=max(1, batch_size)):
                rows = batch.to_pylist()
                if rows:
                    yield rows
        except (self._pa.ArrowException, OSError) as err:
            raise DeltaReadError(f"{location}: reading version {version} failed: {err}") from err

    def read_changes(
        self, location: str, start_version: int, end_version: int,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> Iterator[List[DeltaChange]]:
        if start_version < 0 or end_version < start_version:
            raise ValueError(
                f"need 0 <= start_version <= end_version, got {start_version}..{end_version}"
            )
        table = self._open(location)
        latest = int(table.version())
        if end_version > latest:
            raise ChangeFeedUnavailable(
                f"{location}: range {start_version}..{end_version} is past the latest "
                f"version {latest}"
            )
        size = max(1, batch_size)
        for version in range(start_version, end_version + 1):
            changes = self._read_version(table, location, version)
            for i in range(0, len(changes), size):
                yield changes[i:i + size]

    def _read_version(self, table: Any, location: str, version: int) -> List[DeltaChange]:
        """One commit's changes, deletes first; refused if the feed was off for it."""
        exceptions = self._deltalake.exceptions
        try:
            table.load_as_version(version)
        except exceptions.DeltaError as err:
            raise ChangeFeedUnavailable(
                f"{location}: version {version} cannot be loaded: {err}"
            ) from err
        if not _feed_enabled(table.metadata().configuration):
            raise ChangeFeedUnavailable(
                f"{location}: the change data feed was off at version {version} "
                f"({CHANGE_FEED_PROPERTY} is not true), so its updates and deletes are not "
                f"recorded"
            )
        try:
            reader = table.load_cdf(starting_version=version, ending_version=version)
            rows = self._pa.RecordBatchReader.from_stream(reader).read_all().to_pylist()
        except (exceptions.DeltaError, self._pa.ArrowException, OSError) as err:
            # A vacuumed history surfaces here, when the change files are read.
            raise ChangeFeedUnavailable(
                f"{location}: the change data feed of version {version} cannot be read: {err}"
            ) from err

        changes: List[DeltaChange] = []
        for row in rows:
            change_type = row.get("_change_type")
            if change_type not in _COMMIT_ORDER:
                raise DeltaReadError(
                    f"{location}: version {version} has a change of unknown type {change_type!r}"
                )
            committed = row.get("_commit_timestamp")
            if not isinstance(committed, datetime):
                raise DeltaReadError(f"{location}: version {version} has a change with no commit time")
            changes.append(DeltaChange(
                row={k: v for k, v in row.items() if k not in _FEED_COLUMNS},
                change_type=change_type,
                commit_version=int(row.get("_commit_version", version)),
                commit_timestamp=_utc(committed),
            ))
        changes.sort(key=lambda c: _COMMIT_ORDER[c.change_type])
        logger.debug("delta_version_read", location=location, version=version, changes=len(changes))
        return changes

    def close(self) -> None:
        """Nothing to release: delta-rs holds no connection between calls."""
