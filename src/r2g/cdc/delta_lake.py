"""Read Delta Lake tables for change capture: a snapshot, then their change data feed.

First slice of Delta Lake change capture (r2g-arango#145, PRD P6.19): the reader and
its contract, with no loader wired to it yet. A change-capture source snapshots a
table once at its latest version, then reads only the commits after the version it
last applied, from the table's change data feed.

:class:`DeltaTableReader` is the contract the listener (:mod:`r2g.cdc.delta_listener`)
uses, so a second backend (Databricks SQL, ``table_changes()``) can implement it and
pass the same tests.
:class:`DeltaRsReader` implements it with delta-rs (``deltalake``), on a local path or
any URI delta-rs opens (``s3://``, ``abfss://``, ``gs://``) given ``storage_options``.

What the backend must guarantee, because delta-rs alone does not:

* **Changes come in commit order, removals first within a commit.** delta-rs returns
  a range's changes in no particular order, and an overwrite both deletes and
  re-inserts a key in one commit; applying that insert before its delete would lose
  the row. The reader reads one version at a time and yields each commit's rows
  ``delete``, then ``update_preimage``, ``update_postimage``, ``insert``: every row
  that removes a key comes before every row that writes one.
* **A version without the feed is refused, not read.** For a version written while
  ``delta.enableChangeDataFeed`` was off there are no change files. Unless the range
  starts at or crosses the commit that changed the property (which delta-rs refuses),
  delta-rs before 1.8 then returns every row of each file the commit removed as a
  ``delete`` and every row of each file it added as an ``insert``, with no error. Those
  are file contents, not row changes: an update of one row comes back as its whole file,
  deleted and re-inserted. From 1.8 delta-rs raises. The reader checks the property at
  every version it reads and raises :class:`ChangeFeedUnavailable` on either.
* **A range past the latest version is refused.** delta-rs silently accepts an end
  beyond the table's latest version.
* **History that is gone is refused, and only that.** After ``VACUUM`` the change
  files are missing, which delta-rs reports only when the rows are read; after log
  cleanup the version itself cannot be loaded. Both raise
  :class:`ChangeFeedUnavailable`, which tells the caller to take a fresh snapshot. Any
  other failure (network, permissions, a corrupt file) raises :class:`DeltaReadError`,
  because a fresh snapshot would not fix it.

Memory is bounded by ``batch_size``, not by the size of a commit: each change type of
a commit is read as its own stream (delta-rs filters on ``_change_type``) and turned
into Python rows one Arrow batch at a time. The cost is four reads of a commit's files.

Row values are plain Python values as pyarrow gives them (``int``, ``str``,
``Decimal``, ``datetime``, ``date``, ``bytes``, ``list``, ``dict``, ``None``); the
change-feed metadata columns are removed from each row. Commit times are
timezone-aware UTC.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Protocol, Tuple, Type

from r2g.log import get_logger
from r2g.security import redact, redact_connection_string, secrets_in

logger = get_logger(__name__)


def shown_location(location: str) -> str:
    """A table's location as errors, logs and the CLI show it: an object-store URL may
    hold a key (``s3://KEY:SECRET@bucket``) or a signature (``?sig=``)."""
    return redact_connection_string(location, source_type="delta")

#: The table property that turns on the change data feed.
CHANGE_FEED_PROPERTY = "delta.enableChangeDataFeed"

CHANGE_DELETE = "delete"
CHANGE_PREIMAGE = "update_preimage"
CHANGE_POSTIMAGE = "update_postimage"
CHANGE_INSERT = "insert"

#: Within one commit, the order changes are yielded in (see the module docstring).
COMMIT_ORDER: Tuple[str, ...] = (CHANGE_DELETE, CHANGE_PREIMAGE, CHANGE_POSTIMAGE, CHANGE_INSERT)

#: Columns delta-rs adds to each change row.
_FEED_COLUMNS = ("_change_type", "_commit_version", "_commit_timestamp")

#: How delta-rs says that history is gone: a file ``VACUUM`` removed ("Object at
#: location ... not found", where the location may hold spaces), or a log entry that
#: cleanup removed ("Table version N is missing or unavailable" and "No table version
#: found" on 1.7, "No files in log segment" on 1.6). Anything else is not a reason to re-snapshot, so a message a later
#: delta-rs words differently fails loudly as a DeltaReadError rather than reloading.
_HISTORY_GONE = re.compile(
    r"Object at location .+? not found|version \d+ is missing|No table version found"
    r"|No files in log segment",
    re.IGNORECASE,
)

DEFAULT_BATCH_SIZE = 10_000


@dataclass(frozen=True)
class DeltaTableInfo:
    """A table as of its latest version."""

    version: int
    #: Commit time of ``version``, timezone-aware UTC.
    timestamp: datetime
    columns: Tuple[str, ...]
    change_feed_enabled: bool
    #: The table's identity (``metaData.id``): kept by every write, overwrite, property
    #: change and VACUUM, and new when the table is dropped and created again. ``None``
    #: from a reader that cannot tell.
    table_id: Optional[str] = None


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
    """Base for every error a :class:`DeltaTableReader` raises (other than
    ``ValueError`` for a malformed argument)."""


class DeltaTableMissing(DeltaReadError):
    """No Delta table at the location."""


class ChangeFeedUnavailable(DeltaReadError):
    """The change feed cannot serve the range: off at some version in it, history
    vacuumed or cleaned up, or the range past the table's latest version. The caller
    takes a fresh snapshot instead."""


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
        order, removals first within a commit (:data:`COMMIT_ORDER`). A batch never
        holds changes of two versions."""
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


def _history_gone(err: BaseException) -> bool:
    return bool(_HISTORY_GONE.search(str(err)))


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
        #: Every error delta-rs or pyarrow raises for a failed read.
        self._read_errors: Tuple[Type[BaseException], ...] = (
            self._deltalake.exceptions.DeltaError, self._pa.ArrowException, OSError,
        )

    # -- opening -------------------------------------------------------------

    def _open(self, location: str, version: Optional[int] = None) -> Any:
        try:
            return self._deltalake.DeltaTable(
                location, version=version, storage_options=self._storage_options,
            )
        except self._deltalake.exceptions.TableNotFoundError as err:
            at = "" if version is None else f" at version {version}"
            raise DeltaTableMissing(
                f"no Delta table at {shown_location(location)}{at}: {self._text(err, location)}"
            ) from None
        except self._read_errors as err:
            at = "" if version is None else f" at version {version}"
            raise DeltaReadError(
                f"{shown_location(location)}: cannot open the table{at}: {self._text(err, location)}"
            ) from None

    # -- contract ------------------------------------------------------------

    def describe(self, location: str) -> DeltaTableInfo:
        table = self._open(location)
        try:
            version = int(table.version())
            history = list(table.history(1))
            columns = tuple(field.name for field in table.schema().fields)
            metadata = table.metadata()
            configuration = metadata.configuration
            table_id = str(metadata.id) if metadata.id else None
        except self._read_errors as err:
            raise DeltaReadError(
                f"{shown_location(location)}: cannot describe the table: {self._text(err, location)}"
            ) from None
        if not history or "timestamp" not in history[0]:
            raise DeltaReadError(
                f"{shown_location(location)}: version {version} has no commit time in its history"
            )
        timestamp = datetime.fromtimestamp(int(history[0]["timestamp"]) / 1000, tz=timezone.utc)
        return DeltaTableInfo(
            version=version,
            timestamp=timestamp,
            columns=columns,
            change_feed_enabled=_feed_enabled(configuration),
            table_id=table_id,
        )

    def read_snapshot(
        self, location: str, version: int, batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> Iterator[List[Dict[str, Any]]]:
        if version < 0:
            raise ValueError(f"version must be >= 0, got {version}")
        table = self._open(location, version=version)
        try:
            batches = table.to_pyarrow_dataset().to_batches(batch_size=max(1, batch_size))
            for batch in batches:
                rows = batch.to_pylist()
                if rows:
                    yield rows
        except self._read_errors as err:
            raise DeltaReadError(
                f"{shown_location(location)}: reading version {version} failed: {self._text(err, location)}"
            ) from None

    def read_changes(
        self, location: str, start_version: int, end_version: int,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> Iterator[List[DeltaChange]]:
        if start_version < 0 or end_version < start_version:
            raise ValueError(
                f"need 0 <= start_version <= end_version, got {start_version}..{end_version}"
            )
        table = self._open(location)
        try:
            latest = int(table.version())
        except self._read_errors as err:
            raise DeltaReadError(
                f"{shown_location(location)}: cannot read the latest version: {self._text(err, location)}"
            ) from None
        if end_version > latest:
            raise ChangeFeedUnavailable(
                f"{shown_location(location)}: range {start_version}..{end_version} is past the latest "
                f"version {latest}"
            )
        size = max(1, batch_size)
        for version in range(start_version, end_version + 1):
            self._load_version(table, location, version)
            pending: List[DeltaChange] = []
            count = 0
            for change in self._version_changes(table, location, version):
                pending.append(change)
                if len(pending) >= size:
                    count += len(pending)
                    yield pending
                    pending = []
            if pending:
                count += len(pending)
                yield pending
            logger.debug("delta_version_read", location=shown_location(location), version=version, changes=count)

    def _text(self, err: BaseException, location: str) -> str:
        """*err*'s text; delta-rs may repeat the location, or a storage option, in it."""
        options = [str(v) for v in (self._storage_options or {}).values() if len(str(v)) >= 8]
        return redact(str(err), [*secrets_in(location, source_type="delta"), *options])

    def _failure(self, location: str, what: str, err: BaseException) -> DeltaReadError:
        """History that is gone means re-snapshot; anything else is an error."""
        if _history_gone(err):
            return ChangeFeedUnavailable(
                f"{shown_location(location)}: {what}, its history is gone: {self._text(err, location)}"
            )
        return DeltaReadError(f"{shown_location(location)}: {what}: {self._text(err, location)}")

    def _load_version(self, table: Any, location: str, version: int) -> None:
        """Load ``version``; refused if the feed was off for it."""
        try:
            table.load_as_version(version)
            configuration = table.metadata().configuration
        except self._read_errors as err:
            raise self._failure(location, f"version {version} cannot be loaded", err) from None
        if not _feed_enabled(configuration):
            raise ChangeFeedUnavailable(
                f"{shown_location(location)}: the change data feed was off at version {version} "
                f"({CHANGE_FEED_PROPERTY} is not true), so the feed holds file contents, "
                f"not row changes"
            )

    def _version_changes(self, table: Any, location: str, version: int) -> Iterator[DeltaChange]:
        """One commit's changes in :data:`COMMIT_ORDER`, one change type per stream."""
        for change_type in COMMIT_ORDER:
            for batch in self._feed_batches(table, location, version, change_type):
                for row in batch.to_pylist():
                    if row.get("_change_type") != change_type:
                        raise DeltaReadError(
                            f"{shown_location(location)}: version {version}: asked for {change_type} changes, "
                            f"got {row.get('_change_type')!r}"
                        )
                    committed = row.get("_commit_timestamp")
                    if not isinstance(committed, datetime):
                        raise DeltaReadError(
                            f"{shown_location(location)}: version {version} has a change with no commit time"
                        )
                    yield DeltaChange(
                        row={k: v for k, v in row.items() if k not in _FEED_COLUMNS},
                        change_type=change_type,
                        commit_version=int(row.get("_commit_version", version)),
                        commit_timestamp=_utc(committed),
                    )

    def _feed_batches(
        self, table: Any, location: str, version: int, change_type: str,
    ) -> Iterator[Any]:
        """The Arrow batches of one change type of one version, mapping read errors.

        A vacuumed history surfaces here, when the change files are read.
        """
        what = f"the change data feed of version {version} cannot be read"
        try:
            stream = table.load_cdf(
                starting_version=version, ending_version=version,
                predicate=f"_change_type = '{change_type}'",
            )
            batches = self._pa.RecordBatchReader.from_stream(stream)
        except self._read_errors as err:
            raise self._failure(location, what, err) from None
        while True:
            try:
                batch = batches.read_next_batch()
            except StopIteration:
                return
            except self._read_errors as err:
                raise self._failure(location, what, err) from None
            yield batch

    def close(self) -> None:
        """Nothing to release: delta-rs holds no connection between calls."""
