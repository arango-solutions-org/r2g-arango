from __future__ import annotations

import io
import logging
import re
import sys
import traceback
from pathlib import Path
from typing import Any, TextIO, cast

import structlog
from structlog.processors import CallsiteParameter, CallsiteParameterAdder

# Event-dict keys whose string values are secrets and should never be logged
# verbatim, regardless of where they come from.
_SENSITIVE_KEY_RE = re.compile(
    r"(password|passwd|passphrase|^pwd$|secret|token|authorization|credential|api[_-]?key|private[_-]?key|access[_-]?key|connection[_-]?string|dsn|conn[_-]?str|pg[_-]?conn)",
    re.IGNORECASE,
)
#: Event-dict keys whose values are connection strings, whether or not they read as a URL.
_ENDPOINT_KEYS = frozenset({
    "arango_endpoint", "bootstrap_servers", "brokers", "endpoint", "location",
    "schema_registry_url", "uri", "url",
})


def _redact_value(key: str, value: Any) -> Any:
    from r2g.security import redact_connection_string, redact_for_display, scrub_dsn_credentials

    if type(value) is dict:
        # A mapping named as a secret (``tokens={"a": ...}``) holds secrets under any name.
        named = bool(_SENSITIVE_KEY_RE.search(key))
        return {k: _redact_value(key if named else str(k), v) for k, v in value.items()}
    if type(value) in (list, tuple):
        return type(value)(_redact_value(key, v) for v in value)
    if not isinstance(value, str) or not value:
        return value
    if _SENSITIVE_KEY_RE.search(key):
        return redact_connection_string(value) if "://" in value else redact_for_display(value)
    if key.lower() in _ENDPOINT_KEYS:
        return redact_connection_string(
            value, source_type="delta" if key.lower() == "location" else None)
    return scrub_dsn_credentials(value)


def _redact_secrets(_logger: Any, _method: str, event_dict: dict[str, Any]) -> dict[str, Any]:
    """structlog processor: mask secret-named fields and scrub embedded DSNs, in nested
    values as well.

    Runs before the renderer so no sink (stdout, JSON) ever sees plaintext
    credentials, including connection strings accidentally interpolated into
    error messages.
    """
    for key, value in list(event_dict.items()):
        event_dict[key] = _redact_value(key, value)
    return event_dict


def _scrubbed_traceback(sio: TextIO, exc_info: Any) -> None:
    """A plain traceback, the exceptions' messages scrubbed like any other logged text.

    Not structlog's rich one: that prints every frame's local variables, which include
    passwords, DSNs and secrets just decrypted from the catalog, and it splits a message
    with colour codes and line wraps, so a DSN in it could not be recognised.
    """
    from r2g.security import scrub_dsn_credentials

    text = io.StringIO()
    structlog.dev.plain_traceback(text, exc_info)
    sio.write(scrub_dsn_credentials(text.getvalue()))


def _record_text(record: logging.LogRecord) -> str | None:
    """The record's whole text, traceback included, or ``None`` if its format is wrong
    (``logging`` reports that itself)."""
    try:
        text = record.getMessage()
    except Exception:
        return None
    if record.exc_info:
        text += "\n" + "".join(traceback.format_exception(*record.exc_info))
    return text


class _OmitMcpContents(logging.Filter):
    """For what the MCP SDK logs through ``logging``, which r2g's processors never see.

    A line about a message it could not handle repeats the message, connection strings and
    passwords included, in a different format for each cause. So no line's text is kept: only
    where in the SDK it was logged, its fixed wording where that is separate from the
    values, and an exception's type and stack.

    On the root logger it changes the SDK's records only, not the host program's.
    """

    def __init__(self, sdk: Path) -> None:
        super().__init__()
        self.sdk = sdk

    def filter(self, record: logging.LogRecord) -> bool:
        path = Path(record.pathname)
        inside = path.is_relative_to(self.sdk)
        if not inside and not record.name.startswith("mcp."):
            return True
        if record.levelno < logging.INFO:  # whole messages
            return False
        where = f"mcp/{path.relative_to(self.sdk).as_posix()}" if inside else record.name
        said = "message left out, as it may repeat a request"
        if record.args and isinstance(record.msg, str):
            said = re.sub(r"%[-#0 +]*[\d.]*[a-zA-Z]", "...", record.msg)
        text = f"{said} ({where}:{record.lineno})"
        if record.exc_info and record.exc_info[0] is not None:
            kind, _, stack = record.exc_info
            text += f"\n{''.join(traceback.format_tb(stack))}{kind.__name__}: message left out"
        record.msg = text
        record.args, record.exc_info, record.exc_text = None, None, None
        return True


def omit_mcp_contents() -> None:
    """Keep the contents of messages out of what the MCP SDK logs, whichever handler prints
    it: on every logger named after one of its modules, loaded yet or not, and on the root
    logger, which it also writes to directly."""
    import mcp

    sdk = Path(str(mcp.__file__)).parent
    names = {
        ".".join(("mcp", *f.relative_to(sdk).with_suffix("").parts)).removesuffix(".__init__")
        for f in sdk.rglob("*.py")
    }
    for logger in (logging.getLogger(), *map(logging.getLogger, sorted(names))):
        if not any(isinstance(f, _OmitMcpContents) for f in logger.filters):
            logger.addFilter(_OmitMcpContents(sdk))


class _ScrubCredentials(logging.Filter):
    """Mask the credentials recognised in a record's text."""

    def filter(self, record: logging.LogRecord) -> bool:
        from r2g.security import scrub_dsn_credentials

        text = _record_text(record)
        if text is not None:
            record.msg = scrub_dsn_credentials(text)
            record.args, record.exc_info, record.exc_text = None, None, None
        return True


def scrub_root_handlers() -> None:
    """Mask the credentials in what any library logs through ``logging``. Only for a process
    r2g runs itself: the handlers are the whole program's."""
    for handler in logging.getLogger().handlers:
        if not any(isinstance(f, _ScrubCredentials) for f in handler.filters):
            handler.addFilter(_ScrubCredentials())


class _CurrentStream:
    """``sys.stdout`` or ``sys.stderr`` as it is when a line is written, not when logging
    was set up."""

    def __init__(self, name: str) -> None:
        self.name = name

    def write(self, text: str) -> int:
        return cast(int, getattr(sys, self.name).write(text))

    def flush(self) -> None:
        getattr(sys, self.name).flush()


_STREAM = _CurrentStream("stdout")


def log_to(stream: str) -> None:
    """Send r2g's log to ``sys.<stream>`` from now on, loggers already in use included."""
    _STREAM.name = stream


def setup_logging(level: str = "INFO", json_output: bool = False, stream: str = "stdout") -> None:
    """Configure structlog, writing to ``sys.<stream>``."""
    # httpx logs every request's URL at INFO, and a library may give it one with user:pass@.
    log_to(stream)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    log_level = getattr(logging, level.upper(), logging.INFO)
    shared_processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        CallsiteParameterAdder(parameters=[CallsiteParameter.MODULE]),
        _redact_secrets,
    ]
    if json_output:
        shared_processors.append(structlog.processors.JSONRenderer())
    else:
        shared_processors.append(structlog.dev.ConsoleRenderer(
            colors=True, exception_formatter=_scrubbed_traceback,
        ))
    structlog.configure(
        processors=shared_processors,
        wrapper_class=structlog.make_filtering_bound_logger(log_level),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(file=cast(TextIO, _STREAM)),
        cache_logger_on_first_use=True,
    )


def ensure_logging(stream: str = "stdout") -> None:
    """Configure logging for an entry point the CLI does not start (``uvicorn --factory``).

    Left unconfigured, structlog's default renderer prints every traceback with
    its frames' locals. A process that has configured structlog itself keeps
    its own configuration.
    """
    if not structlog.is_configured():
        setup_logging(stream=stream)


def get_logger(name: str) -> structlog.BoundLogger:
    return cast(structlog.BoundLogger, structlog.get_logger(name))
