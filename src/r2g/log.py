from __future__ import annotations

import io
import logging
import re
import sys
import traceback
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


_INPUT_VALUE_RE = re.compile(r"input_value=(?:.*(?=, input_type=[\w.]+\])|.*)")


class _MaskLibraryLogs(logging.Filter):
    """For what the MCP SDK logs through ``logging``, which r2g's processors never see.

    It logs the validation error of a request it refuses, and pydantic repeats the request
    in it, connection strings and passwords included. At DEBUG it logs whole messages.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        from r2g.security import scrub_dsn_credentials

        text = record.getMessage()
        if record.levelno < logging.INFO and (
            record.name.startswith("mcp") or text.startswith("Message that failed validation")
        ):
            return False
        if record.exc_info:
            text += "\n" + "".join(traceback.format_exception(*record.exc_info))
        elif record.exc_text:
            text += "\n" + record.exc_text
        record.msg = scrub_dsn_credentials(_INPUT_VALUE_RE.sub("input_value=***", text))
        record.args, record.exc_info, record.exc_text = None, None, None
        return True


def mask_library_logs() -> None:
    """Mask what libraries log through ``logging``: on the root logger, which the MCP SDK
    writes to directly, and on its handlers, which its other loggers reach."""
    root = logging.getLogger()
    for target in (root, *root.handlers):
        if not any(isinstance(f, _MaskLibraryLogs) for f in target.filters):
            target.addFilter(_MaskLibraryLogs())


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
