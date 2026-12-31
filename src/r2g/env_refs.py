"""``$VAR`` references in stored connection strings and catalog tokens.

A source's connection string or a catalog's token may name an environment variable
instead of holding a secret. Whoever adds the source or catalog (a Studio or MCP caller,
not only the operator) chooses the name and the host the value is sent to, so only the
names the operator lists in ``R2G_ENV_REFS`` are read, and never r2g's own secrets
(GHSA-x2gx-2jrj-249f).
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterable

#: The setting: comma-separated variable names. ``PREFIX_*`` lists every name that starts
#: with ``PREFIX_``; a bare ``*`` is not accepted.
ENV_REFS_ENV = "R2G_ENV_REFS"

#: r2g's own secrets, refused even when listed: one decrypts the whole catalog, the other
#: opens the API.
NEVER_READ = frozenset({"R2G_SECRET_KEY", "R2G_API_TOKEN"})

# What ``os.path.expandvars`` reads as a reference on POSIX.
_REF_RE = re.compile(r"\$(?:(\w+)|\{([^}]*)\})", re.ASCII)
_NAME_RE = re.compile(r"\$?[^\W\d]\w*", re.ASCII)
_PREFIX_RE = re.compile(r"\w*[^\W_]\w*_\*", re.ASCII)


class EnvRefError(ValueError):
    """A reference to a variable that is set but that r2g may not read."""


class ExpandedString(str):
    """A connection string with its references filled in.

    ``written`` is the string before that, and ``values`` what was filled in.
    :func:`r2g.security.secrets_in` treats every value as a secret, so an error that repeats
    one is masked even where it is not a password: a host or a path.
    """

    written: str
    values: tuple[str, ...]

    def __new__(
        cls, text: str, written: str = "", values: Iterable[str] = ()
    ) -> "ExpandedString":  # defaults: copy and pickle rebuild it from the text alone
        out = super().__new__(cls, text)
        out.written = written
        out.values = tuple(v for v in values if v)
        return out


def may_read(name: str) -> bool:
    """Whether ``R2G_ENV_REFS`` lists ``name``, and it is not one of r2g's own secrets."""
    if name.upper() in NEVER_READ:
        return False
    for entry in os.environ.get(ENV_REFS_ENV, "").split(","):
        entry = entry.strip().removeprefix("$")
        if entry and entry == name:
            return True
        if _PREFIX_RE.fullmatch(entry) and name.startswith(entry[:-1]):
            return True
    return False


def _ignored_entries() -> int:
    """How many entries of ``R2G_ENV_REFS`` list nothing. Counted, not quoted: a caller
    sees the message, and an operator may have put a value where a name belongs."""
    entries = [e.strip() for e in os.environ.get(ENV_REFS_ENV, "").split(",")]
    return sum(
        1 for e in entries
        if e and not _NAME_RE.fullmatch(e) and not _PREFIX_RE.fullmatch(e.removeprefix("$"))
    )


def _refuse(names: Iterable[str]) -> None:
    refused = list(dict.fromkeys(names))
    own = [n for n in refused if n.upper() in NEVER_READ]
    if own:
        raise EnvRefError(
            f"{', '.join('$' + n for n in own)} is one of r2g's own secrets and cannot be "
            "used in a connection string or a catalog token."
        )
    if refused:
        ignored = _ignored_entries()
        raise EnvRefError(
            f"{', '.join('$' + n for n in refused)} may not be read from the environment: "
            f"only variables listed in {ENV_REFS_ENV} are. To allow, set {ENV_REFS_ENV}="
            f"{','.join(refused)} (comma-separated, added to any already listed) where r2g runs. "
            "If the $ is part of a password in a URL, write it as %24 (except for ClickHouse, "
            "which does not decode it)."
            + (f" {ignored} of the entries in {ENV_REFS_ENV} is neither a name nor PREFIX_* "
               "and is ignored." if ignored else "")
        )


def expand_env_vars(connection_string: str) -> str:
    """``connection_string`` with each ``$VAR`` / ``${VAR}`` the operator listed filled in.

    A variable that is not set is left as written, so a literal password may hold a ``$``.
    One that is set but not listed raises :class:`EnvRefError`. A string already expanded is
    returned as it is: a filled-in value is never read for references.
    """
    if isinstance(connection_string, ExpandedString):
        return connection_string
    if not connection_string or "$" not in connection_string:
        return connection_string
    values: list[str] = []
    refused: list[str] = []

    def fill(m: re.Match[str]) -> str:
        name = m.group(1) or m.group(2) or ""
        value = os.environ.get(name) if name else None
        if value is None:
            return m.group(0)
        if not may_read(name):
            refused.append(name)
            return m.group(0)
        values.append(value)
        return value

    text = _REF_RE.sub(fill, connection_string)
    _refuse(refused)
    return ExpandedString(text, connection_string, values) if values else connection_string


def resolve_token(value: str) -> str:
    """A stored catalog token: ``$VAR`` or ``${VAR}`` names a variable to read.

    Returned as written when the variable is not set; raises :class:`EnvRefError` when it
    is set but not listed.
    """
    if not value.startswith("$"):
        return value
    name = value[2:-1] if value.startswith("${") and value.endswith("}") else value[1:]
    found = os.environ.get(name) if name else None
    if found is None:
        return value
    if not may_read(name):
        _refuse([name])
    return found


_LOCALHOST_RE = re.compile(r"(?<=://)localhost(?=[:/,]|$)")


def _same_server(endpoint: str) -> str:
    from r2g.security import without_userinfo

    # Compared as text: reading the host out of it could differ from how the client does.
    return _LOCALHOST_RE.sub("127.0.0.1", without_userinfo(endpoint.strip())[0].lower().rstrip("/"))


def arango_password_for(endpoint: str) -> str:
    """``ARANGO_PASSWORD``, for a project that names its own ``endpoint``, not a registered
    target: whoever creates the project chooses it, so the password goes only to
    ``ARANGO_ENDPOINT`` (this machine's ArangoDB when that is not set, as in the CLI)."""
    password = os.environ.get("ARANGO_PASSWORD", "")
    if not password:
        return ""
    own = os.environ.get("ARANGO_ENDPOINT", "").strip() or "http://127.0.0.1:8529"
    servers = {_same_server(e) for e in own.split(",")}
    if not all(_same_server(e) in servers for e in endpoint.split(",")):
        raise EnvRefError(
            "This project names an ArangoDB endpoint that is neither a registered target nor "
            "ARANGO_ENDPOINT, so ARANGO_PASSWORD is not sent to it. Add the endpoint as a target "
            "with its own password and link the project to it, or set ARANGO_ENDPOINT to it "
            "where r2g runs."
        )
    return password


def with_text(original: str, text: str, *, written: str, values: Iterable[str] = ()) -> str:
    """``text``, made from ``original``, still knowing what was filled in and how it reads
    as written, so it is masked and shown as ``original`` is. ``values`` adds the forms a
    filled-in value took in ``text``."""
    if isinstance(original, ExpandedString):
        return ExpandedString(text, written, (*original.values, *values))
    return text


def shown(connection_string: str, path: object) -> str:
    """How an error names ``path``, which was made from ``connection_string``: as the
    string was written if references were filled in, since a path normalises them."""
    if isinstance(connection_string, ExpandedString):
        return connection_string.written
    return str(path)
