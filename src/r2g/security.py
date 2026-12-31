"""At-rest encryption for credentials stored in the R2G catalog.

Implements an opinionated, minimal envelope:

- A symmetric key is loaded, in this order:
    1. ``R2G_SECRET_KEY`` env var (a urlsafe base64 Fernet key, 44 chars)
    2. ``<catalog_dir>/secret.key`` on disk (0600)
    3. auto-generated and written to that path the first time we need it
- Sensitive catalog fields (``SourceConfig.connection_string``,
  ``TargetConfig.password``) are stored as ``enc:v1:<base64>`` and
  decrypted lazily when the catalog is read. Plaintext values are still
  accepted on read for backwards compatibility, but any catalog write
  re-emits them encrypted.
- ``redact_for_display`` masks a secret entirely (``***``) for API
  responses and logs.

The encryption is strictly at-rest protection against someone who gets
a copy of ``catalog.json`` (e.g. via a disk snapshot or an accidental
git commit). Anyone with access to the key file or to the running
process still has the plaintext.
"""

from __future__ import annotations

import os
import re
import unicodedata
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, quote, unquote, urlsplit, urlunsplit

from cryptography.fernet import Fernet, InvalidToken

from r2g.log import get_logger

logger = get_logger(__name__)

ENC_PREFIX = "enc:v1:"
SECRET_ENV = "R2G_SECRET_KEY"
SECRET_FILENAME = "secret.key"


class SecretKeyError(Exception):
    """Raised when the secret key is malformed or cannot be loaded/created."""


def _load_key_from_env() -> bytes | None:
    raw = os.environ.get(SECRET_ENV)
    if not raw:
        return None
    key = raw.strip().encode("ascii")
    try:
        Fernet(key)
    except (ValueError, TypeError) as err:  # noqa: F841
        raise SecretKeyError(
            f"{SECRET_ENV} is set but is not a valid Fernet key "
            "(must be a 32-byte urlsafe base64 string)"
        ) from err
    return key


def _read_or_create_key_file(path: Path) -> bytes:
    """Read ``path`` or create it with a fresh Fernet key (mode 0600)."""

    if path.exists():
        raw = path.read_bytes().strip()
        try:
            Fernet(raw)
        except (ValueError, TypeError) as err:
            raise SecretKeyError(f"secret key at {path} is not a valid Fernet key") from err
        return raw

    path.parent.mkdir(parents=True, exist_ok=True)
    key = Fernet.generate_key()
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        os.write(fd, key)
    finally:
        os.close(fd)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    logger.info("secret_key_created", path=str(path))
    return key


def load_secret_key(catalog_dir: Path) -> bytes:
    """Load the active secret key, creating one under ``catalog_dir`` if needed."""

    env_key = _load_key_from_env()
    if env_key is not None:
        return env_key
    return _read_or_create_key_file(catalog_dir / SECRET_FILENAME)


class CredentialCipher:
    """Thin wrapper around Fernet that tags its ciphertexts with ``enc:v1:``."""

    def __init__(self, key: bytes) -> None:
        self._fernet = Fernet(key)

    def encrypt(self, plaintext: str) -> str:
        if plaintext is None or plaintext == "":
            return ""
        if plaintext.startswith(ENC_PREFIX):
            return plaintext
        token = self._fernet.encrypt(plaintext.encode("utf-8")).decode("ascii")
        return f"{ENC_PREFIX}{token}"

    def decrypt(self, value: str) -> str:
        if value is None or value == "":
            return ""
        if not value.startswith(ENC_PREFIX):
            return value
        token = value[len(ENC_PREFIX):].encode("ascii")
        try:
            return self._fernet.decrypt(token).decode("utf-8")
        except InvalidToken as err:
            raise SecretKeyError(
                "failed to decrypt secret; the R2G_SECRET_KEY / secret.key "
                "does not match the one that produced this ciphertext"
            ) from err

    def is_encrypted(self, value: str) -> bool:
        return isinstance(value, str) and value.startswith(ENC_PREFIX)


def redact_for_display(value: str) -> str:
    """Return the display form of a secret: ``"***"``, or ``""`` when unset.

    No part of the value is shown. An earlier version kept the last three
    characters as a hint, which told anyone reading the Studio, MCP or logs
    part of a password or token.
    """

    return "***" if value else ""


# Credentials embedded in a DSN anywhere within a larger string, e.g.
# "could not connect to postgresql://user:secret@host:5432/db" in an error message.
_SPACES_RE = re.compile(r"(\s+)")
# Where a user may start in a mistyped DSN (``postgres:/u:pass@h``, ``postgres:u:pass@h``):
# after one of these, at the start of a word, a path segment or a quoted string. A user
# runs until one of the stop characters, and is followed by a ``:`` that does not begin
# a ``scheme://``.
_USER_STARTS = frozenset("/:'\"(=,;<[`")
_USER_STOPS = frozenset(":/@'\"")


def _user_start(word: str, end: int) -> int:
    """The first ``user:`` start before ``end``, or -1. One pass from the right finds where
    each run stops, so the scan is linear however many starts the word has."""
    stop = [end] * (end + 1)
    for i in range(end - 1, -1, -1):
        stop[i] = i if word[i] in _USER_STOPS or word[i].isspace() else stop[i + 1]
    for i in range(end):
        if i and word[i - 1] not in _USER_STARTS:
            continue
        j = stop[i]
        if j > i and j < end and word[j] == ":" and not word.startswith("//", j + 1):
            return i
    return -1


def _scrub_word(word: str) -> str:
    at = word.rfind("@")
    if at < 0:
        return word
    scheme_end = word.find("://", 0, at)
    if scheme_end >= 0 and ":" in word[scheme_end + 3:at]:
        start = scheme_end + 3
    else:
        start = _user_start(word, at)
        if start < 0:
            return word
    return word[:start] + "***:***@" + word[at + 1:]


#: ``scheme://user:`` then a password with a space in it, up to its ``@``. Not when a port
#: follows the colon (``http://h:8529 failed ... a@b``). The run is capped, so a text with
#: many ``://`` and no ``@`` stays linear.
_SPACED_PASSWORD_RE = re.compile(
    r"(://)[^\s/@:'\"]{1,256}:(?!\d{1,5}(?:[/\s'\",;)]|$))[^@\n]{0,256}@"
)
#: A parameter whose name says its value is a secret, in a URL's query or a ``key=value`` list.
_SECRET_PARAM_RE = re.compile(
    r"(?<![A-Za-z0-9])((?:[A-Za-z0-9]{1,32}[-_.]){0,4}(?:password|passwd|pwd|passphrase|"
    r"sslpassword|secret|token|sig|signature|credential|api[-_]?key|accesskey|private[-_]key|"
    r"access[-_]key|account[-_]key)=)"
    r"('(?:[^'\\]|\\.)*'|[^\s&;,'\")\]}]+)",
    re.IGNORECASE,
)


def scrub_dsn_credentials(text: str) -> str:
    """Replace ``user:pass@`` credential pairs anywhere in ``text``, and the values of
    parameters named as secrets (``?password=``, ``sig=``, ``token=``).

    Used to sanitize free-form strings (log fields, error messages) that may
    have a connection string embedded in them. Leaves the rest of the text
    intact so the message is still useful. Whether or not the DSN is well formed
    (``scheme://user:pass@``, a mistyped ``postgres:/u:pass@``), everything from
    the user to the last ``@`` before a space is replaced, so a password holding
    ``/``, quotes or ``@`` goes with it. Linear in the length of ``text``.
    """

    if not text:
        return text
    if "=" in text:
        text = _SECRET_PARAM_RE.sub(lambda m: m.group(1) + "***", text)
    if "@" not in text:
        return text
    if "://" in text:
        text = _SPACED_PASSWORD_RE.sub(r"\1***:***@", text)
    return "".join(_scrub_word(w) if "@" in w else w for w in _SPACES_RE.split(text))


# ── Connection errors (#118, #119) ───────────────────────────────────────────
#
# A driver's error text goes into r2g's message, and from there into logs, CLI output, the
# UI and MCP responses, and any printed traceback. Whether a driver repeats the password or
# token it was given depends on the driver and the failure (Snowflake's was caught doing
# it), so connectors treat driver text as untrusted. Finding and masking the credentials is
# relational-schema-analyzer's ``redact`` module (RSA 0.16); r2g adds one step, scrubbing
# any ``scheme://user:pass@`` it was not told about. RSA is imported when a connection has
# failed, not when this module loads, because modules that never connect import this one.

#: What a masked credential reads as (``relational_schema_analyzer.redact.MASK``).
SECRET_MASK = "***"


#: Longest connection string r2g parses to show or to find secrets in; a longer one is
#: masked whole. Parsing is not linear in every reading, and a request handler waits on it.
MAX_PARSED_DSN = 4096

#: Parameter names whose value is a secret, beyond relational-schema-analyzer's list
#: (``SENSITIVE_KEYS``): libpq's client-key passphrase, and other drivers' tokens.
_MORE_SECRET_KEYS = frozenset({"sslpassword", "oauth_token", "private_key", "sasl_plain_password"})


def _is_secret_key(name: str) -> bool:
    from relational_schema_analyzer.redact import SENSITIVE_KEYS

    key = name.strip().lower()
    return key in SENSITIVE_KEYS or key in _MORE_SECRET_KEYS


def _libpq_reading(text: str) -> dict[str, str] | None:
    """The parameters libpq reads from ``text`` (a ``key=value`` string or a URI), or
    ``None`` when psycopg is not installed or libpq refuses the string."""
    try:
        from psycopg.conninfo import conninfo_to_dict
    except Exception:  # not installed, or no libpq to load
        return None
    try:
        return {k: str(v) for k, v in conninfo_to_dict(text).items() if v is not None}
    except Exception:
        return None


_QUOTED_VALUE_RE = re.compile(r"(\w+)\s*=\s*'((?:[^'\\]|\\.)*)'")
_KV_START_RE = re.compile(r"\s*\w+\s*=")
_SCHEME_PREFIX_RE = re.compile(r"\s*[A-Za-z][\w+.\-]*:/{0,2}")
_PIECE_SPLIT_RE = re.compile(r"[\s@/'\"#?\\=]+")
_KEY_RE = re.compile(r"(?<!\w)(\w+)\s*=\s*")


def _unquoted_runs(text: str) -> Iterator[tuple[str, str]]:
    """Each ``key`` with the whole run of its unquoted value: up to the next ``key=`` that
    follows a space, or the end. In one pass, not with one regex: matching the value and the
    spaces around it at once took seconds on a few hundred spaces."""
    keys = list(_KEY_RE.finditer(text))
    end = len(text)
    runs = []
    for m in reversed(keys):
        if not text.startswith("'", m.end()):
            runs.append((m.group(1), text[m.end():end]))
        if m.start() and text[m.start() - 1].isspace():
            end = m.start()
    yield from reversed(runs)


def _more_secrets_in(text: str) -> set[str]:
    """Readings of a connection string that relational-schema-analyzer's does not make.

    A driver may echo any of them: libpq's own reading (``#`` or ``?`` in a URI password,
    escapes in a quoted value); a quoted value as written, escapes and all; the whole run
    of an unquoted value that a space split, and its pieces; and, for a mistyped URL, the
    password up to its last ``@``, up to its first, and its pieces.
    """
    found: set[str] = set()
    reading = _libpq_reading(text)
    for key, value in (reading or {}).items():
        if _is_secret_key(key):
            found.add(value)
    if reading is None and _KV_START_RE.match(text):
        # libpq refused it, so an unquoted value may run on past a space into what it
        # reports as an unknown keyword: everything after a secret key is secret.
        for m in _KEY_RE.finditer(text):
            rest = text[m.end():]
            if _is_secret_key(m.group(1)) and rest.strip():
                found.add(rest.strip())
                found.update(p for p in _PIECE_SPLIT_RE.split(rest) if len(p) >= 3)
    for key, raw in _QUOTED_VALUE_RE.findall(text):
        if _is_secret_key(key):
            found.update({raw, raw.replace("\\'", "'").replace("\\\\", "\\")})
    for key, run in _unquoted_runs(text):
        if _is_secret_key(key) and run.strip():
            found.add(run.strip())
            found.update(p for p in _PIECE_SPLIT_RE.split(run) if len(p) >= 3)
    if "@" in text and not _KV_START_RE.match(text):
        head = text[: text.rfind("@")]
        scheme = _SCHEME_PREFIX_RE.match(head)
        _, colon, password = head[scheme.end() if scheme else 0:].partition(":")
        if colon and password:
            found.update({password, password.split("@", 1)[0]})
            found.update(p for p in _PIECE_SPLIT_RE.split(password) if len(p) >= 3)
    return found | {unquote(v) for v in found}


class _Word(str):
    """A word of a connection string that its display does not show. :func:`redact` masks
    it as a whole word, case-insensitively, never as a substring of other text."""


_WORD_RE = re.compile(r"[^\W_]+")
# In error text a word may run on from an escape a driver or Python printed (``\xad``,
# ``\u200b``, ``\xc3\xa9``): the escape is its own token, so the letters after it are a word.
_TEXT_WORD_RE = re.compile(r"\\(?:x[0-9A-Fa-f]{2}|u[0-9A-Fa-f]{4}|U[0-9A-Fa-f]{8})|[^\W_]+")
#: Longest error text masked; the rest is cut. A driver's message is never this long but a
#: connection string it repeats can be, and masking is not linear in both together.
MAX_MASKED_TEXT = 8192
#: Most secret-word characters searched per word of error text; past it, every word of
#: three characters or more is masked (failing closed on an absurd connection string).
_MAX_WORD_SEARCH = 65536


#: What ``urllib.parse`` deletes from a URL before parsing it.
_URL_DELETED = str.maketrans("", "", "\t\r\n")


def _words(text: str) -> list[str]:
    return [w.casefold() for w in _WORD_RE.findall(text)]


def _forms(value: str) -> set[str]:
    """A filled-in value as a parser may hand it on: percent-decoded, without the line
    breaks Python's URL parser deletes, without libpq's backslashes, or as an IDNA host."""
    joined = value.translate(_URL_DELETED)
    forms = {value, unquote(value), joined, unquote(joined), re.sub(r"\\(.)", r"\1", value)}
    try:
        forms.add(value.encode("idna").decode("ascii"))
    except UnicodeError:  # not a host name
        pass
    return forms


def secrets_in(*sources: Any, source_type: str | None = None) -> list[str]:
    """Every credential in ``sources``, longest first.

    A source is a connection string (URL or libpq ``key=value`` form), a mapping of
    connection parameters, or ``None``. Anything else is ignored. Beyond
    relational-schema-analyzer's reading, a string is read as libpq and a driver would
    read it, including when it is malformed (:func:`_more_secrets_in`).

    Then, failing closed: every word of a connection string that its display
    (:func:`redact_connection_string`) does not show is returned as a :class:`_Word`, so a
    driver that echoes part of the string in another case, split at another character or
    cut shorter than any reading above still has it masked. A string r2g cannot parse is
    displayed as ``***``, so all its words are masked. ``source_type`` is what
    :func:`redact_connection_string` takes.
    """
    from relational_schema_analyzer.redact import secrets_in as rsa_secrets_in

    # relational-schema-analyzer's reading is quadratic in a long run of word characters;
    # a string past the cap is displayed as ``***``, so every word of it is masked below.
    from r2g.env_refs import ExpandedString

    found: set[str] = set(rsa_secrets_in(
        *(s for s in sources if not (isinstance(s, str) and len(s) > MAX_PARSED_DSN))
    ))
    for source in sources:
        if isinstance(source, ExpandedString):  # whatever part of the string they fill
            for value in source.values:
                found |= _forms(value)
        if isinstance(source, str) and source:
            source = str(source)  # its display, below, is of the text with values filled in
            if len(source) <= MAX_PARSED_DSN:
                found |= _more_secrets_in(source)
            shown = set(_words(redact_connection_string(source, source_type=source_type)))
            scheme = _SCHEME_RE.match(source.strip())
            if scheme:  # an engine's name is never a secret
                shown |= set(_words(scheme.group(0)))
            # Python's URL parser deletes tabs and line breaks before it reads a URL, so the
            # parts of a password they split reach its error messages joined.
            joined = source.translate(_URL_DELETED)
            found |= {_Word(w) for w in _words(source) + _words(joined) if w not in shown}
    # As a driver or Python may print a secret: escaped (repr) and as UTF-8 bytes.
    found |= {
        form
        for s in list(found)
        if not isinstance(s, _Word) and not (s.isascii() and s.isprintable() and "\\" not in s)
        for form in (s.encode("unicode_escape").decode("ascii"), str(s.encode("utf-8"))[2:-1])
    }
    return sorted((s for s in found if s), key=len, reverse=True)


def redact(text: str, secrets: Iterable[str]) -> str:
    """``text`` with every secret masked (longest first) and any ``user:pass@`` scrubbed.

    A secret of four characters or more is replaced wherever it occurs; then each word of
    ``text`` that is a word of a secret, or (three characters or longer) part of one, is
    masked whatever its case.
    """
    from relational_schema_analyzer.redact import redact as rsa_redact

    secrets = list(secrets)
    if len(text) > MAX_MASKED_TEXT:
        # Scrubbed before it is cut: the cut could drop the "@" that marks a credential.
        text = scrub_dsn_credentials(text)[:MAX_MASKED_TEXT] + " [truncated]"
    # A secret shorter than four characters is masked as a word only: replaced wherever
    # it occurs, a one-letter password would cut every word holding that letter. One that
    # is not a word (``!!``, ``#1``) is masked where it stands alone.
    exact = [s for s in secrets if not isinstance(s, _Word) and len(s) >= 4]
    short = [s for s in secrets if not isinstance(s, _Word) and len(s) < 4 and not s.isalnum()]
    masked = rsa_redact(text, exact)
    if short:
        masked = re.sub(
            r"(?<![^\s'\"`:=(@/,])(?:" + "|".join(map(re.escape, short)) + r")(?![^\s'\"`:,;)@/&.])",
            SECRET_MASK, masked,
        )
    masked = scrub_dsn_credentials(masked)
    words = {w for s in secrets for w in _words(s)}
    if not words:
        return masked
    haystack = "\x00".join(w for w in words if len(w) >= 3)
    every_long_word = len(haystack) > _MAX_WORD_SEARCH

    def secret(word: str) -> bool:
        w = word.casefold()
        return w in words or (len(w) >= 3 and (every_long_word or w in haystack))

    def mask(m: re.Match[str]) -> str:
        token = m.group(0)
        if token.startswith("\\"):
            return token
        if secret(token):
            return SECRET_MASK
        # After a backslash the first letter may be an escape's (``\\nTr0ub``), not the word's.
        if token[0] in "abfnrtv" and m.string[m.start() - 1:m.start()] == "\\" \
                and token[1:] and secret(token[1:]):
            return token[0] + SECRET_MASK
        return token

    return _TEXT_WORD_RE.sub(mask, masked)


def connection_error(what: str, err: BaseException, secrets: Iterable[str]) -> RuntimeError:
    """The exception to raise **``from None``** when a connection fails.

    ``"<what>: <DriverError>: <driver text, secrets masked>"``. ``from None`` matters: a
    chained ``__cause__`` is the driver's original exception, and any traceback prints it
    unmasked. An error marked ``masked`` (r2g wrote it, and it repeats no value) is kept whole:
    a word of the connection string could be an ordinary word of the explanation.
    """
    if getattr(err, "masked", False):
        return RuntimeError(f"{what}: {err}")
    return RuntimeError(f"{what}: {type(err).__name__}: {redact(str(err), secrets)}")


def same_type_error(err: Exception, secrets: Iterable[str]) -> Exception:
    """``err`` again with its text masked, to raise **``from None``**: the same type, so a
    caller that retries on it still does, or a ``RuntimeError`` where that cannot be built."""
    text = redact(str(err), secrets)
    try:
        again = type(err)(text)
        if str(again) == text:
            return again
    except Exception:  # a type whose constructor wants more than a message
        pass
    return RuntimeError(f"{type(err).__name__}: {text}")


@contextmanager
def masked_errors(connection_string: str, *, source_type: str | None = None) -> Iterator[None]:
    """Mask ``connection_string``'s credentials in any error raised inside, and keep the
    error's type: for work after the connection is made, whose errors may repeat it."""
    try:
        yield
    except Exception as err:
        raise same_type_error(
            err, secrets_in(connection_string, source_type=source_type)
        ) from None


def header_secret(value: str | None, what: str) -> str:
    """A token or API key as it can be sent in an HTTP header: without the line break a
    file or a copied line leaves at its end.

    Raises:
        ValueError: it holds a control character. The message does not repeat it; the
            HTTP client's would.
    """
    text = (value or "").strip()
    if any(unicodedata.category(c) == "Cc" for c in text):
        raise ValueError(f"{what} holds a line break or another control character")
    return text


def without_userinfo(url: str) -> tuple[str, tuple[str, str] | None]:
    """``url`` without its ``user:pass@``, and that user and password (decoded), or ``None``.

    HTTP clients log and report the URL they were given, so credentials are passed beside
    it. A URL that cannot be parsed is returned as written.
    """
    try:
        parts = urlsplit(url)
        user, password = parts.username, parts.password
    except ValueError:
        return url, None
    if "@" not in parts.netloc:
        return url, None
    bare = urlunsplit(parts._replace(netloc=parts.netloc.rpartition("@")[2]))
    if not user and not password:  # ``http://@host``: nothing to authenticate with
        return bare, None
    return bare, (unquote(user or ""), unquote(password or ""))


#: ``***`` where a display puts it for a credential: the whole of a value, or after a ``:``
#: or ``=`` and before what ends one. A real password may hold ``***`` among other characters.
_MASK_AS_VALUE_RE = re.compile(r"(?:^|[:=])\*{3}(?=$|[@;&\s])|" + re.escape("%2A%2A%2A"))


def refuse_masked(**values: Any) -> None:
    """Refuse to store a value that r2g itself masked: ``***`` shown by the Studio, MCP or
    the CLI and sent back would replace the credential it stands for."""
    for name, value in values.items():
        if isinstance(value, dict):
            refuse_masked(**{
                f"{name}.{k}": v for k, v in value.items() if str(k).lower() not in _SHOWN_PARAMS
            })
        elif isinstance(value, (list, tuple)):
            refuse_masked(**{f"{name}[{i}]": v for i, v in enumerate(value)})
        elif isinstance(value, str) and (
            value.strip() == SECRET_MASK
            if name in ("password", "token") else _MASK_AS_VALUE_RE.search(value)
        ):
            raise ValueError(
                f"{name.replace('_', ' ')} holds '***', r2g's mask for a hidden credential; "
                "enter the real value"
            )


def require_database(name: str | None) -> str:
    """The ArangoDB database to use, which the caller must name. The default used to be
    ``_system``, where ArangoDB keeps its own accounts and settings (PRD §5)."""
    if name is None or not name.strip():
        raise ValueError(
            "Name the ArangoDB database to use; there is no default. "
            "Use a dedicated one, not _system"
        )
    return name


def is_system_database(name: str | None) -> bool:
    """Whether ``name`` reaches ArangoDB's own ``_system`` database (PRD §5).

    The client puts the name into the URL as it is, so ``%5Fsystem`` and
    ``x/../_system`` reach it too: any part of the path that decodes to it counts.
    """
    path = name or ""
    while (decoded := unquote(path)) != path:
        path = decoded
    return any(part.strip().lower() == "_system" for part in re.split(r"[/\\?#]", path))


def refuse_system_database(name: str) -> str:
    """Refuse ``_system`` as the database to load into (PRD §5)."""
    if is_system_database(name):
        raise ValueError(
            "r2g does not load into _system, where ArangoDB keeps its own accounts and "
            "settings; name a dedicated database"
        )
    return name


def refuse_broker_credentials(brokers: str) -> None:
    """Refuse a broker list with ``user:pass@`` in it. Kafka takes none there, and its C
    client prints the list to stderr, where r2g cannot mask it."""
    if "@" in brokers:
        raise ValueError(
            "The Kafka broker list holds a user or password (an '@'); give host:port only"
        )


def resolve_env_ref(value: str) -> str:
    """Resolve a ``$ENV_VAR`` LLM API key to its environment value (else unchanged).

    Only for a name the operator typed (``--api-key``) or that the caller has checked
    (the Studio's ``_LLM_KEY_VARS``): it reads any variable. A stored catalog token goes
    through :func:`r2g.env_refs.resolve_token`. A plain value, or a reference to an unset
    variable, is returned as written.
    """
    if value and value.startswith("$"):
        return os.environ.get(value[1:], value)
    return value


#: ``source_params`` shown as they are: CSV parsing, the Kafka topic and subject, Snowflake's
#: view switch. A URL among them is shown as :func:`redact_connection_string` shows it.
_SHOWN_PARAMS = frozenset({
    "delimiter", "delimiter_label", "encoding", "has_header", "include_views", "null_values",
    "quotechar", "subject", "topic",
})
_URL_PARAMS = frozenset({"bootstrap_servers", "schema_registry_url"})


def _redact_params(params: dict) -> dict:
    """``source_params`` with every value r2g does not know to be harmless masked: a
    parameter's name does not say whether it holds a secret (``basic.auth.user.info``,
    ``sasl.jaas.config``), nor does its type."""
    out: dict = {}
    for key, value in params.items():
        name = str(key).lower()
        if name in _SHOWN_PARAMS:
            out[key] = value
        elif name in _URL_PARAMS and isinstance(value, str):
            out[key] = redact_connection_string(value)
        else:
            out[key] = SECRET_MASK
    return out


def redact_source_dump(dump: dict) -> dict:
    """Return a copy of a serialized ``SourceConfig`` with its DSN and secret parameters masked."""
    out = dict(dump)
    out["connection_string"] = redact_connection_string(
        out.get("connection_string") or "", source_type=out.get("source_type"))
    if out.get("source_params"):
        out["source_params"] = _redact_params(out["source_params"])
    return out


def redact_target_dump(dump: dict) -> dict:
    """Return a copy of a serialized ``TargetConfig`` with its password masked."""
    out = dict(dump)
    out["password"] = redact_for_display(out.get("password") or "")
    if out.get("endpoint"):
        out["endpoint"] = redact_connection_string(str(out["endpoint"]))
    return out


def redact_project_dump(dump: dict) -> dict:
    """Return a copy of a serialized ``ProjectConfig`` with its ArangoDB endpoint shown as
    a target's is: a project takes its target's endpoint, ``user:pass@`` included."""
    out = dict(dump)
    if out.get("arango_endpoint"):
        out["arango_endpoint"] = redact_connection_string(str(out["arango_endpoint"]))
    return out


def redact_catalog_dump(dump: dict) -> dict:
    """Return a copy of a serialized ``CatalogConfig`` with its token, endpoint and every
    provider parameter's value masked."""
    out = dict(dump)
    if out.get("params"):
        out["params"] = {k: SECRET_MASK for k in out["params"]}
    out["token"] = redact_for_display(out.get("token") or "")
    if out.get("endpoint"):
        out["endpoint"] = redact_connection_string(str(out["endpoint"]))
    return out


#: What a catalog asset's ``connection_hint`` says besides addresses.
_SHOWN_HINTS = frozenset({"service", "servicetype", "database", "schema"})


def redact_asset_dump(dump: dict) -> dict:
    """Return a copy of a serialized ``CatalogAsset`` with its service's addresses masked:
    a catalog may hold ``user:pass@`` in a broker list, a registry URL or a host."""
    out = dict(dump)
    out["connection_hint"] = {
        k: v if str(k).lower() in _SHOWN_HINTS or v is None else redact_connection_string(str(v))
        for k, v in (out.get("connection_hint") or {}).items()
    }
    return out


# ── Showing a connection string ─────────────────────────────────────────────
#
# A connection string is shown rebuilt from the parts that tell sources apart, never masked
# in place: a password that r2g's parser reads differently from the driver (a ``#`` or ``?``
# in a URL's password, an escaped quote in a libpq value) would survive in-place masking,
# but it is never written out when only parsed, allowlisted parts are. A string r2g cannot
# parse completely is masked whole.

#: Query parameters shown with their value; a secret one shows its name, any other is
#: shown as ``***`` (an unknown name may be a piece of a password an unencoded ``&`` split).
_SHOWN_QUERY_KEYS = frozenset({
    "account", "application_name", "authenticator", "charset", "compress", "connect_timeout",
    "client_session_keep_alive", "database", "db", "encrypt", "include_views", "login_timeout",
    "network_timeout", "role", "schema", "secure", "sslcert", "sslcrl", "sslmode", "sslrootcert",
    "target_session_attrs", "timezone", "trustservercertificate", "warehouse",
})
#: libpq parameters shown with their value.
_SHOWN_LIBPQ_KEYS = frozenset({
    "application_name", "channel_binding", "connect_timeout", "dbname", "gssencmode", "host",
    "hostaddr", "load_balance_hosts", "port", "sslcert", "sslcrl", "sslcrldir", "sslmode",
    "sslrootcert", "target_session_attrs", "user",
})
#: Every libpq keyword (PostgreSQL 17), for reading ``key=value`` without psycopg.
_LIBPQ_KEYWORDS = _SHOWN_LIBPQ_KEYS | frozenset({
    "client_encoding", "fallback_application_name", "gssdelegation", "gsslib", "keepalives",
    "keepalives_count", "keepalives_idle", "keepalives_interval", "krbsrvname",
    "max_protocol_version", "min_protocol_version", "options", "passfile", "password",
    "replication", "require_auth", "requirepeer", "service", "ssl_max_protocol_version",
    "ssl_min_protocol_version", "sslcert", "sslcertmode", "sslcompression", "sslcrl",
    "sslcrldir", "sslkey", "sslnegotiation", "sslpassword", "sslrootcert", "sslsni",
    "tcp_user_timeout",
})
#: ODBC keywords shown with their value.
_SHOWN_ODBC_KEYS = frozenset({
    "addr", "address", "applicationintent", "authentication", "connection timeout", "database",
    "driver", "encrypt", "initial catalog", "multisubnetfailover", "port", "server",
    "trustservercertificate", "uid", "user", "user id",
})
_MASKED_IN_QUERY = "%2A%2A%2A"

_SCHEME_RE = re.compile(r"[A-Za-z][\w+.\-]*:")
_ENV_REF_RE = re.compile(r"\$\{?\w+\}?")
# What a shown part may hold. Anything else may be a piece of a password that r2g's parser
# put in the wrong part, so the whole string is masked instead.
_SAFE_USER_RE = re.compile(r"[\w.\-$%+]*")
# As libpq reads them (decoded): an Azure-style user holds "@", a database a space, and a
# host may be a Unix-socket directory.
_SAFE_PG_USER_RE = re.compile(r"[\w.\-$%+@]*")
_SAFE_PG_DB_RE = re.compile(r"[\w.\-$%+ ]*")
_SOCKET_DIR_RE = re.compile(r"/[\w.\-/]*")
_WINDOWS_PATH_RE = re.compile(r"[A-Za-z]:[\\/][^@:]*")
_SAFE_HOST_RE = re.compile(r"(?:\[[0-9A-Fa-f:.]+\]|[\w.\-$%]+)(?::(\d*))?")
_SAFE_PATH_RE = re.compile(r"/?[\w.\-$%]*(?:/[\w.\-$%]*)*")
_SAFE_VALUE_RE = re.compile(r"[\w.\-$:/,%+]*")
_SAFE_ODBC_VALUE_RE = re.compile(r"[\w.\-$:/,% ]*")
_LIBPQ_PAIR_RE = re.compile(r"\s*(\w+)\s*=\s*('(?:[^'\\]|\\.)*'|(?:[^\s'\\]|\\.)+)")
_ODBC_PAIR_RE = re.compile(r"\s*([A-Za-z][A-Za-z ]*?)\s*=\s*(\{(?:[^}]|\}\})*\}|[^;{}=]*?)\s*(?:;|$)")


#: Characters that separate a URL's parts. Percent-encoded in a user, host or path they are
#: a credential in the wrong part (``user%3Apass@``), which a reader decodes at sight.
_ENCODED_SEPARATOR_RE = re.compile(r"[:@/?#\s]")


def _hides_a_separator(part: str) -> bool:
    """Whether decoding ``part`` (as often as it was encoded) uncovers a URL separator."""
    decoded = unquote(part)
    while decoded != part:
        if _ENCODED_SEPARATOR_RE.search(decoded):
            return True
        part, decoded = decoded, unquote(decoded)
    return False


def _hosts_ok(hosts: str) -> bool:
    """Whether every one is a host with, at most, a port a host can have: the digits after
    ``root:`` may be a password."""
    for host in hosts.split(","):
        m = _SAFE_HOST_RE.fullmatch(host)
        if not m or _hides_a_separator(host):
            return False
        if m.group(1) and (len(m.group(1)) > 5 or int(m.group(1)) > 65535):
            return False
    return True


def _value_shown(key: str, value: str) -> bool:
    """Whether a shown keyword's value holds only what that keyword should: a user or a
    database with ``:`` or ``@``, or a host with ``@``, is a misplaced credential."""
    name = key.strip().lower()
    if name == "user":  # libpq's, decoded
        return bool(_SAFE_PG_USER_RE.fullmatch(value))
    if name == "dbname":
        return bool(_SAFE_PG_DB_RE.fullmatch(value))
    if name in ("uid", "user id", "database", "initial catalog"):
        return bool(_SAFE_USER_RE.fullmatch(value))
    if name == "host" and _SOCKET_DIR_RE.fullmatch(value):
        return True
    if name in ("host", "hostaddr", "server", "address", "addr"):
        return _hosts_ok(value.removeprefix("tcp:"))
    return bool(_SAFE_ODBC_VALUE_RE.fullmatch(value))


def _show_query(pairs: Iterable[tuple[str, str]], shown_keys: frozenset[str]) -> str:
    out = []
    for key, value in pairs:
        name = key.lower()
        if name in shown_keys and _SAFE_VALUE_RE.fullmatch(value):
            out.append(f"{key}={value}")
        elif name in shown_keys or name in _LIBPQ_KEYWORDS or _is_secret_key(name):
            out.append(f"{key}={_MASKED_IN_QUERY}")
        else:
            out.append(_MASKED_IN_QUERY)
    return "&".join(out)


def _show_postgres_url(scheme: str, reading: dict[str, str]) -> str:
    """A PostgreSQL URI as libpq reads it, so a password holding ``#``, ``?`` or ``/`` is
    told apart from the host, path and query as the driver tells it apart."""
    user = reading.get("user", "")
    hosts = reading.get("host", "").split(",") if reading.get("host") else []
    ports = reading.get("port", "").split(",") if reading.get("port") else []
    dbname = reading.get("dbname", "")
    if not _SAFE_PG_USER_RE.fullmatch(user) or not _SAFE_PG_DB_RE.fullmatch(dbname):
        return SECRET_MASK
    user, dbname = quote(user, safe=""), quote(dbname, safe="")
    netloc_hosts = []
    for i, host in enumerate(hosts or [""]):
        port = ports[i] if i < len(ports) else (ports[0] if len(ports) == 1 else "")
        if _SOCKET_DIR_RE.fullmatch(host):
            host = quote(host, safe="")
        elif ":" in host and not host.startswith("["):
            host = f"[{host}]"
        shown = f"{host}:{port}" if port else host
        if shown and not (_SAFE_HOST_RE.fullmatch(shown) if host.startswith("%2F") else _hosts_ok(shown)):
            return SECRET_MASK
        netloc_hosts.append(shown)
    netloc = ",".join(netloc_hosts)
    if user or "password" in reading:
        netloc = f"{user}:{SECRET_MASK}@{netloc}" if "password" in reading else f"{user}@{netloc}"
    rest = [(k, v) for k, v in reading.items() if k not in ("user", "password", "host", "port", "dbname")]
    query = _show_query(rest, _SHOWN_LIBPQ_KEYS)
    return f"{scheme}://{netloc}" + (f"/{dbname}" if dbname else "") + (f"?{query}" if query else "")


def _show_url(text: str, safe_path: re.Pattern[str] = _SAFE_PATH_RE) -> str:
    scheme = text.split(":", 1)[0]
    if scheme.lower() in ("postgres", "postgresql"):
        reading = _libpq_reading(text)
        if reading is not None:
            return _show_postgres_url(scheme, reading)
    try:
        # urlsplit reads no scheme holding "_" (SASL_SSL://): parse under a stand-in.
        parts = urlsplit("x" + text[len(scheme):])._replace(scheme=scheme)
        query = parse_qsl(parts.query, keep_blank_values=True)
    except ValueError:
        return SECRET_MASK
    # A password holding "/", "?" or "#" ends the netloc early; the rest of it lands in the
    # path, query or fragment, which then fail their checks or hold the "@".
    if parts.fragment or "@" in parts.path + parts.query:
        return SECRET_MASK
    userinfo, at, hosts = parts.netloc.rpartition("@")
    if hosts and not _hosts_ok(hosts):
        return SECRET_MASK
    if not safe_path.fullmatch(parts.path) or any(map(_hides_a_separator, parts.path.split("/"))):
        return SECRET_MASK
    netloc = hosts
    if at:
        user, colon, _ = userinfo.partition(":")
        if not _SAFE_USER_RE.fullmatch(user) or _hides_a_separator(user):
            return SECRET_MASK
        netloc = f"{user}:{SECRET_MASK}@{hosts}" if colon else f"{user}@{hosts}"
    return urlunsplit((parts.scheme, netloc, parts.path, _show_query(query, _SHOWN_QUERY_KEYS), ""))


def _libpq_pairs(text: str) -> list[tuple[str, str]] | None:
    reading = _libpq_reading(text)
    if reading is not None:
        return list(reading.items())
    pairs, pos = [], 0
    while pos < len(text.rstrip()):
        m = _LIBPQ_PAIR_RE.match(text, pos)
        if not m or m.group(1).lower() not in _LIBPQ_KEYWORDS:
            return None  # not fully understood as libpq, so not shown as libpq
        pairs.append((m.group(1), m.group(2)))
        pos = m.end()
    return pairs or None


def _quote_libpq(value: str) -> str:
    if value and not re.search(r"[\s'\\]", value):
        return value
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _show_odbc(text: str) -> str:
    pairs, pos, end = [], 0, len(text.rstrip())
    while pos < end:
        m = _ODBC_PAIR_RE.match(text, pos)
        if not m or m.end() == pos:
            return SECRET_MASK  # not fully understood, so not shown
        pairs.append((m.group(1), m.group(2)))
        pos = m.end()
    if not pairs:
        return SECRET_MASK
    shown = []
    for key, value in pairs:
        inner = value[1:-1] if value.startswith("{") else value
        if key.strip().lower() in _SHOWN_ODBC_KEYS and _value_shown(key, inner):
            shown.append(f"{key}={value}")
        else:
            shown.append(f"{key}={SECRET_MASK}")
    return ";".join(shown)


#: Source types whose connection string is a directory or a table location, not a DSN.
_PATH_SOURCES = frozenset({"csv", "delta"})
_PLAIN_PATH_RE = re.compile(r"(?:~|\.{0,2})/[^@:]*")
#: A storage location's path: what a table directory's name may hold as well.
_SAFE_LOCATION_RE = re.compile(r"[\w.\-$%=+, /]*")


def _show_plain(text: str, source_type: str | None = None) -> str:
    """A string with no scheme or ``=``: shown when it reads as a path or a broker or host
    list. Anything else (``root:12345678``, ``password hunter2``) may be a password."""
    if source_type in _PATH_SOURCES:
        # A database's string saved under the wrong type, or a URL without its scheme.
        rooted = _PLAIN_PATH_RE.match(text) or _WINDOWS_PATH_RE.match(text)
        suspect = r"\?|:[^/\\]*@" if rooted else r"[?@:;]"
        spaced_pairs = not rooted and "=" in text and bool(re.search(r"\s", text))
        if spaced_pairs or re.search(suspect, text) or scrub_dsn_credentials(text) != text:
            return SECRET_MASK
        return text
    if source_type not in (None, "kafka"):
        return SECRET_MASK  # a database's connection string is a URL or key=value pairs
    if _hosts_ok(text) or _WINDOWS_PATH_RE.fullmatch(text) or _PLAIN_PATH_RE.fullmatch(text):
        return text
    return SECRET_MASK


_URL_LIST_RE = re.compile(r",(?=[A-Za-z][\w+.\-]{0,30}://)")


def redact_connection_string(url: str, *, source_type: str | None = None) -> str:
    """A connection string as callers are shown it: rebuilt from host, port, database,
    user and named non-secret parameters, every other value masked.

    A URL keeps its scheme, user, hosts and path (a PostgreSQL URI as libpq reads it); a
    libpq ``key=value`` or ODBC ``Key=Value;`` string keeps the keywords that identify a
    source. A ``$VAR`` reference, a path or a broker list holds no credential and is shown
    as written. A part holding characters it should not, or anything r2g cannot parse
    completely, makes the whole string ``***``.

    ``source_type``, where the caller knows it, says what a string with no scheme is: a
    directory (``csv``, ``delta``), a broker list (``kafka``), or, for a database, a mistake.
    """

    # As it was written: a filled-in value is not for display, wherever in the string it is.
    url = getattr(url, "written", url)
    if not url:
        return ""
    text = url.strip()
    if len(text) > MAX_PARSED_DSN:
        return SECRET_MASK
    if _ENV_REF_RE.fullmatch(text):
        return text
    urls = _URL_LIST_RE.split(text)
    if len(urls) > 1:  # several coordinators, or brokers, each with its scheme
        shown = [redact_connection_string(u, source_type=source_type) for u in urls]
        return SECRET_MASK if SECRET_MASK in shown else ",".join(shown)
    if _SCHEME_RE.match(text) and ("//" in text or "?" in text or "@" in text):
        return _show_url(text, _SAFE_LOCATION_RE if source_type in _PATH_SOURCES else _SAFE_PATH_RE)
    if source_type in _PATH_SOURCES:
        return _show_plain(text, source_type)
    if "=" in text:
        pairs = _libpq_pairs(text)
        if pairs is not None:
            return " ".join(
                f"{k}={_quote_libpq(v) if k.lower() in _SHOWN_LIBPQ_KEYS and _value_shown(k, v) else SECRET_MASK}"
                for k, v in pairs
            )
        return _show_odbc(text) if ";" in text else SECRET_MASK
    return _show_plain(text, source_type)


#: Bind addresses that listen only on this machine, where the Studio and the MCP server
#: run without a token. Not ``""``: an empty bind address listens on every interface.
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})

def error_number(err: Exception) -> str:
    """Which error ArangoDB gave, without its text, which may hold a row's values."""
    code, status = getattr(err, "error_code", None), getattr(err, "http_code", None)
    if isinstance(code, int):
        return f"ArangoDB error {code} (HTTP {status})"
    return type(err).__name__


#: Characters that show as nothing, or as a space, though Unicode calls them letters or marks.
_BLANK = frozenset("\u034f\u115f\u1160\u17b4\u17b5\u2800\u3164\uffa0").union(
    map(chr, (*range(0x180B, 0x1810), *range(0xFE00, 0xFE10), *range(0xE0100, 0xE01F0))))


def one_line(text: str) -> str:
    """``text`` with every control, line-separator or invisible character written as its
    escape.

    Names from a source or a mapping are written into ``#`` comment lines of files an
    operator runs or a tool reads: generated import scripts, R2RML mappings. A newline
    in one would end the comment and make the rest of the name a command, or a triple.
    Escaping (``\\n``, ``\\x00``, ``\\u2028``) keeps it on its line and still readable.
    """
    out = []
    for ch in text:
        if (unicodedata.category(ch)[0] in "CZ" and ch != " ") or ch in _BLANK:
            out.append(ch.encode("unicode_escape").decode("ascii"))
        else:
            out.append(ch)
    return "".join(out)
