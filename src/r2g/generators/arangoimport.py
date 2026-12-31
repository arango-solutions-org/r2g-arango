from __future__ import annotations

import json
import os
import shlex
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from r2g.config import _base_pg_type_name, edge_end_collection, pg_type_to_json_type
from r2g.connectors.base import check_null_marker, table_output_file
from r2g.log import get_logger
from r2g.pg_values import key_differs_from_text
from r2g.security import one_line, redact_connection_string, require_database, without_userinfo
from r2g.types import CollectionMapping, EdgeDefinition, MappingConfig, Schema

logger = get_logger(__name__)

_VALID_ON_DUPLICATE = frozenset({"error", "update", "replace", "ignore"})


#: How the password is referenced in every generated command.
#:
#: ArangoDB's client tools resolve a startup option wrapped in at signs from
#: the environment (``--server.password @ARANGO_PASSWORD@``). Their own help
#: text gives the reason: it "helps to expose the password less, like to the
#: process list". A plain ``"$ARANGO_PASSWORD"`` is expanded by the shell
#: before exec, so the secret is visible in ``ps`` to every user on the host
#: for as long as the import runs.
PASSWORD_ENV_REF = "@ARANGO_PASSWORD@"


#: The loaders a generated script can call. ``arangoimport`` ships with
#: ArangoDB and is the default. ``arangox`` is the import tool from
#: arango-solutions-org/arangodb-data-tools-rs, chosen with ``loader="arangox"``;
#: it needs no ArangoDB client tools, so its scripts create the named graph with
#: ``arangox graph create`` rather than arangosh.
LOADERS: tuple[str, ...] = ("arangoimport", "arangox")

#: The arangox release these scripts are written and tested against, and the
#: oldest one they accept; see ``ARANGOX_VERSION_CHECK``.
ARANGOX_VERSION = "v0.1.5"


def _check_loader(loader: str) -> None:
    if loader not in LOADERS:
        raise ValueError(f"loader must be one of {list(LOADERS)}, got {loader!r}")


#: Shell preamble that turns a silently-discarded row into a failed script.
#:
#: arangoimport discards a row whose raw CSV token is not a legal JSON value
#: for the type it was told to use -- an empty field in a column typed
#: ``number`` is the common case -- and **exits 0 anyway**, so ``set -e`` does
#: not fire and the script reports success with rows missing. Its
#: ``--max-errors`` option is not a usable guard: measured on ArangoDB 3.12.4,
#: fifty discarded rows still exit 0 whenever at least one row loaded, and it
#: only returns non-zero when every row failed.
#:
#: The summary arangoimport prints is the reliable signal, so each import runs
#: through this wrapper, which fails the script when the count is not zero.
#: A missing summary also fails: the wrapper fails closed, never open.
#:
#: The summary does not count an import that never started. When the collection
#: cannot be created or opened (a name ArangoDB refuses, a user without write
#: access), arangoimport logs an ``ERROR``, sends no rows, prints zeros in the
#: summary and exits 0 (measured on 3.12.12). A rejected row is logged as a
#: ``WARNING``, so any ``ERROR`` line fails the script. No row can forge one:
#: arangoimport's own lines start with the time, and a row's text comes after a
#: brace or a quote.
#:
#: One kind of rejection is the correct outcome: a CSV-direct edge whose
#: foreign key is NULL. ``_to`` is built from the FK column plus
#: ``--to-collection-prefix``, so a NULL arrives as the bare prefix
#: (``customers/``) and the server rejects it. There is nothing for that edge
#: to point to, so skipping it loses no data; failing on it would stop every
#: load of a schema with an optional FK. (JSONL mode drops those edges before
#: writing the file, so it never reaches arangoimport.)
#:
#: arangoimport logs at most 20 rejected documents however many there are
#: (measured on 3.12.11: 150 rejections, 20 logged), so the rejections cannot
#: be classified one by one. The ``null-fk-ok`` policy therefore accepts them
#: only when the generator knows the FK column is nullable, *and* every
#: rejection that was logged is a NULL-FK one. Any logged rejection of another
#: kind fails the script. Edge rows carry nothing but the two endpoints (every
#: other column is removed and none gets number or boolean coercion), so the
#: only other way to reject one is an FK value that is not a legal document
#: key. With an enforced FK that value is also the parent's primary key, whose
#: document import already failed under ``strict``. With an unenforced or
#: inferred FK, an orphan value of that kind falling beyond the first 20 logged
#: rejections is counted as a NULL FK: that is this guard's known limit.
#:
#: The wrapper also keeps ``--overwrite`` whole for a collection that several
#: CSVs load. Only the first import into it carries the flag (see
#: ``_import_overwrites``), but arangoimport empties a collection with its first
#: request, so a CSV with no rows leaves it as it was (measured on 3.12.12). The
#: next import would then add to an earlier load's rows, and a CSV-direct edge
#: has no key, so those would double. ``run_import`` therefore passes the flag
#: on to the next import into that collection; arangoimport takes the last value
#: of a repeated option.
IMPORT_GUARD = r'''
# arangoimport exits 0 even when it discards rows, so `set -e` cannot catch a
# partial load. Its printed summary is the reliable signal; check that instead.
#   run_import <label> strict|null-fk-ok <command...>
not_emptied="/"
run_import() {
  local label="$1" policy="$2"; shift 2
  # No collection name holds a "/". If the import meant to empty this one had no
  # rows, it is not empty yet, so this import does it.
  case "$not_emptied" in
    *"/$label/"*)
      not_emptied="${not_emptied%%"/$label/"*}/${not_emptied#*"/$label/"}"
      set -- "$@" --overwrite true ;;
  esac
  # Each argument whole: a column name may hold the text " --overwrite true ".
  local output created arg option="" overwrites=""
  for arg in "$@"; do
    if [ "$option" = "--overwrite" ]; then
      if [ "$arg" = "true" ]; then overwrites=yes; else overwrites=""; fi
    fi
    option="$arg"
  done
  if ! output="$("$@" 2>&1)"; then
    printf '%s\n' "$output" >&2
    echo "FAILED: $label (arangoimport returned non-zero)" >&2
    exit 1
  fi
  printf '%s\n' "$output"
  # A collection that cannot be created or opened: no rows are sent, and the
  # summary shows no errors.
  local failure
  failure="$(printf '%s\n' "$output" | grep -m1 -E '^[0-9][^{"]* (ERROR|FATAL) [[{]' || true)"
  if [ -n "$failure" ]; then
    printf '%s\n' "$failure" >&2
    echo "FAILED: $label (arangoimport stopped at the error above, but exits 0)" >&2
    exit 1
  fi
  local errors logged null_fk
  errors="$(printf '%s\n' "$output" | sed -n 's|^warnings/errors: *\([0-9][0-9]*\).*|\1|p' | tail -1)"
  if [ -z "$errors" ]; then
    echo "FAILED: $label (no 'warnings/errors:' summary; cannot confirm every row loaded)" >&2
    exit 1
  fi
  created="$(printf '%s\n' "$output" | sed -n 's|^created: *\([0-9][0-9]*\).*|\1|p' | tail -1)"
  if [ -n "$overwrites" ] && [ "$errors" -eq 0 ] && [ "${created:-0}" -eq 0 ]; then
    not_emptied="$not_emptied$label/"
  fi
  [ "$errors" -eq 0 ] && return 0
  # An edge whose foreign key is NULL reaches the server as the bare prefix
  # ("customers/") and is rejected; it has nothing to point to, so skipping it
  # is correct. Accept that only for a nullable FK, and only if every logged
  # rejection is of that kind (arangoimport logs at most 20 of them).
  logged="$(printf '%s\n' "$output" | grep -c 'offending ' || true)"
  null_fk="$(printf '%s\n' "$output" | grep -cE 'offending document: .*"_(from|to)":"[^"/]+/"[,}]' || true)"
  if [ "$policy" = "null-fk-ok" ] && [ "$logged" -gt 0 ] && [ "$null_fk" -eq "$logged" ]; then
    echo "NOTE: $label skipped $errors edge(s) whose foreign key is NULL (nothing to link to)."
    return 0
  fi
  echo "FAILED: $label discarded $errors row(s); the load is incomplete." >&2
  echo "        arangoimport reports this as a warning and exits 0, so this" >&2
  echo "        check exists to stop the script rather than report success." >&2
  exit 1
}
'''


#: Shell function an arangox script runs before anything else.
#:
#: arangox before 0.1.4 sent ``--overwrite`` with every batch, so a collection
#: larger than one batch kept only its last while the import reported every
#: document created and exited 0; 0.1.5 added ``--null-value``. The script stops
#: on a release older than the one it is tested against, and on one whose version
#: it cannot read, before it deletes anything.
ARANGOX_VERSION_CHECK = r'''
# Written for arangox @MIN@. A release before 0.1.4 loses documents when given
# --overwrite and reports success.
require_arangox() {
  local have major=0 minor=0 patch=0
  have="$(arangox --version 2>/dev/null | sed -n 's|^arangox \([0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\).*|\1|p' || true)"
  IFS=. read -r major minor patch <<< "$have"
  if [ -z "$have" ] || [ $((major * 1000000 + minor * 1000 + patch)) -lt @MIN_NUMBER@ ]; then
    echo "FAILED: this script needs arangox @MIN@ or later on your PATH; found ${have:-none it can read}." >&2
    echo "        Nothing was loaded or deleted." >&2
    exit 1
  fi
}
require_arangox
'''.replace("@MIN@", ARANGOX_VERSION.lstrip("v")).replace(
    "@MIN_NUMBER@",
    str(sum(int(n) * w for n, w in zip(ARANGOX_VERSION.lstrip("v").split("."), (1000000, 1000, 1)))),
)


#: Shell preamble for an arangox script: its counterpart of ``IMPORT_GUARD``.
#:
#: arangox exits non-zero when the server rejects a document, so ``set -e``
#: would catch that on its own. What exits 0 is an edge row whose ``_from`` or
#: ``_to`` is empty: arangox skips it and counts it as ``skipped_no_edge`` in
#: the one JSON line it prints on stdout (progress goes to stderr). That is the
#: right outcome for a nullable foreign key and data loss for a NOT NULL one,
#: so the policy is the same as ``run_import``'s, decided by the generator
#: from the schema. A result that is missing, or not ``ok``, fails closed.
#:
#: The other is an ``--overwrite`` import with nothing to send (a table with no
#: rows, or an edge whose foreign key is always NULL): arangox empties the
#: collection when its first batch is ready, so it leaves an earlier load's
#: documents there. ``check_emptied`` stops the script if there are any.
#:
#: The JSON is read with sed because the script must not need jq or Python.
#: arangox prints its keys sorted. ``collection`` (the only free text) sorts
#: before ``skipped_no_edge`` and ``status``, so their last match is always
#: arangox's own; a quote inside it is escaped, so it cannot spell ``"batches":``.
ARANGOX_GUARD = r'''
# arangox skips an edge row whose foreign key is empty, counts it, and exits 0.
# That is right for a nullable foreign key and data loss for a NOT NULL one.
#   run_arangox <label> strict|null-fk-ok <command...>
run_arangox() {
  local label="$1" policy="$2"; shift 2
  local result
  if ! result="$("$@")"; then
    [ -z "$result" ] || printf '%s\n' "$result" >&2
    echo "FAILED: $label (arangox returned non-zero)" >&2
    exit 1
  fi
  printf '%s\n' "$result"
  local batches status skipped
  batches="$(printf '%s\n' "$result" | sed -n 's|.*"batches":\([0-9][0-9]*\).*|\1|p' | tail -1)"
  status="$(printf '%s\n' "$result" | sed -n 's|.*"status":"\([a-z_]*\)".*|\1|p' | tail -1)"
  skipped="$(printf '%s\n' "$result" | sed -n 's|.*"skipped_no_edge":\([0-9][0-9]*\).*|\1|p' | tail -1)"
  if [ "$status" != "ok" ] || [ -z "$skipped" ] || [ -z "$batches" ]; then
    echo "FAILED: $label (no ok result from arangox; cannot confirm every row loaded)" >&2
    exit 1
  fi
  local arg overwrites=""
  for arg in "$@"; do  # each argument whole: a column name may hold the text
    if [ "$arg" = "--overwrite" ]; then overwrites=yes; fi
  done
  if [ -n "$overwrites" ] && [ "$batches" -eq 0 ]; then check_emptied "$label"; fi
  [ "$skipped" -eq 0 ] && return 0
  if [ "$policy" = "null-fk-ok" ]; then
    echo "NOTE: $label skipped $skipped edge(s) whose foreign key is NULL (nothing to link to)."
    return 0
  fi
  echo "FAILED: $label skipped $skipped edge row(s) with an empty foreign key, which" >&2
  echo "        the schema declares NOT NULL; the load is incomplete." >&2
  exit 1
}
'''


#: Shell function ``run_arangox`` calls when an ``--overwrite`` import had
#: nothing to send, so arangox did not empty the collection.
#:
#: Stopping only when documents are there lets a first load of an empty table
#: through. ``arangox export`` writes only to a file, so the count goes through
#: a temporary one.
ARANGOX_EMPTY_CHECK = r'''
# With nothing to load, `arangox import --overwrite` leaves the collection as it
# was. Stop if an earlier load's documents are still in it.
#   check_emptied <collection>
check_emptied() {
  local name tmp count
  name="$(printf '%s' "$1" | sed 's|[\"]|\\&|g')"
  tmp="$(mktemp)"
  if ! arangox export --endpoint "$ARANGO_ENDPOINT" --database "$ARANGO_DB" \
      --username "$ARANGO_USER" --password-env ARANGO_PASSWORD \
      --query 'RETURN COLLECTION_COUNT(@name)' --bind-vars "{\"name\":\"$name\"}" \
      --output "$tmp" --format jsonl >/dev/null; then
    rm -f "$tmp"
    echo "FAILED: $1 (could not count the documents already in the collection)" >&2
    exit 1
  fi
  count="$(tr -d '[:space:]' < "$tmp")"
  rm -f "$tmp"
  if [ "$count" != "0" ]; then
    echo "FAILED: $1 had nothing to load, so arangox did not empty it, and it still holds" >&2
    echo "        ${count:-an unknown number of} document(s) from before. Empty it, then re-run this script." >&2
    exit 1
  fi
}
'''


def _guard_preamble(loader: str) -> str:
    return ARANGOX_EMPTY_CHECK + ARANGOX_GUARD if loader == "arangox" else IMPORT_GUARD


def _version_check_lines(loader: str) -> list[str]:
    return [ARANGOX_VERSION_CHECK.strip(), ""] if loader == "arangox" else []


def _import_overwrites(overwrite: bool, collection: str, emptied: set[str]) -> bool:
    """Whether the next CSV-direct import into ``collection`` gets ``--overwrite``.

    Several mappings can load one collection, each from its own table's CSV. Only
    the first import into it overwrites: another would delete what the first
    loaded. ``emptied`` holds the collections already seen, and is updated. JSONL
    mode has no need of this: its one file per collection holds every mapping's
    rows, so each import of it may overwrite.
    """
    first = collection not in emptied
    emptied.add(collection)
    return overwrite and first


#: The target in a script that reads it from the environment, with ``@`` doubled as
#: :func:`_client_arg` does: ArangoDB's tools would read ``@NAME@`` in a user name as the
#: value of that variable, and send it to the server.
_CLIENT_TARGET = ('"${ARANGO_ENDPOINT//@/@@}"', '"${ARANGO_DB//@/@@}"', '"${ARANGO_USER//@/@@}"')


def _client_arg(value: str) -> str:
    """``value`` as one shell word that ``arangoimport`` or ``arangosh`` reads back unchanged.

    They replace ``@NAME@`` in any option with that environment variable, which is how the
    password reaches them (``PASSWORD_ENV_REF``), so a table or column so named would put
    the password into a collection or field name. ``@@`` is their escape for ``@``.
    arangox reads options as they are: use ``shlex.quote`` alone for it.
    """
    return shlex.quote(value.replace("@", "@@"))


def _shell_comment(text: str) -> str:
    """A ``# ...`` line that stays one comment line, whatever ``text`` holds.

    Table, column and collection names reach these comments from the source or the
    mapping; :func:`r2g.security.one_line` keeps a newline in one from ending the
    comment and making the rest of the name a command the operator runs.
    """
    return "# " + one_line(text)


def _guarded(
    command: str, label: str, *, null_fk_ok: bool = False, loader: str = "arangoimport"
) -> str:
    """Wrap an import invocation so a lost row fails the script.

    ``command`` is a backslash-continued ``arangoimport ...`` or ``arangox ...``
    string, so prefixing the shell function, its label and its policy is all
    that is required. ``null_fk_ok`` is for a CSV-direct edge import whose FK
    column is nullable; see ``IMPORT_GUARD`` and ``ARANGOX_GUARD``.
    """
    policy = "null-fk-ok" if null_fk_ok else "strict"
    runner = "run_arangox" if loader == "arangox" else "run_import"
    return f"{runner} {shlex.quote(label)} {policy} {command}"


def _endpoint_default(endpoint: str) -> str:
    """The line that sets ``ARANGO_ENDPOINT`` in a script that holds no secret: the endpoint
    without its ``user:pass@`` (the script passes the user and password itself), or, where
    a credential may still be in it, a line that asks for the variable."""
    bare = without_userinfo(endpoint)[0]
    if redact_connection_string(bare) != bare:
        return ': "${ARANGO_ENDPOINT:?set it: the target endpoint is not a plain URL, so it is not written here}"'
    return _bash_env_default("ARANGO_ENDPOINT", bare)


def _bash_env_default(var_name: str, value: str) -> str:
    """A line that sets ``var_name`` to ``value`` unless the caller set it.

    The default is a plain assignment, where ``shlex.quote`` means what it
    says. Inside ``"${VAR:-...}"`` bash keeps single quotes as part of the
    value and still expands ``$``, so a default containing a space, ``!`` or
    ``$`` used to arrive quoted, or abort the script under ``set -u``.
    """
    if value == "":
        return f'{var_name}="${{{var_name}:-}}"'
    return f'[ -n "${{{var_name}:-}}" ] || {var_name}={shlex.quote(value)}'


def _collection_mapping_for_ref(
    config: MappingConfig,
    name: str,
) -> CollectionMapping | None:
    for key, mapping in config.collections.items():
        if name in (key, mapping.source_table, mapping.target_collection):
            return mapping
    return None


def _source_table_for_ref(config: MappingConfig, name: str) -> str:
    mapping = _collection_mapping_for_ref(config, name)
    return mapping.source_table if mapping is not None else name


def _target_collection_for_ref(config: MappingConfig, name: str) -> str:
    mapping = _collection_mapping_for_ref(config, name)
    return mapping.target_collection if mapping is not None else name


def _edge_end_collections(config: MappingConfig, edge: EdgeDefinition) -> tuple[str, str]:
    """The collections ``edge`` starts and ends at, by the rule the loader uses
    (r2g-arango#176): the collection it names where its table is mapped more than once.
    An end naming no mapped table may still name a collection by key or name."""
    return (
        edge_end_collection(config, edge, "from")
        or _target_collection_for_ref(config, edge.from_collection),
        edge_end_collection(config, edge, "to")
        or _target_collection_for_ref(config, edge.to_collection),
    )


def _script_environment(
    *,
    endpoint: str,
    database: str,
    username: str,
    password: str,
    secret_safe: bool,
) -> list[str]:
    return [
        _endpoint_default(endpoint) if secret_safe else _bash_env_default("ARANGO_ENDPOINT", endpoint),
        _bash_env_default("ARANGO_DB", database),
        _bash_env_default("ARANGO_USER", username),
        # Exported because the commands read it as @ARANGO_PASSWORD@, which the
        # client tool resolves from its own environment. A plain assignment is
        # a shell variable only: a password baked into the script would never
        # reach arangoimport, and the import would fail with HTTP 401.
        # One was given and is not written here, so say so rather than fail with HTTP 401.
        ': "${ARANGO_PASSWORD?set it: this script does not hold the password}"'
        if secret_safe and password
        else _bash_env_default("ARANGO_PASSWORD", "" if secret_safe else password),
        "export ARANGO_PASSWORD",
    ]


def _build_jsonl_import_command(
    *,
    endpoint: str,
    database: str,
    username: str,
    password: str,
    file_path: str,
    collection_name: str,
    collection_type: str,
    create_collection: bool,
    create_collection_type: str,
    on_duplicate: str,
    overwrite: bool,
    threads: int,
    environment_credentials: bool,
) -> str:
    resolved_type = (
        create_collection_type
        or ("edge" if collection_type == "edge" else "document")
    )
    # The password is always passed as @ARANGO_PASSWORD@, never as a shell
    # expansion or a literal. ArangoDB's client tools resolve a startup option
    # wrapped in at signs from the environment themselves, so the value never
    # reaches the process list where any other user on the host can read it.
    # The ARANGO_PASSWORD export at the top of the script supplies it in both
    # credential modes.
    server_values = (
        (*_CLIENT_TARGET, PASSWORD_ENV_REF)
        if environment_credentials
        else (
            *(_client_arg(value) for value in (endpoint, database, username)),
            PASSWORD_ENV_REF,
        )
    )
    parts: list[str] = [
        "arangoimport",
        "--server.endpoint",
        server_values[0],
        "--server.database",
        server_values[1],
        "--server.username",
        server_values[2],
        "--server.password",
        server_values[3],
        "--file",
        _client_arg(file_path),
        "--type",
        "jsonl",
        "--collection",
        _client_arg(collection_name),
        "--create-collection",
        "true" if create_collection else "false",
        "--create-collection-type",
        resolved_type,
        "--on-duplicate",
        _client_arg(on_duplicate),
        "--threads",
        str(threads),
    ]
    if overwrite:
        parts.append("--overwrite")
    return " ".join(parts)


def _arangox_connection_flags(
    *,
    environment_credentials: bool = True,
    endpoint: str = "",
    database: str = "",
    username: str = "",
) -> list[str]:
    """arangox's connection options, reading the password from ``ARANGO_PASSWORD``.

    arangox takes a secret only from a file or a named environment variable,
    never inline, so the password stays out of the process list in both
    credential modes, as ``PASSWORD_ENV_REF`` does for arangoimport.
    """
    values = (
        ('"$ARANGO_ENDPOINT"', '"$ARANGO_DB"', '"$ARANGO_USER"')
        if environment_credentials
        else tuple(shlex.quote(value) for value in (endpoint, database, username))
    )
    return [
        "--endpoint", values[0],
        "--database", values[1],
        "--username", values[2],
        "--password-env", "ARANGO_PASSWORD",
    ]


def _arangox_import_head(
    *,
    connection: list[str],
    input_path: str,
    input_format: str,
    collection: str,
    edge: bool,
    create_collection: bool,
    on_duplicate: str,
) -> list[str]:
    """The start of an ``arangox import`` command, up to its format-specific options.

    ``--output-format json`` makes arangox print one result line on stdout,
    which ``run_arangox`` reads. There is never an ``--ignore-missing``: a row
    whose field count differs from the header's fails the import, where it would
    otherwise load with attributes missing.
    """
    parts = [
        "arangox", "--output-format", "json", "import",
        *connection,
        "--input", shlex.quote(input_path),
        "--format", input_format,
        "--collection", shlex.quote(collection),
    ]
    if create_collection:
        parts.append("--create-collection")
    if edge:
        parts.append("--edge")
    parts.extend(["--on-duplicate", shlex.quote(on_duplicate)])
    return parts


def _build_jsonl_arangox_command(
    *,
    endpoint: str,
    database: str,
    username: str,
    file_path: str,
    collection_name: str,
    edge: bool,
    create_collection: bool,
    on_duplicate: str,
    overwrite: bool,
    threads: int,
    environment_credentials: bool,
) -> str:
    parts = _arangox_import_head(
        connection=_arangox_connection_flags(
            environment_credentials=environment_credentials,
            endpoint=endpoint,
            database=database,
            username=username,
        ),
        input_path=file_path,
        input_format="jsonl",
        collection=collection_name,
        edge=edge,
        create_collection=create_collection,
        on_duplicate=on_duplicate,
    )
    parts.extend(["--threads", str(threads)])
    if overwrite:
        parts.append("--overwrite")
    return " ".join(parts)


def _graph_edge_ends(config: MappingConfig) -> dict[str, tuple[list[str], list[str]]]:
    """Each edge collection's start and end collections, as
    ``ConfigManager.graph_edge_definitions`` builds them: relationships sharing a
    collection get the union of their endpoints, since ArangoDB refuses two
    definitions of one collection (ERR 1920)."""
    ends: dict[str, tuple[list[str], list[str]]] = {}
    for edge in config.edges:
        froms, tos = ends.setdefault(edge.edge_collection, ([], []))
        for names, name in zip((froms, tos), _edge_end_collections(config, edge)):
            if name not in names:
                names.append(name)
    return ends


def _graph_relations(config: MappingConfig) -> list[str]:
    """One ``graph._relation`` per edge collection; see :func:`_graph_edge_ends`."""
    return [
        f"  graph._relation({json.dumps(ec)}, "
        f"[{', '.join(map(json.dumps, froms))}], [{', '.join(map(json.dumps, tos))}])"
        for ec, (froms, tos) in _graph_edge_ends(config).items()
    ]


def _arangox_edge_definition(edge_collection: str, froms: list[str], tos: list[str]) -> str:
    """``EDGE:FROM[,FROM...]->TO[,TO...]``, the form ``arangox graph create`` reads.

    arangox splits that text on ``:``, ``->`` and ``,`` and trims each name, so
    a collection name holding one of those, or edge whitespace, would be read as
    a different definition. It is refused rather than written.
    """
    for name in (edge_collection, *froms, *tos):
        if ":" in name or "," in name or "->" in name or name != name.strip():
            raise ValueError(
                f"collection name {name!r} cannot be written in an arangox "
                "--edge-definition, which splits on ':', '->' and ','; use the "
                "arangoimport loader for this mapping"
            )
    return f"{edge_collection}:{','.join(froms)}->{','.join(tos)}"


def _build_graph_creation_arangox(config: MappingConfig, graph_name: str) -> list[str]:
    """The named-graph step for an arangox script, which needs no arangosh.

    ``--overwrite`` replaces only the graph definition and never drops its
    collections, so the step can be re-run after a load, like the arangosh one.
    A mapping with no edges names its document collections as orphans, since
    arangox refuses a graph with neither.
    """
    parts = [
        "arangox", "graph", "create",
        *_arangox_connection_flags(),
        "--name", shlex.quote(graph_name),
    ]
    ends = _graph_edge_ends(config)
    for ec, (froms, tos) in ends.items():
        parts.extend(["--edge-definition", shlex.quote(_arangox_edge_definition(ec, froms, tos))])
    if not ends:
        for mapping in config.collections.values():
            if mapping.collection_type == "document":
                parts.extend(["--orphan-collection", shlex.quote(mapping.target_collection)])
    parts.append("--overwrite")
    return [
        "echo " + shlex.quote(f"Creating named graph {graph_name}..."),
        " \\\n    ".join(parts),
    ]


def _graph_creation_lines(config: MappingConfig, graph_name: str, loader: str) -> list[str]:
    if loader == "arangox":
        return _build_graph_creation_arangox(config, graph_name)
    return _build_graph_creation_arangosh(config, graph_name)


def _loader_header(loader: str) -> list[str]:
    if loader != "arangox":
        return []
    return [
        f"# Loader: arangox {ARANGOX_VERSION} "
        "(https://github.com/arango-solutions-org/arangodb-data-tools-rs)",
    ]


def _build_graph_creation_arangosh(
    config: MappingConfig,
    graph_name: str,
) -> list[str]:
    """Build an idempotent, shell-safe named-graph creation command."""
    rel_parts = _graph_relations(config)

    js_lines = [
        'var graph = require("@arangodb/general-graph");',
        # Drop only the graph definition: dropCollections=true would empty what was just loaded.
        f"try {{ graph._drop({json.dumps(graph_name)}); }} catch(e) {{}}",
        "var edgeDefs = [",
        ",\n".join(rel_parts),
        "];",
        f"graph._create({json.dumps(graph_name)}, edgeDefs);",
        f"print({json.dumps(f'Named graph {graph_name} created.')});",
    ]
    js_code = " ".join(js_lines)
    return [
        "echo " + shlex.quote(f"Creating named graph {graph_name}..."),
        (
            "arangosh"
            f" --server.endpoint {_CLIENT_TARGET[0]}"
            f" --server.database {_CLIENT_TARGET[1]}"
            f" --server.username {_CLIENT_TARGET[2]}"
            f" --server.password {PASSWORD_ENV_REF}"
            f" --javascript.execute-string {_client_arg(js_code)}"
        ),
    ]


def _render_graph_shell(
    config: MappingConfig,
    graph_name: str,
    *,
    endpoint: str,
    database: str,
    username: str,
    password: str,
    secret_safe: bool,
    loader: str = "arangoimport",
) -> str:
    lines = [
        "#!/usr/bin/env bash",
        (
            f"# Generated by R2G for arangox {ARANGOX_VERSION}"
            if loader == "arangox"
            else "# Generated by R2G for arangosh"
        ),
        "set -euo pipefail",
        "",
        *_script_environment(
            endpoint=endpoint,
            database=database,
            username=username,
            password=password,
            secret_safe=secret_safe,
        ),
        "",
        *_graph_creation_lines(config, graph_name, loader),
    ]
    return "\n".join(lines).rstrip() + "\n"


def _write_script(path: Path, content: str, *, private: bool) -> None:
    """Write an executable script; a ``private`` one, which holds the password, is never
    readable by anyone but its owner, even while it is being written."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if private:
        path.touch(mode=0o700)
        os.chmod(path, 0o700)
    path.write_text(content, encoding="utf-8")
    os.chmod(path, 0o700 if private else 0o755)


@dataclass(frozen=True)
class ImportCommandSpec:
    """One generated command tied to a validated mapping object."""

    mapping_id: str
    kind: Literal["document", "edge"]
    source_table: str
    target_collection: str
    command: str
    edge_collection: str | None = None
    from_collection: str | None = None
    to_collection: str | None = None
    from_fields: tuple[str, ...] = ()
    to_fields: tuple[str, ...] = ()

    def model_dump(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class ImportPlan:
    """Structured, in-memory batch artifact shared by CLI and Studio."""

    mode: Literal["jsonl", "csv"]
    data_dir: str
    script: str
    documents: tuple[ImportCommandSpec, ...]
    edges: tuple[ImportCommandSpec, ...]
    graph_script: str
    warnings: tuple[str, ...] = field(default_factory=tuple)

    def model_dump(self) -> dict:
        """Pydantic-like serializer used by the FastAPI response layer."""
        return asdict(self)


class ArangoImportGenerator:
    """Generates import shell scripts for loading JSONL data into ArangoDB.

    The scripts call ``arangoimport`` unless ``loader="arangox"``.
    """

    def __init__(
        self,
        config: MappingConfig,
        endpoint: str = "http://localhost:8529",
        database: str | None = None,
        username: str = "root",
        password: str = "",
        data_dir: str = "./output",
        on_duplicate: str = "replace",
        loader: str = "arangoimport",
    ) -> None:
        if on_duplicate not in _VALID_ON_DUPLICATE:
            raise ValueError(
                f"on_duplicate must be one of {sorted(_VALID_ON_DUPLICATE)}, got {on_duplicate!r}"
            )
        _check_loader(loader)
        self.config = config
        self.endpoint = endpoint
        self.database = require_database(database)
        self.username = username
        self.password = password
        self.data_dir = data_dir
        self.on_duplicate = on_duplicate
        self.loader = loader

    def build_document_specs(
        self,
        *,
        overwrite: bool = False,
    ) -> tuple[ImportCommandSpec, ...]:
        """Return env-based JSONL commands with stable mapping identities."""
        specs: list[ImportCommandSpec] = []
        for key, mapping in self.config.collections.items():
            if mapping.collection_type != "document":
                continue
            file_path = (
                f"{self.data_dir.rstrip('/')}/"
                f"{mapping.target_collection}.jsonl"
            )
            specs.append(
                ImportCommandSpec(
                    mapping_id=key,
                    kind="document",
                    source_table=mapping.source_table,
                    target_collection=mapping.target_collection,
                    command=self._build_import_command_for_script(
                        mapping.target_collection,
                        file_path,
                        collection_type="document",
                        create_collection_type="document",
                        overwrite=overwrite,
                    ),
                )
            )
        return tuple(specs)

    def build_edge_specs(
        self,
        *,
        overwrite: bool = False,
    ) -> tuple[ImportCommandSpec, ...]:
        """Return env-based JSONL edge commands with mapping metadata."""
        specs: list[ImportCommandSpec] = []
        for edge in self.config.edges:
            file_path = (
                f"{self.data_dir.rstrip('/')}/{edge.edge_collection}.jsonl"
            )
            specs.append(
                ImportCommandSpec(
                    mapping_id=edge.edge_collection,
                    kind="edge",
                    source_table=_source_table_for_ref(
                        self.config,
                        edge.from_collection
                    ),
                    target_collection=edge.edge_collection,
                    edge_collection=edge.edge_collection,
                    from_collection=_edge_end_collections(self.config, edge)[0],
                    to_collection=_edge_end_collections(self.config, edge)[1],
                    from_fields=tuple(edge.from_fields),
                    to_fields=tuple(edge.to_fields),
                    command=self._build_import_command_for_script(
                        edge.edge_collection,
                        file_path,
                        collection_type="edge",
                        create_collection_type="edge",
                        overwrite=overwrite,
                    ),
                )
            )
        return tuple(specs)

    def _build_import_command(
        self,
        collection_name: str,
        file_path: str,
        collection_type: str = "document",
        create_collection: bool = True,
        create_collection_type: str = "",
        overwrite: bool = False,
        threads: int = 4,
    ) -> str:
        """Build a single import command string."""
        return self._jsonl_command(
            collection_name,
            file_path,
            collection_type=collection_type,
            create_collection=create_collection,
            create_collection_type=create_collection_type,
            overwrite=overwrite,
            threads=threads,
            environment_credentials=False,
        )

    def _build_import_command_for_script(
        self,
        collection_name: str,
        file_path: str,
        collection_type: str = "document",
        create_collection: bool = True,
        create_collection_type: str = "",
        overwrite: bool = False,
        threads: int = 4,
    ) -> str:
        return self._jsonl_command(
            collection_name,
            file_path,
            collection_type=collection_type,
            create_collection=create_collection,
            create_collection_type=create_collection_type,
            overwrite=overwrite,
            threads=threads,
            environment_credentials=True,
        )

    def _jsonl_command(
        self,
        collection_name: str,
        file_path: str,
        *,
        collection_type: str,
        create_collection: bool,
        create_collection_type: str,
        overwrite: bool,
        threads: int,
        environment_credentials: bool,
    ) -> str:
        if self.loader == "arangox":
            return _build_jsonl_arangox_command(
                endpoint=self.endpoint,
                database=self.database,
                username=self.username,
                file_path=file_path,
                collection_name=collection_name,
                edge=(create_collection_type or collection_type) == "edge",
                create_collection=create_collection,
                on_duplicate=self.on_duplicate,
                overwrite=overwrite,
                threads=threads,
                environment_credentials=environment_credentials,
            )
        return _build_jsonl_import_command(
            endpoint=self.endpoint,
            database=self.database,
            username=self.username,
            password=self.password,
            file_path=file_path,
            collection_name=collection_name,
            collection_type=collection_type,
            create_collection=create_collection,
            create_collection_type=create_collection_type,
            on_duplicate=self.on_duplicate,
            overwrite=overwrite,
            threads=threads,
            environment_credentials=environment_credentials,
        )

    def generate_document_commands(self) -> list[str]:
        """Generate import commands for all document collections."""
        base = Path(self.data_dir)
        commands: list[str] = []
        for mapping in self.config.collections.values():
            if mapping.collection_type != "document":
                continue
            file_path = str(base / f"{mapping.target_collection}.jsonl")
            commands.append(
                self._build_import_command(
                    mapping.target_collection,
                    file_path,
                    collection_type="document",
                    create_collection_type="document",
                )
            )
        return commands

    def generate_edge_commands(self) -> list[str]:
        """Generate import commands for all edge collections."""
        base = Path(self.data_dir)
        commands: list[str] = []
        for edge in self.config.edges:
            file_path = str(base / f"{edge.edge_collection}.jsonl")
            commands.append(
                self._build_import_command(
                    edge.edge_collection,
                    file_path,
                    collection_type="edge",
                    create_collection_type="edge",
                )
            )
        return commands

    def render_script(
        self,
        *,
        overwrite_on_initial: bool = True,
        graph_name: str | None = None,
        secret_safe: bool = False,
        generated_at: str | None = None,
    ) -> str:
        """Render a bash script without writing it to disk.

        ``secret_safe`` removes the password default while retaining the
        ``$ARANGO_PASSWORD`` runtime reference used by every command.
        """
        documents = self.build_document_specs(overwrite=overwrite_on_initial)
        edges = self.build_edge_specs(overwrite=overwrite_on_initial)
        return self._render_script(
            documents,
            edges,
            graph_name=graph_name,
            secret_safe=secret_safe,
            generated_at=generated_at,
        )

    def _render_script(
        self,
        documents: tuple[ImportCommandSpec, ...],
        edges: tuple[ImportCommandSpec, ...],
        *,
        graph_name: str | None,
        secret_safe: bool,
        generated_at: str | None = None,
    ) -> str:
        """Render a JSONL script from already-built command specifications."""
        generated_at = generated_at or datetime.now(timezone.utc).isoformat()
        lines: list[str] = [
            "#!/usr/bin/env bash",
            "# Generated by R2G ArangoImportGenerator",
            *_loader_header(self.loader),
            _shell_comment(generated_at),
            "set -euo pipefail",
            _guard_preamble(self.loader),
            "",
            *_version_check_lines(self.loader),
            *_script_environment(
                endpoint=self.endpoint,
                database=self.database,
                username=self.username,
                password=self.password,
                secret_safe=secret_safe,
            ),
            "",
        ]
        for spec in documents:
            lines.append(
                _shell_comment(f"{spec.source_table} -> {spec.target_collection}")
            )
            lines.append(
                "echo "
                + shlex.quote(
                    f"Importing document collection {spec.target_collection}..."
                )
            )
            lines.append(_guarded(spec.command, spec.target_collection, loader=self.loader))
            lines.append("")
        for spec in edges:
            lines.append(
                _shell_comment(
                    f"{spec.source_table} -> {spec.edge_collection} "
                    f"({', '.join(spec.from_fields)} -> {spec.to_collection})"
                )
            )
            lines.append(
                "echo "
                + shlex.quote(
                    f"Importing edge collection {spec.edge_collection}..."
                )
            )
            # JSONL mode drops an edge whose foreign key is NULL before writing
            # the file, so every edge import is strict.
            lines.append(_guarded(spec.command, spec.target_collection, loader=self.loader))
            lines.append("")
        if graph_name:
            lines.extend(["# === Named graph ===", ""])
            lines.extend(_graph_creation_lines(self.config, graph_name, self.loader))
            lines.append("")
        return "\n".join(lines).rstrip() + "\n"

    def build_plan(
        self,
        *,
        graph_name: str = "r2g_graph",
        overwrite_on_initial: bool = True,
        secret_safe: bool = True,
    ) -> ImportPlan:
        """Build a structured JSONL import artifact for CLI/UI consumers."""
        if self.config.graph_layout == "lpg":
            raise ValueError(
                "arangoimport preview does not support LPG layout; use the "
                "Studio streaming Load path for this mapping"
            )
        documents = self.build_document_specs(overwrite=overwrite_on_initial)
        edges = self.build_edge_specs(overwrite=overwrite_on_initial)
        return ImportPlan(
            mode="jsonl",
            data_dir=self.data_dir,
            script=self._render_script(
                documents,
                edges,
                graph_name=graph_name,
                secret_safe=secret_safe,
            ),
            documents=documents,
            edges=edges,
            graph_script=_render_graph_shell(
                self.config,
                graph_name,
                endpoint=self.endpoint,
                database=self.database,
                username=self.username,
                password=self.password,
                secret_safe=secret_safe,
                loader=self.loader,
            ),
        )

    def generate_script(
        self,
        output_path: str,
        overwrite_on_initial: bool = True,
        graph_name: str | None = None,
        *,
        secret_safe: bool = True,
    ) -> str:
        """Render, write, and make executable an import bash script.

        The script reads ``ARANGO_PASSWORD`` when it runs. ``secret_safe=False`` writes
        the password into it, and makes it readable by its owner only.
        """
        content = self.render_script(
            overwrite_on_initial=overwrite_on_initial,
            graph_name=graph_name,
            secret_safe=secret_safe,
        )
        out = Path(output_path)
        try:
            _write_script(out, content, private=not secret_safe)
        except OSError as e:
            logger.exception(
                "failed_to_write_arangoimport_script",
                output_path=str(out),
                error=str(e),
            )
            raise
        return content

    def generate_create_graph_aql(self, graph_name: str = "r2g_graph") -> str:
        """Generate arangosh JavaScript to create a named graph from edge definitions."""
        lines = [
            "// Generated for arangosh: create named graph from R2G edge definitions",
            'var graph = require("@arangodb/general-graph");',
            "var edgeDefinitions = [",
        ]
        lines.append(",\n".join(_graph_relations(self.config)))
        lines.append("];")
        lines.append(f"graph._create({json.dumps(graph_name)}, edgeDefinitions);")
        return "\n".join(lines) + "\n"


_PG_TO_ARANGO_DATATYPE = {
    "integer": "number",
    "float": "number",
    "boolean": "boolean",
    "string": "string",
}

# Column types whose text form never looks like a number, a boolean or `null`,
# so arangoimport's value conversion cannot change them. Every other type that
# loads as a string is named in the nullable-text warning, unknown types
# included: an enum or domain value can be `1` or `true`.
_NEVER_CONVERTED_TYPES = frozenset({
    "date", "time", "time without time zone", "time with time zone", "timetz",
    "timestamp", "timestamp without time zone", "timestamp with time zone",
    "timestamptz", "interval", "uuid", "inet", "cidr", "macaddr", "macaddr8",
    "bytea", "point", "line", "lseg", "box", "path", "polygon", "circle",
    "tsvector", "tsquery",
    # The same kinds as MySQL, SQL Server and ClickHouse spell them.
    "datetime", "datetime2", "smalldatetime", "datetimeoffset",
    "uniqueidentifier", "date32", "datetime64", "ipv4", "ipv6",
})


#: Appended to the refusal when a boolean column is among its reasons.
_BOOLEAN_REFUSAL_NOTE = (
    " arangoimport stores every boolean except false and 0 as true, PostgreSQL's f "
    "and Snowflake's False included, and loads an untyped t or f as text, which AQL "
    "treats as true. --loader arangox loads a dump that writes true/false or 1/0, and "
    "refuses t/f by name."
)


class CsvDirectUnsupportedError(ValueError):
    """A mapping uses a feature the CSV-direct import cannot reproduce."""


class CsvImportGenerator:
    """Generates arangoimport commands that work directly on PG CSV dumps.

    Uses --type csv with --translate, --datatype, --from-collection-prefix,
    --to-collection-prefix, and --remove-attribute to let arangoimport handle
    key remapping and edge projection natively -- no intermediate JSONL needed.

    With ``loader="arangox"`` the script calls arangox, which spells those
    shaping options the same way; the connection options, the guard and the
    graph step differ, and see :meth:`_datatype_flags` for typing.
    """

    def __init__(
        self,
        config: MappingConfig,
        schema: Schema,
        endpoint: str = "http://localhost:8529",
        database: str | None = None,
        username: str = "root",
        password: str = "",
        data_dir: str = "./dumps",
        on_duplicate: str = "replace",
        loader: str = "arangoimport",
        null_value: str | None = None,
    ) -> None:
        if on_duplicate not in _VALID_ON_DUPLICATE:
            raise ValueError(
                f"on_duplicate must be one of {sorted(_VALID_ON_DUPLICATE)}, got {on_duplicate!r}"
            )
        _check_loader(loader)
        if null_value is not None:
            if loader != "arangox":
                raise ValueError(
                    "--null-value needs --loader arangox: arangoimport has no such option, and "
                    "would load the marker as text"
                )
            check_null_marker(null_value)
        #: The text the CSV files hold for NULL, or None where NULL is an empty field.
        self.null_value = null_value
        self.loader = loader
        self.config = config
        self.schema = schema
        self.endpoint = endpoint
        self.database = require_database(database)
        self.username = username
        self.password = password
        self.data_dir = data_dir
        self.on_duplicate = on_duplicate

    def _datatype_flags(
        self, table_name: str, exclude_cols: set[str] | None = None,
    ) -> list[str]:
        """Build --datatype flags from the schema's column types.

        Columns in *exclude_cols* are skipped -- use this for PK/FK columns
        that will become _key, _from, or _to (always strings in ArangoDB).

        Nullable columns are also skipped for number/boolean because
        arangoimport cannot coerce an empty CSV value to those types.

        Text columns are typed ``string`` only when NOT NULL. Without a type,
        arangoimport converts any value that looks like a number, boolean or
        ``null`` (its ``--convert`` default), so ``00789`` is stored as ``789``.
        With ``string``, an empty field becomes ``""`` instead of a missing
        value, so a NULL in a nullable text column would load as empty text.
        ``--convert`` is one switch for the whole file, and turning it off
        would load every untyped number column as text. Measured on 3.12.11.
        No arangoimport setting gets a nullable text column right, so those
        are left untyped and named by :meth:`nullable_text_columns` instead.

        .. warning::

           That nullable skip is a partial guard against a silent data-loss
           bug, not a complete one. arangoimport substitutes the raw CSV token
           into its JSON request body, so a token that is not a legal JSON
           value for the requested type makes the body malformed. It then
           fails to parse its own payload, **drops that row**, and **exits 0**
           -- so a generated script running under ``set -euo pipefail``
           continues and reports success with a row missing.

           Verified against ArangoDB 3.12.4 and 3.12.11. An empty field in a
           column typed ``number`` produces ``["2",]`` and loses the row; so
           does a zero-padded value such as ``00042``, which is not a legal
           JSON number. Three rows in, two stored, exit status 0 in both cases.

           The exposure here is a column the schema declares NOT NULL whose
           dump nonetheless contains an empty field, or whose declared type
           does not match the data. arangoimport logs only a WARNING for it.
           The generated script's ``run_import`` wrapper (``IMPORT_GUARD``)
           works around this: it reads the printed summary and fails the
           script, so the load stops instead of reporting success. It cannot
           recover the row; the data or the declared type has to be fixed.

           An alternative loader was measured on the same input (arangox at
           d060f6a): it keeps the row, storing an empty value as ``null`` with
           no error even when the column is NOT NULL, and stores ``00042`` as
           ``42``. It rejects a genuinely unconvertible value such as ``abc``
           with an error naming the column, and loads nothing.

        **Under arangox** (``loader="arangox"``, measured at 0.1.4) an empty
        field in a column typed ``number`` or ``boolean`` is stored as ``null``,
        so nullable columns of those types are typed too. A non-empty value the
        type cannot hold fails the import, naming the column, rather than
        loading something else: its ``boolean`` accepts only ``true``,
        ``false``, ``1`` and ``0``, so a PostgreSQL dump's ``t``/``f`` fails the
        load. (arangoimport's ``boolean`` stores every value except ``false``
        and ``0`` as ``true``, PostgreSQL's ``f`` included, and exits 0.)
        Text is the same under both: typed ``string``, a NULL becomes ``""``.

        **With a ``null_value``** (arangox 0.1.5 or later) the files hold that
        text for NULL, and arangox stores it as ``null`` before it looks at any
        type. A nullable text column is then typed ``string`` too, so its text
        stays exact and NULL stays apart from an empty string.
        """
        if table_name not in self.schema.tables:
            return []
        skip = exclude_cols or set()
        flags: list[str] = []
        for col in self.schema.tables[table_name].columns:
            if col.name in skip:
                continue
            json_type = pg_type_to_json_type(col.data_type)
            arango_dt = _PG_TO_ARANGO_DATATYPE.get(json_type)
            if arango_dt and (
                not col.is_nullable
                or (self.loader == "arangox" and arango_dt != "string")
                or self.null_value is not None
            ):
                flags.extend(["--datatype", self._arg(f"{col.name}={arango_dt}")])
        return flags

    def nullable_text_columns(self) -> tuple[str, ...]:
        """``table.column`` for every mapped nullable text column, once each.

        arangoimport converts number-, boolean- and ``null``-looking values in
        these columns (``00789`` becomes ``789``, ``true`` a boolean), and no
        setting avoids that without turning a NULL into ``""``; see
        :meth:`_datatype_flags`. Primary-key columns are excluded, since they
        become ``_key`` and are always typed ``string``. So are types whose
        values can never look like one of those (dates, UUIDs and the like;
        see ``_NEVER_CONVERTED_TYPES``). With a ``null_value`` there are none.
        """
        if self.null_value is not None:
            return ()
        found: list[str] = []
        for mapping in self.config.collections.values():
            if mapping.collection_type != "document":
                continue
            table = self.schema.tables.get(mapping.source_table)
            if table is None:
                continue
            for col in table.columns:
                if (
                    col.is_nullable
                    and col.name not in table.primary_key
                    and pg_type_to_json_type(col.data_type) == "string"
                    and _base_pg_type_name(col.data_type) not in _NEVER_CONVERTED_TYPES
                ):
                    found.append(f"{table.name}.{col.name}")
        # A table mapped to two collections is loaded twice but named once.
        return tuple(dict.fromkeys(found))

    def key_text_columns(self) -> tuple[str, ...]:
        """``table.column`` for every key column whose text in a PostgreSQL dump is not what
        the other loads put in ``_key`` (a boolean is ``t`` there and ``True`` here)."""
        found: list[str] = []
        for mapping in self.config.collections.values():
            table = self.schema.tables.get(mapping.source_table)
            if table is None or mapping.collection_type != "document":
                continue
            keyed_by = mapping.key_fields or table.primary_key
            found += [f"{table.name}.{c.name}" for c in table.columns
                      if c.name in keyed_by and key_differs_from_text(c.data_type)]
        return tuple(dict.fromkeys(found))

    def text_conversion_warnings(self) -> tuple[str, ...]:
        """The script's ``# WARNING`` text, also shown by Studio and the CLI."""
        keys = self.key_text_columns()
        return self._nullable_text_warnings() + ((
            "this script puts these key columns in _key as the CSV file writes them, and a "
            "PostgreSQL dump writes them unlike stream, transform-all and cdc-start do: "
            + ", ".join(keys)
            + ". Change capture would not find these documents. Use JSONL mode if you "
            "will run it, or will load the table another way.",
        ) if keys else ())

    def _nullable_text_warnings(self) -> tuple[str, ...]:
        columns = self.nullable_text_columns()
        if not columns:
            return ()
        if self.loader == "arangox":
            return (
                "arangox converts number-, boolean- and null-looking values in "
                "these nullable text columns (789 is stored as a number, true as "
                "a boolean; a leading zero, as in 00789, keeps a value text): "
                + ", ".join(columns)
                + ". Where those values must stay exact text, use JSONL mode, or dump the "
                "tables with --null-value and give generate-csv-import the same one.",
            )
        return (
            "arangoimport converts number-, boolean- and null-looking values in "
            "these nullable text columns (00789 is stored as 789, true as a "
            "boolean): "
            + ", ".join(columns)
            + ". Use JSONL mode where those values must stay exact text.",
        )

    def _nullable_fk_columns(self, table_name: str, fk_cols: Sequence[str]) -> list[str]:
        """The columns of an edge's FK in which a NULL is legal.

        Decides the guard policy for that edge import: only a nullable FK can
        legitimately produce rejected (bare-prefix) edges. A composite FK with
        one is refused, see :meth:`_refuse_unfaithful_mapping`.
        """
        table = self.schema.tables.get(table_name)
        if table is None:
            return []
        return [col.name for col in table.columns if col.is_nullable and col.name in fk_cols]

    def _merge_expression(self, columns: list[str] | tuple[str, ...]) -> str:
        """``--merge-attributes`` value joining ``columns`` with the mapping's separator.

        The transformers build a composite ``_key`` as the PK values joined by
        ``key_separator``; this script must build the same key, or a CSV-direct load
        writes documents a later stream or CDC run cannot find. arangoimport reads
        ``[col]`` as a column reference, so a separator holding a bracket cannot be
        written here.
        """
        sep = self.config.key_separator
        if "[" in sep or "]" in sep:
            raise ValueError(
                f"key_separator {sep!r} contains a bracket, which arangoimport's "
                "--merge-attributes cannot express; use JSONL mode for this mapping."
            )
        return "[" + f"]{sep}[".join(columns) + "]"

    def _csv_file_path(self, table_name: str) -> str:
        # The script reads the file a dump of the table writes, so it refuses the names
        # the dumps refuse: a table named ``../x`` would read a file outside data_dir.
        table_output_file(Path(self.data_dir), table_name)
        return f"{self.data_dir.rstrip('/')}/{table_name}.csv"

    def _arg(self, value: str) -> str:
        """``value`` as one word of the loader's command, read back as it stands."""
        return shlex.quote(value) if self.loader == "arangox" else _client_arg(value)

    def _command_head(self, file_path: str, collection: str, *, edge: bool) -> list[str]:
        """The loader's command up to the CSV shaping options, which both spell alike."""
        if self.loader == "arangox":
            head = _arangox_import_head(
                connection=_arangox_connection_flags(),
                input_path=file_path,
                input_format="csv",
                collection=collection,
                edge=edge,
                create_collection=True,
                on_duplicate=self.on_duplicate,
            )
            if self.null_value is not None:
                # One word, so a marker that starts with "-" is not read as an option.
                head.append(self._arg(f"--null-value={self.null_value}"))
            return head
        return [
            "arangoimport",
            *self._server_flags_for_script(),
            "--file", self._arg(file_path),
            "--type", "csv",
            "--collection", self._arg(collection),
            "--create-collection", "true",
            "--create-collection-type", "edge" if edge else "document",
            "--on-duplicate", self._arg(self.on_duplicate),
        ]

    def _overwrite_flags(self, overwrite: bool) -> list[str]:
        if self.loader == "arangox":
            return ["--overwrite"] if overwrite else []
        return ["--overwrite", "true" if overwrite else "false"]

    def _server_flags_for_script(self) -> list[str]:
        return [
            "--server.endpoint", _CLIENT_TARGET[0],
            "--server.database", _CLIENT_TARGET[1],
            "--server.username", _CLIENT_TARGET[2],
            "--server.password", PASSWORD_ENV_REF,
        ]

    def _build_doc_command(
        self,
        table_name: str,
        target_collection: str,
        *,
        field_mappings: dict[str, str] | None = None,
        overwrite: bool = True,
    ) -> str:
        """Build arangoimport command for a document collection from a CSV dump."""
        table = self.schema.tables.get(table_name)
        pk_cols = table.primary_key if table else []
        renames = {
            source: target
            for source, target in (field_mappings or {}).items()
            if source != target
        }

        parts = self._command_head(
            self._csv_file_path(table_name), target_collection, edge=False
        )

        # PK → _key: force string so auto-detection doesn't treat numeric IDs as
        # numbers. When a single PK is also mapped to a regular target property,
        # merge it into _key instead of translating it away; arangoimport applies
        # the merge before header translations and therefore preserves both.
        if len(pk_cols) == 1:
            if pk_cols[0] in renames:
                parts.extend([
                    "--merge-attributes",
                    self._arg(f"_key=[{pk_cols[0]}]"),
                ])
            else:
                parts.extend(["--translate", self._arg(f"{pk_cols[0]}=_key")])
            parts.extend(["--datatype", self._arg(f"{pk_cols[0]}=string")])
        elif len(pk_cols) > 1:
            merge_expr = self._merge_expression(pk_cols)
            parts.extend([
                "--merge-attributes", self._arg(f"_key={merge_expr}"),
            ])
            for pk in pk_cols:
                parts.extend(["--datatype", self._arg(f"{pk}=string")])

        for source, target in renames.items():
            parts.extend([
                "--translate",
                self._arg(f"{source}={target}"),
            ])

        parts.extend(self._datatype_flags(table_name, exclude_cols=set(pk_cols)))
        parts.extend(self._overwrite_flags(overwrite))
        return " \\\n    ".join(parts)

    def _build_edge_command(
        self,
        table_name: str,
        edge_collection: str,
        from_collection: str,
        to_collection: str,
        from_fields: list[str],
        *,
        overwrite: bool = True,
    ) -> str:
        """Build arangoimport command for an edge collection from a CSV dump.

        Uses the source table's PK as _from and the FK column(s) as _to,
        with collection prefixes. All non-structural columns are removed
        so the edge is a clean relationship.

        For composite FK edges, ``--merge-attributes`` is used to construct
        ``_to`` from multiple columns.
        """
        table = self.schema.tables.get(table_name)
        pk_cols = table.primary_key if table else []
        all_cols = [c.name for c in table.columns] if table else []

        parts = self._command_head(
            self._csv_file_path(table_name), edge_collection, edge=True
        )

        # PK → _from: force string so _id references resolve correctly
        if len(pk_cols) == 1:
            parts.extend(["--translate", self._arg(f"{pk_cols[0]}=_from")])
            parts.extend(["--datatype", self._arg(f"{pk_cols[0]}=string")])
        elif len(pk_cols) > 1:
            merge_expr = self._merge_expression(pk_cols)
            parts.extend([
                "--merge-attributes", self._arg(f"_from={merge_expr}"),
            ])
            for pk in pk_cols:
                parts.extend(["--datatype", self._arg(f"{pk}=string")])

        # FK → _to: single column uses --translate, composite uses --merge-attributes
        if len(from_fields) == 1:
            parts.extend(["--translate", self._arg(f"{from_fields[0]}=_to")])
            parts.extend(["--datatype", self._arg(f"{from_fields[0]}=string")])
        else:
            merge_expr = self._merge_expression(from_fields)
            parts.extend([
                "--merge-attributes", self._arg(f"_to={merge_expr}"),
            ])
            for ff in from_fields:
                parts.extend(["--datatype", self._arg(f"{ff}=string")])

        parts.extend([
            "--from-collection-prefix", self._arg(f"{from_collection}/"),
            "--to-collection-prefix", self._arg(f"{to_collection}/"),
        ])

        keep: set[str] = {"_from", "_to"}
        keep.update(from_fields)
        if len(pk_cols) == 1:
            keep.add(pk_cols[0])
        for col_name in all_cols:
            if col_name not in keep and col_name not in pk_cols:
                parts.extend(["--remove-attribute", self._arg(col_name)])

        parts.extend(self._overwrite_flags(overwrite))
        return " \\\n    ".join(parts)

    def build_document_specs(
        self,
        *,
        overwrite: bool = True,
    ) -> tuple[ImportCommandSpec, ...]:
        """Return direct-CSV document commands with stable identities."""
        specs: list[ImportCommandSpec] = []
        emptied: set[str] = set()
        for key, mapping in self.config.collections.items():
            if mapping.collection_type != "document":
                continue
            specs.append(
                ImportCommandSpec(
                    mapping_id=key,
                    kind="document",
                    source_table=mapping.source_table,
                    target_collection=mapping.target_collection,
                    command=self._build_doc_command(
                        mapping.source_table,
                        mapping.target_collection,
                        field_mappings=mapping.field_mappings,
                        overwrite=_import_overwrites(
                            overwrite, mapping.target_collection, emptied
                        ),
                    ),
                )
            )
        return tuple(specs)

    def build_edge_specs(
        self,
        *,
        overwrite: bool = True,
    ) -> tuple[ImportCommandSpec, ...]:
        """Return direct-CSV edge commands with stable mapping metadata."""
        specs: list[ImportCommandSpec] = []
        emptied: set[str] = set()
        for edge in self.config.edges:
            source_table = _source_table_for_ref(
                self.config,
                edge.from_collection
            )
            from_collection, to_collection = _edge_end_collections(self.config, edge)
            specs.append(
                ImportCommandSpec(
                    mapping_id=edge.edge_collection,
                    kind="edge",
                    source_table=source_table,
                    target_collection=edge.edge_collection,
                    edge_collection=edge.edge_collection,
                    from_collection=from_collection,
                    to_collection=to_collection,
                    from_fields=tuple(edge.from_fields),
                    to_fields=tuple(edge.to_fields),
                    command=self._build_edge_command(
                        table_name=source_table,
                        edge_collection=edge.edge_collection,
                        from_collection=from_collection,
                        to_collection=to_collection,
                        from_fields=edge.from_fields,
                        overwrite=_import_overwrites(
                            overwrite, edge.edge_collection, emptied
                        ),
                    ),
                )
            )
        return tuple(specs)

    def _refuse_unfaithful_mapping(self) -> None:
        """Refuse a mapping this CSV-direct script cannot reproduce faithfully.

        ``arangoimport --type csv`` loads every CSV column as it stands, so a
        field expression (a mask included), an include or exclude filter, or a
        mapping-level type override would be silently ignored: a masked or
        excluded column would load in clear, and a computed field would be
        missing. A selected identity (``key_fields``) would be keyed by the primary
        key instead, and rows a soft delete leaves out (P6.20) would load.
        A composite foreign key with a nullable column is refused for the edges
        it would add: ``--merge-attributes`` writes a NULL part as nothing, so
        ``_to`` becomes ``parents/x_``, which names no document and which the
        server accepts, with either loader. (A single-column NULL leaves the bare
        prefix, which it rejects.) Neither loader can leave such a row out.
        Renames via ``field_mappings`` are reproduced with
        ``--translate``, and an identity expression that leaves a column as it
        is changes nothing, so neither is refused.
        """
        problems: list[str] = []
        any_boolean = False
        for key, mapping in self.config.collections.items():
            features: list[str] = []
            changed = sorted(
                fx.target
                for fx in mapping.field_expressions
                if not (fx.is_identity and fx.sources in ([], [fx.target]))
            )
            if changed:
                features.append(f"field expressions ({', '.join(changed)})")
            if mapping.include_fields is not None:
                features.append("an include-field filter")
            if mapping.exclude_fields:
                features.append(
                    f"excluded fields ({', '.join(sorted(mapping.exclude_fields))})"
                )
            if mapping.key_fields:
                # The script keys documents, and the edges into them, by the primary key
                # inside arangoimport, which turns a NULL into "" (#157).
                features.append(
                    f"a selected identity ({', '.join(mapping.key_fields)}), not the primary key"
                )
            if mapping.soft_delete is not None and mapping.soft_delete.action == "delete":
                # arangoimport loads every row of the CSV (P6.20).
                features.append(
                    f"rows flagged deleted by {mapping.soft_delete.column}, which a "
                    "CSV-direct import cannot leave out"
                )
            booleans = self._unloadable_boolean_columns(mapping)
            if booleans:
                features.append(f"boolean columns ({', '.join(booleans)})")
                any_boolean = True
            if features:
                problems.append(f"{key}: {'; '.join(features)}")
        if self.config.type_overrides:
            problems.append(
                "mapping-level type overrides ("
                + ", ".join(sorted(self.config.type_overrides))
                + ")"
            )
        dangling: list[str] = []
        for edge in self.config.edges:
            table_name = _source_table_for_ref(self.config, edge.from_collection)
            table = self.schema.tables.get(table_name)
            # A CSV folder lists every column as nullable, also those a key overlay names.
            key_columns = table.primary_key if table else []
            nullable = [
                c for c in self._nullable_fk_columns(table_name, edge.from_fields)
                if c not in key_columns
            ]
            if len(edge.from_fields) > 1 and nullable:
                dangling.append(
                    f"{edge.edge_collection}: {table_name} ({', '.join(edge.from_fields)}), "
                    f"nullable: {', '.join(nullable)}"
                )
        reasons: list[str] = []
        if problems:
            reasons.append(
                "would load these columns as they stand in the CSV: " + " | ".join(problems)
            )
        if dangling:
            reasons.append(
                "would add an edge to a document that does not exist for each row with a "
                "NULL in any column of these composite foreign keys: " + " | ".join(dangling)
            )
        if reasons:
            raise CsvDirectUnsupportedError(
                "CSV-direct import cannot reproduce this mapping, and "
                + "; and ".join(reasons)
                + ". Use JSONL mode instead (transform-all, then generate-import)."
                + (_BOOLEAN_REFUSAL_NOTE if any_boolean else "")
            )

    def _unloadable_boolean_columns(self, mapping: CollectionMapping) -> list[str]:
        """A document mapping's boolean columns, which arangoimport cannot load faithfully.

        Typed ``boolean``, arangoimport stores every value except ``false`` and
        ``0`` as ``true``: PostgreSQL's ``COPY`` writes ``t``/``f`` and r2g's
        Snowflake dump ``True``/``False``, so every false loads as true, with no
        error and exit 0. Untyped (a nullable column), ``t``/``f`` load as text,
        which AQL treats as true. Measured on 3.12.12. arangox types them and
        refuses a value it cannot read, naming the column, so only the
        arangoimport loader refuses here. A primary-key column becomes ``_key``
        text, so it is not refused.
        """
        if self.loader != "arangoimport" or mapping.collection_type != "document":
            return []
        table = self.schema.tables.get(mapping.source_table)
        if table is None:
            return []
        return [
            col.name
            for col in table.columns
            if col.name not in table.primary_key
            and pg_type_to_json_type(col.data_type) == "boolean"
        ]

    def _build_graph_creation_arangosh(self, graph_name: str) -> list[str]:
        """Build arangosh command to create a named graph."""
        return _build_graph_creation_arangosh(self.config, graph_name)

    def _graph_creation_lines(self, graph_name: str) -> list[str]:
        if self.loader == "arangox":
            return _build_graph_creation_arangox(self.config, graph_name)
        return self._build_graph_creation_arangosh(graph_name)

    def render_script(
        self,
        *,
        overwrite_on_initial: bool = True,
        graph_name: str | None = None,
        secret_safe: bool = False,
        generated_at: str | None = None,
    ) -> str:
        """Render direct-CSV commands without writing a script."""
        self._refuse_unfaithful_mapping()
        documents = self.build_document_specs(overwrite=overwrite_on_initial)
        edges = self.build_edge_specs(overwrite=overwrite_on_initial)
        return self._render_script(
            documents,
            edges,
            graph_name=graph_name,
            secret_safe=secret_safe,
            generated_at=generated_at,
        )

    def _render_script(
        self,
        documents: tuple[ImportCommandSpec, ...],
        edges: tuple[ImportCommandSpec, ...],
        *,
        graph_name: str | None,
        secret_safe: bool,
        generated_at: str | None = None,
    ) -> str:
        """Render a CSV script from already-built command specifications."""
        generated_at = generated_at or datetime.now(timezone.utc).isoformat()
        lines: list[str] = [
            "#!/usr/bin/env bash",
            "# Generated by R2G CsvImportGenerator",
            *_loader_header(self.loader),
            _shell_comment(generated_at),
            (
                "# Imports PG CSV dumps directly via arangox import --format csv"
                if self.loader == "arangox"
                else "# Imports PG CSV dumps directly via arangoimport --type csv"
            ),
            "# No intermediate JSONL transformation required",
            "set -euo pipefail",
            _guard_preamble(self.loader),
            "",
            *_version_check_lines(self.loader),
            *_script_environment(
                endpoint=self.endpoint,
                database=self.database,
                username=self.username,
                password=self.password,
                secret_safe=secret_safe,
            ),
            "",
        ]
        if self.null_value is not None:
            lines.append(_shell_comment(
                f"The CSV files must hold {self.null_value} for NULL: dump them with "
                f"--null-value={self.null_value}. In a dump made without it, a NULL in a "
                "text column loads as an empty string."
            ))
        for warning in self.text_conversion_warnings():
            lines.append(_shell_comment(f"WARNING: {warning}"))
        lines.append("")
        lines.extend(["# === Document collections ===", ""])
        for spec in documents:
            msg = (
                f"Importing document collection {spec.target_collection} "
                f"from {spec.source_table}.csv..."
            )
            lines.append("echo " + shlex.quote(msg))
            lines.append(_guarded(spec.command, spec.target_collection, loader=self.loader))
            lines.append("")

        lines.append("# === Edge collections ===")
        lines.append("")
        for spec in edges:
            lines.append(
                "echo " + shlex.quote(
                    f"Importing edge collection {spec.edge_collection} "
                    f"({spec.from_collection} -> {spec.to_collection}) "
                    f"from {spec.source_table}.csv..."
                )
            )
            lines.append(
                _guarded(
                    spec.command,
                    spec.target_collection,
                    null_fk_ok=bool(self._nullable_fk_columns(
                        spec.source_table, spec.from_fields
                    )),
                    loader=self.loader,
                )
            )
            lines.append("")
        if graph_name:
            lines.append("# === Named graph ===")
            lines.append("")
            lines.extend(self._graph_creation_lines(graph_name))
            lines.append("")
        return "\n".join(lines).rstrip() + "\n"

    def build_plan(
        self,
        *,
        graph_name: str = "r2g_graph",
        overwrite_on_initial: bool = True,
        secret_safe: bool = True,
    ) -> ImportPlan:
        """Build a structured direct-CSV artifact for CLI/UI consumers."""
        if self.config.graph_layout == "lpg":
            raise ValueError(
                "arangoimport preview does not support LPG layout; use the "
                "Studio streaming Load path for this mapping"
            )
        self._refuse_unfaithful_mapping()
        documents = self.build_document_specs(overwrite=overwrite_on_initial)
        edges = self.build_edge_specs(overwrite=overwrite_on_initial)
        return ImportPlan(
            mode="csv",
            data_dir=self.data_dir,
            script=self._render_script(
                documents,
                edges,
                graph_name=graph_name,
                secret_safe=secret_safe,
            ),
            documents=documents,
            edges=edges,
            graph_script=_render_graph_shell(
                self.config,
                graph_name,
                endpoint=self.endpoint,
                database=self.database,
                username=self.username,
                password=self.password,
                secret_safe=secret_safe,
                loader=self.loader,
            ),
            warnings=self.text_conversion_warnings(),
        )

    def generate_csv_script(
        self,
        output_path: str,
        overwrite_on_initial: bool = True,
        graph_name: str | None = None,
        *,
        secret_safe: bool = True,
    ) -> str:
        """Render, write, and make executable a direct-CSV import script.

        ``secret_safe`` is as for :meth:`ArangoImportGenerator.generate_script`.
        """
        content = self.render_script(
            overwrite_on_initial=overwrite_on_initial,
            graph_name=graph_name,
            secret_safe=secret_safe,
        )
        out = Path(output_path)
        try:
            _write_script(out, content, private=not secret_safe)
        except OSError as e:
            logger.exception(
                "failed_to_write_csv_import_script",
                output_path=str(out),
                error=str(e),
            )
            raise
        return content
