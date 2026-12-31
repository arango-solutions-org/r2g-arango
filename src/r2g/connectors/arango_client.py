"""The one way r2g opens an ``ArangoClient``, so no error repeats an endpoint's credentials.

An endpoint may hold ``user:pass@``, and a mistyped one is reported whole by whatever
fails to parse it (``requests``, ``urllib3``, Python's URL parser), at construction or at
the first request. r2g always authenticates with the target's own username and password,
so ``user:pass@`` in the endpoint is never used and is taken out before the driver sees it.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from arango.http import DefaultHTTPClient

from r2g.security import connection_error, same_type_error, secrets_in, without_userinfo


class MaskingHTTPClient(DefaultHTTPClient):
    """python-arango's HTTP client, raising its errors with ``secrets`` masked."""

    def __init__(self, secrets: list[str]) -> None:
        super().__init__()
        self._secrets = secrets

    def send_request(self, *args: Any, **kwargs: Any) -> Any:
        try:
            return super().send_request(*args, **kwargs)
        except Exception as err:
            raise same_type_error(err, self._secrets) from None


def _cannot_be_an_endpoint(host: str) -> bool:
    """Whether ``host``, its ``user:pass@`` taken out, has no scheme, or a query or fragment
    (the driver appends its paths after them), or what is left of a password with an
    unencoded ``/``, ``?`` or ``#``."""
    rest = host.partition("://")[2]
    before, at, _ = rest.partition("@")
    return "?" in host or "#" in host or ("@" in host and (not rest or ":" in before))


def open_client(client_class: Callable[..., Any], endpoint: str, password: str = "") -> Any:
    """``client_class(hosts=endpoint)``, its errors masked now and on every request.

    ``client_class`` is the caller's ``ArangoClient``.
    """
    secrets = secrets_in(endpoint, {"password": password})
    hosts = ",".join(without_userinfo(host)[0] for host in endpoint.split(","))
    if any(_cannot_be_an_endpoint(host) for host in hosts.split(",")):
        # No request to it can work, and the driver would log it whole.
        raise ValueError(
            "Cannot use the ArangoDB endpoint: it is not a URL like https://host:8529 "
            "(leave the user and password out of it; the target has its own)"
        )
    try:
        return client_class(hosts=hosts, http_client=MaskingHTTPClient(secrets))
    except Exception as err:
        raise connection_error("Cannot use the ArangoDB endpoint", err, secrets) from None
