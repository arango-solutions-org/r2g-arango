"""R2G_API_TOKEN covers every API route but health and a load's progress stream."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from starlette.applications import Starlette
from starlette.routing import Mount

from r2g.catalog import CatalogManager
from r2g.ui.server import create_app


@pytest.fixture
def studio(tmp_path, monkeypatch):
    monkeypatch.delenv("CONTROL_PLANE_URL", raising=False)
    monkeypatch.setenv("R2G_CATALOG_DIR", str(tmp_path / "catalog"))
    monkeypatch.setenv("R2G_API_TOKEN", "t0ken")
    CatalogManager(tmp_path / "catalog").add_source("stream", "postgresql", "postgresql://u:p@h/d")
    return create_app()


def test_the_token_is_asked_for_behind_a_root_path(studio):
    client = TestClient(studio, root_path="/r2g", base_url="http://localhost")
    assert client.get("/r2g/api/sources").status_code == 401
    assert client.get("/r2g/api/sources", headers={"Authorization": "Bearer t0ken"}).status_code == 200


def test_the_token_is_asked_for_when_mounted(studio):
    client = TestClient(Starlette(routes=[Mount("/r2g", app=studio)]), base_url="http://localhost")
    assert client.get("/r2g/api/sources").status_code == 401


def test_an_object_named_stream_is_not_a_load_stream(studio, tmp_path):
    client = TestClient(studio, base_url="http://localhost")
    assert client.delete("/api/sources/stream").status_code == 401
    assert CatalogManager(tmp_path / "catalog").get_source("stream") is not None


@pytest.mark.parametrize("path, status", [
    ("/api/health", 200),
    ("/api/projects/p/load/unknown/stream", 404),  # reached: its load id is the secret
    ("/api/projects/p/load/unknown/x/stream", 401),
])
def test_what_needs_no_token(studio, path, status):
    assert TestClient(studio, base_url="http://localhost").get(path).status_code == status
