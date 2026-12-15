"""Smoke test: the API starts and wires up, with Earth Engine stubbed out."""
import importlib

import ee


def test_server_starts_and_reports_healthy(monkeypatch):
    monkeypatch.setattr(ee, "Initialize", lambda *a, **k: None)
    monkeypatch.setenv("OPENCAGE_API_KEY", "0" * 32)
    monkeypatch.setenv("OPENWEATHER_API_KEY", "test")
    for name in ("SUPABASE_URL", "SUPABASE_KEY"):
        monkeypatch.setenv(name, "")
    api_server = importlib.import_module("api_server")
    assert api_server.app.test_client().get("/health").status_code == 200
