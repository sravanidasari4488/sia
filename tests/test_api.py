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
    client = api_server.app.test_client()
    cover = {"urban": 80, "forest": 0, "vegetation": 5, "water": 1}
    ok = client.post("/policy-brief", json={"landcover_percentages": cover})
    assert ok.status_code == 200 and ok.get_json()["findings"]
    assert client.post("/policy-brief", json={}).status_code == 400
