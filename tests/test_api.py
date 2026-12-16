from fastapi.testclient import TestClient

from api.main import app

client = TestClient(app)


def test_protected_endpoint_requires_api_key():
    resp = client.get("/api/v1/analytics/volatility")
    assert resp.status_code == 401


def test_invalid_pair_format_returns_400():
    from src.config.settings import get_settings
    headers = {"X-API-Key": get_settings().api_key}
    resp = client.get("/api/v1/latest/INVALID", headers=headers)
    assert resp.status_code == 400