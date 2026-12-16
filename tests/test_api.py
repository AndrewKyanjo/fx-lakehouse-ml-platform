from fastapi.testclient import TestClient

from api.main import app

client = TestClient(app)


def test_protected_endpoint_requires_api_key():
    resp = client.get("/api/v1/analytics/volatility")
    assert resp.status_code == 401
