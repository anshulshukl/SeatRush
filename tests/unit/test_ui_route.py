import httpx

from app.core.rate_limit import resolve_endpoint_tier
from app.main import app


async def test_root_serves_seat_map_ui_and_bypasses_rate_limit() -> None:
    assert resolve_endpoint_tier("GET", "/") is None

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/")

    assert resp.status_code == 200
    assert "text/html" in resp.headers["content-type"]
    assert "SeatRush" in resp.text
    assert "Idempotency-Key" in resp.text
    assert "seatGrid" in resp.text
