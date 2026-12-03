import json
import uuid
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI
from redis.exceptions import ConnectionError as RedisConnectionError

from app.api.routes import router
from app.core.config import settings
from app.core.db import get_db_session
from app.core.redis_client import get_redis_client
from app.models import Event
from scripts.run_benchmarks import MATRIX, _extract_k6_metrics, render_results_markdown
from scripts.verify_invariants import InvariantReport


class _FakeResult:
    def __init__(self, rows: list[object]) -> None:
        self._rows = rows

    def scalars(self) -> "_FakeResult":
        return self

    def all(self) -> list[object]:
        return self._rows


class _FakeDb:
    def __init__(self, events: list[Event]) -> None:
        self.events = events
        self.execute_calls = 0

    async def execute(self, stmt: object) -> _FakeResult:
        self.execute_calls += 1
        return _FakeResult(list(self.events))


class _FakeCacheRedis:
    def __init__(self) -> None:
        self.store: dict[str, str] = {}

    async def get(self, key: str) -> str | None:
        return self.store.get(key)

    async def set(self, key: str, value: str, ex: int | None = None) -> None:
        self.store[key] = value

    async def delete(self, *keys: str) -> None:
        for k in keys:
            self.store.pop(k, None)


class _BrokenRedis:
    async def get(self, key: str) -> str | None:
        raise RedisConnectionError("offline")

    async def set(self, key: str, value: str, ex: int | None = None) -> None:
        raise RedisConnectionError("offline")


def test_invariant_report_fails_loudly_on_any_violation() -> None:
    clean = InvariantReport(
        double_confirmed_bookings=0,
        duplicate_active_holds=0,
        confirmed_without_booked_seat=0,
        unbacked_succeeded_payments=0,
        duplicate_active_payments=0,
        duplicate_idempotency_bookings=0,
        pending_bookings=0,
        pending_outbox=0,
        total_confirmed_bookings=50,
        total_refunded_payments=2,
        total_failed_bookings=3,
        total_notifications=52,
    )
    assert clean.violations(strict_drained=True) == []

    broken = InvariantReport(
        double_confirmed_bookings=1,
        duplicate_active_holds=1,
        confirmed_without_booked_seat=1,
        unbacked_succeeded_payments=1,
        duplicate_active_payments=1,
        duplicate_idempotency_bookings=1,
        pending_bookings=2,
        pending_outbox=2,
        total_confirmed_bookings=10,
        total_refunded_payments=0,
        total_failed_bookings=0,
        total_notifications=0,
    )
    assert len(broken.violations(strict_drained=False)) == 6
    assert len(broken.violations(strict_drained=True)) == 8


async def test_read_cache_hit_miss_and_outage_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "read_cache_enabled", True)
    ev = Event(
        id=uuid.uuid4(),
        title="Cache Test Concert",
        category="concert",
        venue="Arena",
        starts_at=datetime.now(UTC),
        total_seats=10,
    )
    fake_db = _FakeDb([ev])
    fake_redis = _FakeCacheRedis()

    test_app = FastAPI()
    test_app.include_router(router)
    test_app.dependency_overrides[get_db_session] = lambda: fake_db
    test_app.dependency_overrides[get_redis_client] = lambda: fake_redis

    transport = httpx.ASGITransport(app=test_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r1 = await client.get("/events")
        assert r1.status_code == 200
        assert r1.headers["X-Cache"] == "MISS"
        assert fake_db.execute_calls == 1

        r2 = await client.get("/events")
        assert r2.status_code == 200
        assert r2.headers["X-Cache"] == "HIT"
        assert fake_db.execute_calls == 1

        test_app.dependency_overrides[get_redis_client] = lambda: _BrokenRedis()
        r3 = await client.get("/events")
        assert r3.status_code == 200
        assert r3.headers["X-Cache"] == "BYPASS"
        assert fake_db.execute_calls == 2


def test_k6_scripts_and_benchmark_parser(tmp_path: Path) -> None:
    k6_dir = Path(__file__).resolve().parents[2] / "k6"
    for fname in ("common.js", "browse.js", "flash_sale.js", "mixed.js", "spike.js", "smoke.js"):
        assert (k6_dir / fname).exists()

    missing = _extract_k6_metrics(tmp_path / "missing.json")
    assert missing["rps"] == "not yet measured"

    sample = tmp_path / "sample.json"
    sample.write_text(
        json.dumps(
            {
                "metrics": {
                    "http_reqs": {"values": {"rate": 412.5}},
                    "http_req_duration": {"values": {"med": 12.4, "p(95)": 45.2, "p(99)": 88.1}},
                    "http_req_failed": {"values": {"rate": 0.005}},
                    "seatrush_conflict_rate": {"values": {"rate": 0.25}},
                }
            }
        ),
        encoding="utf-8",
    )
    parsed = _extract_k6_metrics(sample)
    assert parsed["rps"] == "412.50"
    assert parsed["p95_ms"] == "45.20"
    assert parsed["conflict_pct"] == "25.00%"

    results_md = render_results_markdown()
    content = results_md.read_text(encoding="utf-8")
    assert "not yet measured" in content
    for case in MATRIX:
        assert case.name in content
