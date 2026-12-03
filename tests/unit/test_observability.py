import json
import logging
from pathlib import Path

import httpx
from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.core.logging import JsonFormatter, request_id_var, set_request_id
from app.core.observability import ObservabilityMiddleware
from app.main import app


def test_json_formatter_includes_request_id_and_extra_fields() -> None:
    formatter = JsonFormatter(service_name="seatrush-test")
    token = set_request_id("req-abc-123")
    try:
        record = logging.LogRecord(
            name="seatrush.test",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="booking_created",
            args=(),
            exc_info=None,
        )
        record.booking_id = "b-1"
        parsed = json.loads(formatter.format(record))
    finally:
        request_id_var.reset(token)

    assert parsed["service"] == "seatrush-test"
    assert parsed["level"] == "INFO"
    assert parsed["request_id"] == "req-abc-123"
    assert parsed["message"] == "booking_created"
    assert parsed["booking_id"] == "b-1"


async def test_observability_middleware_and_metrics_endpoint() -> None:
    test_app = FastAPI()
    test_app.add_middleware(ObservabilityMiddleware)

    @test_app.get("/ping")
    async def ping() -> dict[str, str]:
        return {"ok": "pong"}

    @test_app.get("/metrics")
    async def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    transport = httpx.ASGITransport(app=test_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r1 = await client.get("/ping", headers={"X-Request-ID": "trace-xyz"})
        assert r1.status_code == 200
        assert r1.headers["X-Request-ID"] == "trace-xyz"

        r2 = await client.get("/ping")
        assert r2.status_code == 200
        assert len(r2.headers["X-Request-ID"]) > 10

        metrics_resp = await client.get("/metrics")
        assert metrics_resp.status_code == 200
        body = metrics_resp.text
        for metric_name in (
            "seatrush_http_requests_total",
            "seatrush_http_request_duration_seconds",
            "seatrush_holds_total",
            "seatrush_bookings_total",
            "seatrush_outbox_pending",
            "seatrush_rabbitmq_queue_depth",
            "seatrush_worker_retries_total",
            "seatrush_dlq_messages_total",
            "seatrush_rate_limit_rejections_total",
            "seatrush_load_shed_total",
        ):
            assert metric_name in body


def test_app_exposes_metrics_route_and_valid_grafana_dashboard() -> None:
    paths = set(app.openapi()["paths"].keys())
    assert "/metrics" in paths

    dashboard_path = (
        Path(__file__).resolve().parents[2]
        / "infra"
        / "grafana"
        / "dashboards"
        / "seatrush-dashboard.json"
    )
    dashboard = json.loads(dashboard_path.read_text(encoding="utf-8"))
    assert dashboard["uid"] == "seatrush-overview"
    assert len(dashboard["panels"]) >= 6
