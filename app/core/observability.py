import logging
import time
import uuid

from fastapi import Request, Response
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint

from app.core.logging import request_id_var, set_request_id
from app.core.metrics import HTTP_REQUEST_DURATION_SECONDS, HTTP_REQUESTS_TOTAL

logger = logging.getLogger("seatrush.http")


def _normalized_route(request: Request) -> str:
    route = request.scope.get("route")
    if route is not None and hasattr(route, "path"):
        return str(route.path)
    return request.url.path


class ObservabilityMiddleware(BaseHTTPMiddleware):
    """Binds X-Request-ID, logs structured JSON access events, and records HTTP metrics."""

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        req_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
        token = set_request_id(req_id)
        start = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            response.headers["X-Request-ID"] = req_id
            return response
        finally:
            duration_s = time.perf_counter() - start
            route_label = _normalized_route(request)
            if route_label != "/metrics":
                HTTP_REQUESTS_TOTAL.labels(
                    method=request.method,
                    route=route_label,
                    status_code=str(status_code),
                ).inc()
                HTTP_REQUEST_DURATION_SECONDS.labels(
                    method=request.method,
                    route=route_label,
                ).observe(duration_s)
                logger.info(
                    "http_request",
                    extra={
                        "method": request.method,
                        "path": route_label,
                        "status_code": status_code,
                        "duration_ms": round(duration_s * 1000, 2),
                    },
                )
            request_id_var.reset(token)
