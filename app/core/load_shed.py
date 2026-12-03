from fastapi import Request, Response, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.types import ASGIApp

from app.core.config import settings
from app.core.metrics import LOAD_SHED_TOTAL

LOAD_SHED_EXEMPT_PATHS = {"/", "/health", "/metrics"}


class LoadShedMiddleware(BaseHTTPMiddleware):
    """Global in-flight concurrency gate protecting downstream Postgres and Redis."""

    def __init__(self, app: ASGIApp) -> None:
        super().__init__(app)
        self.active_inflight = 0

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        if not settings.load_shed_enabled or request.url.path in LOAD_SHED_EXEMPT_PATHS:
            return await call_next(request)

        if self.active_inflight >= settings.load_shed_max_inflight:
            LOAD_SHED_TOTAL.inc()
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={"detail": "Server busy; load shedding active"},
                headers={"Retry-After": "1"},
            )

        self.active_inflight += 1
        try:
            return await call_next(request)
        finally:
            self.active_inflight -= 1
