from fastapi import FastAPI

from app.api.routes import router
from app.core.config import settings
from app.core.load_shed import LoadShedMiddleware
from app.core.logging import configure_logging
from app.core.observability import ObservabilityMiddleware
from app.core.rate_limit import RateLimitMiddleware

configure_logging(service_name="seatrush-api", level=settings.log_level)

app = FastAPI(title="SeatRush", version="0.1.0")
app.add_middleware(RateLimitMiddleware)
app.add_middleware(LoadShedMiddleware)
app.add_middleware(ObservabilityMiddleware)
app.include_router(router)
