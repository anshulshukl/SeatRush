from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application runtime configuration loaded from environment variables."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    database_url: str = "postgresql+asyncpg://seatrush:seatrush@localhost:5432/seatrush"
    redis_url: str = "redis://localhost:6379/0"
    rabbitmq_url: str = "amqp://seatrush:seatrush@localhost:5672/"

    booking_strategy: Literal["naive", "pessimistic", "optimistic"] = "naive"
    naive_race_delay_ms: int = 25
    optimistic_max_retries: int = 8
    optimistic_base_backoff_ms: int = 5
    optimistic_max_backoff_ms: int = 80

    hold_ttl_seconds: int = 300
    hold_sweep_interval_seconds: float = 5.0
    redis_socket_timeout_seconds: float = 0.5

    async_payments_enabled: bool = True
    idempotency_ttl_seconds: int = 86400
    outbox_poll_interval_seconds: float = 0.1
    outbox_batch_size: int = 50
    payment_gateway_min_delay_ms: int = 20
    payment_gateway_max_delay_ms: int = 120
    payment_failure_rate: float = 0.05
    payment_late_webhook_rate: float = 0.0
    payment_late_webhook_delay_ms: int = 2000
    payment_retry_delays_ms: tuple[int, int, int] = (5000, 15000, 45000)

    rate_limit_enabled: bool = True
    rate_limit_algorithm: Literal["token_bucket", "sliding_window"] = "token_bucket"
    rate_limit_browse_limit: int = 120
    rate_limit_browse_window_seconds: int = 60
    rate_limit_hold_limit: int = 20
    rate_limit_hold_window_seconds: int = 60
    rate_limit_book_limit: int = 10
    rate_limit_book_window_seconds: int = 60

    load_shed_enabled: bool = True
    load_shed_max_inflight: int = 2000

    read_cache_enabled: bool = True
    read_cache_ttl_seconds: int = 5

    db_pool_size: int = 20
    db_max_overflow: int = 20
    db_pool_timeout: int = 60
    log_level: str = "INFO"
    metrics_port: int = 9100


settings = Settings()
