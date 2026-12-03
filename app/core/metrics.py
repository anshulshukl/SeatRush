from prometheus_client import Counter, Gauge, Histogram

HTTP_REQUESTS_TOTAL = Counter(
    "seatrush_http_requests_total",
    "Total HTTP requests processed by SeatRush API",
    labelnames=("method", "route", "status_code"),
)

HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "seatrush_http_request_duration_seconds",
    "HTTP request latency in seconds",
    labelnames=("method", "route"),
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

HOLDS_TOTAL = Counter(
    "seatrush_holds_total",
    "Seat hold lifecycle outcomes",
    labelnames=("outcome",),
)

BOOKINGS_TOTAL = Counter(
    "seatrush_bookings_total",
    "Booking outcomes across strategies and async payment pipeline",
    labelnames=("strategy", "outcome"),
)

OUTBOX_PENDING_GAUGE = Gauge(
    "seatrush_outbox_pending",
    "Number of pending outbox events awaiting RabbitMQ relay",
)

RABBITMQ_QUEUE_DEPTH_GAUGE = Gauge(
    "seatrush_rabbitmq_queue_depth",
    "Approximate message count in RabbitMQ queues",
    labelnames=("queue",),
)

WORKER_RETRIES_TOTAL = Counter(
    "seatrush_worker_retries_total",
    "Total message retries scheduled by workers",
    labelnames=("worker",),
)

DLQ_MESSAGES_TOTAL = Counter(
    "seatrush_dlq_messages_total",
    "Total messages routed to dead-letter queues",
    labelnames=("worker", "reason"),
)

RATE_LIMIT_REJECTIONS_TOTAL = Counter(
    "seatrush_rate_limit_rejections_total",
    "Total requests rejected with HTTP 429 by rate limiter",
    labelnames=("tier", "scope", "algorithm"),
)

LOAD_SHED_TOTAL = Counter(
    "seatrush_load_shed_total",
    "Total requests shed with HTTP 503 by global concurrency limiter",
)
