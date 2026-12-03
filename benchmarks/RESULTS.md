# SeatRush Benchmark Results

Every measured value below is parsed directly from raw k6 `--summary-export` JSON files
in `/benchmarks`. Any configuration that has not been executed in this environment
is explicitly recorded as `not yet measured`.

## Recorded Environment
- **OS**: `Windows-11-10.0.26100-SP0`
- **Architecture**: `AMD64`
- **Logical CPUs**: `8`
- **Python**: `3.14.3`

## Configuration Comparison Matrix

| Run | Description | RPS | p50 (ms) | p95 (ms) | p99 (ms) | Error % | Conflict % | Raw Output |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `browse_cache_on` | Read-heavy browse (Redis read cache ON) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | `not yet measured` |
| `browse_cache_off` | Read-heavy browse (Redis read cache OFF) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | `not yet measured` |
| `browse_no_seat_index` | Read-heavy browse (cache OFF, ix_seats_event_status dropped) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | `not yet measured` |
| `flash_sale_pessimistic` | Flash sale 100 VUs / 10 hot seats (Pessimistic FOR UPDATE) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | `not yet measured` |
| `flash_sale_optimistic` | Flash sale 100 VUs / 10 hot seats (Optimistic version + retry) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | `not yet measured` |
| `mixed_pool_10` | Mixed realistic traffic (DB_POOL_SIZE=10) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | `not yet measured` |
| `mixed_pool_40` | Mixed realistic traffic (DB_POOL_SIZE=40) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | `not yet measured` |
| `spike_flash_protection` | Traffic spike 5 -> 150 -> 5 VUs (Redis holds + rate limiter + load shed) | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | not yet measured | `not yet measured` |

## Reproducing Benchmarks
1. Start stack: `docker compose up -d --build`
2. Run matrix & invariant checks: `python -m scripts.run_benchmarks --execute`
