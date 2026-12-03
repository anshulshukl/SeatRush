import argparse
import json
import os
import platform
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parents[1]
BENCHMARKS_DIR = ROOT_DIR / "benchmarks"


@dataclass(frozen=True)
class BenchmarkCase:
    name: str
    script: str
    description: str
    env_overrides: dict[str, str]
    k6_env: dict[str, str]
    drop_seat_index: bool = False


MATRIX: list[BenchmarkCase] = [
    BenchmarkCase(
        name="browse_cache_on",
        script="k6/browse.js",
        description="Read-heavy browse (Redis read cache ON)",
        env_overrides={"READ_CACHE_ENABLED": "true", "DB_POOL_SIZE": "20"},
        k6_env={"VUS": "50", "DURATION": "30s"},
    ),
    BenchmarkCase(
        name="browse_cache_off",
        script="k6/browse.js",
        description="Read-heavy browse (Redis read cache OFF)",
        env_overrides={"READ_CACHE_ENABLED": "false", "DB_POOL_SIZE": "20"},
        k6_env={"VUS": "50", "DURATION": "30s"},
    ),
    BenchmarkCase(
        name="browse_no_seat_index",
        script="k6/browse.js",
        description="Read-heavy browse (cache OFF, ix_seats_event_status dropped)",
        env_overrides={"READ_CACHE_ENABLED": "false", "DB_POOL_SIZE": "20"},
        k6_env={"VUS": "50", "DURATION": "30s"},
        drop_seat_index=True,
    ),
    BenchmarkCase(
        name="flash_sale_pessimistic",
        script="k6/flash_sale.js",
        description="Flash sale 100 VUs / 10 hot seats (Pessimistic FOR UPDATE)",
        env_overrides={"BOOKING_STRATEGY": "pessimistic", "RATE_LIMIT_ENABLED": "false"},
        k6_env={"VUS": "100", "DURATION": "20s", "DIRECT_BOOK": "true"},
    ),
    BenchmarkCase(
        name="flash_sale_optimistic",
        script="k6/flash_sale.js",
        description="Flash sale 100 VUs / 10 hot seats (Optimistic version + retry)",
        env_overrides={"BOOKING_STRATEGY": "optimistic", "RATE_LIMIT_ENABLED": "false"},
        k6_env={"VUS": "100", "DURATION": "20s", "DIRECT_BOOK": "true"},
    ),
    BenchmarkCase(
        name="mixed_pool_10",
        script="k6/mixed.js",
        description="Mixed realistic traffic (DB_POOL_SIZE=10)",
        env_overrides={"DB_POOL_SIZE": "10", "DB_MAX_OVERFLOW": "5", "READ_CACHE_ENABLED": "true"},
        k6_env={"VUS": "40", "DURATION": "30s"},
    ),
    BenchmarkCase(
        name="mixed_pool_40",
        script="k6/mixed.js",
        description="Mixed realistic traffic (DB_POOL_SIZE=40)",
        env_overrides={"DB_POOL_SIZE": "40", "DB_MAX_OVERFLOW": "20", "READ_CACHE_ENABLED": "true"},
        k6_env={"VUS": "40", "DURATION": "30s"},
    ),
    BenchmarkCase(
        name="spike_flash_protection",
        script="k6/spike.js",
        description="Traffic spike 5 -> 150 -> 5 VUs (Redis holds + rate limiter + load shed)",
        env_overrides={"RATE_LIMIT_ENABLED": "true", "LOAD_SHED_ENABLED": "true"},
        k6_env={},
    ),
]


def _host_specs() -> dict[str, str]:
    return {
        "os": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": str(os.cpu_count() or "unknown"),
        "python": platform.python_version(),
    }


def _extract_k6_metrics(summary_path: Path) -> dict[str, str]:
    if not summary_path.exists():
        return {
            "rps": "not yet measured",
            "p50_ms": "not yet measured",
            "p95_ms": "not yet measured",
            "p99_ms": "not yet measured",
            "err_pct": "not yet measured",
            "conflict_pct": "not yet measured",
        }

    data: dict[str, Any] = json.loads(summary_path.read_text(encoding="utf-8"))
    metrics = data.get("metrics", {})
    reqs = metrics.get("http_reqs", {}).get("values", {})
    dur = metrics.get("http_req_duration", {}).get("values", {})
    failed = metrics.get("http_req_failed", {}).get("values", {})
    conflict = metrics.get("seatrush_conflict_rate", {}).get("values", {})

    def fmt(val: Any, suffix: str = "") -> str:
        if val is None:
            return "not yet measured"
        return f"{float(val):.2f}{suffix}"

    p99_val = dur.get("p(99)")
    return {
        "rps": fmt(reqs.get("rate")),
        "p50_ms": fmt(dur.get("med")),
        "p95_ms": fmt(dur.get("p(95)")),
        "p99_ms": fmt(p99_val) if p99_val is not None else "n/a",
        "err_pct": (
            fmt(float(failed["rate"]) * 100, "%") if "rate" in failed else "not yet measured"
        ),
        "conflict_pct": (
            fmt(float(conflict["rate"]) * 100, "%") if "rate" in conflict else "not yet measured"
        ),
    }


def render_results_markdown() -> Path:
    """Generate benchmarks/RESULTS.md strictly from raw k6 JSON outputs on disk."""
    specs = _host_specs()
    lines = [
        "# SeatRush Benchmark Results",
        "",
        "Every measured value below is parsed directly from raw k6 `--summary-export` JSON files",
        "in `/benchmarks`. Any configuration that has not been executed in this environment",
        "is explicitly recorded as `not yet measured`.",
        "",
        "## Recorded Environment",
        f"- **OS**: `{specs['os']}`",
        f"- **Architecture**: `{specs['machine']}`",
        f"- **Logical CPUs**: `{specs['cpu_count']}`",
        f"- **Python**: `{specs['python']}`",
        "",
        "## Configuration Comparison Matrix",
        "",
        (
            "| Run | Description | RPS | p50 (ms) | p95 (ms) | p99 (ms) "
            "| Error % | Conflict % | Raw Output |"
        ),
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]

    for case in MATRIX:
        raw_file = BENCHMARKS_DIR / f"{case.name}.json"
        m = _extract_k6_metrics(raw_file)
        raw_link = f"`benchmarks/{case.name}.json`" if raw_file.exists() else "`not yet measured`"
        lines.append(
            f"| `{case.name}` | {case.description} | {m['rps']} | {m['p50_ms']} | "
            f"{m['p95_ms']} | {m['p99_ms']} | {m['err_pct']} | {m['conflict_pct']} | {raw_link} |"
        )

    lines.extend(
        [
            "",
            "## Reproducing Benchmarks",
            "1. Start stack: `docker compose up -d --build`",
            "2. Run matrix & invariant checks: `python -m scripts.run_benchmarks --execute`",
        ]
    )

    out_path = BENCHMARKS_DIR / "RESULTS.md"
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return out_path


def _run_cmd(cmd: list[str], *, env: dict[str, str] | None = None) -> None:
    merged_env = {**os.environ, **(env or {})}
    subprocess.run(cmd, cwd=ROOT_DIR, env=merged_env, check=True)


def execute_matrix() -> None:
    """Execute the full benchmark matrix with Postgres invariant checks after every run."""
    for case in MATRIX:
        print(f"=== Running benchmark: {case.name} ===")
        compose_env = {**os.environ, **case.env_overrides}
        subprocess.run(
            ["docker", "compose", "up", "-d", "--force-recreate", "api"],
            cwd=ROOT_DIR,
            env=compose_env,
            check=True,
        )
        time.sleep(5)

        if case.drop_seat_index:
            _run_cmd(
                [
                    "docker",
                    "compose",
                    "exec",
                    "-T",
                    "postgres",
                    "psql",
                    "-U",
                    "seatrush",
                    "-d",
                    "seatrush",
                    "-c",
                    "DROP INDEX IF EXISTS ix_seats_event_status;",
                ]
            )

        summary_path = BENCHMARKS_DIR / f"{case.name}.json"
        try:
            _run_cmd(
                [
                    "k6",
                    "run",
                    "--summary-export",
                    str(summary_path),
                    case.script,
                ],
                env=case.k6_env,
            )
            # Allow async workers to drain before strict Postgres invariant verification.
            time.sleep(5)
            _run_cmd([sys.executable, "-m", "scripts.verify_invariants"])
        finally:
            if case.drop_seat_index:
                _run_cmd(
                    [
                        "docker",
                        "compose",
                        "exec",
                        "-T",
                        "postgres",
                        "psql",
                        "-U",
                        "seatrush",
                        "-d",
                        "seatrush",
                        "-c",
                        "CREATE INDEX IF NOT EXISTS ix_seats_event_status "
                        "ON seats (event_id, status);",
                    ]
                )

    out = render_results_markdown()
    print(f"Benchmark summary updated at {out}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="SeatRush k6 benchmark runner & report generator")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--execute", action="store_true", help="Run k6 matrix and verify invariants")
    group.add_argument(
        "--render-only",
        action="store_true",
        help="Render benchmarks/RESULTS.md from existing raw JSON artifacts",
    )
    args = parser.parse_args()
    if args.execute:
        execute_matrix()
    else:
        path = render_results_markdown()
        print(f"Rendered {path}")
