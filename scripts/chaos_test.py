import argparse
import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
BENCHMARKS_DIR = ROOT_DIR / "benchmarks"


@dataclass
class ChaosResult:
    scenario: str
    started_at: str
    finished_at: str
    invariants_passed: bool
    k6_exit_code: int
    notes: str


def _compose(args: list[str]) -> None:
    subprocess.run(["docker", "compose", *args], cwd=ROOT_DIR, check=True)


def _inject_kill_worker() -> str:
    _compose(["kill", "-s", "SIGKILL", "payment-worker"])
    time.sleep(5)
    _compose(["start", "payment-worker"])
    return "Sent SIGKILL to payment-worker mid-load and restarted after 5s"


def _inject_restart_postgres() -> str:
    _compose(["restart", "postgres"])
    time.sleep(5)
    return "Restarted postgres mid-load; pool_pre_ping & workers reconnected"


def _inject_stop_redis() -> str:
    _compose(["stop", "redis"])
    time.sleep(8)
    _compose(["start", "redis"])
    return "Stopped redis for 8s mid-load (Postgres fallback active), then restarted"


def _inject_delay_rabbitmq() -> str:
    _compose(["pause", "rabbitmq"])
    time.sleep(8)
    _compose(["unpause", "rabbitmq"])
    return "Paused rabbitmq for 8s mid-load (outbox buffered in Postgres), then unpaused"


SCENARIOS: dict[str, Callable[[], str]] = {
    "kill_worker": _inject_kill_worker,
    "restart_postgres": _inject_restart_postgres,
    "stop_redis": _inject_stop_redis,
    "delay_rabbitmq": _inject_delay_rabbitmq,
}


def run_chaos_scenario(
    name: str,
    *,
    k6_script: str = "k6/mixed.js",
    duration: str = "25s",
    vus: int = 25,
    drain_seconds: int = 10,
) -> ChaosResult:
    """Run a k6 load generator in parallel with fault injection, then verify DB invariants."""
    if name not in SCENARIOS:
        raise ValueError(f"Unknown chaos scenario: {name}")

    started_at = datetime.now(UTC).isoformat()
    k6_env = {**os.environ, "DURATION": duration, "VUS": str(vus)}
    k6_proc = subprocess.Popen(
        ["k6", "run", k6_script],
        cwd=ROOT_DIR,
        env=k6_env,
    )

    try:
        # Let steady-state load ramp up before injecting the fault.
        time.sleep(4)
        notes = SCENARIOS[name]()
    finally:
        k6_exit = k6_proc.wait(timeout=120)

    # Allow outbox relay, payment worker, and sweeper to drain in-flight work.
    time.sleep(drain_seconds)
    inv_proc = subprocess.run(
        [sys.executable, "-m", "scripts.verify_invariants"],
        cwd=ROOT_DIR,
        check=False,
    )
    invariants_passed = inv_proc.returncode == 0
    finished_at = datetime.now(UTC).isoformat()

    result = ChaosResult(
        scenario=name,
        started_at=started_at,
        finished_at=finished_at,
        invariants_passed=invariants_passed,
        k6_exit_code=k6_exit,
        notes=notes,
    )
    if not invariants_passed:
        raise RuntimeError(f"Postgres invariants FAILED after chaos scenario '{name}'")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="SeatRush chaos & failure-injection runner")
    parser.add_argument(
        "--scenario",
        choices=[*SCENARIOS.keys(), "all"],
        default="all",
        help="Which failure scenario to run",
    )
    parser.add_argument("--duration", default="25s", help="k6 load duration per scenario")
    parser.add_argument("--vus", type=int, default=25, help="k6 virtual users")
    parser.add_argument(
        "--drain-seconds",
        type=int,
        default=10,
        help="Seconds to wait after load stops before strict invariant check",
    )
    args = parser.parse_args()

    selected = list(SCENARIOS.keys()) if args.scenario == "all" else [args.scenario]
    results: list[dict[str, object]] = []

    for name in selected:
        print(f"=== Running chaos scenario: {name} ===")
        res = run_chaos_scenario(
            name,
            duration=args.duration,
            vus=args.vus,
            drain_seconds=args.drain_seconds,
        )
        results.append(asdict(res))

    report_path = BENCHMARKS_DIR / "chaos_report.json"
    report_path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(f"All chaos scenarios passed invariants. Report written to {report_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
