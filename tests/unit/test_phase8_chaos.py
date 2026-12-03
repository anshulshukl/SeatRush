from pathlib import Path
from unittest.mock import MagicMock

import pytest

from scripts import chaos_test


def test_all_four_chaos_scenarios_registered() -> None:
    assert set(chaos_test.SCENARIOS.keys()) == {
        "kill_worker",
        "restart_postgres",
        "stop_redis",
        "delay_rabbitmq",
    }


def test_chaos_runner_executes_load_fault_and_invariant_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[list[str]] = []

    fake_popen_proc = MagicMock()
    fake_popen_proc.wait.return_value = 0

    def fake_popen(cmd: list[str], **kwargs: object) -> MagicMock:
        calls.append(cmd)
        return fake_popen_proc

    def fake_run(cmd: list[str], **kwargs: object) -> MagicMock:
        calls.append(cmd)
        res = MagicMock()
        res.returncode = 0
        return res

    monkeypatch.setattr(chaos_test.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(chaos_test.subprocess, "run", fake_run)
    monkeypatch.setattr(chaos_test.time, "sleep", lambda _s: None)

    for scenario in ("kill_worker", "restart_postgres", "stop_redis", "delay_rabbitmq"):
        result = chaos_test.run_chaos_scenario(scenario, duration="5s", vus=5, drain_seconds=0)
        assert result.invariants_passed is True
        assert result.k6_exit_code == 0

    flat_cmds = [" ".join(c) for c in calls]
    assert any("kill -s SIGKILL payment-worker" in c for c in flat_cmds)
    assert any("restart postgres" in c for c in flat_cmds)
    assert any("stop redis" in c for c in flat_cmds)
    assert any("pause rabbitmq" in c for c in flat_cmds)
    assert sum("scripts.verify_invariants" in c for c in flat_cmds) == 4


def test_chaos_runner_raises_when_invariants_fail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_popen_proc = MagicMock()
    fake_popen_proc.wait.return_value = 0

    def fake_run(cmd: list[str], **kwargs: object) -> MagicMock:
        res = MagicMock()
        res.returncode = 1 if "scripts.verify_invariants" in cmd else 0
        return res

    monkeypatch.setattr(chaos_test.subprocess, "Popen", lambda *a, **kw: fake_popen_proc)
    monkeypatch.setattr(chaos_test.subprocess, "run", fake_run)
    monkeypatch.setattr(chaos_test.time, "sleep", lambda _s: None)

    with pytest.raises(RuntimeError, match="invariants FAILED"):
        chaos_test.run_chaos_scenario("stop_redis")


def test_chaos_doc_marks_unmeasured_status() -> None:
    doc = (Path(__file__).resolve().parents[2] / "docs" / "chaos-testing.md").read_text(
        encoding="utf-8"
    )
    assert "not yet measured" in doc
