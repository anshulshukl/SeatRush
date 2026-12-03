from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_readme_contains_mermaid_diagrams_quickstart_and_unmeasured_markers() -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "```mermaid" in readme
    assert "flowchart LR" in readme
    assert "sequenceDiagram" in readme
    assert "docker compose up -d --build" in readme
    assert "not yet measured" in readme


def test_adrs_exist() -> None:
    adr_dir = ROOT / "docs" / "adr"
    expected = {
        "001-postgres-as-source-of-truth.md",
        "002-transactional-outbox-pattern.md",
        "003-redis-fencing-token-holds.md",
        "004-rabbitmq-over-kafka.md",
    }
    assert expected.issubset({p.name for p in adr_dir.glob("*.md")})


def test_ci_workflow_valid_yaml_with_required_jobs() -> None:
    ci_path = ROOT / ".github" / "workflows" / "ci.yml"
    parsed = yaml.safe_load(ci_path.read_text(encoding="utf-8"))
    jobs = parsed["jobs"]
    assert "lint-type-unit" in jobs
    assert "integration-and-concurrency" in jobs
    assert "smoke-load-test" in jobs
