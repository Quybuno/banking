"""Unit test kiểm tra cấu trúc DAG Airflow T60 (không cần cài Airflow trên host)."""

from __future__ import annotations

import ast
from pathlib import Path

from n06.config import REPO_ROOT

DAGS_DIR = REPO_ROOT / "dags"


def test_airflow_dags_follow_spec_and_adr0013_rules() -> None:
    dag_files = [
        DAGS_DIR / "n06_daily_pipeline.py",
        DAGS_DIR / "n06_backfill_pipeline.py",
    ]
    for path in dag_files:
        assert path.is_file(), f"Thiếu file DAG: {path}"
        source = path.read_text(encoding="utf-8")
        ast.parse(source)
        assert "BashOperator" in source
        assert "n06 wait-ingestion" in source
        assert "retries" in source
        # Cấm gọi spark-submit trực tiếp, cấm chép logic Spark, cấm sleep readiness
        assert "spark-submit" not in source
        assert "pyspark" not in source
        assert "time.sleep" not in source
        assert "docker.sock" not in source


def test_airflow_dockerfile_and_compose_have_no_docker_socket() -> None:
    dockerfile = (REPO_ROOT / "infra" / "airflow" / "Dockerfile").read_text(encoding="utf-8")
    assert "FROM n06-spark:3.5.8-py311" in dockerfile
    assert "apache-airflow==3.4.0" in dockerfile
    assert "constraints-3.4.0-3.11.txt" in dockerfile

    compose = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "orchestration" in compose
    assert "airflow-scheduler" in compose
    assert "N06__SPARK__EXECUTION_MODE" in compose
    assert "docker.sock" not in compose


def test_local_execution_mode_invokes_spark_submit_without_docker(tmp_path: Path) -> None:
    import io
    import subprocess

    from n06.cli.process_day import run_process_day

    seen_cmd: list[str] = []

    def fake_runner(cmd, **kwargs):  # type: ignore[no-untyped-def]
        seen_cmd.extend(cmd)
        return subprocess.CompletedProcess(cmd, 0)

    # Giả lập spark-submit tồn tại bằng PATH tạm
    fake_bin = tmp_path / "spark-submit"
    fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_bin.chmod(0o755)

    env = {
        "PATH": str(tmp_path),
        "N06__SPARK__EXECUTION_MODE": "local",
        "N06_OBJECT_STORE_ACCESS_KEY": "ak",
        "N06_OBJECT_STORE_SECRET_KEY": "sk",
        "N06_POSTGRES_MART_PASSWORD": "pw",
        "N06_POSTGRES_CONTROL_PASSWORD": "pw",
        "N06_POSTGRES_AIRFLOW_PASSWORD": "pw",
        "N06_POSTGRES_METABASE_PASSWORD": "pw",
    }
    code = run_process_day(
        dataset_id="ds-01",
        profile="default",
        as_of_time="2026-01-05T00:00:00Z",
        env=env,
        runner=fake_runner,
        docker_bin=None,
        out=io.StringIO(),
    )
    assert code == 0
    assert seen_cmd[0] == str(fake_bin)
    assert "docker" not in seen_cmd[0]


def test_orchestration_secrets_do_not_break_other_compose_profiles() -> None:
    """Compose nội suy cả file: khóa riêng của Airflow không được là biến bắt buộc (`:?`)."""
    compose = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for name in ("N06_AIRFLOW_FERNET_KEY", "N06_AIRFLOW_JWT_SECRET"):
        assert f"${{{name}:?" not in compose, name
        assert f"${{{name}:-}}" in compose, name
