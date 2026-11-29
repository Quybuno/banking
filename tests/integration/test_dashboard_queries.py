"""Integration test: truy vấn dashboard chạy bằng role chỉ đọc `n06_mart_ro` (T43, T62)."""

from __future__ import annotations

import re
import subprocess

from n06.cli.init_local import parse_dotenv_file
from n06.config import REPO_ROOT

QUERIES_DIR = REPO_ROOT / "sql" / "dashboard_queries"
MART_QUERIES = (
    "01_transactions_by_day_channel.sql",
    "02_amount_by_currency_status.sql",
    "03_daily_closing_balances.sql",
    "04_reconciliation_status_breakdown.sql",
    "05_discrepancy_age_buckets.sql",
    "06_pipeline_freshness.sql",
    "07_discrepancy_drilldown.sql",  # T62: bộ lọc tùy chọn của Metabase
)
CONTROL_QUERY = "08_quality_metrics.sql"  # chạy bằng n06_control_ro trên n06_control (ADR-0017)


def without_optional_filters(sql: str) -> str:
    """Bỏ mệnh đề `[[ ... ]]` như Metabase làm khi biến chưa được chọn."""
    plain = re.sub(r"\[\[.*?\]\]", "", sql, flags=re.DOTALL)
    assert "{{" not in plain, "Biến Metabase bắt buộc không chạy được ngoài Metabase"
    return plain


def test_compose_bi_profile_renders_metabase_service() -> None:
    proc = subprocess.run(
        ["docker", "compose", "--profile", "core", "--profile", "bi", "config", "--services"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    services = set(proc.stdout.strip().splitlines())
    assert "metabase" in services
    assert "postgres" in services


def test_all_dashboard_sql_queries_execute_as_readonly_role() -> None:
    env_path = REPO_ROOT / ".env"
    merged_env = parse_dotenv_file(env_path) if env_path.is_file() else {}
    superuser = merged_env.get("N06_POSTGRES_SUPERUSER", "n06_admin")
    mart_db = merged_env.get("N06_POSTGRES_MART_DB", "n06_mart")

    # Đảm bảo migration mart 0001 + 0002 đã chạy và đặt mật khẩu cho n06_mart_ro.
    for mig in (
        REPO_ROOT / "sql" / "migrations" / "mart" / "0001_init_mart_schema.up.sql",
        REPO_ROOT / "sql" / "migrations" / "mart" / "0002_read_only_role.up.sql",
    ):
        subprocess.run(
            [
                "docker",
                "exec",
                "-i",
                "n06-postgres-1",
                "psql",
                "-U",
                superuser,
                "-d",
                mart_db,
                "-v",
                "ON_ERROR_STOP=1",
            ],
            input=mig.read_text(encoding="utf-8"),
            text=True,
            capture_output=True,
            check=True,
        )

    sql_files = sorted(QUERIES_DIR.glob("[0-9][0-9]_*.sql"))
    assert [f.name for f in sql_files] == [*MART_QUERIES, CONTROL_QUERY]
    mart_files = [f for f in sql_files if f.name in MART_QUERIES]

    for sql_file in mart_files:
        proc = subprocess.run(
            [
                "docker",
                "exec",
                "-i",
                "n06-postgres-1",
                "psql",
                "-U",
                "n06_mart_ro",
                "-d",
                mart_db,
                "-v",
                "ON_ERROR_STOP=1",
            ],
            input=without_optional_filters(sql_file.read_text(encoding="utf-8")),
            text=True,
            capture_output=True,
            check=False,
        )
        assert proc.returncode == 0, f"Lỗi khi chạy {sql_file.name}: {proc.stderr}"

    # Xác nhận n06_mart_ro không có quyền ghi vào bảng mart.
    write_attempt = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            "n06-postgres-1",
            "psql",
            "-U",
            "n06_mart_ro",
            "-d",
            mart_db,
            "-c",
            "DELETE FROM public.fact_transactions WHERE 1 = 0;",
        ],
        text=True,
        capture_output=True,
        check=False,
    )
    assert write_attempt.returncode != 0


def test_control_ro_role_reads_only_quality_metrics() -> None:
    """ADR-0017 Phương án A: `n06_control_ro` chỉ SELECT được `quality_metrics`."""
    env_path = REPO_ROOT / ".env"
    merged_env = parse_dotenv_file(env_path) if env_path.is_file() else {}
    superuser = merged_env.get("N06_POSTGRES_SUPERUSER", "n06_admin")
    control_db = merged_env.get("N06_POSTGRES_CONTROL_DB", "n06_control")

    ctrl_dir = REPO_ROOT / "sql" / "migrations" / "control"
    for mig in (
        ctrl_dir / "0001_init_control_schema.up.sql",
        ctrl_dir / "0002_ingest_batches_dataset_id_optional.up.sql",
        ctrl_dir / "0003_read_only_role.up.sql",
    ):
        subprocess.run(
            [
                "docker",
                "exec",
                "-i",
                "n06-postgres-1",
                "psql",
                "-U",
                superuser,
                "-d",
                control_db,
                "-v",
                "ON_ERROR_STOP=1",
            ],
            input=mig.read_text(encoding="utf-8"),
            text=True,
            capture_output=True,
            check=True,
        )

    q8 = (QUERIES_DIR / CONTROL_QUERY).read_text(encoding="utf-8")
    proc = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            "n06-postgres-1",
            "psql",
            "-U",
            "n06_control_ro",
            "-d",
            control_db,
            "-v",
            "ON_ERROR_STOP=1",
        ],
        input=q8,
        text=True,
        capture_output=True,
        check=False,
    )
    assert proc.returncode == 0, f"Lỗi khi chạy 08_quality_metrics.sql: {proc.stderr}"

    # Không được đọc các bảng control khác (runs, current_snapshot, ingest_batches) hoặc ghi.
    for forbidden_sql in (
        "SELECT 1 FROM public.runs LIMIT 1;",
        "SELECT 1 FROM public.current_snapshot LIMIT 1;",
        "SELECT 1 FROM public.ingest_batches LIMIT 1;",
        "DELETE FROM public.quality_metrics WHERE 1 = 0;",
    ):
        denied = subprocess.run(
            [
                "docker",
                "exec",
                "-i",
                "n06-postgres-1",
                "psql",
                "-U",
                "n06_control_ro",
                "-d",
                control_db,
                "-c",
                forbidden_sql,
            ],
            text=True,
            capture_output=True,
            check=False,
        )
        assert denied.returncode != 0, f"n06_control_ro không được phép chạy: {forbidden_sql}"
