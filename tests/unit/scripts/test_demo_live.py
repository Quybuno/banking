"""Unit test cho scripts/demo_live.py (không cần Docker)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts"))

import demo_live  # noqa: E402


def test_compute_next_batch_empty() -> None:
    num, dataset_id, seed = demo_live.compute_next_batch("n06-live-", 1000, [], [])
    assert (num, dataset_id, seed) == (1, "n06-live-001", 1001)


def test_compute_next_batch_with_gaps_and_other_prefixes() -> None:
    data_dir_ids = ["n06-live-001", "n06-live-004", "n06-demo-faults", "n06-live-002-bak"]
    db_ids = ["n06-live-002", "n06-live-007", "n06-demo-clean-s1", "n06-live-abc"]
    num, dataset_id, seed = demo_live.compute_next_batch("n06-live-", 1000, data_dir_ids, db_ids)
    assert (num, dataset_id, seed) == (8, "n06-live-008", 1008)


def test_scan_data_dir_ignores_other_prefixes_and_files(tmp_path: Path) -> None:
    (tmp_path / "n06-live-003").mkdir()
    (tmp_path / "n06-demo-005").mkdir()
    (tmp_path / "n06-live-extra").mkdir()
    (tmp_path / "n06-live-099").write_text("not a dir", encoding="utf-8")

    assert demo_live.scan_data_dir_ids(tmp_path, "n06-live-") == ["n06-live-003"]


def test_write_gen_config_preserves_contract_file(tmp_path: Path) -> None:
    contract_path = (
        Path(__file__).resolve().parents[3]
        / "contracts"
        / "N06_INPUT_CONTRACT_V1"
        / "config"
        / "generator.demo-faults.json"
    )
    before_bytes = contract_path.read_bytes()
    out_gen = tmp_path / "n06-live-001" / "gen.json"

    written = demo_live.write_gen_config(
        contract_path,
        out_gen,
        transactions=500,
        dataset_id="n06-live-001",
        seed=1001,
    )

    assert contract_path.read_bytes() == before_bytes
    loaded = json.loads(out_gen.read_text(encoding="utf-8"))
    assert loaded == written
    assert loaded["transaction_count"] == 500
    assert loaded["dataset_id"] == "n06-live-001"
    assert loaded["seed"] == 1001


def test_host_env_vars_only_on_publish_and_ingest_statements(tmp_path: Path) -> None:
    base_env = {
        "PATH": "/usr/bin",
        # Giả lập môi trường cha lỡ đặt sẵn 2 biến host
        "N06__KAFKA__BOOTSTRAP_SERVERS": "pre-kafka:9999",
        "N06__OBJECT_STORE__ENDPOINT": "http://pre-minio:9999",
    }
    steps = demo_live.build_steps(
        n06_bin="n06",
        profile="demo",
        dataset_id="n06-live-001",
        out_dir=tmp_path / "n06-live-001",
        gen_json_path=tmp_path / "n06-live-001" / "gen.json",
        topic="n06.banking.events.v1",
        query_name="raw-bronze",
        wait_timeout_seconds=600,
        as_of_time="2026-01-02T18:00:00Z",
        base_environ=base_env,
        kafka_port="19092",
        minio_port="19000",
    )

    by_name = {s.name: s for s in steps}
    assert list(by_name) == [
        "generate",
        "publish",
        "stream",
        "wait-ingestion",
        "ingest-statements",
        "process-day",
        "load-mart",
    ]

    # Chỉ publish có N06__KAFKA__BOOTSTRAP_SERVERS (giữ biến đã đặt sẵn)
    assert by_name["publish"].env["N06__KAFKA__BOOTSTRAP_SERVERS"] == "pre-kafka:9999"
    assert "N06__OBJECT_STORE__ENDPOINT" not in by_name["publish"].env

    # Chỉ ingest-statements có N06__OBJECT_STORE__ENDPOINT (giữ biến đã đặt sẵn)
    assert (
        by_name["ingest-statements"].env["N06__OBJECT_STORE__ENDPOINT"] == "http://pre-minio:9999"
    )
    assert "N06__KAFKA__BOOTSTRAP_SERVERS" not in by_name["ingest-statements"].env

    # Các bước chạy trong Docker KHÔNG được nhận hai biến này
    for docker_step in ("generate", "stream", "wait-ingestion", "process-day", "load-mart"):
        assert "N06__KAFKA__BOOTSTRAP_SERVERS" not in by_name[docker_step].env
        assert "N06__OBJECT_STORE__ENDPOINT" not in by_name[docker_step].env


def test_host_env_vars_default_to_host_ports(tmp_path: Path) -> None:
    steps = demo_live.build_steps(
        n06_bin="n06",
        profile="demo",
        dataset_id="n06-live-001",
        out_dir=tmp_path / "n06-live-001",
        gen_json_path=tmp_path / "n06-live-001" / "gen.json",
        topic="n06.banking.events.v1",
        query_name="raw-bronze",
        wait_timeout_seconds=600,
        as_of_time="2026-01-02T18:00:00Z",
        base_environ={"PATH": "/usr/bin"},
        kafka_port="19092",
        minio_port="19000",
    )
    by_name = {s.name: s for s in steps}
    assert by_name["publish"].env["N06__KAFKA__BOOTSTRAP_SERVERS"] == "localhost:19092"
    assert (
        by_name["ingest-statements"].env["N06__OBJECT_STORE__ENDPOINT"] == "http://localhost:19000"
    )
