"""Chạy một đợt demo tích lũy: sinh dữ liệu, publish vào topic chung và nạp tới mart."""

from __future__ import annotations

import argparse
import contextlib
import fcntl
import json
import os
import re
import subprocess
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from n06.config import load_config

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG_PATH = ROOT / "config" / "demo-live.json"
LOCK_TIMEOUT_SECONDS = 3600

_HOST_ENV_KEYS = ("N06__KAFKA__BOOTSTRAP_SERVERS", "N06__OBJECT_STORE__ENDPOINT")


@dataclass(frozen=True)
class DemoLiveConfig:
    """Cấu hình triển khai đọc từ config/demo-live.json."""

    profile: str
    generator_config: Path
    dataset_prefix: str
    seed_base: int
    as_of_time: str
    data_dir: Path
    lock_file: Path
    wait_timeout_seconds: int


@dataclass(frozen=True)
class StepSpec:
    """Mô tả một bước thực thi trong pipeline demo tích lũy."""

    name: str
    cmd: list[str]
    env: dict[str, str]


def _resolve_repo_path(raw: str) -> Path:
    path = Path(raw)
    return path if path.is_absolute() else ROOT / path


def load_demo_live_config(path: Path = DEFAULT_CONFIG_PATH) -> DemoLiveConfig:
    """Đọc và kiểm tra cấu hình demo tích lũy từ JSON."""
    data = json.loads(path.read_text(encoding="utf-8"))
    required = (
        "profile",
        "generator_config",
        "dataset_prefix",
        "seed_base",
        "as_of_time",
        "data_dir",
        "lock_file",
        "wait_timeout_seconds",
    )
    missing = [k for k in required if k not in data]
    if missing:
        raise ValueError(f"Thiếu khóa bắt buộc trong {path}: {', '.join(missing)}")
    return DemoLiveConfig(
        profile=str(data["profile"]),
        generator_config=_resolve_repo_path(str(data["generator_config"])),
        dataset_prefix=str(data["dataset_prefix"]),
        seed_base=int(data["seed_base"]),
        as_of_time=str(data["as_of_time"]),
        data_dir=_resolve_repo_path(str(data["data_dir"])),
        lock_file=Path(str(data["lock_file"])),
        wait_timeout_seconds=int(data["wait_timeout_seconds"]),
    )


def parse_dotenv(dotenv_path: Path) -> dict[str, str]:
    """Đọc các cặp KEY=VALUE đơn giản từ file .env."""
    if not dotenv_path.is_file():
        return {}
    result: dict[str, str] = {}
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        result[key] = value
    return result


def resolve_host_ports(
    environ: dict[str, str], dotenv_path: Path = ROOT / ".env"
) -> tuple[str, str]:
    """Lấy cổng host Kafka và MinIO từ môi trường hoặc .env; thiếu thì báo lỗi."""
    dotenv_vals = parse_dotenv(dotenv_path)
    kafka_port = (
        environ.get("N06_KAFKA_HOST_PORT") or dotenv_vals.get("N06_KAFKA_HOST_PORT") or ""
    ).strip()
    minio_port = (
        environ.get("N06_MINIO_API_HOST_PORT") or dotenv_vals.get("N06_MINIO_API_HOST_PORT") or ""
    ).strip()
    missing: list[str] = []
    if not kafka_port:
        missing.append("N06_KAFKA_HOST_PORT")
    if not minio_port:
        missing.append("N06_MINIO_API_HOST_PORT")
    if missing:
        raise RuntimeError(
            f"Thiếu biến cổng host bắt buộc trong môi trường hoặc .env: {', '.join(missing)}"
        )
    return kafka_port, minio_port


def extract_sequence_number(dataset_id: str, prefix: str) -> int | None:
    """Trích số thứ tự nguyên từ dataset_id khớp `<prefix><digits>`; khác tiền tố trả None."""
    match = re.fullmatch(rf"{re.escape(prefix)}(\d+)", dataset_id)
    if match is None:
        return None
    return int(match.group(1))


def scan_data_dir_ids(data_dir: Path, prefix: str) -> list[str]:
    """Liệt kê tên thư mục con trong data_dir khớp tiền tố."""
    if not data_dir.exists():
        return []
    return [
        entry.name
        for entry in data_dir.iterdir()
        if entry.is_dir() and extract_sequence_number(entry.name, prefix) is not None
    ]


def query_control_db_dataset_ids(cwd: Path = ROOT) -> list[str]:
    """Truy vấn `select distinct dataset_id from runs` từ control DB trong container postgres."""
    cmd = [
        "docker",
        "compose",
        "--profile",
        "core",
        "exec",
        "-T",
        "postgres",
        "sh",
        "-c",
        'PGPASSWORD="$N06_POSTGRES_CONTROL_PASSWORD" '
        'psql -h 127.0.0.1 -U "$N06_POSTGRES_CONTROL_USER" '
        '-d "$N06_POSTGRES_CONTROL_DB" '
        '-Atc "select distinct dataset_id from runs"',
    ]
    proc = subprocess.run(
        cmd,
        cwd=cwd,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise RuntimeError(
            f"Truy vấn dataset_id từ control DB thất bại (rc={proc.returncode}): {detail}"
        )
    return [line.strip() for line in proc.stdout.splitlines() if line.strip()]


def compute_next_batch(
    prefix: str,
    seed_base: int,
    data_dir_ids: list[str],
    db_ids: list[str],
) -> tuple[int, str, int]:
    """Tính (số đợt, dataset_id, seed) kế tiếp từ max(data_dir, control_db) + 1."""
    max_num = 0
    for name in (*data_dir_ids, *db_ids):
        num = extract_sequence_number(name, prefix)
        if num is not None and num > max_num:
            max_num = num
    next_num = max_num + 1
    dataset_id = f"{prefix}{next_num:03d}"
    seed = seed_base + next_num
    return next_num, dataset_id, seed


def write_gen_config(
    template_path: Path,
    dest_path: Path,
    *,
    transactions: int,
    dataset_id: str,
    seed: int,
) -> dict[str, Any]:
    """Tạo bản sao generator_config với transaction_count, dataset_id và seed mới."""
    payload = json.loads(template_path.read_text(encoding="utf-8"))
    payload["transaction_count"] = transactions
    payload["dataset_id"] = dataset_id
    payload["seed"] = seed
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    dest_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return payload


def _n06_executable() -> str:
    candidate = Path(sys.executable).parent / "n06"
    if candidate.is_file():
        return str(candidate)
    return "n06"


def build_step_env(
    step_name: str,
    base_environ: dict[str, str],
    kafka_port: str,
    minio_port: str,
) -> dict[str, str]:
    """Tạo env cho từng bước: chỉ publish nhận Kafka host, chỉ ingest-statements nhận MinIO host."""
    env = dict(base_environ)
    for key in _HOST_ENV_KEYS:
        env.pop(key, None)

    if step_name == "publish":
        existing = base_environ.get("N06__KAFKA__BOOTSTRAP_SERVERS", "").strip()
        env["N06__KAFKA__BOOTSTRAP_SERVERS"] = existing or f"localhost:{kafka_port}"
    elif step_name == "ingest-statements":
        existing = base_environ.get("N06__OBJECT_STORE__ENDPOINT", "").strip()
        env["N06__OBJECT_STORE__ENDPOINT"] = existing or f"http://localhost:{minio_port}"
    return env


def build_steps(
    *,
    n06_bin: str,
    profile: str,
    dataset_id: str,
    out_dir: Path,
    gen_json_path: Path,
    topic: str,
    query_name: str,
    wait_timeout_seconds: int,
    as_of_time: str,
    base_environ: dict[str, str],
    kafka_port: str,
    minio_port: str,
) -> list[StepSpec]:
    """Xây dựng danh sách 7 bước thực thi tuần tự."""
    source_dir = out_dir / "source"
    raw_steps: list[tuple[str, list[str]]] = [
        (
            "generate",
            [
                n06_bin,
                "generate",
                "--generator-config",
                str(gen_json_path),
                "--out",
                str(out_dir),
            ],
        ),
        (
            "publish",
            [
                n06_bin,
                "publish",
                "--profile",
                profile,
                "--source-dir",
                str(source_dir),
                "--topic",
                topic,
                "--allow-non-empty-topic",
            ],
        ),
        (
            "stream",
            [
                n06_bin,
                "stream",
                "--profile",
                profile,
                "--available-now",
            ],
        ),
        (
            "wait-ingestion",
            [
                n06_bin,
                "wait-ingestion",
                "--profile",
                profile,
                "--dataset-id",
                dataset_id,
                "--source-dir",
                str(source_dir),
                "--query-name",
                query_name,
                "--timeout-seconds",
                str(wait_timeout_seconds),
            ],
        ),
        (
            "ingest-statements",
            [
                n06_bin,
                "ingest-statements",
                "--profile",
                profile,
                "--source-dir",
                str(source_dir),
                "--dataset-id",
                dataset_id,
                "--as-of-time",
                as_of_time,
            ],
        ),
        (
            "process-day",
            [
                n06_bin,
                "process-day",
                "--profile",
                profile,
                "--dataset-id",
                dataset_id,
                "--query-name",
                query_name,
                "--as-of-time",
                as_of_time,
            ],
        ),
        (
            "load-mart",
            [
                n06_bin,
                "load-mart",
                "--profile",
                profile,
                "--dataset-id",
                dataset_id,
            ],
        ),
    ]
    return [
        StepSpec(
            name=name,
            cmd=cmd,
            env=build_step_env(name, base_environ, kafka_port, minio_port),
        )
        for name, cmd in raw_steps
    ]


@contextlib.contextmanager
def acquire_flock(lock_path: Path, timeout_seconds: int = LOCK_TIMEOUT_SECONDS) -> Iterator[None]:
    """Khóa độc quyền lock_file bằng fcntl.flock, chờ tối đa timeout_seconds."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o644)
    deadline = time.monotonic() + timeout_seconds
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"Hết thời gian chờ khóa {lock_path} ({timeout_seconds}s)"
                    ) from None
                time.sleep(0.5)
        yield
    finally:
        with contextlib.suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def parse_prefixed_json(output: str, prefix: str) -> dict[str, Any] | None:
    """Tìm dòng cuối cùng bắt đầu bằng prefix và parse JSON object."""
    for line in reversed(output.splitlines()):
        if not line.startswith(prefix):
            continue
        raw = line[len(prefix) :].strip()
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return None
        if isinstance(parsed, dict):
            return parsed
        return None
    return None


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Chạy một đợt demo tích lũy dữ liệu vào topic/query chung."
    )
    parser.add_argument(
        "--transactions",
        type=int,
        required=True,
        help="Số lượng giao dịch cho đợt này (> 0).",
    )
    parser.add_argument(
        "--as-of-time",
        default=None,
        help="Ghi đè as_of_time (mặc định đọc từ config/demo-live.json).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help=(
            "Chỉ in dataset_id, seed, topic, query và danh sách lệnh; không ghi file hay chạy lệnh."
        ),
    )
    return parser.parse_args(argv)


def _run_pipeline(
    cfg: DemoLiveConfig,
    *,
    transactions: int,
    as_of_time: str,
    dry_run: bool,
) -> int:
    n06_cfg = load_config(profile=cfg.profile)
    topic = n06_cfg.kafka.events_topic
    query_name = n06_cfg.kafka.query_name

    kafka_port, minio_port = resolve_host_ports(dict(os.environ))
    data_dir_ids = scan_data_dir_ids(cfg.data_dir, cfg.dataset_prefix)
    db_ids = query_control_db_dataset_ids()
    _, dataset_id, seed = compute_next_batch(
        cfg.dataset_prefix, cfg.seed_base, data_dir_ids, db_ids
    )

    out_dir = cfg.data_dir / dataset_id
    gen_json_path = out_dir / "gen.json"
    log_path = out_dir / "run.log"
    steps = build_steps(
        n06_bin=_n06_executable(),
        profile=cfg.profile,
        dataset_id=dataset_id,
        out_dir=out_dir,
        gen_json_path=gen_json_path,
        topic=topic,
        query_name=query_name,
        wait_timeout_seconds=cfg.wait_timeout_seconds,
        as_of_time=as_of_time,
        base_environ=dict(os.environ),
        kafka_port=kafka_port,
        minio_port=minio_port,
    )

    if dry_run:
        print(f"dataset_id: {dataset_id}")
        print(f"seed: {seed}")
        print(f"topic: {topic}")
        print(f"query: {query_name}")
        print("commands:")
        for idx, step in enumerate(steps, 1):
            env_notes = [f"{k}={step.env[k]}" for k in _HOST_ENV_KEYS if k in step.env]
            prefix = (" ".join(env_notes) + " ") if env_notes else ""
            print(f"  {idx}. {prefix}{' '.join(step.cmd)}")
        return 0

    write_gen_config(
        cfg.generator_config,
        gen_json_path,
        transactions=transactions,
        dataset_id=dataset_id,
        seed=seed,
    )

    step_durations: list[tuple[str, float]] = []
    process_day_output = ""
    load_mart_output = ""

    with log_path.open("w", encoding="utf-8") as log_file:
        for step in steps:
            t0 = time.monotonic()
            log_file.write(f"=== STEP {step.name} ===\n")
            log_file.write(f"CMD: {' '.join(step.cmd)}\n")
            log_file.flush()

            proc = subprocess.run(
                step.cmd,
                cwd=ROOT,
                env=step.env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                check=False,
            )
            elapsed = time.monotonic() - t0
            log_file.write(proc.stdout or "")
            if proc.stdout and not proc.stdout.endswith("\n"):
                log_file.write("\n")
            log_file.write(f"=== END {step.name} rc={proc.returncode} elapsed={elapsed:.2f}s ===\n")
            log_file.flush()

            if proc.returncode != 0:
                print(
                    f"Lỗi bước '{step.name}' (exit={proc.returncode}). Log: {log_path}",
                    file=sys.stderr,
                )
                return proc.returncode

            step_durations.append((step.name, elapsed))
            if step.name == "process-day":
                process_day_output = proc.stdout or ""
            elif step.name == "load-mart":
                load_mart_output = proc.stdout or ""

    process_day_payload = parse_prefixed_json(process_day_output, "N06_PROCESS_DAY_RESULT=")
    load_mart_payload = parse_prefixed_json(load_mart_output, "N06_LOAD_MART_RESULT=")

    total_keys: Any = None
    if process_day_payload is not None:
        recon = process_day_payload.get("reconciliation")
        if isinstance(recon, dict) and "total_keys" in recon:
            total_keys = recon["total_keys"]
        else:
            total_keys = process_day_payload.get("total_keys")

    rows_by_table: Any = None
    if load_mart_payload is not None:
        rows_by_table = load_mart_payload.get("rows_by_table")

    print(f"dataset_id: {dataset_id}")
    print("step_durations:")
    for name, sec in step_durations:
        print(f"  {name}: {sec:.2f}s")
    print(f"total_keys: {total_keys}")
    print(f"rows_by_table: {json.dumps(rows_by_table, ensure_ascii=False)}")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Điểm vào CLI."""
    args = _parse_args(argv)
    if args.transactions <= 0:
        print("--transactions phải lớn hơn 0.", file=sys.stderr)
        return 2

    for key, value in parse_dotenv(ROOT / ".env").items():
        os.environ.setdefault(key, value)

    try:
        cfg = load_demo_live_config()
        as_of_time = args.as_of_time or cfg.as_of_time
        if args.dry_run:
            return _run_pipeline(
                cfg,
                transactions=args.transactions,
                as_of_time=as_of_time,
                dry_run=True,
            )
        with acquire_flock(cfg.lock_file, LOCK_TIMEOUT_SECONDS):
            return _run_pipeline(
                cfg,
                transactions=args.transactions,
                as_of_time=as_of_time,
                dry_run=False,
            )
    except Exception as exc:
        print(f"Lỗi: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
