"""Registry workload cho `n06 benchmark` (ADR-0007 B1, B4)."""

from __future__ import annotations

import io
import json
import os
import subprocess
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from n06.cli.doctor import ExitCode
from n06.cli.generate import run_generate
from n06.cli.ingestion import _run_job, run_stream, run_wait_ingestion
from n06.cli.process_day import run_process_day
from n06.cli.publish import run_publish
from n06.cli.statements import run_ingest_statements
from n06.config import REPO_ROOT, AppConfig, load_config
from n06.observability.sampler import default_process_tree_rss_reader
from n06.observability.storage_metrics import list_s3_object_sizes
from n06.storage.object_store import resolve_host_endpoint, target_from_config


class WorkloadNotRegisteredError(LookupError):
    """Ném khi thí nghiệm hoặc workload chưa được đăng ký trên nhánh hiện tại."""


@dataclass(frozen=True)
class WorkloadResult:
    """Kết quả thực thi một lần chạy workload."""

    exit_code: int
    status: str  # "ok" | "error" | "invalid"
    phase_seconds: dict[str, float]
    records_processed: int
    throughput_entity: str
    throughput_scope: str
    correctness_ok: bool
    unique_key_count: int | None = None
    totals_by_currency: dict[str, int] = field(default_factory=dict)
    status_counts: dict[str, int] = field(default_factory=dict)
    semantic_hash: str | None = None
    oracle_match: bool | None = None
    error_type: str | None = None
    error_message: str | None = None
    extra_metrics: list[tuple[str, float | int | str, str, str]] = field(default_factory=list)


@dataclass(frozen=True)
class DatasetPrepResult:
    """Kết quả chuẩn bị dataset (tách generation_seconds khỏi wall_seconds theo I.14.2)."""

    exit_code: int
    dataset_id: str
    dataset_dir: Path
    source_dir: Path
    generation_seconds: float
    generator_peak_rss_mb: float
    manifest_path: str
    manifest_sha256: str
    transaction_count: int
    seed: int
    error_message: str | None = None


WorkloadFn = Callable[
    [AppConfig, DatasetPrepResult, str, int, Mapping[str, Any]],
    WorkloadResult,
]


@dataclass(frozen=True)
class ConfigVariant:
    """Một tổ hợp biến thí nghiệm (hỗ trợ 1 hoặc 2 yếu tố theo ADR-0007 B1)."""

    config_id: str
    var_val: Any
    var2_val: Any = None
    tx_count: int | None = None
    extra_params: dict[str, Any] = field(default_factory=dict)


VariantsFn = Callable[[AppConfig, Sequence[int] | None, int | None], list[ConfigVariant]]


@dataclass(frozen=True)
class WorkloadSpec:
    """Mô tả một workload đã đăng ký."""

    experiment: str
    variable_name: str
    variable2_name: str | None
    ram_scope: str
    description: str
    runner: WorkloadFn
    variants_fn: VariantsFn | None = None
    needs_shared_ingest: bool = False
    needs_shared_silver: bool = False


class WorkloadRegistry:
    """Quản lý ánh xạ mã thí nghiệm -> workload thật."""

    def __init__(self) -> None:
        self._specs: dict[str, WorkloadSpec] = {}

    def register(self, spec: WorkloadSpec) -> None:
        self._specs[spec.experiment.upper()] = spec

    def get(self, experiment: str) -> WorkloadSpec:
        key = experiment.upper()
        if key not in self._specs:
            raise WorkloadNotRegisteredError(
                f"Chưa có workload cho thí nghiệm {key} trên nhánh hiện tại."
            )
        return self._specs[key]

    def available_experiments(self) -> list[str]:
        return sorted(self._specs.keys())


def _find_manifest(source_dir: Path) -> tuple[str, str]:
    """Tìm file manifest đầu tiên trong `source_dir` và tính sha256."""
    import hashlib

    if not source_dir.is_dir():
        return "", ""
    manifests = sorted(source_dir.rglob("*manifest*.json"))
    if not manifests:
        return str(source_dir), ""
    first = manifests[0]
    digest = hashlib.sha256(first.read_bytes()).hexdigest()
    return str(first), digest


def prepare_benchmark_dataset(
    cfg: AppConfig,
    *,
    generator_config: Path,
    out_dir: Path,
    transactions: int,
    seed: int,
    account_distribution: str = "UNIFORM",
    env_file: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> DatasetPrepResult:
    """Sinh dữ liệu một lần cho mức tải và đo riêng `generation_seconds` (I.14.2)."""
    temp_cfg_dir = out_dir.parent
    temp_cfg_dir.mkdir(parents=True, exist_ok=True)
    raw_gcfg = json.loads(generator_config.read_text(encoding="utf-8"))
    dist_tag = "skew" if account_distribution == "HOT_ACCOUNT_V1" else "uniform"
    dataset_id = (
        f"{cfg.dataset.dataset_id}-{transactions}-{seed}"
        if dist_tag == "uniform"
        else f"{cfg.dataset.dataset_id}-{transactions}-{seed}-skew"
    )
    raw_gcfg["dataset_id"] = dataset_id
    raw_gcfg["seed"] = seed
    raw_gcfg["transaction_count"] = transactions
    raw_gcfg["account_count"] = max(50, transactions // 200)
    if account_distribution == "HOT_ACCOUNT_V1":
        raw_gcfg["account_distribution"] = "HOT_ACCOUNT_V1"
        raw_gcfg["hot_account_count"] = 10
        raw_gcfg["hot_account_share_bps"] = 5000
    patched_cfg_path = temp_cfg_dir / f"generator-{transactions}-{seed}-{dist_tag}.json"
    patched_cfg_path.write_text(json.dumps(raw_gcfg, indent=2), encoding="utf-8")

    rss_before = default_process_tree_rss_reader()
    t0 = time.monotonic()
    code = run_generate(
        generator_config=patched_cfg_path,
        out_dir=out_dir,
        transactions=transactions,
        profile=cfg.profile,
        env_file=env_file,
        env=env,
    )
    gen_seconds = round(time.monotonic() - t0, 4)
    rss_after = default_process_tree_rss_reader()
    peak_rss = max(rss_before, rss_after)

    source_dir = out_dir / "source"
    manifest_path, manifest_sha = _find_manifest(source_dir)
    return DatasetPrepResult(
        exit_code=code,
        dataset_id=dataset_id,
        dataset_dir=out_dir,
        source_dir=source_dir,
        generation_seconds=gen_seconds,
        generator_peak_rss_mb=peak_rss,
        manifest_path=manifest_path,
        manifest_sha256=manifest_sha,
        transaction_count=transactions,
        seed=seed,
        error_message=None if code == 0 else f"n06 generate exited with code {code}",
    )


def _resolve_host_kafka_bootstrap(env: Mapping[str, str]) -> str:
    _, host, _ = resolve_host_endpoint(env)
    host_cfg = load_config(profile="test", env=env)
    default_port = host_cfg.kafka.bootstrap_servers.partition(":")[2] or "19092"
    port = env.get("N06_KAFKA_HOST_PORT", default_port).strip() or default_port
    return f"{host}:{port}"


def _cleanup_kafka_topic(bootstrap_servers: str, topic: str) -> None:
    """Dọn topic tạm sau lần chạy (best-effort theo ADR-0007 B2.4)."""
    try:
        from confluent_kafka.admin import AdminClient

        admin = AdminClient({"bootstrap.servers": bootstrap_servers})
        futures = admin.delete_topics([topic], operation_timeout=10.0)
        for fut in futures.values():
            fut.result(timeout=10.0)
    except Exception:
        pass


def _parse_prefixed_json(output: str, prefix: str) -> dict[str, Any] | None:
    """Tìm dòng cuối cùng bắt đầu bằng `prefix` và parse JSON object."""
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


def _run_bench_spark_job(
    cfg: AppConfig,
    *,
    mode: str,
    job_args: Sequence[str],
    env_file: Path | None,
    env: Mapping[str, str],
) -> tuple[int, dict[str, Any] | None, str]:
    """Chạy `n06.observability.bench_spark_job` trong Spark và parse JSON kết quả."""
    captured: list[str] = []
    out_buf = io.StringIO()

    def _cap_runner(cmd: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        proc = subprocess.run(
            cmd,
            cwd=kwargs.get("cwd"),
            env=kwargs.get("env"),
            check=bool(kwargs.get("check", False)),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        if proc.stdout:
            captured.append(proc.stdout)
        return proc

    code = _run_job(
        "benchmark-spark",
        "n06.observability.bench_spark_job",
        ["--mode", mode, *job_args],
        profile=cfg.profile,
        env_file=env_file,
        env=env,
        runner=_cap_runner,
        docker_bin=None,
        out=out_buf,
    )
    combined = out_buf.getvalue() + "\n" + "\n".join(captured)
    payload = _parse_prefixed_json(combined, "N06_BENCH_SPARK_RESULT=")
    return code, payload, combined


def _run_ingest_stages(
    cfg: AppConfig,
    dataset: DatasetPrepResult,
    run_id: str,
    level: int,
    params: Mapping[str, Any],
) -> WorkloadResult:
    """Chạy thật `publish` + `stream --available-now` với topic cô lập theo `run_id`."""
    topic = f"{cfg.kafka.events_topic}.{run_id}".replace(":", "-").lower()[:120]
    query_name = f"bench_{run_id}".replace("-", "_").lower()[:60]
    partitions = int(params.get("kafka_partitions", cfg.kafka.num_partitions))
    key_strategy = str(params.get("kafka_key") or cfg.producer.key_strategy)
    env = dict(params.get("env") or os.environ)
    env_file = params.get("env_file")
    host_bootstrap = _resolve_host_kafka_bootstrap(env)

    try:
        t_pub0 = time.monotonic()
        pub_code = run_publish(
            profile=cfg.profile,
            env_file=env_file,
            source_dir=dataset.source_dir,
            topic=topic,
            rate=cfg.producer.rate,
            key_strategy=key_strategy,
            allow_non_empty_topic=True,
            config_overrides={
                "kafka.num_partitions": partitions,
                "kafka.bootstrap_servers": host_bootstrap,
            },
        )
        pub_sec = round(time.monotonic() - t_pub0, 4)
        if pub_code != int(ExitCode.OK):
            return WorkloadResult(
                exit_code=pub_code,
                status="error",
                phase_seconds={"publish": pub_sec},
                records_processed=0,
                throughput_entity="event",
                throughput_scope="ingest",
                correctness_ok=False,
                error_type="PublishError",
                error_message=f"n06 publish failed with exit code {pub_code}",
            )

        t_stream0 = time.monotonic()
        stream_code = run_stream(
            profile=cfg.profile,
            env_file=env_file,
            query_name=query_name,
            available_now=True,
            env={
                **env,
                "N06__KAFKA__EVENTS_TOPIC": topic,
                "N06__KAFKA__QUERY_NAME": query_name,
            },
        )
        stream_sec = round(time.monotonic() - t_stream0, 4)

        if stream_code != int(ExitCode.OK):
            return WorkloadResult(
                exit_code=stream_code,
                status="error",
                phase_seconds={"publish": pub_sec, "stream": stream_sec},
                records_processed=0,
                throughput_entity="event",
                throughput_scope="ingest",
                correctness_ok=False,
                error_type="StreamError",
                error_message=f"n06 stream failed with exit code {stream_code}",
            )

        t_wait0 = time.monotonic()
        wait_code = run_wait_ingestion(
            dataset_id=dataset.dataset_id,
            profile=cfg.profile,
            env_file=env_file,
            source_dir=dataset.source_dir,
            query_name=query_name,
            env={
                **env,
                "N06__KAFKA__EVENTS_TOPIC": topic,
                "N06__KAFKA__QUERY_NAME": query_name,
            },
        )
        wait_sec = round(time.monotonic() - t_wait0, 4)
        ingest_sec = round(pub_sec + stream_sec + wait_sec, 4)
        phases: dict[str, float] = {
            "publish": pub_sec,
            "stream": stream_sec,
            "wait_ingestion": wait_sec,
            "ingest": ingest_sec,
        }
        if wait_code != int(ExitCode.OK):
            return WorkloadResult(
                exit_code=wait_code,
                status="error",
                phase_seconds=phases,
                records_processed=0,
                throughput_entity="event",
                throughput_scope="ingest",
                correctness_ok=False,
                error_type="WaitIngestionError",
                error_message=f"n06 wait-ingestion failed with exit code {wait_code}",
            )

        scope = "ingest"
        records_processed = dataset.transaction_count
        throughput_entity = "transaction"
        unique_key_count: int | None = None
        status_counts: dict[str, int] = {}
        semantic_hash: str | None = None
        extra_metrics: list[tuple[str, float | int | str, str, str]] = [
            ("producer_target_rate", cfg.producer.rate, "events/s", "producer"),
            ("kafka_partitions", partitions, "count", "kafka"),
        ]
        if params.get("experiment") == "E2":
            throughput_entity = "event"
            m_code, m_payload, _ = _run_bench_spark_job(
                cfg,
                mode="ingest-metrics",
                job_args=["--query-name", query_name],
                env_file=env_file,
                env=env,
            )
            if m_code == 0 and m_payload is not None:
                unique_events = int(m_payload.get("unique_events") or 0)
                if unique_events > 0:
                    records_processed = unique_events
                extra_metrics.append(
                    (
                        "physical_replay_count",
                        int(m_payload.get("physical_replay_count") or 0),
                        "count",
                        "ingest",
                    )
                )
                extra_metrics.append(
                    (
                        "latency_samples",
                        int(m_payload.get("latency_samples") or 0),
                        "count",
                        "ingest",
                    )
                )
                for qk in ("p50", "p95", "p99"):
                    val = m_payload.get(f"latency_{qk}_ms")
                    if val is not None:
                        extra_metrics.append(
                            (f"ingestion_latency_{qk}_ms", float(val), "ms", "ingest")
                        )
        if params.get("experiment") == "E6":
            scope = "ingest + window"
            e6_code, e6_payload, _ = _run_bench_spark_job(
                cfg,
                mode="e6-window",
                job_args=["--query-name", query_name],
                env_file=env_file,
                env=env,
            )
            if e6_code != 0 or e6_payload is None:
                return WorkloadResult(
                    exit_code=e6_code or 14,
                    status="error",
                    phase_seconds=phases,
                    records_processed=0,
                    throughput_entity="transaction",
                    throughput_scope=scope,
                    correctness_ok=False,
                    error_type="E6WindowError",
                    error_message=f"bench_spark_job e6-window failed ({e6_code})",
                )
            w_sec = float(e6_payload.get("window_seconds") or 0.0)
            phases["window_balance"] = w_sec
            extra_metrics.extend(
                [
                    ("e6_window_seconds", w_sec, "seconds", "e6"),
                    ("e6_account_days", int(e6_payload.get("account_days") or 0), "count", "e6"),
                    (
                        "e6_partition_counts",
                        json.dumps(e6_payload.get("partition_counts") or {}, sort_keys=True),
                        "json",
                        "e6",
                    ),
                ]
            )
        if params.get("run_process_day"):
            as_of = str(params.get("as_of_time") or f"{cfg.dataset.to_date}T23:59:59Z")
            if (dataset.source_dir / "statement_deliveries.jsonl").is_file():
                stmt_code = run_ingest_statements(
                    source_dir=dataset.source_dir,
                    as_of_time=as_of,
                    dataset_id=dataset.dataset_id,
                    profile=cfg.profile,
                    env_file=env_file,
                    env=env,
                )
                if stmt_code != int(ExitCode.OK):
                    return WorkloadResult(
                        exit_code=stmt_code,
                        status="error",
                        phase_seconds=phases,
                        records_processed=0,
                        throughput_entity="transaction",
                        throughput_scope="ingest + process-day",
                        correctness_ok=False,
                        error_type="IngestStatementsError",
                        error_message=f"n06 ingest-statements failed with exit code {stmt_code}",
                    )
            pday_out = io.StringIO()
            pday_captured: list[str] = []

            def _capture_pday_runner(
                cmd: Sequence[str], **kwargs: Any
            ) -> subprocess.CompletedProcess[str]:
                proc = subprocess.run(
                    cmd,
                    cwd=kwargs.get("cwd"),
                    env=kwargs.get("env"),
                    check=bool(kwargs.get("check", False)),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                if proc.stdout:
                    pday_captured.append(proc.stdout)
                return proc

            t_pday0 = time.monotonic()
            pday_code = run_process_day(
                dataset_id=dataset.dataset_id,
                profile=cfg.profile,
                env_file=env_file,
                query_name=query_name,
                as_of_time=as_of,
                run_id=run_id,
                env={**env, "N06__KAFKA__QUERY_NAME": query_name},
                runner=_capture_pday_runner,
                out=pday_out,
            )
            pday_sec = round(time.monotonic() - t_pday0, 4)
            phases["process_day"] = pday_sec
            scope = "ingest + process-day"
            pday_stdout = pday_out.getvalue() + "\n" + "\n".join(pday_captured)
            if pday_code != int(ExitCode.OK):
                err_payload = _parse_prefixed_json(pday_stdout, "N06_PROCESS_DAY_ERROR=")
                err_type = (
                    str(err_payload.get("code") or "ProcessDayError")
                    if err_payload
                    else "ProcessDayError"
                )
                err_msg = (
                    str(err_payload.get("message") or f"n06 process-day failed ({pday_code})")
                    if err_payload
                    else f"n06 process-day failed with exit code {pday_code}"
                )
                return WorkloadResult(
                    exit_code=pday_code,
                    status="error",
                    phase_seconds=phases,
                    records_processed=0,
                    throughput_entity="transaction",
                    throughput_scope=scope,
                    correctness_ok=False,
                    error_type=err_type,
                    error_message=err_msg,
                )

            res_payload = _parse_prefixed_json(pday_stdout, "N06_PROCESS_DAY_RESULT=")
            if res_payload is None:
                return WorkloadResult(
                    exit_code=pday_code,
                    status="invalid",
                    phase_seconds=phases,
                    records_processed=0,
                    throughput_entity="transaction",
                    throughput_scope=scope,
                    correctness_ok=False,
                    error_type="InvalidProcessDayOutput",
                    error_message="process-day không trả về N06_PROCESS_DAY_RESULT hợp lệ.",
                )
            recon = res_payload.get("reconciliation")
            if isinstance(recon, Mapping):
                raw_counts = recon.get("status_counts")
                if isinstance(raw_counts, Mapping):
                    status_counts = {str(k): int(v) for k, v in raw_counts.items()}
                if recon.get("total_keys") is not None:
                    unique_key_count = int(recon["total_keys"])
            if res_payload.get("semantic_hash"):
                semantic_hash = str(res_payload["semantic_hash"])
            committed_snapshots = int(res_payload.get("committed_snapshots") or 0)
            quality = res_payload.get("quality")
            if isinstance(quality, Mapping):
                for qkey in ("rejected_records", "control_mismatches", "unexplained_mismatches"):
                    if quality.get(qkey) is not None:
                        extra_metrics.append(
                            (f"quality_{qkey}", int(quality[qkey]), "count", "quality")
                        )
            if (
                committed_snapshots <= 0
                or not status_counts
                or (
                    dataset.transaction_count > 0
                    and (unique_key_count is None or unique_key_count <= 0)
                )
            ):
                return WorkloadResult(
                    exit_code=pday_code,
                    status="invalid",
                    phase_seconds=phases,
                    records_processed=dataset.transaction_count,
                    throughput_entity="transaction",
                    throughput_scope=scope,
                    correctness_ok=False,
                    unique_key_count=unique_key_count,
                    status_counts=status_counts,
                    semantic_hash=semantic_hash,
                    error_type="InvalidProcessDayResult",
                    error_message=(
                        "process-day trả kết quả rỗng hoặc thiếu status_counts/committed_snapshots."
                    ),
                    extra_metrics=extra_metrics,
                )

        return WorkloadResult(
            exit_code=0,
            status="ok",
            phase_seconds=phases,
            records_processed=records_processed,
            throughput_entity=throughput_entity,
            throughput_scope=scope,
            correctness_ok=True,
            unique_key_count=unique_key_count,
            status_counts=status_counts,
            semantic_hash=semantic_hash,
            extra_metrics=extra_metrics,
        )
    finally:
        _cleanup_kafka_topic(host_bootstrap, topic)


def prepare_shared_ingest(
    cfg: AppConfig,
    dataset: DatasetPrepResult,
    *,
    batch_id: str,
    as_of_time: str,
    run_initial_process_day: bool = False,
    env_file: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> str:
    """Ingest dữ liệu 1 lần cho các thí nghiệm E3/E4/E5/E7/E8; trả về `query_name`."""
    resolved_env = dict(env or os.environ)
    clean_id = f"{batch_id}_{dataset.dataset_id}".replace("-", "_").lower()[:48]
    query_name = f"shared_{clean_id}"
    topic = f"{cfg.kafka.events_topic}.{clean_id}".replace("_", "-")[:120]
    host_bootstrap = _resolve_host_kafka_bootstrap(resolved_env)
    try:
        pub_code = run_publish(
            profile=cfg.profile,
            env_file=env_file,
            source_dir=dataset.source_dir,
            topic=topic,
            rate=cfg.producer.rate,
            key_strategy=cfg.producer.key_strategy,
            allow_non_empty_topic=True,
            config_overrides={
                "kafka.num_partitions": cfg.kafka.num_partitions,
                "kafka.bootstrap_servers": host_bootstrap,
            },
        )
        if pub_code != int(ExitCode.OK):
            raise RuntimeError(f"prepare_shared_ingest: publish failed ({pub_code})")
        stream_code = run_stream(
            profile=cfg.profile,
            env_file=env_file,
            query_name=query_name,
            available_now=True,
            env={
                **resolved_env,
                "N06__KAFKA__EVENTS_TOPIC": topic,
                "N06__KAFKA__QUERY_NAME": query_name,
            },
        )
        if stream_code != int(ExitCode.OK):
            raise RuntimeError(f"prepare_shared_ingest: stream failed ({stream_code})")
        wait_code = run_wait_ingestion(
            dataset_id=dataset.dataset_id,
            profile=cfg.profile,
            env_file=env_file,
            source_dir=dataset.source_dir,
            query_name=query_name,
            env={
                **resolved_env,
                "N06__KAFKA__EVENTS_TOPIC": topic,
                "N06__KAFKA__QUERY_NAME": query_name,
            },
        )
        if wait_code != int(ExitCode.OK):
            raise RuntimeError(f"prepare_shared_ingest: wait-ingestion failed ({wait_code})")
        if (dataset.source_dir / "statement_deliveries.jsonl").is_file():
            stmt_code = run_ingest_statements(
                source_dir=dataset.source_dir,
                as_of_time=as_of_time,
                dataset_id=dataset.dataset_id,
                profile=cfg.profile,
                env_file=env_file,
                env=resolved_env,
            )
            if stmt_code != int(ExitCode.OK):
                raise RuntimeError(f"prepare_shared_ingest: ingest-statements failed ({stmt_code})")
        if run_initial_process_day:
            pday_code = run_process_day(
                dataset_id=dataset.dataset_id,
                profile=cfg.profile,
                env_file=env_file,
                query_name=query_name,
                as_of_time=as_of_time,
                run_id=f"{batch_id}-init-silver",
                env={**resolved_env, "N06__KAFKA__QUERY_NAME": query_name},
            )
            if pday_code != int(ExitCode.OK):
                raise RuntimeError(f"prepare_shared_ingest: process-day failed ({pday_code})")
        return query_name
    finally:
        _cleanup_kafka_topic(host_bootstrap, topic)


def _run_process_day_only(
    cfg: AppConfig,
    dataset: DatasetPrepResult,
    run_id: str,
    level: Any,
    params: Mapping[str, Any],
) -> WorkloadResult:
    """Chạy `process-day` với tham số Spark của E3 (shuffle/AQE) hoặc E5 (cores)."""
    env = dict(params.get("env") or os.environ)
    env_file = params.get("env_file")
    query_name = str(params["shared_query_name"])
    as_of = str(params.get("as_of_time") or f"{cfg.dataset.to_date}T23:59:59Z")
    exp = str(params.get("experiment") or "")

    job_env = {**env, "N06__KAFKA__QUERY_NAME": query_name}
    extra_metrics: list[tuple[str, float | int | str, str, str]] = []
    if exp == "E3":
        shuffle_parts = int(params["shuffle_partitions"])
        aqe = bool(params["aqe_enabled"])
        job_env["N06__SPARK__SHUFFLE_PARTITIONS"] = str(shuffle_parts)
        job_env["N06__SPARK__AQE_ENABLED"] = "true" if aqe else "false"
        extra_metrics.append(("shuffle_partitions", shuffle_parts, "count", "spark"))
        extra_metrics.append(("aqe_enabled", int(aqe), "flag", "spark"))
    elif exp == "E5":
        cores = int(params["cores"])
        job_env["N06__SPARK__CORES"] = str(cores)
        job_env["N06__SPARK__MASTER"] = f"local[{cores}]"
        extra_metrics.append(("spark_cores", cores, "count", "spark"))

    pday_out = io.StringIO()
    pday_captured: list[str] = []

    def _cap_runner(cmd: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        proc = subprocess.run(
            cmd,
            cwd=kwargs.get("cwd"),
            env=kwargs.get("env"),
            check=bool(kwargs.get("check", False)),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        if proc.stdout:
            pday_captured.append(proc.stdout)
        return proc

    t0 = time.monotonic()
    pday_code = run_process_day(
        dataset_id=dataset.dataset_id,
        profile=cfg.profile,
        env_file=env_file,
        query_name=query_name,
        as_of_time=as_of,
        run_id=run_id,
        env=job_env,
        runner=_cap_runner,
        out=pday_out,
    )
    pday_sec = round(time.monotonic() - t0, 4)
    pday_stdout = pday_out.getvalue() + "\n" + "\n".join(pday_captured)
    if pday_code != int(ExitCode.OK):
        err_payload = _parse_prefixed_json(pday_stdout, "N06_PROCESS_DAY_ERROR=")
        return WorkloadResult(
            exit_code=pday_code,
            status="error",
            phase_seconds={"process_day": pday_sec},
            records_processed=0,
            throughput_entity="transaction",
            throughput_scope="process-day",
            correctness_ok=False,
            error_type=str(err_payload.get("code") or "ProcessDayError")
            if err_payload
            else "ProcessDayError",
            error_message=str(err_payload.get("message") or f"exit {pday_code}")
            if err_payload
            else f"n06 process-day failed ({pday_code})",
            extra_metrics=extra_metrics,
        )

    res_payload = _parse_prefixed_json(pday_stdout, "N06_PROCESS_DAY_RESULT=")
    if res_payload is None:
        return WorkloadResult(
            exit_code=pday_code,
            status="invalid",
            phase_seconds={"process_day": pday_sec},
            records_processed=0,
            throughput_entity="transaction",
            throughput_scope="process-day",
            correctness_ok=False,
            error_type="InvalidProcessDayOutput",
            error_message="process-day không trả về N06_PROCESS_DAY_RESULT hợp lệ.",
            extra_metrics=extra_metrics,
        )
    recon = res_payload.get("reconciliation") or {}
    status_counts = {str(k): int(v) for k, v in (recon.get("status_counts") or {}).items()}
    unique_key_count = int(recon["total_keys"]) if recon.get("total_keys") is not None else None
    semantic_hash = str(res_payload["semantic_hash"]) if res_payload.get("semantic_hash") else None
    committed_snapshots = int(res_payload.get("committed_snapshots") or 0)
    if committed_snapshots <= 0 or not status_counts:
        return WorkloadResult(
            exit_code=pday_code,
            status="invalid",
            phase_seconds={"process_day": pday_sec},
            records_processed=dataset.transaction_count,
            throughput_entity="transaction",
            throughput_scope="process-day",
            correctness_ok=False,
            unique_key_count=unique_key_count,
            status_counts=status_counts,
            semantic_hash=semantic_hash,
            error_type="InvalidProcessDayResult",
            error_message="process-day trả kết quả rỗng hoặc thiếu status_counts.",
            extra_metrics=extra_metrics,
        )
    return WorkloadResult(
        exit_code=0,
        status="ok",
        phase_seconds={"process_day": pday_sec},
        records_processed=dataset.transaction_count,
        throughput_entity="transaction",
        throughput_scope="process-day",
        correctness_ok=True,
        unique_key_count=unique_key_count,
        status_counts=status_counts,
        semantic_hash=semantic_hash,
        extra_metrics=extra_metrics,
    )


def _run_e4_format_workload(
    cfg: AppConfig,
    dataset: DatasetPrepResult,
    run_id: str,
    level: Any,
    params: Mapping[str, Any],
) -> WorkloadResult:
    """E4: ghi JSON vs Parquet cùng nội dung Silver transactions và chạy 3 truy vấn Q-A/Q-B/Q-C."""
    env = dict(params.get("env") or os.environ)
    env_file = params.get("env_file")
    fmt = str(params["format"])
    code, payload, combined = _run_bench_spark_job(
        cfg,
        mode="e4-format",
        job_args=[
            "--dataset-id",
            dataset.dataset_id,
            "--run-id",
            run_id,
            "--format",
            fmt,
        ],
        env_file=env_file,
        env=env,
    )
    if code != 0 or payload is None:
        return WorkloadResult(
            exit_code=code or 14,
            status="error",
            phase_seconds={},
            records_processed=0,
            throughput_entity="transaction",
            throughput_scope=f"e4-{fmt}",
            correctness_ok=False,
            error_type="E4SparkError",
            error_message=f"bench_spark_job e4-format failed ({code})",
        )

    bench_prefix = cfg.paths.benchmark_prefix.strip("/")
    obj_prefix = f"{bench_prefix}/e4/{run_id}/{fmt}"
    try:
        sizes = list_s3_object_sizes(
            target_from_config(cfg, env), cfg.object_store.bucket, obj_prefix
        )
    except Exception:
        sizes = []
    total_bytes = sum(sizes)
    obj_count = len(sizes)

    sig = {
        "qa_count": int(payload.get("qa_count") or 0),
        "qb_totals": {str(k): int(v) for k, v in (payload.get("qb_totals") or {}).items()},
        "qc_count": int(payload.get("qc_count") or 0),
        "qc_sum": int(payload.get("qc_sum") or 0),
    }
    ref_holder = params.get("e4_ref_holder")
    correctness_ok = sig["qa_count"] > 0 if dataset.transaction_count > 0 else True
    if isinstance(ref_holder, dict):
        if "ref" not in ref_holder:
            ref_holder["ref"] = sig
        elif ref_holder["ref"] != sig:
            correctness_ok = False

    write_sec = float(payload.get("write_seconds") or 0.0)
    qa_sec = float(payload.get("qa_seconds") or 0.0)
    qb_sec = float(payload.get("qb_seconds") or 0.0)
    qc_sec = float(payload.get("qc_seconds") or 0.0)
    extra_metrics: list[tuple[str, float | int | str, str, str]] = [
        ("e4_codec", str(payload.get("codec") or ""), "codec", "e4"),
        ("e4_write_seconds", write_sec, "seconds", "e4"),
        ("e4_query_qa_seconds", qa_sec, "seconds", "e4"),
        ("e4_query_qb_seconds", qb_sec, "seconds", "e4"),
        ("e4_query_qc_seconds", qc_sec, "seconds", "e4"),
        ("e4_storage_bytes", total_bytes, "bytes", "e4"),
        ("e4_object_count", obj_count, "count", "e4"),
    ]
    return WorkloadResult(
        exit_code=0,
        status="ok" if correctness_ok else "invalid",
        phase_seconds={"write": write_sec, "qa": qa_sec, "qb": qb_sec, "qc": qc_sec},
        records_processed=int(payload.get("total_rows") or 0),
        throughput_entity="transaction",
        throughput_scope=f"e4-{fmt}",
        correctness_ok=correctness_ok,
        unique_key_count=sig["qa_count"],
        error_type=None if correctness_ok else "E4ResultMismatch",
        error_message=None if correctness_ok else "Kết quả 3 truy vấn khác bản tham chiếu.",
        extra_metrics=extra_metrics,
    )


def _run_e7_write_read_workload(
    cfg: AppConfig,
    dataset: DatasetPrepResult,
    run_id: str,
    level: Any,
    params: Mapping[str, Any],
) -> WorkloadResult:
    """E7: ghi Silver theo `business_date` (no_repartition vs repartition) rồi đọc lại."""
    env = dict(params.get("env") or os.environ)
    env_file = params.get("env_file")
    rep_mode = str(params["repartition_mode"])
    code, payload, _ = _run_bench_spark_job(
        cfg,
        mode="e7-write-read",
        job_args=[
            "--dataset-id",
            dataset.dataset_id,
            "--run-id",
            run_id,
            "--repartition-mode",
            rep_mode,
        ],
        env_file=env_file,
        env=env,
    )
    if code != 0 or payload is None:
        return WorkloadResult(
            exit_code=code or 14,
            status="error",
            phase_seconds={},
            records_processed=0,
            throughput_entity="transaction",
            throughput_scope=f"e7-{rep_mode}",
            correctness_ok=False,
            error_type="E7SparkError",
            error_message=f"bench_spark_job e7-write-read failed ({code})",
        )

    bench_prefix = cfg.paths.benchmark_prefix.strip("/")
    obj_prefix = f"{bench_prefix}/e7/{run_id}/{rep_mode}"
    t_list0 = time.monotonic()
    try:
        sizes = list_s3_object_sizes(
            target_from_config(cfg, env), cfg.object_store.bucket, obj_prefix
        )
    except Exception:
        sizes = []
    list_seconds = round(time.monotonic() - t_list0, 4)
    from n06.observability.storage_metrics import summarize_file_sizes

    s_sum = summarize_file_sizes(
        f"e7-{rep_mode}", sizes, tiny_file_bytes=cfg.benchmark.tiny_file_bytes
    )
    write_sec = float(payload.get("write_seconds") or 0.0)
    read_sec = float(payload.get("read_seconds") or 0.0)
    read_rows = int(payload.get("read_rows") or 0)
    correctness_ok = (
        read_rows == dataset.transaction_count if dataset.transaction_count > 0 else True
    )
    return WorkloadResult(
        exit_code=0,
        status="ok" if correctness_ok else "invalid",
        phase_seconds={"write": write_sec, "list": list_seconds, "read": read_sec},
        records_processed=read_rows,
        throughput_entity="transaction",
        throughput_scope=f"e7-{rep_mode}",
        correctness_ok=correctness_ok,
        unique_key_count=read_rows,
        error_type=None if correctness_ok else "E7RowCountMismatch",
        extra_metrics=[
            ("e7_write_seconds", write_sec, "seconds", "e7"),
            ("e7_list_seconds", list_seconds, "seconds", "e7"),
            ("e7_read_seconds", read_sec, "seconds", "e7"),
            ("e7_file_count", s_sum.object_count, "count", "e7"),
            ("e7_tiny_file_count", s_sum.tiny_file_count, "count", "e7"),
            ("e7_total_bytes", s_sum.total_bytes, "bytes", "e7"),
            ("e7_file_size_p50", s_sum.file_size_p50, "bytes", "e7"),
            ("e7_file_size_p95", s_sum.file_size_p95, "bytes", "e7"),
        ],
    )


def _run_e8_duckdb_local(local_dir: Path, *, threads: int, mid_date: str) -> dict[str, Any]:
    """Chạy Q-A, Q-B, Q-C + full outer join đối soát bằng DuckDB đơn tiến trình."""
    import duckdb

    t_start0 = time.monotonic()
    con = duckdb.connect(":memory:")
    con.execute(f"SET threads = {max(1, threads)};")
    startup_seconds = round(time.monotonic() - t_start0, 4)
    try:
        tx_glob = str(local_dir / "transactions" / "**" / "*.parquet")
        st_glob = str(local_dir / "statements" / "**" / "*.parquet")

        tx_src = f"read_parquet('{tx_glob}', hive_partitioning=true)"
        st_src = f"read_parquet('{st_glob}', hive_partitioning=true)"

        t_qa0 = time.monotonic()
        qa_count = int(con.execute(f"SELECT COUNT(*) FROM {tx_src}").fetchone()[0])
        qa_seconds = round(time.monotonic() - t_qa0, 4)

        t_qb0 = time.monotonic()
        qb_rows = con.execute(
            f"SELECT channel, SUM(CAST(amount_minor AS HUGEINT)) FROM {tx_src} GROUP BY channel"
        ).fetchall()
        qb_seconds = round(time.monotonic() - t_qb0, 4)
        qb_totals = {str(r[0]): int(r[1] or 0) for r in qb_rows}

        t_qc0 = time.monotonic()
        qc_row = con.execute(
            f"SELECT COUNT(*), SUM(CAST(amount_minor AS HUGEINT)) FROM {tx_src} "
            "WHERE CAST(business_date AS VARCHAR) = ?",
            [mid_date],
        ).fetchone()
        qc_seconds = round(time.monotonic() - t_qc0, 4)

        t_j0 = time.monotonic()
        j_row = con.execute(
            f"""
            WITH tx AS (SELECT channel, external_reference, amount_minor AS int_amt FROM {tx_src}),
                 st AS (SELECT channel, external_reference, amount_minor AS ext_amt FROM {st_src})
            SELECT COUNT(*),
                   SUM(CASE WHEN tx.int_amt IS NOT NULL AND st.ext_amt IS NOT NULL
                            THEN 1 ELSE 0 END)
            FROM tx FULL OUTER JOIN st USING (channel, external_reference)
            """
        ).fetchone()
        join_seconds = round(time.monotonic() - t_j0, 4)

        return {
            "startup_seconds": startup_seconds,
            "qa_seconds": qa_seconds,
            "qb_seconds": qb_seconds,
            "qc_seconds": qc_seconds,
            "join_seconds": join_seconds,
            "qa_count": qa_count,
            "qb_totals": qb_totals,
            "qc_count": int(qc_row[0] or 0),
            "qc_sum": int(qc_row[1] or 0),
            "join_rows": int(j_row[0] or 0),
            "both_rows": int(j_row[1] or 0),
        }
    finally:
        con.close()


def _run_e8_engine_workload(
    cfg: AppConfig,
    dataset: DatasetPrepResult,
    run_id: str,
    level: Any,
    params: Mapping[str, Any],
) -> WorkloadResult:
    """E8: so Spark vs DuckDB trên cùng bản sao cục bộ Parquet Silver đã commit."""
    env = dict(params.get("env") or os.environ)
    env_file = params.get("env_file")
    engine = str(params["engine"])
    local_dir = Path(str(params["e8_local_dir"]))
    mid_date = str(params.get("e8_mid_date") or cfg.dataset.from_date)

    t_e2e0 = time.monotonic()
    if engine == "duckdb":
        payload = _run_e8_duckdb_local(local_dir, threads=cfg.spark.cores, mid_date=mid_date)
    else:
        # Container Spark gắn workspace tại /opt/n06 -> đổi path nếu nằm trong REPO_ROOT,
        # hoặc dùng /workspace/data nếu mount; an toàn nhất là copy vào REPO_ROOT/.tmp_e8 nếu cần.
        code, payload, _ = _run_bench_spark_job(
            cfg,
            mode="e8-spark",
            job_args=[
                "--local-dir",
                str(params.get("e8_container_dir") or local_dir),
                "--query-date",
                mid_date,
            ],
            env_file=env_file,
            env=env,
        )
        if code != 0 or payload is None:
            return WorkloadResult(
                exit_code=code or 14,
                status="error",
                phase_seconds={},
                records_processed=0,
                throughput_entity="transaction",
                throughput_scope="e8-spark",
                correctness_ok=False,
                error_type="E8SparkError",
                error_message=f"bench_spark_job e8-spark failed ({code})",
            )
    end_to_end_seconds = round(time.monotonic() - t_e2e0, 4)

    sig = {
        "qa_count": int(payload.get("qa_count") or 0),
        "qb_totals": {str(k): int(v) for k, v in (payload.get("qb_totals") or {}).items()},
        "qc_count": int(payload.get("qc_count") or 0),
        "qc_sum": int(payload.get("qc_sum") or 0),
        "join_rows": int(payload.get("join_rows") or 0),
        "both_rows": int(payload.get("both_rows") or 0),
    }
    ref_holder = params.get("e8_ref_holder")
    correctness_ok = sig["qa_count"] > 0 if dataset.transaction_count > 0 else True
    if isinstance(ref_holder, dict):
        if "ref" not in ref_holder:
            ref_holder["ref"] = sig
        elif ref_holder["ref"] != sig:
            correctness_ok = False

    startup_sec = float(payload.get("startup_seconds") or 0.0)
    qa_sec = float(payload.get("qa_seconds") or 0.0)
    qb_sec = float(payload.get("qb_seconds") or 0.0)
    qc_sec = float(payload.get("qc_seconds") or 0.0)
    join_sec = float(payload.get("join_seconds") or 0.0)

    return WorkloadResult(
        exit_code=0,
        status="ok" if correctness_ok else "invalid",
        phase_seconds={
            "startup": startup_sec,
            "qa": qa_sec,
            "qb": qb_sec,
            "qc": qc_sec,
            "join": join_sec,
            "end_to_end": end_to_end_seconds,
        },
        records_processed=sig["qa_count"],
        throughput_entity="transaction",
        throughput_scope=f"e8-{engine}",
        correctness_ok=correctness_ok,
        unique_key_count=sig["qa_count"],
        error_type=None if correctness_ok else "E8CrossEngineMismatch",
        error_message=None if correctness_ok else "Kết quả Spark và DuckDB không khớp.",
        extra_metrics=[
            ("e8_startup_seconds", startup_sec, "seconds", "e8"),
            ("e8_query_qa_seconds", qa_sec, "seconds", "e8"),
            ("e8_query_qb_seconds", qb_sec, "seconds", "e8"),
            ("e8_query_qc_seconds", qc_sec, "seconds", "e8"),
            ("e8_query_join_seconds", join_sec, "seconds", "e8"),
            ("e8_end_to_end_seconds", end_to_end_seconds, "seconds", "e8"),
        ],
    )


def _e6_variants(
    cfg: AppConfig, levels: Sequence[int] | None, tx_count: int | None
) -> list[ConfigVariant]:
    tx = tx_count if tx_count is not None else cfg.dataset.transaction_count
    out: list[ConfigVariant] = []
    for dist in ("UNIFORM", "HOT_ACCOUNT_V1"):
        for kstrat in ("transaction_id", "account_from"):
            tag = "skew" if dist == "HOT_ACCOUNT_V1" else "uniform"
            out.append(
                ConfigVariant(
                    f"E6-{tag}-{kstrat}",
                    dist,
                    kstrat,
                    tx,
                    {
                        "account_distribution": dist,
                        "dataset_tag": tag,
                        "kafka_key": kstrat,
                    },
                )
            )
    return out


def _e7_variants(
    cfg: AppConfig, levels: Sequence[int] | None, tx_count: int | None
) -> list[ConfigVariant]:
    tx = tx_count if tx_count is not None else cfg.dataset.transaction_count
    return [
        ConfigVariant(
            "E7-no_repartition", "no_repartition", None, tx, {"repartition_mode": "no_repartition"}
        ),
        ConfigVariant(
            "E7-repartition", "repartition", None, tx, {"repartition_mode": "repartition"}
        ),
    ]


def _e8_variants(
    cfg: AppConfig, levels: Sequence[int] | None, tx_count: int | None
) -> list[ConfigVariant]:
    scales = (
        list(levels) if levels else ([tx_count] if tx_count is not None else [100_000, 1_000_000])
    )
    out: list[ConfigVariant] = []
    for tx in scales:
        for eng in ("spark", "duckdb"):
            out.append(
                ConfigVariant(
                    f"E8-{eng}-{tx}",
                    eng,
                    tx,
                    tx,
                    {"engine": eng},
                )
            )
    return out


def _e1_variants(
    cfg: AppConfig, levels: Sequence[int] | None, tx_count: int | None
) -> list[ConfigVariant]:
    vals = list(levels) if levels else [cfg.benchmark.smoke_level]
    return [ConfigVariant(f"E1-{v}", v, None, v) for v in vals]


def _e2_variants(
    cfg: AppConfig, levels: Sequence[int] | None, tx_count: int | None
) -> list[ConfigVariant]:
    parts = list(levels) if levels else [1, 3, 6]
    tx = tx_count if tx_count is not None else cfg.dataset.transaction_count
    return [ConfigVariant(f"E2-{p}", p, None, tx, {"kafka_partitions": p}) for p in parts]


def _e3_variants(
    cfg: AppConfig, levels: Sequence[int] | None, tx_count: int | None
) -> list[ConfigVariant]:
    shuffles = list(levels) if levels else [8, 50, 200]
    tx = tx_count if tx_count is not None else cfg.dataset.transaction_count
    out: list[ConfigVariant] = []
    for sp in shuffles:
        for aqe in (True, False):
            tag = "aqe_on" if aqe else "aqe_off"
            out.append(
                ConfigVariant(
                    f"E3-{sp}-{tag}",
                    sp,
                    tag,
                    tx,
                    {"shuffle_partitions": sp, "aqe_enabled": aqe},
                )
            )
    return out


def _e4_variants(
    cfg: AppConfig, levels: Sequence[int] | None, tx_count: int | None
) -> list[ConfigVariant]:
    tx = tx_count if tx_count is not None else cfg.dataset.transaction_count
    return [
        ConfigVariant("E4-json", "json", None, tx, {"format": "json"}),
        ConfigVariant("E4-parquet", "parquet", None, tx, {"format": "parquet"}),
    ]


def _e5_variants(
    cfg: AppConfig, levels: Sequence[int] | None, tx_count: int | None
) -> list[ConfigVariant]:
    cores_list = list(levels) if levels else [1, 2, 4]
    tx = tx_count if tx_count is not None else cfg.dataset.transaction_count
    return [ConfigVariant(f"E5-{c}", c, None, tx, {"cores": c}) for c in cores_list]


def default_workload_registry() -> WorkloadRegistry:
    """Registry mặc định với các workload thật (P0: E1–E5)."""
    registry = WorkloadRegistry()
    registry.register(
        WorkloadSpec(
            experiment="E1",
            variable_name="transaction_count",
            variable2_name=None,
            ram_scope="host",
            description="Quy mô giao dịch (ingest + ingest-statements + process-day)",
            runner=_run_ingest_stages,
            variants_fn=_e1_variants,
        )
    )
    registry.register(
        WorkloadSpec(
            experiment="E2",
            variable_name="kafka_partitions",
            variable2_name=None,
            ram_scope="host",
            description="Ingest Raw/Bronze với số partition Kafka thay đổi, producer rate=0",
            runner=_run_ingest_stages,
            variants_fn=_e2_variants,
        )
    )
    registry.register(
        WorkloadSpec(
            experiment="E3",
            variable_name="shuffle_partitions",
            variable2_name="aqe_enabled",
            ram_scope="host",
            description="Silver + đối soát + số dư: shuffle_partitions x AQE",
            runner=_run_process_day_only,
            variants_fn=_e3_variants,
            needs_shared_ingest=True,
        )
    )
    registry.register(
        WorkloadSpec(
            experiment="E4",
            variable_name="format",
            variable2_name=None,
            ram_scope="host",
            description="Định dạng Silver giao dịch JSON vs Parquet + 3 truy vấn cố định",
            runner=_run_e4_format_workload,
            variants_fn=_e4_variants,
            needs_shared_ingest=True,
            needs_shared_silver=True,
        )
    )
    registry.register(
        WorkloadSpec(
            experiment="E5",
            variable_name="cores",
            variable2_name=None,
            ram_scope="host",
            description="Số core Spark local[N]: speedup và hiệu suất song song",
            runner=_run_process_day_only,
            variants_fn=_e5_variants,
            needs_shared_ingest=True,
        )
    )
    registry.register(
        WorkloadSpec(
            experiment="E6",
            variable_name="account_distribution",
            variable2_name="kafka_key",
            ram_scope="host",
            description="Dữ liệu đều vs HOT_ACCOUNT_V1 x Kafka key + số dư lũy kế window",
            runner=_run_ingest_stages,
            variants_fn=_e6_variants,
        )
    )
    registry.register(
        WorkloadSpec(
            experiment="E7",
            variable_name="repartition_mode",
            variable2_name=None,
            ram_scope="host",
            description="Ghi Silver theo business_date: không repartition vs repartition",
            runner=_run_e7_write_read_workload,
            variants_fn=_e7_variants,
            needs_shared_ingest=True,
            needs_shared_silver=True,
        )
    )
    registry.register(
        WorkloadSpec(
            experiment="E8",
            variable_name="engine",
            variable2_name="transaction_count",
            ram_scope="process_tree",
            description="Spark vs DuckDB đơn tiến trình trên cùng bản Silver Parquet cục bộ",
            runner=_run_e8_engine_workload,
            variants_fn=_e8_variants,
            needs_shared_ingest=True,
            needs_shared_silver=True,
        )
    )
    return registry


def default_generator_config_path() -> Path:
    return (
        REPO_ROOT / "contracts" / "N06_INPUT_CONTRACT_V1" / "config" / "generator.demo-clean.json"
    )
