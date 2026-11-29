"""Spark job phụ trợ cho `n06 benchmark` (chạy trong container Spark qua `_run_job`).

Các chế độ P0:
- `ingest-metrics`: đo độ trễ `ingested_at - kafka_timestamp` (ms) và `physical_replay_count`
  từ tầng Raw đã commit cho `query_name` (ADR-0007 B3, I.14.2).
- `e4-format`: ghi cùng nội dung Silver `transactions` ra JSON hoặc Parquet dưới tiền tố
  `paths.benchmark_prefix` và chạy 3 truy vấn cố định Q-A, Q-B, Q-C (ADR-0007 B4, Q4, Q6).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
from collections.abc import Sequence

from pyspark.sql import Window
from pyspark.sql import functions as F

from n06.config import AppConfig, ConfigValidationError, load_config
from n06.ingestion import layout
from n06.ingestion.spark_session import build_spark
from n06.spark_jobs import plan, s3_listing
from n06.storage import BatchCommitCoordinator, IngestBatchRecord, connect_control_store

RESULT_PREFIX = "N06_BENCH_SPARK_RESULT="


def _percentile(sorted_vals: Sequence[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return round(float(sorted_vals[0]), 4)
    pos = (len(sorted_vals) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return round(float(sorted_vals[lo]), 4)
    frac = pos - lo
    return round(float(sorted_vals[lo]) * (1.0 - frac) + float(sorted_vals[hi]) * frac, 4)


def _committed_batches(cfg: AppConfig, query_name: str) -> list[IngestBatchRecord]:
    """Chỉ đọc batch đã commit trong `ingest_batches` (đặc tả I.8.1)."""
    store = connect_control_store(cfg.postgres.control)
    batches = BatchCommitCoordinator(store).list_committed_ingest_batches(query_name=query_name)
    if not batches:
        raise RuntimeError(f"Không có batch COMMITTED nào của query {query_name!r}.")
    return list(batches)


def _silver_transaction_paths(cfg: AppConfig, dataset_id: str) -> list[str]:
    store = connect_control_store(cfg.postgres.control)
    snapshots = store.list_current_snapshots(
        dataset_id=dataset_id, layer=plan.LAYER_SILVER, entity="transactions"
    )
    return [s.output_path for s in snapshots]


def _run_ingest_metrics(cfg: AppConfig, args: argparse.Namespace) -> dict[str, object]:
    spark = build_spark(cfg, "n06-bench-ingest-metrics")
    try:
        batches = _committed_batches(cfg, args.query_name)
        df = spark.read.parquet(*[b.raw_path for b in batches])
        physical_rows = df.count()

        # Trích `event_id` từ JSON payload để đếm unique source events vs physical replay.
        parsed_id = F.get_json_object(F.col("value").cast("string"), "$.event_id")
        unique_events = (
            df.select(parsed_id.alias("eid")).where(F.col("eid").isNotNull()).distinct().count()
        )
        replay_count = max(0, physical_rows - unique_events)

        # Độ trễ truyền dữ liệu = ingested_at - kafka_timestamp (tuyệt đối không dùng emitted_at).
        lat_df = (
            df.where(F.col("ingested_at").isNotNull() & F.col("kafka_timestamp").isNotNull())
            .select(
                (
                    (F.unix_micros(F.col("ingested_at")) - F.unix_micros(F.col("kafka_timestamp")))
                    / F.lit(1000.0)
                ).alias("lat_ms")
            )
            .where(F.col("lat_ms") >= 0.0)
        )
        samples = sorted(float(r["lat_ms"]) for r in lat_df.collect())
        n_samples = len(samples)

        p50 = (
            _percentile(samples, 0.50)
            if n_samples >= cfg.benchmark.latency_min_samples_p50_p95
            else None
        )
        p95 = (
            _percentile(samples, 0.95)
            if n_samples >= cfg.benchmark.latency_min_samples_p50_p95
            else None
        )
        p99 = (
            _percentile(samples, 0.99)
            if n_samples >= cfg.benchmark.latency_min_samples_p99
            else None
        )

        part_rows = df.groupBy("partition").count().collect()
        partition_counts = {str(r["partition"]): int(r["count"]) for r in part_rows}

        return {
            "mode": "ingest-metrics",
            "physical_rows": physical_rows,
            "unique_events": unique_events,
            "physical_replay_count": replay_count,
            "latency_samples": n_samples,
            "latency_p50_ms": p50,
            "latency_p95_ms": p95,
            "latency_p99_ms": p99,
            "partition_counts": partition_counts,
        }
    finally:
        spark.stop()


def _run_e4_format(cfg: AppConfig, args: argparse.Namespace) -> dict[str, object]:
    spark = build_spark(cfg, "n06-bench-e4-format")
    try:
        tx_paths = _silver_transaction_paths(cfg, args.dataset_id)
        if not tx_paths:
            raise RuntimeError(
                f"Không tìm thấy Silver transactions đã commit cho dataset_id={args.dataset_id}"
            )

        silver_df = spark.read.parquet(*tx_paths).select(
            "dataset_id",
            "transaction_id",
            "business_date",
            "channel",
            "currency",
            "status",
            "amount_minor",
            "account_from",
            "account_to",
        )
        silver_df.cache()
        total_rows = silver_df.count()
        dates = sorted(
            str(r["business_date"])
            for r in silver_df.select("business_date").distinct().collect()
            if r["business_date"] is not None
        )
        mid_date = args.query_date or (dates[len(dates) // 2] if dates else cfg.dataset.from_date)

        out_uri = f"{layout.benchmark_uri(cfg, 'e4', args.run_id)}{args.format}/"

        t_w0 = time.monotonic()
        writer = silver_df.write.mode("overwrite").partitionBy("business_date")
        if args.format == "json":
            writer.option("compression", "none").json(out_uri)
            codec = "none"
        else:
            writer.option("compression", "snappy").parquet(out_uri)
            codec = "snappy"
        write_seconds = round(time.monotonic() - t_w0, 4)

        # Đọc lại từ định dạng vừa ghi và chạy 3 truy vấn cố định (Q-A, Q-B, Q-C).
        if args.format == "json":
            read_df = spark.read.schema(silver_df.schema).json(out_uri)
        else:
            read_df = spark.read.parquet(out_uri)

        t_qa0 = time.monotonic()
        qa_count = int(read_df.count())
        qa_seconds = round(time.monotonic() - t_qa0, 4)

        t_qb0 = time.monotonic()
        qb_rows = (
            read_df.groupBy("channel")
            .agg(F.sum(F.col("amount_minor").cast("decimal(30,0)")).alias("total_minor"))
            .collect()
        )
        qb_seconds = round(time.monotonic() - t_qb0, 4)
        qb_totals = {str(r["channel"]): int(r["total_minor"] or 0) for r in qb_rows}

        t_qc0 = time.monotonic()
        qc_row = (
            read_df.filter(F.col("business_date") == F.lit(mid_date).cast("date"))
            .agg(
                F.count("*").alias("cnt"),
                F.sum(F.col("amount_minor").cast("decimal(30,0)")).alias("total_minor"),
            )
            .collect()[0]
        )
        qc_seconds = round(time.monotonic() - t_qc0, 4)
        qc_count = int(qc_row["cnt"] or 0)
        qc_sum = int(qc_row["total_minor"] or 0)

        return {
            "mode": "e4-format",
            "format": args.format,
            "codec": codec,
            "output_uri": out_uri,
            "mid_date": mid_date,
            "total_rows": total_rows,
            "write_seconds": write_seconds,
            "qa_seconds": qa_seconds,
            "qb_seconds": qb_seconds,
            "qc_seconds": qc_seconds,
            "qa_count": qa_count,
            "qb_totals": qb_totals,
            "qc_count": qc_count,
            "qc_sum": qc_sum,
        }
    finally:
        spark.stop()


def _run_e6_window(cfg: AppConfig, args: argparse.Namespace) -> dict[str, object]:
    """E6: đếm phân bố partition Kafka + tính số dư lũy kế nhỏ nhất theo tài khoản/ngày (S612)."""
    spark = build_spark(cfg, "n06-bench-e6-window")
    try:
        batches = _committed_batches(cfg, args.query_name)
        raw_df = spark.read.parquet(*[b.raw_path for b in batches])
        part_rows = raw_df.groupBy("partition").count().collect()
        partition_counts = {str(r["partition"]): int(r["count"]) for r in part_rows}

        ledger_uris = [
            uri
            for b in batches
            if s3_listing.exists(
                spark, uri := layout.bronze_entity_uri(b.bronze_path, "ledger_entry")
            )
        ]
        if not ledger_uris:
            raise RuntimeError(f"Không có Bronze ledger_entry của query {args.query_name!r}.")
        # Mỗi bút toán tính một lần: event phát lại không được cộng hai lần vào số dư lũy kế.
        bdf = spark.read.parquet(*ledger_uris).dropDuplicates(["entry_id"])
        signed = F.when(F.col("side") == F.lit("CREDIT"), F.col("amount_minor")).otherwise(
            -F.col("amount_minor")
        )
        w = (
            Window.partitionBy("ledger_account_id", "business_date")
            .orderBy("event_time", "entry_id")
            .rowsBetween(Window.unboundedPreceding, Window.currentRow)
        )
        t0 = time.monotonic()
        min_bal_df = (
            bdf.withColumn("running_delta", F.sum(signed).over(w))
            .groupBy("ledger_account_id", "business_date")
            .agg(F.min("running_delta").alias("min_running_delta"))
        )
        account_days = int(min_bal_df.count())
        window_seconds = round(time.monotonic() - t0, 4)
        return {
            "mode": "e6-window",
            "partition_counts": partition_counts,
            "account_days": account_days,
            "window_seconds": window_seconds,
        }
    finally:
        spark.stop()


def _run_e7_write_read(cfg: AppConfig, args: argparse.Namespace) -> dict[str, object]:
    """E7: ghi Silver theo `business_date` (no_repartition vs repartition) rồi đọc lại."""
    spark = build_spark(cfg, "n06-bench-e7-write-read")
    try:
        tx_paths = _silver_transaction_paths(cfg, args.dataset_id)
        if not tx_paths:
            raise RuntimeError(f"Thiếu Silver transactions cho dataset_id={args.dataset_id}")
        silver_df = spark.read.parquet(*tx_paths)
        out_uri = f"{layout.benchmark_uri(cfg, 'e7', args.run_id)}{args.repartition_mode}/"

        t_w0 = time.monotonic()
        df_to_write = (
            silver_df.repartition("business_date")
            if args.repartition_mode == "repartition"
            else silver_df
        )
        df_to_write.write.mode("overwrite").partitionBy("business_date").parquet(out_uri)
        write_seconds = round(time.monotonic() - t_w0, 4)

        t_r0 = time.monotonic()
        read_rows = int(spark.read.parquet(out_uri).count())
        read_seconds = round(time.monotonic() - t_r0, 4)
        return {
            "mode": "e7-write-read",
            "repartition_mode": args.repartition_mode,
            "write_seconds": write_seconds,
            "read_seconds": read_seconds,
            "read_rows": read_rows,
        }
    finally:
        spark.stop()


def _run_e8_spark(cfg: AppConfig, args: argparse.Namespace) -> dict[str, object]:
    """E8 (Spark): đọc cùng bản sao cục bộ Parquet Silver (Q-A, Q-B, Q-C + full outer join)."""
    t_start0 = time.monotonic()
    spark = build_spark(cfg, "n06-bench-e8-spark")
    startup_seconds = round(time.monotonic() - t_start0, 4)
    try:
        local_dir = args.source_dir or args.local_dir
        tx_dir = f"file://{local_dir}/transactions"
        st_dir = f"file://{local_dir}/statements"
        # Bản sao cục bộ có thư mục con theo ngày (không đặt tên dạng khóa=giá trị).
        tx_df = spark.read.option("recursiveFileLookup", "true").parquet(tx_dir)
        st_df = spark.read.option("recursiveFileLookup", "true").parquet(st_dir)
        dates = sorted(
            str(r["business_date"])
            for r in tx_df.select("business_date").distinct().collect()
            if r["business_date"] is not None
        )
        mid_date = args.query_date or (dates[len(dates) // 2] if dates else cfg.dataset.from_date)

        t_qa0 = time.monotonic()
        qa_count = int(tx_df.count())
        qa_seconds = round(time.monotonic() - t_qa0, 4)

        t_qb0 = time.monotonic()
        qb_rows = (
            tx_df.groupBy("channel")
            .agg(F.sum(F.col("amount_minor").cast("decimal(30,0)")).alias("total_minor"))
            .collect()
        )
        qb_seconds = round(time.monotonic() - t_qb0, 4)
        qb_totals = {str(r["channel"]): int(r["total_minor"] or 0) for r in qb_rows}

        t_qc0 = time.monotonic()
        qc_row = (
            tx_df.filter(F.col("business_date") == F.lit(mid_date).cast("date"))
            .agg(
                F.count("*").alias("cnt"),
                F.sum(F.col("amount_minor").cast("decimal(30,0)")).alias("total_minor"),
            )
            .collect()[0]
        )
        qc_seconds = round(time.monotonic() - t_qc0, 4)

        t_join0 = time.monotonic()
        tx_keys = tx_df.select(
            "channel",
            "external_reference",
            F.col("amount_minor").alias("int_amt"),
        )
        st_keys = st_df.select(
            "channel",
            "external_reference",
            F.col("amount_minor").alias("ext_amt"),
        )
        joined = tx_keys.join(st_keys, on=["channel", "external_reference"], how="full_outer")
        join_stats = joined.agg(
            F.count("*").alias("join_rows"),
            F.sum(
                F.when(F.col("int_amt").isNotNull() & F.col("ext_amt").isNotNull(), 1).otherwise(0)
            ).alias("both_rows"),
        ).collect()[0]
        join_seconds = round(time.monotonic() - t_join0, 4)

        return {
            "mode": "e8-spark",
            "startup_seconds": startup_seconds,
            "qa_seconds": qa_seconds,
            "qb_seconds": qb_seconds,
            "qc_seconds": qc_seconds,
            "join_seconds": join_seconds,
            "qa_count": qa_count,
            "qb_totals": qb_totals,
            "qc_count": int(qc_row["cnt"] or 0),
            "qc_sum": int(qc_row["total_minor"] or 0),
            "join_rows": int(join_stats["join_rows"] or 0),
            "both_rows": int(join_stats["both_rows"] or 0),
            "mid_date": mid_date,
        }
    finally:
        spark.stop()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="n06-bench-spark-job")
    parser.add_argument("--profile", default="benchmark")
    parser.add_argument(
        "--mode",
        required=True,
        choices=("ingest-metrics", "e4-format", "e6-window", "e7-write-read", "e8-spark"),
    )
    parser.add_argument("--query-name", default="")
    parser.add_argument("--dataset-id", default="")
    parser.add_argument("--run-id", default="")
    parser.add_argument("--format", choices=("json", "parquet"), default="parquet")
    parser.add_argument(
        "--repartition-mode", choices=("no_repartition", "repartition"), default="repartition"
    )
    parser.add_argument("--local-dir", default="")
    parser.add_argument("--source-dir", default="", help="thư mục được launcher gắn vào container")
    parser.add_argument("--query-date", default="")
    args = parser.parse_args(argv)

    try:
        cfg = load_config(profile=args.profile, env=os.environ)
    except ConfigValidationError as exc:
        print(f"[bench-spark] Lỗi cấu hình: {exc.public_message}", file=sys.stderr)
        return 10

    if args.mode == "ingest-metrics":
        result = _run_ingest_metrics(cfg, args)
    elif args.mode == "e4-format":
        result = _run_e4_format(cfg, args)
    elif args.mode == "e6-window":
        result = _run_e6_window(cfg, args)
    elif args.mode == "e7-write-read":
        result = _run_e7_write_read(cfg, args)
    else:
        result = _run_e8_spark(cfg, args)

    print(RESULT_PREFIX + json.dumps(result, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
