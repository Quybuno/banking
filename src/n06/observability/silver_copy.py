"""Bản sao cục bộ Silver đã commit cho E8: Spark và DuckDB đọc cùng một bộ file."""

from __future__ import annotations

import shutil
from collections.abc import Mapping
from pathlib import Path
from urllib.parse import urlsplit

from n06.config import REPO_ROOT, AppConfig
from n06.observability.storage_metrics import download_s3_prefix
from n06.storage import PsqlCliControlStore, make_compose_psql_runner
from n06.storage.control_store import ControlStore
from n06.storage.object_store import ObjectStoreTarget, target_from_config

E8_ENTITIES = ("transactions", "statements")


def _host_control_store(cfg: AppConfig) -> ControlStore:
    docker = shutil.which("docker")
    if docker is None:
        raise RuntimeError("Không tìm thấy lệnh `docker` để đọc control DB.")
    runner = make_compose_psql_runner(
        cfg.postgres.control,
        docker_bin=docker,
        compose_file=REPO_ROOT / "docker-compose.yml",
        repo_root=REPO_ROOT,
    )
    return PsqlCliControlStore(cfg.postgres.control, psql_runner=runner)


def copy_committed_silver(
    cfg: AppConfig,
    dataset_id: str,
    destination: Path,
    *,
    env: Mapping[str, str],
    store: ControlStore | None = None,
    target: ObjectStoreTarget | None = None,
) -> int:
    """Tải đúng các snapshot Silver đang hiện hành vào `<đích>/<entity>/<business_date>/`.

    Chỉ theo `current_snapshot` (đặc tả I.8.1), không quét thư mục nên không lấy nhầm run cũ.
    Trả số file đã tải; thiếu snapshot của một entity là lỗi.
    """
    control = store if store is not None else _host_control_store(cfg)
    s3 = target if target is not None else target_from_config(cfg, env)
    written = 0
    for entity in E8_ENTITIES:
        snapshots = control.list_current_snapshots(
            dataset_id=dataset_id, layer="silver", entity=entity
        )
        if not snapshots:
            raise RuntimeError(f"Không có snapshot silver.{entity} của dataset {dataset_id}.")
        for snapshot in snapshots:
            parts = urlsplit(snapshot.output_path)
            written += len(
                download_s3_prefix(
                    s3,
                    parts.netloc,
                    parts.path,
                    # Tên thư mục không có dạng khóa=giá trị: file đã chứa cột business_date.
                    destination / entity / snapshot.business_date.isoformat(),
                )
            )
    return written
