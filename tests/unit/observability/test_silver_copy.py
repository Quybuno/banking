"""E8: bản sao Silver chỉ lấy theo `current_snapshot` và đòi đủ hai entity."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from n06.observability import silver_copy


class _Store:
    def __init__(self, entities: tuple[str, ...]) -> None:
        self.entities = entities

    def list_current_snapshots(self, *, dataset_id: str, layer: str, entity: str) -> list[Any]:
        assert (dataset_id, layer) == ("ds", "silver")
        if entity not in self.entities:
            return []
        path = f"s3a://bkt/silver/ds/{entity}/run_id=r1/business_date=2026-01-01"
        return [SimpleNamespace(output_path=path, business_date=date(2026, 1, 1))]


def test_copies_each_committed_snapshot_into_a_dated_folder(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[tuple[str, str, Path]] = []

    def fake_download(target: Any, bucket: str, prefix: str, local: Path) -> list[Path]:
        calls.append((bucket, prefix, local))
        return [local / "part.parquet"]

    monkeypatch.setattr(silver_copy, "download_s3_prefix", fake_download)
    cfg: Any = SimpleNamespace()
    written = silver_copy.copy_committed_silver(
        cfg, "ds", tmp_path, env={}, store=_Store(("transactions", "statements")), target=cfg
    )
    assert written == 2
    assert calls[0] == (
        "bkt",
        "/silver/ds/transactions/run_id=r1/business_date=2026-01-01",
        tmp_path / "transactions" / "2026-01-01",
    )


def test_missing_snapshot_is_an_error(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(silver_copy, "download_s3_prefix", lambda *a: [])
    cfg: Any = SimpleNamespace()
    with pytest.raises(RuntimeError, match="statements"):
        silver_copy.copy_committed_silver(
            cfg, "ds", tmp_path, env={}, store=_Store(("transactions",)), target=cfg
        )
