"""Mã chạy trong image Spark không được import `n06.cli`.

`n06.cli` kéo theo thư viện chỉ cài trên host (ví dụ `confluent_kafka`), nên một import như vậy làm
mọi lần chạy job trong container lỗi ngay khi nạp module, trong khi unit test trên host vẫn đạt.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[3] / "src" / "n06"
HOST_ONLY = ("cli", "observability")  # chỉ chạy trên host
MODULES = sorted(p for p in SRC.rglob("*.py") if p.relative_to(SRC).parts[0] not in HOST_ONLY)


def _imported_names(path: Path) -> list[str]:
    names: list[str] = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            names += [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module:
            names += [f"{node.module}.{alias.name}" for alias in node.names]
    return names


def test_modules_are_found() -> None:
    assert SRC / "spark_jobs" / "process_day_job.py" in MODULES


@pytest.mark.parametrize("path", MODULES, ids=lambda p: p.relative_to(SRC).as_posix())
def test_module_does_not_import_the_cli_package(path: Path) -> None:
    bad = [n for n in _imported_names(path) if n == "n06.cli" or n.startswith("n06.cli.")]
    assert bad == []


def test_job_modules_named_for_spark_submit_live_outside_host_only_packages() -> None:
    """Nạp gói chỉ chạy trên host (kể cả qua `__init__`) làm job trong image Spark lỗi."""
    names: set[str] = set()
    for path in SRC.rglob("*.py"):
        names |= set(re.findall(r"[\"'](n06(?:\.\w+)*\.\w+_job)[\"']", path.read_text("utf-8")))
    assert "n06.spark_jobs.bench_spark_job" in names
    assert [n for n in sorted(names) if n.split(".")[1] in HOST_ONLY] == []
