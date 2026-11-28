"""Mã chạy trong image Spark không được import `n06.cli`.

`n06.cli` kéo theo thư viện chỉ cài trên host (ví dụ `confluent_kafka`), nên một import như vậy làm
mọi lần chạy job trong container lỗi ngay khi nạp module, trong khi unit test trên host vẫn đạt.
"""

from __future__ import annotations

import ast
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
