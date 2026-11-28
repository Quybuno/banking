"""Unit test CLI cho cờ `--allow-earlier-as-of` và mã thoát 18 (`EARLIER_AS_OF_ERROR`, T61)."""

from __future__ import annotations

import io
import subprocess
from pathlib import Path
from typing import Any

import pytest

import n06.cli as cli_mod
from n06.cli.doctor import ExitCode
from n06.cli.process_day import run_process_day

SECRETS = {
    "N06_OBJECT_STORE_ACCESS_KEY": "ak-test",
    "N06_OBJECT_STORE_SECRET_KEY": "sk-test",
    "N06_POSTGRES_MART_PASSWORD": "pw-mart",
    "N06_POSTGRES_CONTROL_PASSWORD": "pw-control",
    "N06_POSTGRES_AIRFLOW_PASSWORD": "pw-airflow",
    "N06_POSTGRES_METABASE_PASSWORD": "pw-metabase",
}


def test_cli_process_day_passes_allow_earlier_as_of_and_preserves_exit_18(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    captured_cmds: list[list[str]] = []

    def fake_runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        captured_cmds.append(list(cmd))
        return subprocess.CompletedProcess(
            args=cmd, returncode=int(ExitCode.EARLIER_AS_OF_ERROR), stdout="", stderr=""
        )

    env_file = tmp_path / ".env"
    env_file.write_text("\n".join(f"{k}={v}" for k, v in SECRETS.items()) + "\n", encoding="utf-8")

    monkeypatch.setattr("n06.cli.ingestion.shutil.which", lambda _: "/usr/bin/docker")
    monkeypatch.setattr("n06.cli.process_day.subprocess.run", fake_runner)
    monkeypatch.setattr(
        cli_mod,
        "run_process_day",
        lambda **kw: run_process_day(**kw, runner=fake_runner),
    )

    out = io.StringIO()
    code = cli_mod.main(
        [
            "process-day",
            "--profile",
            "demo",
            "--env-file",
            str(env_file),
            "--dataset-id",
            "n06-demo",
            "--as-of-time",
            "2026-01-02T04:00:00Z",
            "--allow-earlier-as-of",
        ],
        out=out,
    )
    assert code == int(ExitCode.EARLIER_AS_OF_ERROR) == 18
    assert captured_cmds and "--allow-earlier-as-of" in captured_cmds[0]


def test_cli_backfill_forwards_allow_earlier_as_of_and_preserves_exit_18(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[dict[str, Any]] = []

    def fake_process_day(**kwargs: Any) -> int:
        seen.append(kwargs)
        return int(ExitCode.EARLIER_AS_OF_ERROR)

    monkeypatch.setattr("n06.cli.backfill.run_process_day", fake_process_day)
    monkeypatch.setattr(
        cli_mod,
        "run_backfill",
        lambda **kw: cli_mod.backfill.run_backfill(**kw, process_day_fn=fake_process_day),
    )

    out = io.StringIO()
    code = cli_mod.main(
        [
            "backfill",
            "--dataset-id",
            "n06-demo",
            "--from-date",
            "2026-01-01",
            "--to-date",
            "2026-01-02",
            "--as-of-time",
            "2026-01-02T04:00:00Z",
            "--allow-earlier-as-of",
        ],
        out=out,
    )
    assert code == int(ExitCode.EARLIER_AS_OF_ERROR) == 18
    assert len(seen) == 1
    assert seen[0].get("allow_earlier_as_of") is True
