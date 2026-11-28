"""Verify external runtime .env selection without opening a browser or using live accounts."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    ("preexisting", "expected"),
    [(None, "from-external-file"), ("from-process-env", "from-process-env")],
)
def test_explicit_runtime_env_and_process_precedence(tmp_path: Path, preexisting, expected):
    accounts = tmp_path / "accounts.json"
    accounts.write_text(
        json.dumps([{"token_v2": "dummy-test-only", "space_id": "test-space", "user_id": "test-user"}]),
        encoding="utf-8",
    )
    envfile = tmp_path / "runtime.env"
    envfile.write_text("SANITYCLOUD_TEST_RUNTIME_ENV=from-external-file\n", encoding="utf-8")
    environ = os.environ.copy()
    environ["NOTION_ACCOUNTS_FILE"] = str(accounts)
    environ["NOTION2API_ENV_FILE"] = str(envfile)
    environ.pop("SANITYCLOUD_TEST_RUNTIME_ENV", None)
    if preexisting is not None:
        environ["SANITYCLOUD_TEST_RUNTIME_ENV"] = preexisting
    # Isolated subprocess imports only the app configuration and never sends provider requests.
    cmd = [sys.executable, "-c", "import app.config,os;print(os.environ['SANITYCLOUD_TEST_RUNTIME_ENV'])"]
    result = subprocess.run(
        cmd,
        cwd=Path(__file__).resolve().parents[1],
        env=environ,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, result.stderr[-1000:]
    assert result.stdout.strip().splitlines()[-1] == expected


@pytest.mark.parametrize("mode", ["missing", "empty", "disabled", "blank_path"])
def test_explicit_config_rejects_missing_or_unloaded_env(tmp_path: Path, mode: str):
    """Explicit runtime account config must never silently fall back to unrelated accounts."""
    accounts = tmp_path / "accounts.json"
    accounts.write_text(
        json.dumps([{"token_v2": "dummy-test-only", "space_id": "test-space", "user_id": "test-user"}]),
        encoding="utf-8",
    )
    runtime_file = tmp_path / "missing.env"
    environ = os.environ.copy()
    environ["NOTION_ACCOUNTS_FILE"] = str(accounts)
    environ.pop("PYTHON_DOTENV_DISABLED", None)
    if mode == "empty":
        runtime_file.write_text("# No runtime bindings\n", encoding="utf-8")
    elif mode == "disabled":
        runtime_file.write_text("SANITYCLOUD_TEST_RUNTIME_ENV=test-only\n", encoding="utf-8")
        environ["PYTHON_DOTENV_DISABLED"] = "true"
    environ["NOTION2API_ENV_FILE"] = "" if mode == "blank_path" else str(runtime_file)
    result = subprocess.run(
        [sys.executable, "-c", "import app.config"],
        cwd=Path(__file__).resolve().parents[1],
        env=environ,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode != 0, "missing/empty/disabled explicit env must fail closed"
    assert "NOTION2API_ENV_FILE" in result.stderr
