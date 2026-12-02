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
    envfile.write_text(
        f"NOTION_ACCOUNTS_FILE={accounts}\n"
        "SANITYCLOUD_TEST_RUNTIME_ENV=from-external-file\n",
        encoding="utf-8",
    )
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

def test_explicit_config_read_permission_failure_is_controlled(tmp_path: Path):
    """An OS read failure must be reported as a controlled account-config error."""
    accounts = tmp_path / "accounts.json"
    accounts.write_text(
        json.dumps([{"token_v2": "dummy-test-only", "space_id": "test-space", "user_id": "test-user"}]),
        encoding="utf-8",
    )
    runtime = tmp_path / "protected.env"
    runtime.write_text("SANITYCLOUD_TEST_RUNTIME_ENV=test-only\n", encoding="utf-8")
    environ = os.environ.copy()
    environ["NOTION_ACCOUNTS_FILE"] = str(accounts)
    environ["NOTION2API_ENV_FILE"] = str(runtime)
    environ.pop("PYTHON_DOTENV_DISABLED", None)
    # Simulates the actual PermissionError raised for the selected file, without
    # relying on Windows ACL inheritance or administrator privileges in CI.
    script = """import builtins, os
real_open = builtins.open
def deny_selected_file(path, *args, **kwargs):
    if os.fspath(path) == os.environ['NOTION2API_ENV_FILE']:
        raise PermissionError('simulated explicit env ACL denial')
    return real_open(path, *args, **kwargs)
builtins.open = deny_selected_file
import app.config
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=Path(__file__).resolve().parents[1],
        env=environ,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode != 0
    assert "RuntimeError: NOTION2API_ENV_FILE" in result.stderr

@pytest.mark.parametrize(
    ("explicit", "inherited", "expected"),
    [
        ("file", "file", "process"),
        ("inline", "inline", "process"),
        ("file", "inline", "explicit"),
        ("inline", "file", "process"),
        ("file", "both", "process"),
        ("inline", "both", "process"),
    ],
)
def test_runtime_account_selector_precedence_matrix(tmp_path: Path, explicit, inherited, expected):
    """Document process-override precedence without using real provider accounts."""
    def account(space):
        return {"token_v2": "dummy-test-only", "space_id": space, "user_id": "test-user"}

    explicit_accounts = tmp_path / "explicit-accounts.json"
    process_accounts = tmp_path / "process-accounts.json"
    explicit_accounts.write_text(json.dumps([account("explicit")]), encoding="utf-8")
    process_accounts.write_text(json.dumps([account("process")]), encoding="utf-8")
    runtime = tmp_path / "governed-runtime.env"
    if explicit == "file":
        line = f"NOTION_ACCOUNTS_FILE={explicit_accounts}\n"
    else:
        line = "NOTION_ACCOUNTS='" + json.dumps([account("explicit")]) + "'\n"
    runtime.write_text(line, encoding="utf-8")
    environ = os.environ.copy()
    for key in ("NOTION_ACCOUNTS_FILE", "NOTION_ACCOUNTS", "PYTHON_DOTENV_DISABLED"):
        environ.pop(key, None)
    environ["NOTION2API_ENV_FILE"] = str(runtime)
    if inherited in ("file", "both"):
        environ["NOTION_ACCOUNTS_FILE"] = str(process_accounts)
    if inherited in ("inline", "both"):
        environ["NOTION_ACCOUNTS"] = json.dumps([account("process")])
    result = subprocess.run(
        [sys.executable, "-c", "import app.config;print(app.config.ACCOUNTS[0]['space_id'])"],
        cwd=Path(__file__).resolve().parents[1],
        env=environ,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, result.stderr[-1000:]
    assert result.stdout.strip().splitlines()[-1] == expected

@pytest.mark.parametrize("contents", [
    "SANITYCLOUD_TEST_RUNTIME_ENV=unrelated-only\n",
    "NOTION_ACCOUNTS_FILE=\n",
    "NOTION_ACCOUNTS=\n",
])
def test_selected_runtime_file_must_declare_accounts(tmp_path: Path, contents: str):
    """An explicit file cannot use only inherited/stale account selectors."""
    stale = tmp_path / "stale-process-accounts.json"
    stale.write_text(
        json.dumps([{"token_v2": "dummy-test-only", "space_id": "stale-process", "user_id": "test-user"}]),
        encoding="utf-8",
    )
    runtime = tmp_path / "incomplete-runtime.env"
    runtime.write_text(contents, encoding="utf-8")
    environ = os.environ.copy()
    environ["NOTION2API_ENV_FILE"] = str(runtime)
    environ["NOTION_ACCOUNTS_FILE"] = str(stale)
    environ.pop("NOTION_ACCOUNTS", None)
    environ.pop("PYTHON_DOTENV_DISABLED", None)
    result = subprocess.run(
        [sys.executable, "-c", "import app.config"],
        cwd=Path(__file__).resolve().parents[1],
        env=environ,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode != 0, "incomplete explicit env must not adopt inherited accounts"
    assert "NOTION2API_ENV_FILE" in result.stderr

@pytest.mark.parametrize("failure_mode", [
    "missing", "blank", "empty", "malformed", "inherited_missing",
])
def test_unusable_effective_account_file_never_selects_inline(tmp_path: Path, failure_mode: str):
    """An explicit account-file mode cannot fall through to unrelated inline credentials."""
    def account(space):
        return {"token_v2": "dummy-test-only", "space_id": space, "user_id": "test-user"}

    missing = tmp_path / "missing.json"
    empty = tmp_path / "empty.json"
    malformed = tmp_path / "malformed.json"
    empty.write_text("", encoding="utf-8")
    malformed.write_text("{broken-json", encoding="utf-8")
    inline = json.dumps([account("unrelated-inline")])
    runtime = tmp_path / "runtime.env"
    environ = os.environ.copy()
    for key in ("NOTION_ACCOUNTS", "NOTION_ACCOUNTS_FILE", "PYTHON_DOTENV_DISABLED"):
        environ.pop(key, None)
    if failure_mode == "inherited_missing":
        runtime.write_text("NOTION_ACCOUNTS='" + json.dumps([account("selected")]) + "'\n", encoding="utf-8")
        environ["NOTION_ACCOUNTS_FILE"] = str(missing)
    else:
        path = {
            "missing": str(missing),
            "blank": " ",
            "empty": str(empty),
            "malformed": str(malformed),
        }[failure_mode]
        runtime.write_text("NOTION_ACCOUNTS_FILE='" + path + "'\n", encoding="utf-8")
    environ["NOTION_ACCOUNTS"] = inline
    environ["NOTION2API_ENV_FILE"] = str(runtime)
    result = subprocess.run(
        [sys.executable, "-c", "import app.config; print(app.config.ACCOUNTS[0]['space_id'])"],
        cwd=Path(__file__).resolve().parents[1],
        env=environ,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode != 0, "unusable effective account file cannot use inline fallback"
    assert "unrelated-inline" not in result.stdout

def test_legacy_no_runtime_selector_preserves_inline_fallback(tmp_path: Path):
    """Legacy installations retain inline fallback when no governed file is selected."""
    inline = json.dumps([{"token_v2": "dummy-test-only", "space_id": "legacy-inline", "user_id": "test-user"}])
    environ = os.environ.copy()
    environ.pop("NOTION2API_ENV_FILE", None)
    environ.pop("PYTHON_DOTENV_DISABLED", None)
    repo_root = Path(__file__).resolve().parents[1]
    environ["PYTHONPATH"] = os.pathsep.join(
        item for item in (str(repo_root), environ.get("PYTHONPATH", "")) if item
    )
    environ["NOTION_ACCOUNTS_FILE"] = str(tmp_path / "missing.json")
    environ["NOTION_ACCOUNTS"] = inline
    result = subprocess.run(
        [sys.executable, "-c", "import app.config;print(app.config.ACCOUNTS[0]['space_id'])"],
        cwd=tmp_path,
        env=environ,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, result.stderr[-1000:]
    assert result.stdout.strip().splitlines()[-1] == "legacy-inline"


def test_explicit_effective_account_read_denied_is_controlled(tmp_path: Path):
    """Simulate Windows ACL denial for an effective accounts file, not the dotenv."""
    selected = tmp_path / "selected.json"
    selected.write_text(
        json.dumps([{"token_v2": "dummy-test-only", "space_id": "selected", "user_id": "test-user"}]),
        encoding="utf-8",
    )
    runtime = tmp_path / "governed.env"
    runtime.write_text(f"NOTION_ACCOUNTS_FILE={selected}\n", encoding="utf-8")
    environ = os.environ.copy()
    environ["NOTION2API_ENV_FILE"] = str(runtime)
    environ.pop("NOTION_ACCOUNTS_FILE", None)
    environ["NOTION_ACCOUNTS"] = json.dumps([{"token_v2": "dummy-test-only", "space_id": "inline", "user_id": "test-user"}])
    environ.pop("PYTHON_DOTENV_DISABLED", None)
    script = """import builtins, os
real_open = builtins.open
def deny_account_file(path, *args, **kwargs):
    selected = os.environ.get('NOTION_ACCOUNTS_FILE')
    if selected and os.fspath(path) == selected:
        raise PermissionError('simulated protected accounts ACL denial')
    return real_open(path, *args, **kwargs)
builtins.open = deny_account_file
import app.config
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=Path(__file__).resolve().parents[1],
        env=environ,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode != 0
    assert "ValueError: NOTION_ACCOUNTS_FILE could not be read" in result.stderr
