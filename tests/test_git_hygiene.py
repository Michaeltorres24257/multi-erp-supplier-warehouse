"""Git clean filter, pre-commit secret check, and repo-wide secret scan.

Phase 7.3 / ADR-031: the workspace host and warehouse path stay in the
local PBIP files and must not be committed. The fake values below are
built from pieces so this file does not contain a contiguous host,
warehouse id, or token. The pre-commit check scans every staged addition,
including this test, when the change is committed. The repo scan (phase
8.3) reads every tracked file, including this one.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
_CLEAN = _REPO / "scripts" / "dbhost_clean.sh"
_CHECK = _REPO / "scripts" / "check_no_secrets.sh"
_SCAN = _REPO / "scripts" / "scan_repo_for_secrets.sh"


def _workspace_host() -> str:
    """Fake host: dbc-, eight hex digits, a dash, four hex digits, the domain."""
    return "dbc-" + ("0" * 8) + "-" + ("0" * 4) + ".cloud.databricks.com"


def _warehouse_path() -> str:
    """Fake SQL warehouse HTTP path. The id is sixteen hex zeros."""
    return "/sql/1.0/warehouses/" + ("0" * 16)


def _access_token() -> str:
    """Fake Databricks token: the dapi prefix plus 32 hex digits."""
    return "dapi" + ("a" * 32)


def _git_env() -> dict[str, str]:
    """Copy the environment without a parent Git directory.

    GIT_DIR or GIT_WORK_TREE inherited from the suite would make the
    temporary repository's git commands read this project instead.
    """
    env = os.environ.copy()
    env.pop("GIT_DIR", None)
    env.pop("GIT_WORK_TREE", None)
    return env


def _run_clean(data: bytes) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [_CLEAN],
        input=data,
        capture_output=True,
        check=False,
    )


def test_dbhost_clean_replaces_host_and_warehouse_only() -> None:
    """Placeholders replace the host and warehouse id; every other byte stays.

    Expected output is the sample with only those two substitutions. The
    sample has no trailing newline, so an added newline would fail the
    comparison. A second pass must be identical: Git runs the clean filter
    again on content that is already clean.
    """
    host = _workspace_host()
    warehouse = _warehouse_path()
    lines = [
        "expression DatabricksHost =",
        (
            f'    "{host}" meta [IsParameterQuery=true, Type="Text", '
            "IsParameterQueryRequired=true]"
        ),
        "",
        "expression DatabricksHttpPath =",
        (
            f'    "{warehouse}" meta [IsParameterQuery=true, Type="Text", '
            "IsParameterQueryRequired=true]"
        ),
        "",
        'expression ReportTitle = "Supplier scorecard"',
        'expression Note = "keep this line, including trailing spaces"  ',
    ]
    sample = "\n".join(lines).encode("utf-8")
    assert not sample.endswith(b"\n")

    expected = sample.replace(host.encode("utf-8"), b"<workspace-host>").replace(
        warehouse.encode("utf-8"),
        b"/sql/1.0/warehouses/<warehouse-id>",
    )

    first = _run_clean(sample)
    assert first.returncode == 0
    assert first.stderr == b""
    assert first.stdout == expected

    second = _run_clean(first.stdout)
    assert second.returncode == 0
    assert second.stderr == b""
    assert second.stdout == expected


def _init_repo(path: Path) -> None:
    env = _git_env()
    subprocess.run(
        ["git", "init", "-q", "-b", "main"],
        cwd=path,
        env=env,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.email", "dev@example.com"],
        cwd=path,
        env=env,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Dev"],
        cwd=path,
        env=env,
        check=True,
        capture_output=True,
    )
    # A global autocrlf would rewrite the staged bytes and hide a filter bug.
    subprocess.run(
        ["git", "config", "core.autocrlf", "false"],
        cwd=path,
        env=env,
        check=True,
        capture_output=True,
    )


def _stage(repo: Path, relative: str, content: str) -> subprocess.CompletedProcess[bytes]:
    path = repo / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content.encode("utf-8"))
    env = _git_env()
    subprocess.run(
        ["git", "add", "--", relative],
        cwd=repo,
        env=env,
        check=True,
        capture_output=True,
    )
    return subprocess.run(
        [_CHECK],
        cwd=repo,
        env=env,
        capture_output=True,
        check=False,
    )


def _assert_secret_not_printed(
    result: subprocess.CompletedProcess[bytes], secret: str
) -> None:
    leaked = secret.encode("utf-8") in result.stdout + result.stderr
    assert leaked is False
    assert result.stdout == b""


def test_check_no_secrets_fails_on_staged_host(tmp_path: Path) -> None:
    """A staged fake workspace host fails the check and is not echoed."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_repo(repo)
    host = _workspace_host()
    relative = "powerbi/lakeview_scorecard/expressions.tmdl"
    result = _stage(
        repo,
        relative,
        f'expression DatabricksHost = "{host}"\n',
    )
    _assert_secret_not_printed(result, host)
    assert result.returncode != 0
    assert b"workspace-host" in result.stderr
    assert relative.encode("utf-8") in result.stderr


def test_check_no_secrets_fails_on_staged_token(tmp_path: Path) -> None:
    """A staged fake Databricks token fails the check and is not echoed."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_repo(repo)
    token = _access_token()
    relative = "powerbi/lakeview_scorecard/connection.json"
    result = _stage(repo, relative, '{"token": "' + token + '"}\n')
    _assert_secret_not_printed(result, token)
    assert result.returncode != 0
    assert b"databricks-token" in result.stderr
    assert relative.encode("utf-8") in result.stderr


def test_check_no_secrets_fails_on_staged_warehouse(tmp_path: Path) -> None:
    """A staged fake warehouse path fails the check and is not echoed."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_repo(repo)
    warehouse = _warehouse_path()
    relative = "powerbi/lakeview_scorecard/expressions.tmdl"
    result = _stage(
        repo,
        relative,
        f'expression DatabricksHttpPath = "{warehouse}"\n',
    )
    _assert_secret_not_printed(result, warehouse)
    assert result.returncode != 0
    assert b"warehouse-id" in result.stderr
    assert relative.encode("utf-8") in result.stderr


def test_check_no_secrets_passes_on_staged_placeholders(tmp_path: Path) -> None:
    """Placeholders are what the clean filter writes, so they must commit."""
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_repo(repo)
    content = (
        'expression DatabricksHost = "<workspace-host>"\n'
        'expression DatabricksHttpPath = "/sql/1.0/warehouses/<warehouse-id>"\n'
        'expression ReportTitle = "Supplier scorecard"\n'
    )
    result = _stage(
        repo,
        "powerbi/lakeview_scorecard/expressions.tmdl",
        content,
    )
    assert result.returncode == 0
    assert result.stdout == b""
    assert result.stderr == b""


def test_scan_repo_for_secrets_passes_on_current_tree() -> None:
    """The tracked tree has no workspace host, warehouse id, or token.

    A finding prints the file and the pattern name, so empty output means
    nothing matched.
    """
    result = subprocess.run(
        [_SCAN],
        cwd=_REPO,
        env=_git_env(),
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0
    assert result.stdout == b""
    assert result.stderr == b""


def test_scan_repo_for_secrets_fails_on_temporary_host(tmp_path: Path) -> None:
    """A tracked temporary file with a fake host fails and is not echoed.

    The scan reads git ls-files, so the file is staged in a throwaway
    repository. The real tree stays untouched.
    """
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_repo(repo)
    host = _workspace_host()
    relative = "temp_host.txt"
    (repo / relative).write_bytes(f"workspace = {host}\n".encode("utf-8"))
    env = _git_env()
    subprocess.run(
        ["git", "add", "--", relative],
        cwd=repo,
        env=env,
        check=True,
        capture_output=True,
    )
    result = subprocess.run(
        [_SCAN],
        cwd=repo,
        env=env,
        capture_output=True,
        check=False,
    )
    _assert_secret_not_printed(result, host)
    assert result.returncode == 1
    assert result.stderr == f"scan_repo_for_secrets: {relative}: workspace-host\n".encode()
