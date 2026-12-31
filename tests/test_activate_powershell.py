# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Tests for the Windows PowerShell development setup script."""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

PWSH = shutil.which("pwsh")
pytestmark = pytest.mark.skipif(PWSH is None, reason="PowerShell is not installed")

BOOTSTRAP = r"""
function Get-Command {
    param($Name)
    if ($Name -in @('python', 'pip', 'node', 'npm', 'changie', 'uv')) {
        return @{ Path = $PSHOME + [IO.Path]::DirectorySeparatorChar + $Name }
    }
    throw "Unexpected command lookup: $Name"
}
function pip {
    $global:LASTEXITCODE = 0
}
function uv {
    if ($args.Count -ne 5 -or $args[0] -ne 'sync' -or
        $args[1] -ne '--directory' -or $args[2] -cne $env:TEST_REPO -or
        $args[3] -ne '--python' -or $args[4] -ne '3.11') {
        throw "Unexpected uv arguments: $args"
    }
    Write-Output "SYNC_ENV=$env:UV_PROJECT_ENVIRONMENT"
    $global:LASTEXITCODE = [int]$env:TEST_UV_EXIT_CODE
}
try {
    & (Join-Path $env:TEST_REPO 'activate.ps1')
}
finally {
    $restored = if (Test-Path Env:UV_PROJECT_ENVIRONMENT) { $env:UV_PROJECT_ENVIRONMENT } else { '<unset>' }
    Write-Output "AFTER_ENV=$restored"
}
Write-Output "VIRTUAL_ENV=$env:VIRTUAL_ENV"
if (Test-Path function:global:deactivate) { Write-Output 'deactivate defined' }
"""

SUCCESSFUL_ACTIVATION = (
    "Write-Output 'repository activation ran'; $env:VIRTUAL_ENV = 'test-venv'; function global:deactivate {}"
)


def _run_bootstrap(
    tmp_path: Path, activation: str | None, sync_exit_code: int, *, use_repo_cwd: bool = False, **extra_env: str
) -> tuple[Path, subprocess.CompletedProcess[str]]:
    repo = tmp_path.resolve() / "repo [checkout]"
    activation_script = repo / ".venv" / "Scripts" / "activate.ps1"
    activation_script.parent.mkdir(parents=True)
    if activation is not None:
        activation_script.write_text(f"{activation}\n", encoding="utf-8")
    shutil.copyfile(Path(__file__).resolve().parents[1] / "activate.ps1", repo / "activate.ps1")
    harness = tmp_path / "run.ps1"
    harness.write_text(BOOTSTRAP, encoding="utf-8")
    env = {k: v for k, v in os.environ.items() if k != "UV_PROJECT_ENVIRONMENT"}
    env.update(TEST_REPO=str(repo), TEST_UV_EXIT_CODE=str(sync_exit_code), **extra_env)

    completed = subprocess.run(
        [PWSH, "-NoLogo", "-NoProfile", "-NonInteractive", "-File", str(harness)],
        cwd=repo if use_repo_cwd else tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    return repo, completed


@pytest.mark.parametrize(
    ("use_repo_cwd", "sync_exit_code", "activation", "expected_error"),
    [
        (True, 0, SUCCESSFUL_ACTIVATION, None),
        (False, 0, SUCCESSFUL_ACTIVATION, None),
        (False, 17, SUCCESSFUL_ACTIVATION, "uv sync failed with exit code 17."),
        (False, 0, None, "Virtual environment activation script not found:"),
        (False, 0, "Write-Error 'activation failed'", "activation failed"),
        (False, 0, "exit 23", "Virtual environment activation failed with exit code 23."),
    ],
)
def test_activation_uses_script_repository(
    tmp_path: Path, use_repo_cwd: bool, sync_exit_code: int, activation: str | None, expected_error: str | None
) -> None:
    """Verify repository selection and prevent activation after setup failures."""
    _, completed = _run_bootstrap(tmp_path, activation, sync_exit_code, use_repo_cwd=use_repo_cwd)

    if expected_error is None:
        assert completed.returncode == 0, completed.stderr
        assert "repository activation ran" in completed.stdout
        assert "VIRTUAL_ENV=test-venv" in completed.stdout
        assert "deactivate defined" in completed.stdout
    else:
        assert completed.returncode != 0
        assert expected_error in completed.stderr
        assert "repository activation ran" not in completed.stdout
        assert "venv activated" not in completed.stdout


@pytest.mark.parametrize("original_environment", [None, ".custom-venv"])
@pytest.mark.parametrize("sync_exit_code", [0, 17])
def test_sync_uses_repository_venv_and_restores_uv_project_environment(
    tmp_path: Path, original_environment: str | None, sync_exit_code: int
) -> None:
    """Pin uv to the checkout .venv and restore the caller's UV_PROJECT_ENVIRONMENT."""
    extra_env = {} if original_environment is None else {"UV_PROJECT_ENVIRONMENT": original_environment}
    repo, completed = _run_bootstrap(tmp_path, SUCCESSFUL_ACTIVATION, sync_exit_code, **extra_env)

    assert f"SYNC_ENV={repo / '.venv'}" in completed.stdout
    assert f"AFTER_ENV={original_environment or '<unset>'}" in completed.stdout
    if sync_exit_code == 0:
        assert completed.returncode == 0, completed.stderr
        assert "repository activation ran" in completed.stdout
    else:
        assert completed.returncode != 0
        assert "repository activation ran" not in completed.stdout
