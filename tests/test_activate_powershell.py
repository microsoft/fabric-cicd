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
    $global:LASTEXITCODE = [int]$env:TEST_UV_EXIT_CODE
}
& (Join-Path $env:TEST_REPO 'activate.ps1')
Write-Output "VIRTUAL_ENV=$env:VIRTUAL_ENV"
if (Test-Path function:global:deactivate) { Write-Output 'deactivate defined' }
"""

SUCCESSFUL_ACTIVATION = (
    "Write-Output 'repository activation ran'; $env:VIRTUAL_ENV = 'test-venv'; function global:deactivate {}"
)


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
    repo = tmp_path.resolve() / "repo [checkout]"
    activation_script = repo / ".venv" / "Scripts" / "activate.ps1"
    activation_script.parent.mkdir(parents=True)
    if activation is not None:
        activation_script.write_text(f"{activation}\n", encoding="utf-8")
    shutil.copyfile(Path(__file__).resolve().parents[1] / "activate.ps1", repo / "activate.ps1")
    harness = tmp_path / "run.ps1"
    harness.write_text(BOOTSTRAP, encoding="utf-8")

    completed = subprocess.run(
        [PWSH, "-NoLogo", "-NoProfile", "-NonInteractive", "-File", str(harness)],
        cwd=repo if use_repo_cwd else tmp_path,
        env={**os.environ, "TEST_REPO": str(repo), "TEST_UV_EXIT_CODE": str(sync_exit_code)},
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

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
