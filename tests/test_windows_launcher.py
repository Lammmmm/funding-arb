"""Exercise the launcher's listener identity check with Windows PowerShell 5.1."""

from pathlib import Path
import shutil
import subprocess

import pytest


@pytest.mark.skipif(not shutil.which("powershell.exe"), reason="Windows PowerShell required")
def test_launcher_checks_ssh_process_before_using_token() -> None:
    root = Path(__file__).resolve().parents[1]
    # Load only the function definition. The test uses no tunnel, token, or network listener.
    check = r"""
    $ErrorActionPreference = 'Stop'
    $tokens = $errors = $null
    $ast = [Management.Automation.Language.Parser]::ParseFile(
        (Resolve-Path start_okx_dashboard.ps1).Path, [ref]$tokens, [ref]$errors)
    if ($errors.Count) { throw $errors[0] }
    $guard = $ast.Find({param($n) $n -is [Management.Automation.Language.FunctionDefinitionAst] -and
        $n.Name -eq 'Test-OwnedSshListener'}, $true)
    . ([scriptblock]::Create($guard.Extent.Text))
    function Get-NetTCPConnection($LocalAddress, $LocalPort, $State, $ErrorAction) {
        if ($LocalAddress -ne '127.0.0.1' -or $LocalPort -ne 8787 -or $State -ne 'Listen') {
            throw 'Unexpected listener lookup'
        }
        if ($listenerOwner) { [pscustomobject]@{OwningProcess=$listenerOwner} }
    }
    $process = Get-Process -Id $PID
    $listenerOwner = $null
    if (Test-OwnedSshListener 8787 $process) { throw 'Missing listener accepted' }
    $listenerOwner = $PID + 1
    if (Test-OwnedSshListener 8787 $process) { throw 'Different process accepted' }
    $listenerOwner = $PID
    if (-not (Test-OwnedSshListener 8787 $process)) { throw 'Owned listener rejected' }
    $probes = @($ast.FindAll({param($n) $n -is [Management.Automation.Language.CommandAst] -and
        $n.GetCommandName() -eq 'Test-DashboardStatusOk'}, $true))
    if ($probes.Count -ne 1) { throw 'Unexpected status probe in launcher' }
    $node = $probes[0]
    while ($node -and $node -isnot [Management.Automation.Language.StatementBlockAst]) {
        $node = $node.Parent
    }
    if ($node.Parent.Clauses[0].Item1.Extent.Text -notlike 'Test-OwnedSshListener *') {
        throw 'Status probe must be inside the SSH ownership guard'
    }
    """
    subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", check],
        cwd=root, check=True, timeout=20,
    )
