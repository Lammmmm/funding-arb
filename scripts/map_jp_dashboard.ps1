param(
    [Parameter(Mandatory = $true)]
    [string]$VpsHost,

    [string]$SshUser = "root",
    [int]$SshPort = 22,
    [string]$IdentityFile = "",
    [int]$LocalPort = 8787,
    [int]$RemotePort = 8787,
    [switch]$OpenBrowser
)

$ErrorActionPreference = "Stop"

$sshArgs = @(
    "-N",
    "-o", "ServerAliveInterval=30",
    "-o", "ServerAliveCountMax=3",
    "-o", "ExitOnForwardFailure=yes",
    "-p", "$SshPort",
    "-L", "${LocalPort}:127.0.0.1:${RemotePort}"
)

if ($IdentityFile -ne "") {
    $sshArgs += @("-i", $IdentityFile)
}

$sshArgs += "${SshUser}@${VpsHost}"

$url = "http://127.0.0.1:${LocalPort}/"
Write-Host "Establishing SSH local port forward -> $url ..." -ForegroundColor Cyan
Write-Host "Press Ctrl+C to close the tunnel (VPS background arbitrage tasks will keep running)." -ForegroundColor Yellow

if ($OpenBrowser) {
    Start-Process $url
}

& ssh @sshArgs
