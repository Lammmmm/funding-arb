<#
.SYNOPSIS
    Funding-Arb OKX 套利控制台 — 日本 VPS 本地 SSH 端口转发一键启动脚本
.DESCRIPTION
    将本机 127.0.0.1:<LOCAL_PORT> 安全映射至日本 VPS 127.0.0.1:<REMOTE_PORT>，
    自动完成端口冲突检测、可用隧道复用、服务连通轮询及浏览器自动打开。
#>

param(
    [int]$OverrideLocalPort = 0,
    [switch]$NonInteractive
)

$ErrorActionPreference = "Stop"
[Console]::InputEncoding  = [System.Text.Encoding]::UTF8
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

# ============================================================================
# 1. 顶部默认配置区（可在同目录 .env.local 中覆盖，切勿将真实 Token/密码提交到 Git）
# ============================================================================
$Config = @{
    SSH_CONFIG_ALIAS = "lam-jp-root"   # 优先复用 ~/.ssh/config 别名 (如 lam-jp-root 或 lam-jp-data)
    VPS_HOST         = ""              # 若 SSH_CONFIG_ALIAS 为空，则使用此 IP/域名
    SSH_USER         = "root"
    SSH_PORT         = "22"
    IDENTITY_FILE    = ""              # 可选私钥路径，如 ~/.ssh/id_ed25519_lamjp_data
    LOCAL_PORT       = "8787"
    REMOTE_PORT      = "8787"
    DASHBOARD_TOKEN  = ""              # 可选控制台鉴权 Token（建议仅写在 .env.local 中）
}

# ============================================================================
# 2. 加载同目录 .env.local 覆盖配置（.gitignore 已忽略 .env.*）
# ============================================================================
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$LocalEnvFile = Join-Path $ScriptDir ".env.local"

if (Test-Path $LocalEnvFile) {
    foreach ($rawLine in Get-Content -Path $LocalEnvFile -Encoding UTF8) {
        $line = $rawLine.Trim()
        if ([string]::IsNullOrWhiteSpace($line) -or $line.StartsWith("#")) {
            continue
        }
        $eqIdx = $line.IndexOf("=")
        if ($eqIdx -gt 0) {
            $key = $line.Substring(0, $eqIdx).Trim()
            $val = $line.Substring($eqIdx + 1).Trim()
            if (($val.StartsWith('"') -and $val.EndsWith('"')) -or ($val.StartsWith("'") -and $val.EndsWith("'"))) {
                $val = $val.Substring(1, $val.Length - 2)
            }
            if ($Config.ContainsKey($key)) {
                $Config[$key] = $val
            }
        }
    }
}

if ($OverrideLocalPort -gt 0) {
    $Config["LOCAL_PORT"] = [string]$OverrideLocalPort
}

# ============================================================================
# 辅助函数
# ============================================================================
function Write-Banner([string]$Title, [ConsoleColor]$Color = [ConsoleColor]::Cyan) {
    Write-Host ""
    Write-Host "========================================================================" -ForegroundColor $Color
    Write-Host "  $Title" -ForegroundColor $Color
    Write-Host "========================================================================" -ForegroundColor $Color
}

function Test-TcpPortListening([int]$Port) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $client.BeginConnect("127.0.0.1", $Port, $null, $null)
        $connected = $iar.AsyncWaitHandle.WaitOne(350, $false)
        if ($connected -and $client.Connected) {
            $client.EndConnect($iar)
            return $true
        }
        return $false
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

function Test-DashboardStatusOk([int]$Port, [string]$Token) {
    $statusUrl = "http://127.0.0.1:$Port/api/status"
    $headers = @{}
    if (-not [string]::IsNullOrWhiteSpace($Token)) {
        $headers["Authorization"] = "Bearer $Token"
        $headers["X-Dashboard-Token"] = $Token
        $statusUrl = "${statusUrl}?token=$([uri]::EscapeDataString($Token))"
    }
    try {
        $resp = Invoke-WebRequest -Uri $statusUrl -Headers $headers -Method Get -TimeoutSec 2 -UseBasicParsing
        return ($resp.StatusCode -eq 200)
    } catch {
        return $false
    }
}

function Find-NextFreeLocalPort([int]$StartPort) {
    for ($p = $StartPort + 1; $p -le ($StartPort + 50); $p++) {
        if (-not (Test-TcpPortListening -Port $p)) {
            return $p
        }
    }
    return ($StartPort + 100)
}

function Get-PortOwnerSummary([int]$Port) {
    try {
        $conn = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($null -ne $conn) {
            $proc = Get-Process -Id $conn.OwningProcess -ErrorAction SilentlyContinue
            if ($null -ne $proc) {
                return "$($proc.ProcessName) (PID: $($conn.OwningProcess))"
            }
            return "PID: $($conn.OwningProcess)"
        }
    } catch {}
    return "未知进程"
}

function Build-DashboardUrl([int]$Port, [string]$Token) {
    $baseUrl = "http://127.0.0.1:$Port/"
    if (-not [string]::IsNullOrWhiteSpace($Token)) {
        return "${baseUrl}?token=$([uri]::EscapeDataString($Token))"
    }
    return $baseUrl
}

function Format-DisplayUrl([int]$Port, [string]$Token) {
    if (-not [string]::IsNullOrWhiteSpace($Token)) {
        return "http://127.0.0.1:$Port/?token=****** (已自动附带本地 .env.local 中的 DASHBOARD_TOKEN)"
    }
    return "http://127.0.0.1:$Port/"
}

# ============================================================================
# 3. 校验 ssh 客户端与连接目标
# ============================================================================
Write-Banner "Funding-Arb OKX 套利控制台 — 日本 VPS 安全隧道启动器"

$sshCmd = Get-Command "ssh.exe" -ErrorAction SilentlyContinue
if ($null -eq $sshCmd) {
    Write-Host "[错误] 未找到 Windows OpenSSH 客户端 (ssh.exe)，请在系统「可选功能」中启用 OpenSSH 客户端。" -ForegroundColor Red
    exit 1
}

$alias        = $Config["SSH_CONFIG_ALIAS"].Trim()
$vpsHost      = $Config["VPS_HOST"].Trim()
$sshUser      = $Config["SSH_USER"].Trim()
$sshPort      = [int]$Config["SSH_PORT"]
$identityFile = $Config["IDENTITY_FILE"].Trim()
$localPort    = [int]$Config["LOCAL_PORT"]
$remotePort   = [int]$Config["REMOTE_PORT"]
$token        = $Config["DASHBOARD_TOKEN"].Trim()

if ([string]::IsNullOrWhiteSpace($alias) -and [string]::IsNullOrWhiteSpace($vpsHost)) {
    Write-Host "[错误] 请在 .env.local 或脚本顶部设置 SSH_CONFIG_ALIAS (如 lam-jp-root) 或 VPS_HOST！" -ForegroundColor Red
    exit 1
}

# ============================================================================
# 4. 启动前检查本地端口是否已被占用（防呆复用 / 冲突自动切换）
# ============================================================================
if (Test-TcpPortListening -Port $localPort) {
    Write-Host "[检测] 本地端口 127.0.0.1:$localPort 处于监听状态，正在探测是否为已连通的 Funding-Arb 隧道..." -ForegroundColor Yellow

    if (Test-DashboardStatusOk -Port $localPort -Token $token) {
        $openUrl = Build-DashboardUrl -Port $localPort -Token $token
        $dispUrl = Format-DisplayUrl -Port $localPort -Token $token
        Write-Host "[复用] 检测到已有可用的 Funding-Arb 隧道（/api/status 返回 200），无需重复建立连接！" -ForegroundColor Green
        Write-Host "[打开] 正在默认浏览器打开控制台: $dispUrl" -ForegroundColor Cyan
        Start-Process $openUrl | Out-Null
        if (-not $NonInteractive) {
            Start-Sleep -Seconds 2
        }
        exit 0
    }

    $owner = Get-PortOwnerSummary -Port $localPort
    $suggestedPort = Find-NextFreeLocalPort -StartPort $localPort
    Write-Host ""
    Write-Host "[警告] 本地端口 $localPort 已被其他进程占用 [$owner]，或旧隧道未正常响应 /api/status。" -ForegroundColor Yellow

    if ($NonInteractive) {
        $localPort = $suggestedPort
        Write-Host "[自动切换] 已切换备用本地端口: $localPort" -ForegroundColor Cyan
    } else {
        $choice = Read-Host "直接按 [Enter] 自动切换至备用空闲端口 [$suggestedPort]，输入其他端口号，或输入 [Q] 退出"
        $choice = $choice.Trim()
        if ($choice -match "^[Qq]$") {
            Write-Host "已取消启动。" -ForegroundColor Gray
            exit 0
        } elseif ([string]::IsNullOrWhiteSpace($choice)) {
            $localPort = $suggestedPort
        } elseif ($choice -match "^\d+$" -and [int]$choice -ge 1024 -and [int]$choice -le 65535) {
            $localPort = [int]$choice
            if (Test-TcpPortListening -Port $localPort) {
                Write-Host "[错误] 您输入的端口 $localPort 同样已被占用，请重试。" -ForegroundColor Red
                exit 1
            }
        } else {
            Write-Host "[错误] 无效的端口输入: $choice" -ForegroundColor Red
            exit 1
        }
    }
}

# ============================================================================
# 5. 组装 SSH 本地端口转发命令参数
# ============================================================================
$sshArgs = @(
    "-N",
    "-o", "ServerAliveInterval=30",
    "-o", "ServerAliveCountMax=3",
    "-o", "ExitOnForwardFailure=yes",
    "-L", "127.0.0.1:${localPort}:127.0.0.1:${remotePort}"
)

if (-not [string]::IsNullOrWhiteSpace($alias)) {
    $targetDisplay = "~/.ssh/config 别名 [$alias]"
    $sshArgs += $alias
} else {
    if ($sshPort -ne 22) {
        $sshArgs += @("-p", [string]$sshPort)
    }
    if (-not [string]::IsNullOrWhiteSpace($identityFile)) {
        $expandedKey = $identityFile -replace "^~", $HOME
        if (-not (Test-Path $expandedKey)) {
            Write-Host "[错误] 指定的私钥文件不存在: $expandedKey" -ForegroundColor Red
            exit 1
        }
        $sshArgs += @("-i", $expandedKey)
    }
    $targetSpec = if ([string]::IsNullOrWhiteSpace($sshUser)) { $vpsHost } else { "${sshUser}@${vpsHost}" }
    $targetDisplay = "$targetSpec (Port $sshPort)"
    $sshArgs += $targetSpec
}

Write-Host "[连接] 目标主机 : $targetDisplay" -ForegroundColor White
Write-Host "[映射] 端口转发 : 本地 127.0.0.1:$localPort  ==>  日本 VPS 127.0.0.1:$remotePort" -ForegroundColor White
Write-Host "[启动] 正在建立加密 SSH 隧道，请稍候..." -ForegroundColor Cyan

# ============================================================================
# 6. 启动 SSH 进程并轮询检测连通后自动打开浏览器
# ============================================================================
$sshProc = Start-Process -FilePath $sshCmd.Source -ArgumentList $sshArgs -NoNewWindow -PassThru

try {
    $maxWaitMs = 15000
    $stepMs    = 400
    $elapsedMs = 0
    $portReady = $false
    $apiReady  = $false

    while ($elapsedMs -lt $maxWaitMs) {
        if ($sshProc.HasExited) {
            Write-Host ""
            Write-Host "[失败] SSH 进程已退出 (退出码: $($sshProc.ExitCode))，隧道建立失败！" -ForegroundColor Red
            Write-Host "常见排查建议：" -ForegroundColor Yellow
            Write-Host "  1. 先在终端手动执行一次: ssh $($sshArgs[-1])  确认是否需要输入 yes 接受首次 Host Key 或私钥密码；" -ForegroundColor Gray
            Write-Host "  2. 检查 .env.local 中的 SSH_CONFIG_ALIAS (当前: $alias) 是否为正确的 VPS 别名；" -ForegroundColor Gray
            Write-Host "  3. 检查私钥文件权限是否过宽（仅当前用户可读）。" -ForegroundColor Gray
            exit $sshProc.ExitCode
        }

        if (Test-TcpPortListening -Port $localPort) {
            $portReady = $true
            if (Test-DashboardStatusOk -Port $localPort -Token $token) {
                $apiReady = $true
                break
            }
            # 若本地转发端口已通且已等待超过 3 秒，也允许打开浏览器查看详情/输入 Token
            if ($elapsedMs -ge 3200) {
                break
            }
        }

        Start-Sleep -Milliseconds $stepMs
        $elapsedMs += $stepMs
    }

    if (-not $portReady) {
        Write-Host "[超时] 等待 15 秒后本地端口 127.0.0.1:$localPort 仍未就绪，正在中止隧道..." -ForegroundColor Red
        exit 1
    }

    $openUrl = Build-DashboardUrl -Port $localPort -Token $token
    $dispUrl = Format-DisplayUrl -Port $localPort -Token $token

    Write-Banner "隧道已建立，关闭此窗口仅断开本地映射，不会影响日本 VPS 后台套利任务继续运行" ([ConsoleColor]::Green)
    Write-Host "  控制台地址 : $dispUrl" -ForegroundColor Cyan

    if ($apiReady) {
        Write-Host "  后端状态   : 日本 VPS funding-arb.service 响应正常 (HTTP 200 OK)" -ForegroundColor Green
    } else {
        Write-Host "  后端提示   : SSH 隧道已连通，但 /api/status 暂未返回 200。" -ForegroundColor Yellow
        Write-Host "               - 若服务端开启了 DASHBOARD_TOKEN，请在打开的网页中输入 Token 或写入本地 .env.local；" -ForegroundColor Gray
        Write-Host "               - 若网页无法加载，请登录 VPS 检查: sudo systemctl status funding-arb" -ForegroundColor Gray
    }

    Write-Host "  退出方式   : 按 Ctrl+C 或直接关闭此窗口即可断开本地映射" -ForegroundColor Gray
    Write-Host ""

    Start-Process $openUrl | Out-Null

    # 持续阻塞保持隧道存活，直至用户按 Ctrl+C 或远端连接断开
    $sshProc.WaitForExit()
    if ($sshProc.ExitCode -ne 0) {
        Write-Host ""
        Write-Host "[断开] SSH 隧道连接已断开 (退出码: $($sshProc.ExitCode))。日本 VPS 后台任务仍在独立运行。" -ForegroundColor Yellow
        exit $sshProc.ExitCode
    }
} finally {
    if ($null -ne $sshProc -and -not $sshProc.HasExited) {
        Stop-Process -Id $sshProc.Id -Force -ErrorAction SilentlyContinue
    }
}
