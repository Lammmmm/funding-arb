@echo off
chcp 65001 >nul
title Funding-Arb OKX Dashboard SSH Tunnel

powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_okx_dashboard.ps1" %*
set "EXIT_CODE=%ERRORLEVEL%"

if not "%EXIT_CODE%"=="0" (
    echo.
    echo [ERROR] Tunnel exited with code %EXIT_CODE%. Press any key to close...
    pause >nul
)
exit /b %EXIT_CODE%
