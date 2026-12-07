#!/usr/bin/env bash
set -euo pipefail

# ==============================================================================
# Champion Local Stop Script (No Docker / No Kubernetes)
# Works from both Git Bash on Windows and Ubuntu WSL2.
# Stops Windows Python services (Champion API, MLflow, Prefect), the WSL2
# keepalive, and WSL2 services (ClickHouse, Redis, Prometheus, Grafana).
#
# Usage:
#   ./stop.sh             Stop all Python and WSL2 services
#   ./stop.sh --keep-wsl  Stop only Windows Python services (leave WSL2 running)
# ==============================================================================

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

WSL_DISTRO="${WSL_DISTRO:-Ubuntu}"
LOG_DIR="$SCRIPT_DIR/logs"
PID_DIR="$LOG_DIR/pids"
KEEP_WSL=0

case "${1:-}" in
  --keep-wsl)
    KEEP_WSL=1
    ;;
  -h|--help|help)
    echo "Usage: $0 [--keep-wsl]"
    exit 0
    ;;
  "")
    ;;
  *)
    echo "Usage: $0 [--keep-wsl]"
    exit 1
    ;;
esac

IS_WSL=0
if grep -qi microsoft /proc/version 2>/dev/null; then
  IS_WSL=1
  ROOT_WIN="$(wslpath -m "$SCRIPT_DIR")"
else
  ROOT_WIN="$(cd "$SCRIPT_DIR" && pwd -W)"
fi

PYTHON_EXE="$SCRIPT_DIR/.venv/Scripts/python.exe"

run_wsl() {
  if [ "$IS_WSL" -eq 1 ]; then
    if [ "$(id -u)" -eq 0 ]; then
      printf '%s\n' "$1" | bash -s
    else
      printf '%s\n' "$1" | sudo bash -s
    fi
  else
    printf '%s\n' "$1" | MSYS_NO_PATHCONV=1 wsl.exe -d "$WSL_DISTRO" -u root -- bash -s
  fi
}

echo "==> Stopping Python services..."
if [ -d "$PID_DIR" ]; then
  for pid_file in "$PID_DIR"/*.pid; do
    [ -e "$pid_file" ] || continue
    name="$(basename "$pid_file" .pid)"
    pid="$(cat "$pid_file")"
    if [ -n "$pid" ] && MSYS_NO_PATHCONV=1 tasklist.exe /FI "PID eq $pid" /NH 2>/dev/null | grep -qE "[[:space:]]${pid}[[:space:]]"; then
      MSYS_NO_PATHCONV=1 taskkill.exe /F /T /PID "$pid" >/dev/null 2>&1 || true
      echo "  [STOPPED] $name (pid $pid)"
    elif [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      echo "  [STOPPED] $name (pid $pid)"
    fi
    rm -f "$pid_file"
  done
fi

# Also stop any Champion/MLflow/Prefect processes launched from this repo's .venv
# without PID files (e.g. started manually in another terminal).
if [ -f "$PYTHON_EXE" ] && command -v powershell.exe >/dev/null 2>&1; then
  ROOT_PS="${ROOT_WIN//\//\\}"
  powershell.exe -NoProfile -NonInteractive -Command "
    \$venv = '$ROOT_PS\.venv';
    Get-CimInstance Win32_Process | Where-Object {
      \$_.CommandLine -and (
        (\$_.CommandLine -like \"*\$venv*\" -and (
          \$_.CommandLine -like '*champion.cli*api*serve*' -or
          \$_.CommandLine -like '*mlflow*server*' -or
          \$_.CommandLine -like '*prefect*server*start*'
        )) -or
        (\$_.CommandLine -like '*uvicorn*champion.api.main:app*')
      )
    } | ForEach-Object {
      Stop-Process -Id \$_.ProcessId -Force -ErrorAction SilentlyContinue
      Write-Output ('  [STOPPED] ' + \$_.Name + ' (pid ' + \$_.ProcessId + ')')
    }
  " 2>/dev/null || true
fi

if [ "$KEEP_WSL" -eq 0 ]; then
  echo "==> Stopping WSL2 services ($WSL_DISTRO: ClickHouse, Redis, Prometheus, Grafana)..."
  run_wsl "
    set +e
    for svc in grafana-server prometheus redis-server clickhouse-server; do
      if service \"\$svc\" status >/dev/null 2>&1; then
        service \"\$svc\" stop >/dev/null 2>&1 && echo \"  [STOPPED] \$svc\" || echo \"  [WARN] failed to stop \$svc\"
      else
        echo \"  [SKIP] \$svc not running\"
      fi
    done
  "
else
  echo "==> Skipping WSL2 services (--keep-wsl set)"
fi

echo "==> Done."
