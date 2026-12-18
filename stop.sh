#!/usr/bin/env bash
set -euo pipefail

# ==============================================================================
# Champion Local Stop Script (No Docker / No Kubernetes)
# Works from both Git Bash on Windows and Ubuntu WSL2.
# Stops Windows services (Champion UI, Champion API, MLflow, Prefect, Prefect
# agent), the WSL2 keepalive, and WSL2 services (ClickHouse, Redis, Prometheus,
# Grafana), verifying that every service port is freed.
#
# Usage:
#   ./stop.sh             Stop all local Windows and WSL2 services
#   ./stop.sh --keep-wsl  Stop only Windows services (leave WSL2 running)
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

port_open() {
  local host="$1"
  local port="$2"
  if [ -f "$PYTHON_EXE" ]; then
    "$PYTHON_EXE" -c "import socket, sys; s=socket.socket(); s.settimeout(1.0); rc=s.connect_ex(('$host', $port)); s.close(); sys.exit(0 if rc == 0 else 1)" 2>/dev/null
  else
    return 1
  fi
}

echo "==> Stopping tracked local services (PID files)..."
if [ -d "$PID_DIR" ]; then
  for pid_file in "$PID_DIR"/*.pid; do
    [ -e "$pid_file" ] || continue
    name="$(basename "$pid_file" .pid)"
    # Leave wsl-keepalive alive until after run_wsl stops WSL services if KEEP_WSL=0,
    # or stop it if KEEP_WSL=1? Actually run_wsl opens a transient session, so stopping
    # wsl-keepalive here is safe either way.
    pid="$(tr -d '\r\n ' < "$pid_file")"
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

# Stop any remaining Champion/MLflow/Prefect/Next.js processes launched from this
# repo (or spawned as child workers by venv launchers / Next.js without PID files).
if command -v powershell.exe >/dev/null 2>&1; then
  ROOT_PS="${ROOT_WIN//\//\\}"
  ROOT_FWD="${ROOT_WIN//\\//}"
  MSYS_NO_PATHCONV=1 powershell.exe -NoProfile -NonInteractive -Command "
    \$rootBack = '$ROOT_PS';
    \$rootFwd  = '$ROOT_FWD';
    \$webBack  = '$ROOT_PS\\web';
    \$webFwd   = '$ROOT_FWD/web';
    \$procs = Get-CimInstance Win32_Process | Where-Object {
      \$cmd = \$_.CommandLine;
      \$_.ProcessId -ne \$PID -and \$_.Name -ne 'powershell.exe' -and \$cmd -and (
        \$cmd -like '*champion.cli*api*serve*' -or
        \$cmd -like '*uvicorn*champion.api.main:app*' -or
        \$cmd -like '*mlflow.server.fastapi_app*' -or
        (\$cmd -like '*mlflow*server*' -and (\$cmd -like '*5000*' -or \$cmd -like \"*\$rootBack*\" -or \$cmd -like \"*\$rootFwd*\")) -or
        \$cmd -like '*prefect.server.api.server*' -or
        \$cmd -like '*prefect*server*start*' -or
        \$cmd -like '*prefect*agent*start*' -or
        \$cmd -like \"*\$webBack*\" -or
        \$cmd -like \"*\$webFwd*\"
      )
    };
    foreach (\$p in \$procs) {
      & taskkill.exe /F /T /PID \$p.ProcessId 2>\$null | Out-Null
      Write-Output ('  [STOPPED] ' + \$p.Name + ' (pid ' + \$p.ProcessId + ')')
    }
    # Safety check on app ports in case a worker survived parent termination
    \$portOwners = Get-NetTCPConnection -LocalPort 3001,4200,5000,8000 -State Listen -ErrorAction SilentlyContinue |
      Select-Object -ExpandProperty OwningProcess -Unique;
    foreach (\$pidVal in \$portOwners) {
      if (\$pidVal -and \$pidVal -gt 4) {
        \$proc = Get-CimInstance Win32_Process -Filter \"ProcessId=\$pidVal\" -ErrorAction SilentlyContinue;
        if (\$proc -and (\$proc.Name -eq 'python.exe' -or \$proc.Name -eq 'node.exe')) {
          & taskkill.exe /F /T /PID \$pidVal 2>\$null | Out-Null
          Write-Output ('  [STOPPED] port-owner ' + \$proc.Name + ' (pid ' + \$pidVal + ')')
        }
      }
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
      # Ensure daemon is fully exited if init script returned early
      case \"\$svc\" in
        grafana-server)    pkill -x grafana 2>/dev/null || pkill -f grafana-server 2>/dev/null || true ;;
        prometheus)        pkill -x prometheus 2>/dev/null || true ;;
        redis-server)      pkill -x redis-server 2>/dev/null || true ;;
        clickhouse-server) pkill -x clickhouse-server 2>/dev/null || true ;;
      esac
    done
  "
else
  echo "==> Skipping WSL2 services (--keep-wsl set)"
fi

echo "==> Verifying freed ports..."
check_freed() {
  local label="$1"
  local port="$2"
  for _ in 1 2 3 4 5; do
    if ! port_open "127.0.0.1" "$port"; then
      echo "  [FREE] $label (:$port)"
      return 0
    fi
    sleep 0.5
  done
  echo "  [WARN] $label (:$port) still listening"
  return 0
}

check_freed "Champion UI"  3001
check_freed "Champion API" 8000
check_freed "MLflow"       5000
check_freed "Prefect"      4200
if [ "$KEEP_WSL" -eq 0 ]; then
  check_freed "ClickHouse HTTP"   8123
  check_freed "ClickHouse Native" 9000
  check_freed "Redis"             6379
  check_freed "Prometheus"        9091
  check_freed "Grafana"           3000
fi

echo "==> Done."
