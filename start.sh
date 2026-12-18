#!/usr/bin/env bash
set -euo pipefail

# ==============================================================================
# Champion Local Startup Script (No Docker / No Kubernetes)
# Works from both Git Bash on Windows and Ubuntu WSL2.
# Usage:
#   ./start.sh          Start all services and initialize DB/user if needed
#   ./start.sh status   Check health of all local services
#   ./start.sh stop     Stop local Windows services (UI, API, MLflow, Prefect)
# ==============================================================================

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

WSL_DISTRO="${WSL_DISTRO:-Ubuntu}"
LOG_DIR="$SCRIPT_DIR/logs"
PID_DIR="$LOG_DIR/pids"
mkdir -p "$LOG_DIR" "$PID_DIR" "$SCRIPT_DIR/mlruns/artifacts" "$SCRIPT_DIR/data"

IS_WSL=0
if grep -qi microsoft /proc/version 2>/dev/null; then
  IS_WSL=1
  ROOT_WIN="$(wslpath -m "$SCRIPT_DIR")"
  ROOT_WSL="$SCRIPT_DIR"
else
  ROOT_WIN="$(cd "$SCRIPT_DIR" && pwd -W)"
  # Convert D:/champion -> /mnt/d/champion
  DRIVE_LETTER="$(printf '%s' "$ROOT_WIN" | cut -d':' -f1 | tr '[:upper:]' '[:lower:]')"
  REL_PATH="$(printf '%s' "$ROOT_WIN" | cut -d':' -f2- | tr '\\' '/')"
  ROOT_WSL="/mnt/${DRIVE_LETTER}${REL_PATH}"
fi

PYTHON_EXE="$SCRIPT_DIR/.venv/Scripts/python.exe"
MLFLOW_EXE="$SCRIPT_DIR/.venv/Scripts/mlflow.exe"
PREFECT_EXE="$SCRIPT_DIR/.venv/Scripts/prefect.exe"
PIP_EXE="$SCRIPT_DIR/.venv/Scripts/pip.exe"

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
  "$PYTHON_EXE" -c "import socket, sys; s=socket.socket(); s.settimeout(1.5); rc=s.connect_ex(('$host', $port)); s.close(); sys.exit(0 if rc == 0 else 1)" 2>/dev/null
}

http_ok() {
  local url="$1"
  "$PYTHON_EXE" -c "import urllib.request, sys; r=urllib.request.urlopen('$url', timeout=2); sys.exit(0 if r.status == 200 else 1)" 2>/dev/null
}

wait_http() {
  local name="$1"
  local url="$2"
  local attempts="${3:-45}"
  for _ in $(seq 1 "$attempts"); do
    if http_ok "$url"; then
      echo "  [OK] $name ($url)"
      return 0
    fi
    sleep 1
  done
  echo "  [FAIL] $name did not respond at $url"
  return 1
}

ensure_venv() {
  if [ ! -f "$PYTHON_EXE" ]; then
    echo "==> Creating Python 3.12 virtual environment in .venv..."
    if command -v py >/dev/null 2>&1; then
      py -3.12 -m venv "$SCRIPT_DIR/.venv"
    else
      python -m venv "$SCRIPT_DIR/.venv"
    fi
    "$PYTHON_EXE" -m pip install --upgrade pip poetry
    "$SCRIPT_DIR/.venv/Scripts/poetry.exe" config virtualenvs.in-project true --local
    "$SCRIPT_DIR/.venv/Scripts/poetry.exe" install --no-interaction
    "$PIP_EXE" install "bcrypt==4.0.1"
  fi
}

ensure_env() {
  if [ ! -f "$SCRIPT_DIR/.env" ]; then
    echo "==> Creating default .env..."
    cat > "$SCRIPT_DIR/.env" <<'ENVEOF'
# Local non-Docker / non-Kubernetes development configuration
ENVIRONMENT=dev
LOG_LEVEL=INFO
LOG_FORMAT=console

# Local file storage & MLflow / Prefect
DATA_DIR=./data
MLFLOW_TRACKING_URI=http://127.0.0.1:5000
PREFECT_API_URL=http://127.0.0.1:4200/api

# API Server
CHAMPION_HOST=127.0.0.1
CHAMPION_PORT=8000
CHAMPION_JWT_EXPIRATION_MINUTES=60

# Local ClickHouse (WSL2)
CHAMPION_CLICKHOUSE_HOST=localhost
CHAMPION_CLICKHOUSE_PORT=8123
CHAMPION_CLICKHOUSE_USER=default
CHAMPION_CLICKHOUSE_PASSWORD=
CHAMPION_CLICKHOUSE_DATABASE=champion

# Local Redis (WSL2)
CHAMPION_REDIS_HOST=localhost
CHAMPION_REDIS_PORT=6379
ENVEOF
    # Generate a fresh JWT signing key per machine instead of committing one
    local jwt_key
    jwt_key="$("$PYTHON_EXE" -c 'import secrets; print(secrets.token_urlsafe(48))' | tr -d '\r')"
    echo "CHAMPION_JWT_SECRET_KEY=${jwt_key}" >> "$SCRIPT_DIR/.env"
  fi
}

spawn_detached() {
  local log_win="$1"
  local cwd_win="$2"
  shift 2
  "$PYTHON_EXE" -c "
import subprocess, sys
log_path, cwd = sys.argv[1], sys.argv[2]
cmd = sys.argv[3:]
f = open(log_path, 'wb')
flags = subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
try:
    p = subprocess.Popen(cmd, cwd=cwd, stdin=subprocess.DEVNULL, stdout=f, stderr=subprocess.STDOUT, creationflags=flags | subprocess.CREATE_BREAKAWAY_FROM_JOB, close_fds=True)
except OSError:
    p = subprocess.Popen(cmd, cwd=cwd, stdin=subprocess.DEVNULL, stdout=f, stderr=subprocess.STDOUT, creationflags=flags, close_fds=True)
print(p.pid)
" "$log_win" "$cwd_win" "$@"
}

win_pid_alive() {
  local pid="$1"
  [ -n "$pid" ] && MSYS_NO_PATHCONV=1 tasklist.exe /FI "PID eq $pid" /NH 2>/dev/null | grep -qE "[[:space:]]${pid}[[:space:]]"
}

kill_win_pid() {
  local pid="$1"
  [ -n "$pid" ] && MSYS_NO_PATHCONV=1 taskkill.exe /F /T /PID "$pid" >/dev/null 2>&1 || true
}

start_wsl_services() {
  echo "==> Starting WSL2 services ($WSL_DISTRO: ClickHouse, Redis, Prometheus, Grafana)..."
  if [ "$IS_WSL" -eq 0 ]; then
    local keepalive_pid_file="$PID_DIR/wsl-keepalive.pid"
    if [ -f "$keepalive_pid_file" ] && win_pid_alive "$(cat "$keepalive_pid_file")"; then
      :
    else
      spawn_detached "$ROOT_WIN/logs/wsl-keepalive.log" "$ROOT_WIN" wsl.exe -d "$WSL_DISTRO" -u root -- bash -c "exec sleep infinity" > "$keepalive_pid_file"
    fi
  fi

  run_wsl "
    set -e
    for svc in clickhouse-server redis-server prometheus grafana-server; do
      if service \"\$svc\" status >/dev/null 2>&1; then
        echo \"  [SKIP] \$svc already running\"
      else
        echo \"  [START] \$svc\"
        service \"\$svc\" start >/dev/null 2>&1 || service \"\$svc\" restart
      fi
    done
  "
}

init_clickhouse() {
  echo "==> Initializing ClickHouse schemas and demo user..."
  run_wsl "
    for i in \$(seq 1 30); do
      if clickhouse-client --query 'SELECT 1' >/dev/null 2>&1; then
        break
      fi
      sleep 1
    done
    clickhouse-client --multiquery < '$ROOT_WSL/warehouse/clickhouse/init/02_create_tables.sql'
  "
  # DEMO_PASSWORD comes from your environment; if unset, init_demo_user.py
  # generates a random one and prints it once (ENV=dev).
  # The venv uses the Windows interpreter even when this script is running
  # inside WSL. Pass it a Windows path; otherwise Python converts /mnt/d/...
  # into the invalid Windows path D:\mnt\d\....
  ENV=dev \
  DEMO_PASSWORD="${DEMO_PASSWORD:-}" \
  CHAMPION_CLICKHOUSE_HOST=127.0.0.1 \
  CHAMPION_CLICKHOUSE_PORT=8123 \
  CHAMPION_CLICKHOUSE_DATABASE=champion \
  "$PYTHON_EXE" "$ROOT_WIN/scripts/init_demo_user.py"
}

start_bg_service() {
  local name="$1"
  local port="$2"
  local pid_file="$PID_DIR/${name}.pid"
  local log_win="$ROOT_WIN/logs/${name}.log"
  shift 2

  if port_open "127.0.0.1" "$port"; then
    echo "  [SKIP] $name already listening on 127.0.0.1:$port"
    return 0
  fi

  echo "  [START] $name -> 127.0.0.1:$port (log: logs/${name}.log)"
  spawn_detached "$log_win" "$ROOT_WIN" "$@" > "$pid_file"
}

# A Prefect agent has no port, so track it by PID file and process check.
# Without it the cron schedules registered by `champion orchestrate deploy` never execute.
start_prefect_agent() {
  local pid_file="$PID_DIR/prefect-agent.pid"
  local log_win="$ROOT_WIN/logs/prefect-agent.log"
  if [ -s "$pid_file" ] && win_pid_alive "$(cat "$pid_file")"; then
    echo "  [SKIP] prefect-agent already running (pid $(cat "$pid_file"))"
    return 0
  fi
  if command -v powershell.exe >/dev/null 2>&1; then
    local existing_pid
    existing_pid="$(MSYS_NO_PATHCONV=1 powershell.exe -NoProfile -NonInteractive -Command "
      (Get-CimInstance Win32_Process | Where-Object {
        \$_.ProcessId -ne \$PID -and \$_.Name -ne 'powershell.exe' -and \$_.CommandLine -and \$_.CommandLine -like '*prefect*agent*start*'
      } | Select-Object -First 1 -ExpandProperty ProcessId)
    " 2>/dev/null | tr -d '\r' || true)"
    if [ -n "$existing_pid" ]; then
      echo "$existing_pid" > "$pid_file"
      echo "  [SKIP] prefect-agent already running (pid $existing_pid)"
      return 0
    fi
  fi
  echo "  [START] prefect-agent -> work queue 'default' (log: logs/prefect-agent.log)"
  spawn_detached "$log_win" "$ROOT_WIN" \
    "$ROOT_WIN/.venv/Scripts/prefect.exe" agent start --work-queue default > "$pid_file"
}

start_web_ui() {
  local web_dir="$SCRIPT_DIR/web"
  local web_win="$ROOT_WIN/web"
  local pid_file="$PID_DIR/ui.pid"
  local log_win="$ROOT_WIN/logs/ui.log"

  if [ ! -f "$web_dir/package.json" ]; then
    echo "  [SKIP] web/package.json not found"
    return 0
  fi

  if port_open "127.0.0.1" 3001; then
    echo "  [SKIP] ui already listening on 127.0.0.1:3001"
    return 0
  fi

  local node_bin=""
  if command -v node.exe >/dev/null 2>&1; then
    node_bin="$(command -v node.exe)"
  elif command -v node >/dev/null 2>&1; then
    node_bin="$(command -v node)"
  fi

  if [ -z "$node_bin" ]; then
    echo "  [WARN] Node.js not found in PATH; skipping Champion UI"
    return 0
  fi

  if [ "$IS_WSL" -eq 1 ] && command -v wslpath >/dev/null 2>&1; then
    node_bin="$(wslpath -m "$node_bin" 2>/dev/null || printf '%s' "$node_bin")"
  elif command -v cygpath >/dev/null 2>&1; then
    node_bin="$(cygpath -m "$node_bin" 2>/dev/null || printf '%s' "$node_bin")"
  fi

  if [ ! -d "$web_dir/node_modules" ]; then
    echo "  [SETUP] Installing Champion UI npm dependencies..."
    if command -v npm.cmd >/dev/null 2>&1; then
      (cd "$web_dir" && npm.cmd install)
    else
      (cd "$web_dir" && npm install)
    fi
  fi

  echo "  [START] ui -> 127.0.0.1:3001 (log: logs/ui.log)"
  spawn_detached "$log_win" "$web_win" \
    "$node_bin" "$web_win/node_modules/next/dist/bin/next" dev -p 3001 > "$pid_file"
}

cmd_status() {
  echo "==> Checking Champion local services..."
  http_ok "http://127.0.0.1:3001/"       && echo "  [UP] Champion UI    http://127.0.0.1:3001" || echo "  [DOWN] Champion UI (3001)"
  http_ok "http://127.0.0.1:8000/health" && echo "  [UP] Champion API   http://127.0.0.1:8000 (docs: /docs)" || echo "  [DOWN] Champion API (8000)"
  http_ok "http://127.0.0.1:8123/ping"   && echo "  [UP] ClickHouse     127.0.0.1:8123" || echo "  [DOWN] ClickHouse (8123)"
  port_open "127.0.0.1" 6379             && echo "  [UP] Redis          127.0.0.1:6379" || echo "  [DOWN] Redis (6379)"
  http_ok "http://127.0.0.1:5000/health" && echo "  [UP] MLflow         http://127.0.0.1:5000" || echo "  [DOWN] MLflow (5000)"
  http_ok "http://127.0.0.1:4200/api/health" && echo "  [UP] Prefect        http://127.0.0.1:4200" || echo "  [DOWN] Prefect (4200)"
  if [ -s "$PID_DIR/prefect-agent.pid" ] && win_pid_alive "$(cat "$PID_DIR/prefect-agent.pid")"; then
    echo "  [UP] Prefect agent  (queue: default)"
  elif command -v powershell.exe >/dev/null 2>&1 && [ -n "$(MSYS_NO_PATHCONV=1 powershell.exe -NoProfile -NonInteractive -Command "(Get-CimInstance Win32_Process | Where-Object { \$_.ProcessId -ne \$PID -and \$_.Name -ne 'powershell.exe' -and \$_.CommandLine -and \$_.CommandLine -like '*prefect*agent*start*' } | Select-Object -First 1 -ExpandProperty ProcessId)" 2>/dev/null | tr -d '\r')" ]; then
    echo "  [UP] Prefect agent  (queue: default)"
  else
    echo "  [DOWN] Prefect agent (schedules will not run)"
  fi
  http_ok "http://127.0.0.1:9091/-/healthy"  && echo "  [UP] Prometheus     http://127.0.0.1:9091" || echo "  [DOWN] Prometheus (9091)"
  http_ok "http://127.0.0.1:3000/api/health" && echo "  [UP] Grafana        http://127.0.0.1:3000" || echo "  [DOWN] Grafana (3000)"
}

cmd_stop() {
  exec bash "$SCRIPT_DIR/stop.sh" --keep-wsl
}

cmd_start() {
  ensure_venv
  ensure_env
  start_wsl_services

  echo "==> Waiting for ClickHouse and Redis..."
  wait_http "ClickHouse" "http://127.0.0.1:8123/ping" 30
  for _ in $(seq 1 15); do
    if port_open "127.0.0.1" 6379; then
      echo "  [OK] Redis (127.0.0.1:6379)"
      break
    fi
    sleep 1
  done

  init_clickhouse

  echo "==> Starting Python services (MLflow, Prefect, Champion API)..."
  start_bg_service "mlflow" 5000 \
    "$ROOT_WIN/.venv/Scripts/mlflow.exe" server \
    --backend-store-uri "sqlite:///$ROOT_WIN/mlruns/mlflow.db" \
    --default-artifact-root "$ROOT_WIN/mlruns/artifacts" \
    --host 127.0.0.1 --port 5000

  start_bg_service "prefect" 4200 \
    "$ROOT_WIN/.venv/Scripts/prefect.exe" server start --host 127.0.0.1 --port 4200

  start_bg_service "api" 8000 \
    "$ROOT_WIN/.venv/Scripts/python.exe" -m champion.cli api serve --host 127.0.0.1 --port 8000

  wait_http "Prefect" "http://127.0.0.1:4200/api/health" 45
  start_prefect_agent
  start_web_ui

  echo "==> Waiting for HTTP health checks..."
  wait_http "MLflow"       "http://127.0.0.1:5000/health" 45
  wait_http "Prefect"      "http://127.0.0.1:4200/api/health" 45
  wait_http "Champion API" "http://127.0.0.1:8000/health" 45
  wait_http "Champion UI"  "http://127.0.0.1:3001/" 45
  wait_http "Prometheus"   "http://127.0.0.1:9091/-/healthy" 20
  wait_http "Grafana"      "http://127.0.0.1:3000/api/health" 20

  echo ""
  echo "All Champion services are running:"
  echo "  - Champion UI  : http://127.0.0.1:3001"
  echo "  - Champion API : http://127.0.0.1:8000  (Swagger: http://127.0.0.1:8000/docs)"
  echo "  - MLflow UI    : http://127.0.0.1:5000"
  echo "  - Prefect UI   : http://127.0.0.1:4200"
  echo "  - Grafana      : http://127.0.0.1:3000  (admin / admin)"
  echo "  - Prometheus   : http://127.0.0.1:9091"
  echo "  - ClickHouse   : 127.0.0.1:8123 (HTTP) / 127.0.0.1:9000 (Native)"
  echo "  - Redis        : 127.0.0.1:6379"
  echo ""
  echo "Logs: $LOG_DIR"
}

case "${1:-start}" in
  start)
    cmd_start
    ;;
  status|--status)
    cmd_status
    ;;
  stop|--stop)
    cmd_stop
    ;;
  *)
    echo "Usage: $0 [start|status|stop]"
    exit 1
    ;;
esac
