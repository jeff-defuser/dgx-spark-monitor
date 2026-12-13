#!/bin/sh
APP_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
PID_FILE="$APP_DIR/data/server.pid"
LOG_FILE="$APP_DIR/data/server.log"
PYTHON_BIN="${PYTHON_BIN:-python3}"

mkdir -p "$APP_DIR/data"

is_running() {
  [ -f "$PID_FILE" ] && kill -0 "$(cat "$PID_FILE" 2>/dev/null)" 2>/dev/null
}

rotate_log() {
  if [ -f "$LOG_FILE" ]; then
    size="$(wc -c < "$LOG_FILE" 2>/dev/null || echo 0)"
    if [ "$size" -gt 2097152 ]; then
      mv -f "$LOG_FILE" "${LOG_FILE}.1"
    fi
  fi
}

case "${1:-status}" in
  start)
    if is_running; then
      echo "spark-monitor already running (pid $(cat "$PID_FILE"))"
      exit 0
    fi
    rotate_log
    nohup "$PYTHON_BIN" "$APP_DIR/server.py" >>"$LOG_FILE" 2>&1 </dev/null &
    echo $! > "$PID_FILE"
    sleep 1
    if is_running; then
      echo "spark-monitor started (pid $(cat "$PID_FILE"))"
    else
      echo "spark-monitor failed to start; see $LOG_FILE"
      exit 1
    fi
    ;;
  stop)
    if is_running; then
      kill "$(cat "$PID_FILE")" 2>/dev/null || true
      sleep 1
      rm -f "$PID_FILE"
      echo "spark-monitor stopped"
    else
      rm -f "$PID_FILE"
      echo "spark-monitor not running"
    fi
    ;;
  restart)
    "$0" stop
    "$0" start
    ;;
  status)
    if is_running; then
      echo "spark-monitor running (pid $(cat "$PID_FILE"))"
    else
      echo "spark-monitor stopped"
      exit 1
    fi
    ;;
  *)
    echo "Usage: $0 {start|stop|restart|status}"
    exit 1
    ;;
esac
