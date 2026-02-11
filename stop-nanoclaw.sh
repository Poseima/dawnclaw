#!/bin/bash
# Stop nanoclaw

cd "$(dirname "$0")"

PIDFILE=".nanoclaw.pid"

if [ ! -f "$PIDFILE" ]; then
    echo "Nanoclaw is not running (no PID file)"
    exit 1
fi

PID=$(cat "$PIDFILE")

if ! kill -0 "$PID" 2>/dev/null; then
    echo "Nanoclaw is not running (stale PID file)"
    rm -f "$PIDFILE"
    exit 1
fi

echo "Stopping nanoclaw (PID: $PID)..."
kill "$PID"
rm -f "$PIDFILE"
echo "Nanoclaw stopped"
