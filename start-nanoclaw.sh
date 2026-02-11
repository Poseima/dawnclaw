#!/bin/bash
# Start nanoclaw in the background

cd "$(dirname "$0")"

PIDFILE=".nanoclaw.pid"
LOGFILE="nanoclaw.log"

if [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null; then
    echo "Nanoclaw is already running (PID: $(cat "$PIDFILE"))"
    exit 1
fi

echo "Starting nanoclaw..."
nohup node dist/index.js >> "$LOGFILE" 2>&1 &
echo $! > "$PIDFILE"
echo "Nanoclaw started (PID: $!)"
echo "Logs: $LOGFILE"
