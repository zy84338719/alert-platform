#!/bin/bash
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
LOG=/var/log/ki-alarm-eval.log
LOCK=/var/lib/ki-alarm-eval/run.lock
{ echo "[$(date '+%F %T')] start"
  if command -v flock >/dev/null 2>&1; then
    flock -n "$LOCK" /usr/bin/python3 /opt/ki-alarm-eval/alarm_eval.py
  else
    /usr/bin/python3 /opt/ki-alarm-eval/alarm_eval.py
  fi; } >> "$LOG" 2>&1
