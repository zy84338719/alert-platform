#!/bin/bash
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
LOG=/var/log/ki-alarm-eval.log
{ echo "[$(date '+%F %T')] start"; /usr/bin/python3 /opt/ki-alarm-eval/alarm_eval.py; } >> "$LOG" 2>&1
