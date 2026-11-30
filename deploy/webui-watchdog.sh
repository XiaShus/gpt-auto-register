#!/usr/bin/env bash
# 1 分钟级 WebUI + quota_guard 外部自愈 Watchdog
# 检查项：
#   1. http://127.0.0.1:8765/api/health 返回 ok=true
#   2. http://127.0.0.1:8765/api/quota-guard/status 返回 ok=true、thread_alive=true
#      且 (now - last_tick_at) <= MAX_TICK_STALE_SECS (默认 180s)
# 连续 FAIL_THRESHOLD (默认 2) 次异常即执行 systemctl restart gpt-outlook-webui.service。
# 支持 WATCHDOG_DRY_RUN=1 演练观察。

set -uo pipefail

SERVICE="${WEBUI_SERVICE:-gpt-outlook-webui.service}"
BASE_URL="${WEBUI_BASE_URL:-http://127.0.0.1:8765}"
LOG="${WEBUI_WATCHDOG_LOG:-/var/log/gpt-outlook-webui-watchdog.log}"
STATE="${WEBUI_WATCHDOG_STATE:-/run/gpt-outlook-webui-watchdog.fails}"
LOCK="${WEBUI_WATCHDOG_LOCK:-/run/gpt-outlook-webui-watchdog.lock}"
CURL_TIMEOUT="${WEBUI_CURL_TIMEOUT:-5}"
MAX_TICK_STALE_SECS="${WEBUI_MAX_TICK_STALE_SECS:-180}"
STARTUP_GRACE_SECS="${WEBUI_STARTUP_GRACE_SECS:-75}"
FAIL_THRESHOLD="${WEBUI_FAIL_THRESHOLD:-2}"

exec 9>"$LOCK"
flock -n 9 || exit 0

log() {
  echo "$(date '+%Y-%m-%d %H:%M:%S') $*" >> "$LOG"
}

trim_log() {
  if [ -f "$LOG" ]; then
    local sz
    sz=$(stat -c %s "$LOG" 2>/dev/null || echo 0)
    if [ "$sz" -gt 2097152 ]; then
      tail -c 524288 "$LOG" > "${LOG}.tmp" && mv "${LOG}.tmp" "$LOG"
    fi
  fi
}

check_reason=""

# 1. systemd 活跃状态与启动宽限期
svc_state=$(systemctl is-active "$SERVICE" 2>/dev/null || echo "inactive")
svc_uptime=999999
if [ "$svc_state" = "active" ]; then
  start_ts=$(systemctl show -p ExecMainStartTimestamp --value "$SERVICE" 2>/dev/null || echo "")
  if [ -n "$start_ts" ] && [ "$start_ts" != "n/a" ]; then
    start_epoch=$(date -d "$start_ts" +%s 2>/dev/null || echo 0)
    now_epoch=$(date +%s)
    if [ "$start_epoch" -gt 0 ] && [ "$now_epoch" -ge "$start_epoch" ]; then
      svc_uptime=$(( now_epoch - start_epoch ))
    fi
  fi
else
  check_reason="systemd_state=${svc_state}"
fi

# 2. HTTP /api/health
if [ -z "$check_reason" ]; then
  health_body=$(curl -fsS --max-time "$CURL_TIMEOUT" "${BASE_URL}/api/health" 2>/dev/null)
  if [ $? -ne 0 ] || [ -z "$health_body" ]; then
    check_reason="health_unreachable"
  else
    health_check=$(python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
    print("OK" if d.get("ok") is True else "BAD_OK")
except Exception as e:
    print(f"PARSE_ERR:{e}")
' <<<"$health_body")
    if [ "$health_check" != "OK" ]; then
      check_reason="health_${health_check}"
    fi
  fi
fi

# 3. HTTP /api/quota-guard/status（缓存秒回，校验后台线程存活与心跳新鲜度）
if [ -z "$check_reason" ]; then
  guard_body=$(curl -fsS --max-time "$CURL_TIMEOUT" "${BASE_URL}/api/quota-guard/status" 2>/dev/null)
  if [ $? -ne 0 ] || [ -z "$guard_body" ]; then
    check_reason="guard_status_unreachable"
  else
    guard_check=$(python3 -c '
import json, sys, time
max_stale = float(sys.argv[1])
grace = float(sys.argv[2])
svc_uptime = float(sys.argv[3])
try:
    d = json.load(sys.stdin)
except Exception as e:
    print(f"PARSE_ERR:{e}")
    sys.exit(0)
if d.get("ok") is not True:
    print("BAD_OK")
    sys.exit(0)
if d.get("thread_alive") is not True:
    print("THREAD_DEAD")
    sys.exit(0)
last_tick = float(d.get("last_tick_at") or 0)
now = time.time()
if last_tick <= 0:
    if svc_uptime < grace:
        print("OK")
    else:
        print(f"NO_TICK_AFTER_{int(svc_uptime)}s")
    sys.exit(0)
age = max(0.0, now - last_tick)
if age > max_stale and svc_uptime >= grace:
    print(f"TICK_STALE_{int(age)}s")
    sys.exit(0)
print("OK")
' "$MAX_TICK_STALE_SECS" "$STARTUP_GRACE_SECS" "$svc_uptime" <<<"$guard_body")
    if [ "$guard_check" != "OK" ]; then
      check_reason="guard_${guard_check}"
    fi
  fi
fi

if [ -z "$check_reason" ]; then
  if [ -f "$STATE" ]; then
    log "RECOVERED ${SERVICE} healthy (uptime=${svc_uptime}s)"
    rm -f "$STATE"
  fi
  trim_log
  exit 0
fi

prev_fails=$(cat "$STATE" 2>/dev/null || echo 0)
[[ "$prev_fails" =~ ^[0-9]+$ ]] || prev_fails=0
fails=$(( prev_fails + 1 ))
echo "$fails" > "$STATE"
log "WARN ${SERVICE} check failed (${fails}/${FAIL_THRESHOLD}, uptime=${svc_uptime}s): ${check_reason}"

if [ "$fails" -lt "$FAIL_THRESHOLD" ]; then
  trim_log
  exit 0
fi

log "ALERT ${SERVICE} failed ${fails} consecutive checks (${check_reason}) -> restarting"
logger -t gpt-outlook-webui-watchdog "ALERT ${SERVICE} unhealthy (${check_reason}); restarting"
if [ "${WATCHDOG_DRY_RUN:-0}" = "1" ]; then
  log "DRY_RUN: would run systemctl restart ${SERVICE}"
else
  if systemctl restart "$SERVICE" >> "$LOG" 2>&1; then
    new_pid=$(systemctl show -p MainPID --value "$SERVICE" 2>/dev/null || echo "?")
    log "RESTARTED ${SERVICE} ok (MainPID=${new_pid})"
  else
    log "ERROR systemctl restart ${SERVICE} failed"
  fi
fi
rm -f "$STATE"
trim_log
exit 0
