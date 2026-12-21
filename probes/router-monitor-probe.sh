#!/bin/sh
# Read-only ASUS router + fancyss probe for the NAS monitor.
# Installed at /jffs/scripts/router-monitor-probe.sh (persistent on JFFS).
# The NAS SSH key is restricted with command=, from=, no-pty and no forwarding.
PATH=/usr/sbin:/usr/bin:/sbin:/bin:/koolshare/bin
export LC_ALL=C

VPS_V4="158.247.197.186"
VPS_V6="2401:c080:1c01:c1c:5400:7ff:fe31:f4c6"

echo "===ROUTER==="
MODEL=$(nvram get model_name 2>/dev/null)
[ -n "$MODEL" ] || MODEL=$(nvram get odmpid 2>/dev/null)
echo "MODEL=${MODEL}"
echo "FIRMWARE=$(nvram get buildno 2>/dev/null)-$(nvram get extendno 2>/dev/null)"
echo "NOW_S=$(date +%s)"
echo "UPTIME_S=$(awk '{print int($1)}' /proc/uptime 2>/dev/null)"
echo "LOAD=$(awk '{print $1" "$2" "$3}' /proc/loadavg 2>/dev/null)"
awk '/^MemTotal:/{t=$2} /^MemFree:/{f=$2} /^MemAvailable:/{a=$2} END{printf "MEM_TOTAL_KB=%d\nMEM_FREE_KB=%d\nMEM_AVAIL_KB=%d\n", t+0,f+0,a+0}' /proc/meminfo 2>/dev/null

echo "===FANCYSS==="
echo "ENABLE=$(dbus get ss_basic_enable 2>/dev/null)"
echo "MODE=$(dbus get ss_basic_mode 2>/dev/null)"
NODE_ID=$(dbus get fss_node_current 2>/dev/null)
echo "NODE_ID=${NODE_ID}"
if [ -n "$NODE_ID" ]; then
  NODE_JSON=$(dbus get "fss_node_${NODE_ID}" 2>/dev/null | base64 -d 2>/dev/null)
  echo "NODE_NAME=$(printf '%s' "$NODE_JSON" | jq -r '.name // empty' 2>/dev/null)"
  echo "NODE_SERVER=$(printf '%s' "$NODE_JSON" | jq -r '.server // empty' 2>/dev/null)"
fi
echo "FAILOVER_ENABLE=$(dbus get ss_failover_enable 2>/dev/null)"
echo "FAILOVER_STRATEGY=$(dbus get ss_failover_s4_2 2>/dev/null)"
BK_ID=$(dbus get fss_node_failover_backup 2>/dev/null)
echo "BACKUP_ID=${BK_ID}"
if [ -n "$BK_ID" ]; then
  BK_JSON=$(dbus get "fss_node_${BK_ID}" 2>/dev/null | base64 -d 2>/dev/null)
  echo "BACKUP_NAME=$(printf '%s' "$BK_JSON" | jq -r '.name // empty' 2>/dev/null)"
fi
XPID=$(ps w 2>/dev/null | awk '/[x]ray run/{print $1; exit}')
echo "XRAY_PID=${XPID:-0}"
if [ -n "$XPID" ]; then
  echo "XRAY_RUNNING=1"
else
  echo "XRAY_RUNNING=0"
fi

echo "===HEALTH==="
HF=/tmp/upload/ss_status_daemon.json
if [ -r "$HF" ]; then
  echo "HEALTH_AGE_S=$(jq -r '((now*1000) - (.updated_at_ms // 0)) / 1000 | floor' "$HF" 2>/dev/null)"
  jq -r '.results[]? | (
      if .name=="foreign4" then "HEALTH_FOREIGN4"
      elif .name=="foreign6" then "HEALTH_FOREIGN6"
      elif .name=="china" then "HEALTH_CHINA"
      else empty end)
    + "=" + (if .ok then "1" else "0" end)
    + " " + ((.status_code // 0)|tostring)
    + " " + ((.elapsed_ms // 0)|tostring)' "$HF" 2>/dev/null
fi

echo "===PING==="
P4=$(ping -c 1 -W 2 "$VPS_V4" 2>/dev/null | awk -F'time=' '/time=/{print $2+0; exit}')
P6=$(ping6 -c 1 -W 2 "$VPS_V6" 2>/dev/null | awk -F'time=' '/time=/{print $2+0; exit}')
echo "PING4_MS=${P4}"
echo "PING6_MS=${P6}"
