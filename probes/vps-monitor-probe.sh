#!/bin/sh
# Read-only VPS telemetry probe for the NAS monitor.
# Installed at /usr/local/lib/vps-monitor-probe.sh (root-owned, 0755).
# The monitor SSH key is restricted with a forced command and no forwarding.
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
export LC_ALL=C

echo "===HOST==="
echo "HOSTNAME=$(hostname 2>/dev/null)"
echo "NOW_S=$(date +%s)"
echo "UPTIME_S=$(awk '{print int($1)}' /proc/uptime 2>/dev/null)"
echo "LOAD=$(awk '{print $1" "$2" "$3}' /proc/loadavg 2>/dev/null)"
echo "NPROC=$(getconf _NPROCESSORS_ONLN 2>/dev/null || nproc 2>/dev/null || echo 1)"
echo "CLK_TCK=$(getconf CLK_TCK 2>/dev/null || echo 100)"
echo "KERNEL=$(uname -r 2>/dev/null)"
OS=$(. /etc/os-release 2>/dev/null; printf '%s' "${PRETTY_NAME:-}")
echo "OS=${OS}"
echo "CPU_TICKS=$(awk '/^cpu /{print $2" "$3" "$4" "$5" "$6" "$7" "$8" "$9" "$10" "$11}' /proc/stat 2>/dev/null)"

echo "===MEM==="
awk '/^MemTotal:/{t=$2} /^MemFree:/{f=$2} /^MemAvailable:/{a=$2} /^Buffers:/{b=$2} /^Cached:/{c=$2} /^SwapTotal:/{st=$2} /^SwapFree:/{sf=$2} END{printf "TOTAL_KB=%d\nFREE_KB=%d\nAVAIL_KB=%d\nBUFFERS_KB=%d\nCACHED_KB=%d\nSWAP_TOTAL_KB=%d\nSWAP_FREE_KB=%d\n", t+0,f+0,a+0,b+0,c+0,st+0,sf+0}' /proc/meminfo 2>/dev/null

echo "===DISK==="
df -B1 / 2>/dev/null | awk 'NR==2{gsub(/%/,"",$5); printf "SIZE_B=%d\nUSED_B=%d\nAVAIL_B=%d\nUSED_PCT=%s\n", $2,$3,$4,$5}'
df -i / 2>/dev/null | awk 'NR==2{gsub(/%/,"",$5); printf "INODES_USED=%s\nINODES_TOTAL=%s\nINODES_PCT=%s\n", $3,$2,$5}'
awk '$3=="vda"{printf "DISK_NAME=vda\nREAD_SECTORS=%s\nWRITE_SECTORS=%s\nIO_MS=%s\n", $6,$10,$13}' /proc/diskstats 2>/dev/null

echo "===NET==="
IFACE=$(awk '/:/ { split($0,a,":"); gsub(/[ \t]/,"",a[1]); print a[1] }' /proc/net/dev 2>/dev/null | grep -x 'enp1s0' || true)
[ -n "$IFACE" ] || IFACE=$(ls /sys/class/net 2>/dev/null | grep -v '^lo$' | head -n 1)
echo "IFACE=${IFACE:-enp1s0}"
awk -v ifc="${IFACE:-enp1s0}" '{
  line=$0; sub(/^[ \t]+/, "", line); split(line, p, ":");
  if (p[1]==ifc) {
    s=p[2]; sub(/^[ \t]+/, "", s); split(s, f, /[ \t]+/);
    printf "RX_BYTES=%s\nRX_PACKETS=%s\nRX_ERRS=%s\nRX_DROPS=%s\nTX_BYTES=%s\nTX_PACKETS=%s\nTX_ERRS=%s\nTX_DROPS=%s\n", f[1],f[2],f[3],f[4],f[9],f[10],f[11],f[12];
  }
}' /proc/net/dev 2>/dev/null

echo "===XRAY==="
echo "ACTIVE_STATE=$(systemctl show xray -p ActiveState --value 2>/dev/null)"
echo "SUB_STATE=$(systemctl show xray -p SubState --value 2>/dev/null)"
echo "NRESTARTS=$(systemctl show xray -p NRestarts --value 2>/dev/null)"
ACT=$(systemctl --timestamp=unix show xray -p ActiveEnterTimestamp --value 2>/dev/null | tr -d '@')
echo "ACTIVE_SINCE=${ACT}"
MEMC=$(systemctl show xray -p MemoryCurrent --value 2>/dev/null)
echo "UNIT_MEM_BYTES=${MEMC}"
PID=$(systemctl show xray -p MainPID --value 2>/dev/null)
echo "PID=${PID:-0}"
if [ -n "$PID" ] && [ "$PID" != "0" ] && [ -r "/proc/$PID/stat" ]; then
  echo "RSS_KB=$(awk '/^VmRSS:/{print $2}' "/proc/$PID/status" 2>/dev/null)"
  echo "PROC_TICKS=$(awk '{n=split($0,a,") "); if (n>=2) {split(a[2],f," "); print f[12]+f[13]} }' "/proc/$PID/stat" 2>/dev/null)"
fi
CONNS=$(ss -Htn state established '( sport = :443 )' 2>/dev/null)
echo "CONNS_443=$(printf '%s\n' "$CONNS" | grep -c . || true)"
echo "CONNS_443_V6=$(printf '%s\n' "$CONNS" | grep -c '\[' || true)"
echo "LISTEN_443=$(ss -Hltn '( sport = :443 )' 2>/dev/null | grep -c . || true)"
echo "DNS_ERRS_1H=$(journalctl -u xray --since '1 hour ago' --no-pager 2>/dev/null | grep -c 'failed to resolve ip' || true)"
