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

echo "===SECURITY==="
python3 - <<'PY' 2>/dev/null
import base64
import calendar
import collections
import datetime
import ipaddress
import json
import re
import subprocess
import time

now = time.time()


def run(cmd, timeout=12):
    try:
        p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                           timeout=timeout, universal_newlines=True)
        return p.stdout
    except Exception:
        return ""


def as_int(value, default=0):
    try:
        return int(float(value))
    except Exception:
        return default


# --- Fail2ban (via root wrapper allowed in sudoers for `monitor`) ---
f2b_raw = run(["sudo", "-n", "/usr/local/lib/vps-fail2ban-probe.sh"])
f2b = {}
for line in f2b_raw.splitlines():
    if "=" in line:
        k, v = line.split("=", 1)
        f2b[k.strip()] = v.strip()

banned_list = [ip for ip in (f2b.get("F2B_BANNED_LIST") or "").split() if ip]
log_text = ""
if f2b.get("F2B_LOG_B64"):
    try:
        log_text = base64.b64decode(f2b["F2B_LOG_B64"]).decode("utf-8", "replace")
    except Exception:
        log_text = ""

f2b_events = []
ban_count = 0
unban_count = 0
for line in log_text.splitlines():
    m = re.match(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}),\d+\s+\S+\s+\[\d+\]:\s+\w+\s+\[sshd\]\s+(Ban|Unban|Restore Ban|Found|Ignore)\s+(.*)$", line)
    if not m:
        continue
    try:
        ts = calendar.timegm(datetime.datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").timetuple())
    except Exception:
        continue
    action = m.group(2).lower().replace(" ", "_")
    ip = m.group(3).strip().split()[0] if m.group(3).strip() else ""
    if action in ("found", "ignore") or not ip:
        continue
    if action == "ban":
        ban_count += 1
    elif action == "unban":
        unban_count += 1
    if ts >= now - 86400:
        f2b_events.append([int(ts), action, ip])
f2b_events.sort()
f2b_events = f2b_events[-12:]

# --- SSH scanner events from the journal (one connection = one PID) ---
out = run(["journalctl", "-u", "ssh", "--since", "24 hours ago", "--no-pager", "-o", "short-unix"], timeout=15)
line_re = re.compile(r"^\s*(\d+(?:\.\d+)?)\s+\S+\s+(\S+)\[(\d+)\]:\s*(.*)$")
procs = {}
trusted = set()


def rec(pid):
    return procs.setdefault(pid, {"first": None, "last": None, "ip": "", "users": set(), "kinds": set()})


for line in out.splitlines():
    m = line_re.match(line)
    if not m:
        continue
    ts = float(m.group(1))
    pid = m.group(3)
    msg = m.group(4).strip()
    ma = re.search(r"Accepted (?:publickey|password) for \S+ from (\S+) port", msg)
    if ma:
        trusted.add(ma.group(1))
        continue
    p = rec(pid)

    def note(ip=None, user=None, kind=None):
        if p["first"] is None:
            p["first"] = ts
        p["last"] = ts
        if ip:
            p["ip"] = ip
        if user:
            p["users"].add(user)
        if kind:
            p["kinds"].add(kind)

    if msg.startswith("Invalid user "):
        mi = re.match(r"Invalid user (.+?) from (\S+) port", msg)
        if mi:
            note(mi.group(2), mi.group(1), "invalid_user")
    elif msg.startswith("Failed password for "):
        mf = re.match(r"Failed password for (?:invalid user )?(.+?) from (\S+) port", msg)
        if mf:
            note(mf.group(2), mf.group(1), "failed_password")
    elif "Connection closed by authenticating user " in msg or "Connection reset by authenticating user " in msg:
        mc = re.search(r"(?:closed|reset) by authenticating user (\S+) (\S+) port", msg)
        if mc:
            note(mc.group(2), mc.group(1), "preauth")
    elif "Connection closed by invalid user " in msg or "Connection reset by invalid user " in msg:
        mc = re.search(r"by invalid user (\S+) (\S+) port", msg)
        if mc:
            note(mc.group(2), mc.group(1), "invalid_user")
    elif "Connection closed by " in msg or "Connection reset by " in msg:
        mc = re.search(r"(?:closed|reset) by (\S+) port", msg)
        if mc:
            note(mc.group(1), None, "preauth")
    elif msg.startswith("Received disconnect from ") or msg.startswith("Disconnected from "):
        md = re.search(r"from (?:authenticating user \S+|invalid user \S+)?\s*(\S+) port", msg)
        if md:
            note(md.group(1), None, "disconnect")
    elif msg.startswith("Unable to negotiate with "):
        mn = re.search(r"Unable to negotiate with (\S+) port", msg)
        if mn:
            note(mn.group(1), None, "negotiate_fail")
    elif "maximum authentication attempts exceeded" in msg:
        mx = re.search(r"for (?:invalid user )?(\S+) from (\S+)", msg)
        if mx:
            note(mx.group(2), mx.group(1), "failed_password")


def trusted_ip(ip):
    if not ip or ip in trusted:
        return True
    try:
        a = ipaddress.ip_address(ip)
        return a.is_loopback or a.is_unspecified
    except Exception:
        return False


events = []
for p in procs.values():
    ip = p["ip"]
    if trusted_ip(ip):
        continue
    kinds = p["kinds"]
    kind = ("invalid_user" if "invalid_user" in kinds else
            "failed_password" if "failed_password" in kinds else
            sorted(kinds)[0] if kinds else "other")
    events.append({"ts": p["last"] or p["first"] or 0, "ip": ip,
                   "users": sorted(u for u in p["users"] if u), "kind": kind})

ev_24h = [e for e in events if e["ts"] >= now - 86400]
ev_1h = [e for e in events if e["ts"] >= now - 3600]
by_ip = {}
for e in ev_24h:
    d = by_ip.setdefault(e["ip"], {"count": 0, "users": set(), "last": 0, "kinds": set()})
    d["count"] += 1
    d["users"].update(e["users"])
    d["last"] = max(d["last"], int(e["ts"]))
    d["kinds"].add(e["kind"])

top_ips = sorted(by_ip.items(), key=lambda kv: (-kv[1]["count"], -kv[1]["last"]))[:10]
top_ips_json = [[ip, d["count"], d["last"], ",".join(sorted(d["users"])[:5]), ",".join(sorted(d["kinds"]))]
                for ip, d in top_ips]
user_counts = collections.Counter()
for e in ev_24h:
    for u in e["users"]:
        user_counts[u] += 1
top_users_json = [[u, c] for u, c in user_counts.most_common(8)]
kind_counts = collections.Counter(e["kind"] for e in ev_24h)

print("SSH_EVENTS_1H=%d" % len(ev_1h))
print("SSH_EVENTS_24H=%d" % len(ev_24h))
print("SSH_IPS_1H=%d" % len({e["ip"] for e in ev_1h}))
print("SSH_IPS_24H=%d" % len(by_ip))
print("SSH_USERS_24H=%d" % len(user_counts))
print("SSH_TOP_IPS=" + json.dumps(top_ips_json, separators=(",", ":")))
print("SSH_TOP_USERS=" + json.dumps(top_users_json, separators=(",", ":")))
print("SSH_KINDS=" + json.dumps(dict(kind_counts), separators=(",", ":")))
print("F2B_ACTIVE=%d" % (1 if f2b.get("F2B_ACTIVE") == "active" else 0))
print("F2B_CURRENTLY_FAILED=%d" % as_int(f2b.get("F2B_CURRENTLY_FAILED")))
print("F2B_TOTAL_FAILED=%d" % as_int(f2b.get("F2B_TOTAL_FAILED")))
print("F2B_CURRENTLY_BANNED=%d" % as_int(f2b.get("F2B_CURRENTLY_BANNED")))
print("F2B_TOTAL_BANNED=%d" % as_int(f2b.get("F2B_TOTAL_BANNED")))
print("F2B_BANNED=" + json.dumps(banned_list, separators=(",", ":")))
print("F2B_MAXRETRY=%d" % as_int(f2b.get("F2B_MAXRETRY")))
print("F2B_FINDTIME=%d" % as_int(f2b.get("F2B_FINDTIME")))
print("F2B_BANTIME=%d" % as_int(f2b.get("F2B_BANTIME")))
print("F2B_BANTIME_MAX=%d" % as_int(f2b.get("F2B_BANTIME_MAX")))
print("F2B_RECENT=" + json.dumps(f2b_events, separators=(",", ":")))
print("F2B_LOG_BAN_COUNT=%d" % ban_count)
print("F2B_LOG_UNBAN_COUNT=%d" % unban_count)
PY

echo "===EGRESS==="
CFG=/usr/local/etc/xray/config.json
[ -r "$CFG" ] || CFG=/etc/xray/config.json
if [ -r "$CFG" ]; then
  python3 - "$CFG" <<'PY' 2>/dev/null || echo "CFG_PARSE_ERR"
import json,sys
d=json.load(open(sys.argv[1]))
for ob in d.get("outbounds",[]):
    if ob.get("protocol")=="freedom":
        ssx=(ob.get("streamSettings") or {}).get("sockopt",{})
        print("FREEDOM="+json.dumps({"tag":ob.get("tag"),"settings":ob.get("settings"),"sockopt":ssx},ensure_ascii=False,separators=(",",":")))
print("DOMAIN_STRATEGY="+str((d.get("routing") or {}).get("domainStrategy","")))
print("DNS_CFG="+json.dumps(d.get("dns"),ensure_ascii=False,separators=(",",":")))
print("LOG_CFG="+json.dumps(d.get("log"),ensure_ascii=False,separators=(",",":")))
PY
else
  EG=$(sudo -n /usr/local/lib/vps-xray-egress-probe.sh 2>/dev/null)
  if [ -n "$EG" ]; then
    printf '%s\n' "$EG"
  else
    echo "CFG_UNREADABLE=$CFG"
  fi
fi
echo "EGRESS_V4=$(curl -4 -m 5 -s https://ifconfig.co 2>/dev/null | head -1)"
echo "EGRESS_V6=$(curl -6 -m 5 -s https://ifconfig.co 2>/dev/null | head -1)"
read V4 V6 <<EOF
$(ss -Htn state established 2>/dev/null | awk '$4 ~ /:443$/ { if ($4 ~ /^\[/) v6++; else v4++ } END{print v4+0, v6+0}')
EOF
echo "OUT_443_V4=$V4"
echo "OUT_443_V6=$V6"
echo "XRAY_ERR_TAIL:"
journalctl -u xray --since "today" --no-pager 2>/dev/null | grep -iE 'dial|dns|error|ipv6|no route|timeout' | tail -40 | sed 's/^/  /'

echo "TZ=$(date '+%F %T %Z %z')"
echo "RESOLV=$(grep -v '^#' /etc/resolv.conf 2>/dev/null | tr '\n' ';')"
echo "ERRS_TODAY=$(journalctl -u xray --since today --no-pager 2>/dev/null | grep -c 'failed to resolve')"
echo "ERR_HOURLY=$(journalctl -u xray --since today --no-pager 2>/dev/null | grep 'failed to resolve' | awk '{print substr($3,1,2)}' | sort | uniq -c | tr '\n' ' ')"
echo "XRAY_LOG_TAIL=$(journalctl -u xray --since '1 hour ago' --no-pager 2>/dev/null | tail -5 | tr '\n' '|')"
echo "ERR_CTX=$(journalctl -u xray --since today --no-pager 2>/dev/null | grep -B1 -A1 'failed to resolve' | tail -20 | tr '\n' '|')"
