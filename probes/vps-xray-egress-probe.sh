#!/bin/sh
# Root-owned read-only Xray egress helper for the NAS monitor probe.
# Installed at /usr/local/lib/vps-xray-egress-probe.sh (root:root, 0755).
# Allowed for user `monitor` via a NOPASSWD sudoers rule restricted to this path.
# Prints only freedom outbounds, routing domainStrategy, and dns/log blocks (no credentials/UUIDs).
PATH=/usr/bin:/bin
export LC_ALL=C

CFG=/usr/local/etc/xray/config.json
[ -r "$CFG" ] || CFG=/etc/xray/config.json
if [ ! -r "$CFG" ]; then
  echo "CFG_UNREADABLE=$CFG"
  exit 0
fi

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
