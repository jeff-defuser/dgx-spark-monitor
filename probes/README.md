# Read-only probes for the VPS and ASUS router tabs

The monitor polls the VPS and the ASUS router over SSH with forced-command keys.
Neither probe accepts arguments or writes to the target. Both print `===SECTION===`
blocks with `KEY=value` lines.

## VPS (`vps-monitor-probe.sh`)

Installed as `/usr/local/lib/vps-monitor-probe.sh` (root:root, 0755), plus a
`monitor` user (password locked, member of `systemd-journal` for read-only
journal counts).

`/home/monitor/.ssh/authorized_keys`:

```text
restrict,command="/usr/local/lib/vps-monitor-probe.sh" ssh-ed25519 AAAA... nas-ds218-to-monitor
```

The monitor runs the probe via `monitor@<vps-ipv4>`. It reports CPU counters,
memory, disk + disk I/O, interface counters, Xray systemd status, Xray RSS/CPU,
established 443 connections (total + IPv6), Xray DNS error count for 1 hour, SSH
scanner statistics from the last 24 hours of the ssh journal, and Fail2ban sshd
jail data. CPU %, throughput, and disk rates are computed server-side from
counter deltas.

The probe also emits an `===EGRESS===` block: Xray `freedom` outbound settings
and sockopt (no credentials/UUIDs), routing `domainStrategy`, direct IPv4/IPv6
egress addresses, established outbound TCP/443 peer counts split IPv4/IPv6, and
recent Xray dial/DNS/error journal lines. It also prints the VPS timezone,
`/etc/resolv.conf` nameservers, Xray `dns` and `log` config blocks, today's
count of `failed to resolve` errors, an hourly breakdown of those errors
(`ERR_HOURLY`), the last five Xray log lines from the past hour
(`XRAY_LOG_TAIL`), and surrounding log lines for recent `failed to resolve`
errors (`ERR_CTX`).

### Fail2ban helper

The Fail2ban socket is root-only, so a small root-owned wrapper is installed at
`/usr/local/lib/vps-fail2ban-probe.sh` (0755) and allowed for the `monitor` user
through `/etc/sudoers.d/monitor-vps-probe`:

```text
Defaults:monitor !requiretty
monitor ALL=(root) NOPASSWD: /usr/local/lib/vps-fail2ban-probe.sh
```

The wrapper runs read-only `fail2ban-client status sshd` / `get` commands and
base64-encodes the last 400 lines of `/var/log/fail2ban.log`. The monitor probe
parses the SSH journal with Python on the VPS: one event per SSH connection
(Java/PID-grouped), excluding source IPs that had a successful public-key login
in the window and loopback addresses. It emits aggregate counts, top source IPs,
top usernames and the last Fail2ban Ban/Unban events. No raw logs are sent to
the browser.

### Xray egress helper

`/etc/xray/config.json` is root-only (`root:xray`, 0640), so a read-only helper
is installed at `/usr/local/lib/vps-xray-egress-probe.sh` (0755) and allowed for
`monitor` in `/etc/sudoers.d/monitor-vps-probe`:

```text
monitor ALL=(root) NOPASSWD: /usr/local/lib/vps-xray-egress-probe.sh
```

The helper prints only `FREEDOM=...` for freedom outbounds,
`DOMAIN_STRATEGY=...`, and the sanitized Xray `dns`/`log` config blocks. It does
not print UUIDs or inbound credentials. The probe calls it via `sudo -n` when it
cannot read the config directly.

## ASUS router (`router-monitor-probe.sh`)

Installed as `/jffs/scripts/router-monitor-probe.sh` (0755). The NAS key is
restricted in both `/jffs/.ssh/authorized_keys` (persistent) and
`/root/.ssh/authorized_keys` (live):

```text
command="/jffs/scripts/router-monitor-probe.sh",no-port-forwarding,no-X11-forwarding,no-agent-forwarding,no-pty ssh-ed25519 AAAA... nas-ds218-to-router-monitor
```

Notes:
- Dropbear on this router rejected `from="192.168.1.196"` in `authorized_keys`,
  so access control is the forced command + no forwarding + no PTY.
- Always keep each key on its own line; the original file had no trailing
  newline, so append with a leading newline or rewrite the file.
- The probe reports router model/firmware/uptime/load/RAM, fancyss current node,
  failover strategy and backup node, fancyss health results from
  `/tmp/upload/ss_status_daemon.json` (foreign4, foreign6, china), and direct
  ICMP ping to the VPS IPv4 and IPv6.

## Config

Add a `vps` block to `config.json` (see `config.example.json`). Server-side only;
no SSH keys or API keys are ever sent to the browser.

No Vultr API key is used. Bandwidth comes from live VPS interface counters.
Charges are estimated from VPS creation time and the plan rate (monthly price
divided by the 672-hour monthly cap).
