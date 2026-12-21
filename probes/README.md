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
established 443 connections (total + IPv6), and Xray DNS error count for 1 hour.
CPU %, throughput, and disk rates are computed server-side from counter deltas.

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

Vultr API (official bandwidth usage, pending charges, balance) is not wired yet.
When added, use a dedicated read-only key stored on the NAS in a mode-600 file.
