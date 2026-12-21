#!/bin/sh
# Root-owned read-only Fail2ban status helper for the NAS monitor probe.
# Installed at /usr/local/lib/vps-fail2ban-probe.sh (root:root, 0755).
# Allowed for user `monitor` via a NOPASSWD sudoers rule restricted to this path.
PATH=/usr/sbin:/usr/bin:/sbin:/bin
export LC_ALL=C

STATUS=$(fail2ban-client status sshd 2>/dev/null)
get_status() {
  printf '%s\n' "$STATUS" | awk -F':[ \t]*' -v k="$1" '$1 ~ k { print $2; exit }'
}

printf 'F2B_ACTIVE=%s\n' "$(systemctl is-active fail2ban 2>/dev/null)"
printf 'F2B_CURRENTLY_FAILED=%s\n' "$(get_status 'Currently failed')"
printf 'F2B_TOTAL_FAILED=%s\n' "$(get_status 'Total failed')"
printf 'F2B_CURRENTLY_BANNED=%s\n' "$(get_status 'Currently banned')"
printf 'F2B_TOTAL_BANNED=%s\n' "$(get_status 'Total banned')"
printf 'F2B_BANNED_LIST=%s\n' "$(get_status 'Banned IP list')"
printf 'F2B_MAXRETRY=%s\n' "$(fail2ban-client get sshd maxretry 2>/dev/null)"
printf 'F2B_FINDTIME=%s\n' "$(fail2ban-client get sshd findtime 2>/dev/null)"
printf 'F2B_BANTIME=%s\n' "$(fail2ban-client get sshd bantime 2>/dev/null)"
printf 'F2B_BANTIME_MAX=%s\n' "$(fail2ban-client get sshd bantime.maxtime 2>/dev/null)"
LOG64=$(tail -n 400 /var/log/fail2ban.log 2>/dev/null | base64 -w0)
printf 'F2B_LOG_B64=%s\n' "$LOG64"
