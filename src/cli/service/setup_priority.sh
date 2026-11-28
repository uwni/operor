#!/bin/sh
# Invoked by `operor daemon install` via `sudo sh -c <script> -- <operor> <operord> <user>`.
PATH="$PATH:/usr/sbin:/sbin"

setcap_ok=0
if command -v setcap >/dev/null 2>&1; then
    if setcap cap_sys_nice+ep "$1" "$2"; then
        setcap_ok=1
    fi
fi

limits_ok=0
if [ -n "$3" ] && [ -d /etc/security/limits.d ]; then
    printf '# Allow operor and operord to elevate sampler thread priority (nice -10).\n%s soft nice -10\n%s hard nice -10\n' "$3" "$3" \
        > "/etc/security/limits.d/operor-$3.conf"
    limits_ok=1
fi

if [ "$setcap_ok" -eq 0 ] && [ "$limits_ok" -eq 0 ]; then
    exit 1
fi
