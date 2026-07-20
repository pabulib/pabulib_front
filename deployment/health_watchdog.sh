#!/bin/bash
#####################################################################
# Pabulib Health Watchdog                                          #
#                                                                   #
# Periodically verifies that the public site is actually reachable #
# end-to-end and self-heals the most common causes of outages:     #
#                                                                   #
#   1. Apache2 (host reverse proxy on :80/:443) not running or     #
#      not enabled at boot -> site unreachable even though the     #
#      Docker backend is healthy.                                  #
#   2. Docker backend (web container on :19443) unresponsive after #
#      several consecutive checks -> restart just the web service. #
#   3. The installed systemd unit (/etc/systemd/system/pabulib     #
#      .service) has drifted from the version tracked in the repo  #
#      (e.g. after a refactor moved deploy.sh) -> re-sync it so     #
#      `systemctl restart pabulib` keeps working.                  #
#                                                                   #
# This script must run as root (it calls systemctl start/enable    #
# and writes to /etc/systemd/system). It is installed via the      #
# pabulib-watchdog.timer/.service systemd units - see              #
# deployment/setup-server.sh.                                      #
#####################################################################
set -uo pipefail

PROJECT_DIR="/home/pabulib/pabulib_front"
LOG_DIR="/home/pabulib/logs"
LOG_FILE="$LOG_DIR/health_watchdog.log"
STATE_DIR="/run/pabulib-watchdog"
FAIL_COUNT_FILE="$STATE_DIR/backend_fail_count"
MAX_FAILS=3
PUBLIC_HOST="pabulib.org"
BACKEND_URL="https://127.0.0.1:19443/"

mkdir -p "$LOG_DIR" "$STATE_DIR" 2>/dev/null || true

log() {
    local msg="[$(date +'%Y-%m-%d %H:%M:%S')] $1"
    echo "$msg" >> "$LOG_FILE" 2>/dev/null || true
    logger -t pabulib-watchdog "$1" 2>/dev/null || true
}

read_fail_count() {
    if [ -f "$FAIL_COUNT_FILE" ]; then
        cat "$FAIL_COUNT_FILE"
    else
        echo 0
    fi
}

write_fail_count() {
    echo "$1" > "$FAIL_COUNT_FILE" 2>/dev/null || true
}

# 1. Ensure Apache2 (public reverse proxy) is enabled at boot and running now.
check_apache() {
    if ! systemctl is-enabled --quiet apache2 2>/dev/null; then
        log "WARNING: apache2 is not enabled at boot. Enabling it to prevent an outage on next reboot."
        systemctl enable apache2 >>"$LOG_FILE" 2>&1
    fi

    if ! systemctl is-active --quiet apache2; then
        log "CRITICAL: apache2 (public reverse proxy) is DOWN. Attempting to start it."
        if systemctl start apache2 >>"$LOG_FILE" 2>&1; then
            log "RECOVERED: apache2 started successfully."
        else
            log "FAILED: could not start apache2 - manual intervention required."
        fi
    fi
}

# 2. Hygiene: keep the repo checkout + deploy log/backup dirs owned by
#    pabulib:pabulib to match setup-server.sh's intended state. Not required
#    for pabulib.service to function (it now runs as root, which bypasses
#    DAC checks), but avoids confusing ownership drift from day-to-day work
#    done directly as a human admin account. See 2026-07-19 outage postmortem
#    (deliberately NOT adding the `pabulib` account to the docker group or
#    granting it sudo - docker-group membership is root-equivalent, so that
#    privilege is confined to the root-run pabulib.service unit instead).
check_ownership_drift() {
    local paths=("$PROJECT_DIR" "/home/pabulib/logs" "/home/pabulib/backups")
    local p
    for p in "${paths[@]}"; do
        [ -e "$p" ] || continue
        if [ "$(stat -c '%U:%G' "$p")" != "pabulib:pabulib" ]; then
            log "WARNING: $p is not owned by pabulib:pabulib. Restoring ownership for consistency."
            chown -R pabulib:pabulib "$p" >>"$LOG_FILE" 2>&1
            chmod -R g+w "$p" >>"$LOG_FILE" 2>&1
            find "$p" -type d -exec chmod g+s {} \; >>"$LOG_FILE" 2>&1
            log "RECOVERED: ownership/permissions restored on $p."
        fi
    done
}

# 3. Ensure the deployed systemd unit matches the repo (fixes path/config drift).
check_unit_drift() {
    local repo_unit="$PROJECT_DIR/deployment/pabulib.service"
    local live_unit="/etc/systemd/system/pabulib.service"

    if [ -f "$repo_unit" ] && [ -f "$live_unit" ] && ! diff -q "$repo_unit" "$live_unit" >/dev/null 2>&1; then
        log "WARNING: pabulib.service unit file has drifted from the repo version. Re-installing it."
        cp "$repo_unit" "$live_unit"
        systemctl daemon-reload
        log "RECOVERED: pabulib.service unit file re-synced from repo and daemon reloaded."
    fi
}

# 4. Ensure the Docker backend (web container) responds; restart only after
#    several consecutive failures to avoid flapping on transient hiccups.
check_backend() {
    local code
    code=$(curl -ks -o /dev/null -w '%{http_code}' --max-time 5 "$BACKEND_URL" 2>/dev/null || echo 000)

    if [[ "$code" == 2* || "$code" == 3* ]]; then
        write_fail_count 0
        return 0
    fi

    local fails
    fails=$(read_fail_count)
    fails=$((fails + 1))
    write_fail_count "$fails"
    log "WARNING: backend health check failed (HTTP ${code}) - ${fails}/${MAX_FAILS} consecutive failures."

    if [ "$fails" -ge "$MAX_FAILS" ]; then
        log "CRITICAL: backend unresponsive for ${MAX_FAILS} consecutive checks. Restarting the web container."
        if (cd "$PROJECT_DIR" && docker compose -f docker/docker-compose.yml -f docker/docker-compose.prod.yml -p pabulib restart web >>"$LOG_FILE" 2>&1); then
            log "RECOVERED: web container restarted."
        else
            log "FAILED: could not restart web container - manual intervention required."
        fi
        write_fail_count 0
    fi
}

# 5. End-to-end check through Apache, using the real public Host header.
check_public() {
    local code
    code=$(curl -ks -o /dev/null -w '%{http_code}' --max-time 5 -H "Host: ${PUBLIC_HOST}" "https://127.0.0.1/" 2>/dev/null || echo 000)
    if [[ "$code" != 2* && "$code" != 3* ]]; then
        log "WARNING: public endpoint via Apache (Host: ${PUBLIC_HOST}) returned HTTP ${code}."
    fi
}

check_apache
check_ownership_drift
check_unit_drift
check_backend
check_public
