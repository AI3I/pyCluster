#!/usr/bin/env bash
set -euo pipefail

PYCLUSTER_USER="${PYCLUSTER_USER:-pycluster}"
PYCLUSTER_GROUP="${PYCLUSTER_GROUP:-$PYCLUSTER_USER}"
PYCLUSTER_HOME="${PYCLUSTER_HOME:-/home/$PYCLUSTER_USER}"
PYCLUSTER_APP_DIR="${PYCLUSTER_APP_DIR:-$PYCLUSTER_HOME/pyCluster}"
PYCLUSTER_SERVICE_NAME="${PYCLUSTER_SERVICE_NAME:-pycluster.service}"
PYCLUSTER_WEB_SERVICE_NAME="${PYCLUSTER_WEB_SERVICE_NAME:-pyclusterweb.service}"
PYCLUSTER_LEGACY_CTY_REFRESH_SERVICE_NAME="${PYCLUSTER_CTY_REFRESH_SERVICE_NAME:-pycluster-cty-refresh.service}"
PYCLUSTER_LEGACY_CTY_REFRESH_TIMER_NAME="${PYCLUSTER_CTY_REFRESH_TIMER_NAME:-pycluster-cty-refresh.timer}"
PYCLUSTER_DATA_REFRESH_SERVICE_NAME="${PYCLUSTER_DATA_REFRESH_SERVICE_NAME:-pycluster-data-refresh.service}"
PYCLUSTER_DATA_REFRESH_TIMER_NAME="${PYCLUSTER_DATA_REFRESH_TIMER_NAME:-pycluster-data-refresh.timer}"
PYCLUSTER_RETENTION_SERVICE_NAME="${PYCLUSTER_RETENTION_SERVICE_NAME:-pycluster-retention.service}"
PYCLUSTER_RETENTION_TIMER_NAME="${PYCLUSTER_RETENTION_TIMER_NAME:-pycluster-retention.timer}"
PYCLUSTER_REGISTRATION_REMINDERS_SERVICE_NAME="${PYCLUSTER_REGISTRATION_REMINDERS_SERVICE_NAME:-pycluster-registration-reminders.service}"
PYCLUSTER_REGISTRATION_REMINDERS_TIMER_NAME="${PYCLUSTER_REGISTRATION_REMINDERS_TIMER_NAME:-pycluster-registration-reminders.timer}"
PYCLUSTER_UPGRADE_SERVICE_NAME="${PYCLUSTER_UPGRADE_SERVICE_NAME:-pycluster-upgrade.service}"
PYCLUSTER_UPGRADE_PATH_NAME="${PYCLUSTER_UPGRADE_PATH_NAME:-pycluster-upgrade.path}"
PYCLUSTER_UPGRADE_SOURCE_CHECK="${PYCLUSTER_UPGRADE_SOURCE_CHECK:-/usr/local/libexec/pycluster-check-upgrade-source}"
PYCLUSTER_SOURCE_ROOT="${PYCLUSTER_SOURCE_ROOT:-/usr/src/pyCluster}"
PYCLUSTER_SYSTEMD_DIR="${PYCLUSTER_SYSTEMD_DIR:-/etc/systemd/system}"
PYCLUSTER_CONFIG_SRC="${PYCLUSTER_CONFIG_SRC:-config/pycluster.toml}"
PYCLUSTER_CONFIG_DEST="${PYCLUSTER_CONFIG_DEST:-$PYCLUSTER_APP_DIR/config/pycluster.toml}"
PYCLUSTER_PKG_AUTO_INSTALL="${PYCLUSTER_PKG_AUTO_INSTALL:-1}"
PYCLUSTER_PYTHON_LINK="${PYCLUSTER_PYTHON_LINK:-/usr/local/bin/pycluster-python}"
PYCLUSTER_FAIL2BAN_DIR="${PYCLUSTER_FAIL2BAN_DIR:-/etc/fail2ban}"
PYCLUSTER_LOGROTATE_DIR="${PYCLUSTER_LOGROTATE_DIR:-/etc/logrotate.d}"
PYCLUSTER_FAIL2BAN_BADIP_LIST="${PYCLUSTER_FAIL2BAN_BADIP_LIST:-$PYCLUSTER_APP_DIR/config/fail2ban-badip.local}"
PYCLUSTER_FAIL2BAN_BADIP_STATE="${PYCLUSTER_FAIL2BAN_BADIP_STATE:-$PYCLUSTER_APP_DIR/data/fail2ban-badip-applied.txt}"
PYCLUSTER_SYSOP_BOOTSTRAP_NOTE="${PYCLUSTER_SYSOP_BOOTSTRAP_NOTE:-/root/pycluster-initial-sysop.txt}"
PYCLUSTER_BACKUP_DIR="${PYCLUSTER_BACKUP_DIR:-/root/pycluster-backups}"
PYCLUSTER_TMP_SWAPFILE="${PYCLUSTER_TMP_SWAPFILE:-/swapfile-pycluster}"
PYCLUSTER_TMP_SWAP_MB="${PYCLUSTER_TMP_SWAP_MB:-1024}"
PYCLUSTER_DEPLOYMENT_STATE="${PYCLUSTER_DEPLOYMENT_STATE:-$PYCLUSTER_APP_DIR/data/deployment-state.toml}"

repo_root() {
  local src
  src="${BASH_SOURCE[0]}"
  while [ -h "$src" ]; do
    src="$(readlink "$src")"
  done
  cd "$(dirname "$src")/.." && pwd
}

# The git checkout console upgrades run from. A plain copy (no .git) used for
# a manual upgrade must not repoint the upgrade worker away from the checkout.
upgrade_source_root() {
  local root
  root="$(repo_root)"
  if [ -d "$root/.git" ]; then
    printf '%s' "$root"
  else
    printf '%s' "$PYCLUSTER_SOURCE_ROOT"
  fi
}

refresh_source_tags_best_effort() {
  local root
  root="$(repo_root)"
  [ -d "$root/.git" ] || return 0
  if git -c "safe.directory=$root" -C "$root" fetch --tags --prune --force origin >/dev/null 2>&1; then
    log "release tags refreshed from origin"
  else
    warn "release tags could not be refreshed; continuing with the existing checkout"
  fi
}

log() {
  printf '[pycluster] %s\n' "$*"
}

warn() {
  printf '[pycluster] WARNING: %s\n' "$*" >&2
}

die() {
  printf '[pycluster] ERROR: %s\n' "$*" >&2
  exit 1
}

timestamp_utc() {
  date -u +%Y%m%d_%H%M%S
}

is_interactive_tty() {
  [ -t 0 ] && [ -t 1 ]
}

prompt_yes_no() {
  local prompt="$1"
  local default="${2:-}"
  local answer="" hint=""
  case "$default" in
    y|Y|yes|YES) hint=" [Y/n]" ;;
    n|N|no|NO) hint=" [y/N]" ;;
    *) hint=" [y/n]" ;;
  esac
  while true; do
    printf '%s%s ' "$prompt" "$hint"
    IFS= read -r answer || return 1
    answer="${answer:-$default}"
    case "${answer,,}" in
      y|yes) return 0 ;;
      n|no) return 1 ;;
    esac
  done
}

prompt_value() {
  local prompt="$1"
  local default="${2:-}"
  local answer=""
  if [ -n "$default" ]; then
    printf '%s [%s] ' "$prompt" "$default" >&2
  else
    printf '%s ' "$prompt" >&2
  fi
  IFS= read -r answer || return 1
  printf '%s' "${answer:-$default}"
}

os_release_value() {
  local key="$1"
  [ -r /etc/os-release ] || return 1
  awk -F= -v key="$key" '$1 == key {gsub(/^"/, "", $2); gsub(/"$/, "", $2); print $2}' /etc/os-release
}

os_id() {
  os_release_value ID
}

os_like() {
  os_release_value ID_LIKE
}

pkg_manager() {
  if command -v apt-get >/dev/null 2>&1; then
    printf 'apt'
    return
  fi
  if command -v dnf >/dev/null 2>&1; then
    printf 'dnf'
    return
  fi
  if command -v yum >/dev/null 2>&1; then
    printf 'yum'
    return
  fi
  return 1
}

mem_total_mb() {
  awk '/MemTotal:/ {printf "%d\n", $2 / 1024}' /proc/meminfo 2>/dev/null || printf '0\n'
}

swap_total_mb() {
  awk '/SwapTotal:/ {printf "%d\n", $2 / 1024}' /proc/meminfo 2>/dev/null || printf '0\n'
}

maybe_enable_temp_swap() {
  local mem_mb swap_mb
  mem_mb="$(mem_total_mb)"
  swap_mb="$(swap_total_mb)"
  if [ "${mem_mb:-0}" -ge 1400 ] || [ "${swap_mb:-0}" -gt 0 ]; then
    return 0
  fi
  if [ -e "$PYCLUSTER_TMP_SWAPFILE" ]; then
    return 0
  fi
  if ! command -v swapon >/dev/null 2>&1 || ! command -v mkswap >/dev/null 2>&1; then
    return 0
  fi
  log "enabling temporary swap (${PYCLUSTER_TMP_SWAP_MB}MB) for package installation"
  if command -v fallocate >/dev/null 2>&1; then
    fallocate -l "${PYCLUSTER_TMP_SWAP_MB}M" "$PYCLUSTER_TMP_SWAPFILE"
  else
    dd if=/dev/zero of="$PYCLUSTER_TMP_SWAPFILE" bs=1M count="$PYCLUSTER_TMP_SWAP_MB" status=none
  fi
  chmod 600 "$PYCLUSTER_TMP_SWAPFILE"
  mkswap "$PYCLUSTER_TMP_SWAPFILE" >/dev/null
  swapon "$PYCLUSTER_TMP_SWAPFILE"
}

disable_temp_swap() {
  if [ -e "$PYCLUSTER_TMP_SWAPFILE" ]; then
    swapoff "$PYCLUSTER_TMP_SWAPFILE" >/dev/null 2>&1 || true
    rm -f "$PYCLUSTER_TMP_SWAPFILE"
  fi
}



# Accurate UTC is a protocol requirement here, not general hygiene. Spot
# timestamps travel to every linked node in PC11/PC61 frames and are summarized
# to peers in PY09, so a skewed clock corrupts duplicate suppression on this
# node and feeds bad timestamps to everyone downstream of it.
# SA818 radio modules (SHARI boards): installs this release's sa818 tool as
# /usr/local/bin/sa818 and sa818.service (re-sends /etc/sa818.conf at boot),
# and lets pyCluster's group edit /etc/sa818.conf so the SysOp console's SA818
# page can save settings without root. Radio hosts only; hosts without an
# /etc/sa818.conf get the tool but the boot unit stays off.
install_sa818_support() {
  radio_host || return 0
  local root src unit
  root="$(repo_root)"
  src="$root/src/pycluster/sa818.py"
  unit="$root/deploy/systemd/sa818.service"
  [ -f "$src" ] || return 0
  if [ -f /usr/local/bin/sa818 ] && ! cmp -s "$src" /usr/local/bin/sa818 \
     && [ ! -e /usr/local/bin/sa818.bkp ] && ! grep -q "Shared by pyCluster, pyPBBS and pyAPRS" /usr/local/bin/sa818; then
    cp -p /usr/local/bin/sa818 /usr/local/bin/sa818.bkp
    log "kept the previous sa818 tool as /usr/local/bin/sa818.bkp"
  fi
  install -m 0755 -o root -g root "$src" /usr/local/bin/sa818
  if [ -f "$unit" ] && ! cmp -s "$unit" /etc/systemd/system/sa818.service; then
    install -m 0644 -o root -g root "$unit" /etc/systemd/system/sa818.service
    systemctl daemon-reload
  fi
  if [ -f /etc/sa818.conf ]; then
    chgrp "$PYCLUSTER_GROUP" /etc/sa818.conf 2>/dev/null || true
    chmod 0664 /etc/sa818.conf
    systemctl enable sa818.service >/dev/null 2>&1 || true
  fi
}

time_sync_provider() {
  local unit
  for unit in chronyd.service chrony.service systemd-timesyncd.service ntpd.service ntpsec.service openntpd.service; do
    if systemctl is-active "$unit" >/dev/null 2>&1; then
      printf '%s' "$unit"
      return 0
    fi
  done
  return 1
}

timedatectl_property() {
  command -v timedatectl >/dev/null 2>&1 || return 1
  timedatectl show --property="$1" --value 2>/dev/null
}

time_sync_status_line() {
  local provider state ntp synced
  provider="$(time_sync_provider 2>/dev/null)" || provider="none"
  synced="$(timedatectl_property NTPSynchronized 2>/dev/null || printf '')"
  ntp="$(timedatectl_property NTP 2>/dev/null || printf '')"
  if [ "$synced" = "yes" ]; then
    state="synchronized"
  elif [ "$ntp" = "yes" ]; then
    state="enabled, not yet synchronized"
  elif [ -n "$ntp" ] || [ -n "$synced" ]; then
    state="NOT synchronized"
  else
    state="unknown"
  fi
  printf '%s (%s)' "$provider" "$state"
}

ensure_time_sync_packages() {
  # Only install when nothing already synchronizes the clock. Replacing a
  # working systemd-timesyncd with chrony would be a disruptive change the
  # operator did not ask for, and on Debian the two conflict outright.
  if time_sync_provider >/dev/null 2>&1; then
    return 0
  fi
  local mgr
  mgr="$(pkg_manager)" || return 0
  case "$mgr" in
    apt|dnf|yum)
      install_packages chrony || warn "could not install chrony; configure a time source manually"
      ;;
  esac
}

enable_time_sync_service() {
  local unit
  for unit in chronyd.service chrony.service systemd-timesyncd.service; do
    if systemctl list-unit-files "$unit" >/dev/null 2>&1; then
      systemctl enable "$unit" >/dev/null 2>&1 || true
      systemctl start "$unit" >/dev/null 2>&1 || true
      break
    fi
  done
  # Harmless when a provider is already running; converges hosts where an NTP
  # service is installed but synchronization was switched off.
  if command -v timedatectl >/dev/null 2>&1; then
    timedatectl set-ntp true >/dev/null 2>&1 || true
  fi
  if time_sync_provider >/dev/null 2>&1; then
    log "time synchronization: $(time_sync_status_line)"
  else
    # Not fatal: containers and some virtual machines inherit the host clock,
    # and refusing to install there would be wrong.
    warn "no time synchronization service is running. pyCluster stamps spots with UTC and shares them with linked nodes; a skewed clock corrupts duplicate suppression here and upstream. Install chrony, or ensure the host supplies an accurate clock."
  fi
}

python_version_ok() {
  local bin="$1"
  [ -x "$bin" ] || return 1
  "$bin" -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 1)' >/dev/null 2>&1
}

selected_python_bin() {
  local bin
  for bin in \
    /usr/bin/python3.13 \
    /usr/bin/python3.12 \
    /usr/bin/python3.11 \
    /usr/local/bin/python3.13 \
    /usr/local/bin/python3.12 \
    /usr/local/bin/python3.11 \
    /usr/bin/python3
  do
    if python_version_ok "$bin"; then
      printf '%s' "$bin"
      return 0
    fi
  done
  return 1
}

ensure_supported_python() {
  local mgr current
  if current="$(selected_python_bin)"; then
    ln -sf "$current" "$PYCLUSTER_PYTHON_LINK"
    return 0
  fi

  mgr="$(pkg_manager)" || die "no supported package manager found"
  case "$mgr" in
    apt)
      die "Python 3.11+ is required; install a newer Python runtime on this host"
      ;;
    dnf|yum)
      install_packages python3.12 || install_packages python3.11
      ;;
  esac

  current="$(selected_python_bin)" || die "unable to locate Python 3.11+ after package install"
  ln -sf "$current" "$PYCLUSTER_PYTHON_LINK"
}

require_root() {
  [ "$(id -u)" -eq 0 ] || die "run as root"
}

ensure_group() {
  getent group "$PYCLUSTER_GROUP" >/dev/null || groupadd --system "$PYCLUSTER_GROUP"
}

ensure_user() {
  if ! id -u "$PYCLUSTER_USER" >/dev/null 2>&1; then
    useradd \
      --system \
      --create-home \
      --home-dir "$PYCLUSTER_HOME" \
      --gid "$PYCLUSTER_GROUP" \
      --shell /bin/bash \
      "$PYCLUSTER_USER"
  fi
}

ensure_layout() {
  install -d -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" "$PYCLUSTER_APP_DIR"
  install -d -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" "$PYCLUSTER_APP_DIR/data"
  install -d -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" "$PYCLUSTER_APP_DIR/logs"
  install -d -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" "$PYCLUSTER_APP_DIR/config"
  install -d -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" -m 0750 /var/log/pycluster
  touch /var/log/pycluster/authfail.log
  chown "$PYCLUSTER_USER:$PYCLUSTER_GROUP" /var/log/pycluster/authfail.log
  chmod 0640 /var/log/pycluster/authfail.log
}

ensure_runtime_ownership() {
  if [ -d "$PYCLUSTER_APP_DIR" ]; then
    chown -R "$PYCLUSTER_USER:$PYCLUSTER_GROUP" "$PYCLUSTER_APP_DIR"
  fi
}

toml_string() {
  local value="$1"
  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  printf '%s' "$value"
}

write_deployment_state() {
  local action="$1"
  local root version commit dirty tmp state_dir
  root="$(repo_root)"
  version="$(sed -nE 's/^__version__[[:space:]]*=[[:space:]]*"([^"]+)"/\1/p' "$root/src/pycluster/__init__.py" | head -n 1)"
  commit="unknown"
  dirty="false"
  if [ -d "$root/.git" ]; then
    commit="$(git -C "$root" rev-parse HEAD 2>/dev/null || printf unknown)"
    [ -z "$(git -C "$root" status --porcelain 2>/dev/null)" ] || dirty="true"
  fi
  state_dir="$(dirname "$PYCLUSTER_DEPLOYMENT_STATE")"
  if [ ! -d "$state_dir" ]; then
    install -d -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" "$state_dir"
  fi
  tmp="$(mktemp "${PYCLUSTER_DEPLOYMENT_STATE}.tmp.XXXXXX")"
  {
    printf 'schema = 1\n'
    printf 'action = "%s"\n' "$(toml_string "$action")"
    printf 'completed_utc = "%s"\n' "$(date -u --iso-8601=seconds)"
    printf 'version = "%s"\n' "$(toml_string "${version:-unknown}")"
    printf 'source_root = "%s"\n' "$(toml_string "$(upgrade_source_root)")"
    printf 'deployed_from = "%s"\n' "$(toml_string "$root")"
    printf 'source_commit = "%s"\n' "$(toml_string "$commit")"
    printf 'source_dirty = %s\n' "$dirty"
  } >"$tmp"
  chown "$PYCLUSTER_USER:$PYCLUSTER_GROUP" "$tmp"
  chmod 0640 "$tmp"
  mv -f "$tmp" "$PYCLUSTER_DEPLOYMENT_STATE"
  if [ "$action" = "upgrade" ]; then
    # A successful manual upgrade supersedes any failed/running console attempt.
    rm -f "$PYCLUSTER_APP_DIR/data/upgrade-status.json"
  fi
}

backup_runtime_snapshot() {
  local label="$1"
  local archive parent base rel
  local -a paths=()
  [ -d "$PYCLUSTER_APP_DIR" ] || return 0
  parent="$(dirname "$PYCLUSTER_APP_DIR")"
  base="$(basename "$PYCLUSTER_APP_DIR")"
  for rel in config data logs; do
    if [ -e "$PYCLUSTER_APP_DIR/$rel" ]; then
      paths+=("$base/$rel")
    fi
  done
  [ "${#paths[@]}" -gt 0 ] || return 0
  install -d -m 0700 "$PYCLUSTER_BACKUP_DIR"
  archive="$PYCLUSTER_BACKUP_DIR/${label}_$(timestamp_utc).tar.gz"
  tar -C "$parent" -czf "$archive" "${paths[@]}"
  chmod 0600 "$archive" >/dev/null 2>&1 || true
  log "backup snapshot written to $archive"
}

ensure_selinux_contexts() {
  if command -v restorecon >/dev/null 2>&1; then
    restorecon -RF "$PYCLUSTER_HOME" >/dev/null 2>&1 || true
  fi
}

remove_legacy_cty_refresh_units() {
  systemctl disable --now "$PYCLUSTER_LEGACY_CTY_REFRESH_TIMER_NAME" >/dev/null 2>&1 || true
  rm -f \
    "$PYCLUSTER_SYSTEMD_DIR/$PYCLUSTER_LEGACY_CTY_REFRESH_SERVICE_NAME" \
    "$PYCLUSTER_SYSTEMD_DIR/$PYCLUSTER_LEGACY_CTY_REFRESH_TIMER_NAME"
}

sync_tree() {
  local root
  root="$(repo_root)"
  rsync -a \
    --delete \
    --exclude '.git/' \
    --exclude '.pytest_cache/' \
    --exclude '__pycache__/' \
    --exclude '*.pyc' \
    --exclude 'config/' \
    --exclude 'data/' \
    --exclude 'logs/' \
    "$root"/ "$PYCLUSTER_APP_DIR"/
  chown -R "$PYCLUSTER_USER:$PYCLUSTER_GROUP" "$PYCLUSTER_APP_DIR"
}

install_config_if_missing() {
  local root
  root="$(repo_root)"
  if [ ! -f "$PYCLUSTER_CONFIG_DEST" ]; then
    install -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" -m 0640 \
      "$root/$PYCLUSTER_CONFIG_SRC" "$PYCLUSTER_CONFIG_DEST"
  fi
}

install_optional_config_if_missing() {
  local relative_src="$1"
  local dest_name="$2"
  local root dest
  root="$(repo_root)"
  dest="$(dirname "$PYCLUSTER_CONFIG_DEST")/$dest_name"
  if [ ! -f "$dest" ] && [ -f "$root/$relative_src" ]; then
    install -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" -m 0640 \
      "$root/$relative_src" "$dest"
  fi
}

validate_or_refresh_strings_toml() {
  local root src dest baseline backup merged ts
  root="$(repo_root)"
  src="$root/config/strings.toml"
  dest="$(dirname "$PYCLUSTER_CONFIG_DEST")/strings.toml"
  baseline="$(dirname "$PYCLUSTER_CONFIG_DEST")/strings.defaults.toml"
  [ -f "$src" ] || return 0
  if [ ! -f "$dest" ]; then
    install -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" -m 0640 "$src" "$dest"
    install -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" -m 0640 "$src" "$baseline"
    return 0
  fi
  if "$PYCLUSTER_PYTHON_LINK" - "$dest" >/dev/null 2>&1 <<'PY'; then
import sys
import tomllib
from pathlib import Path

tomllib.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
PY
    ts="$(timestamp_utc)"
    backup="$dest.preupgrade_$ts"
    merged="$dest.merged_$ts"
    if ! "$PYCLUSTER_PYTHON_LINK" "$root/scripts/merge_strings_catalog.py" \
      --bundled "$src" --runtime "$dest" --baseline "$baseline" --output "$merged"; then
      rm -f "$merged"
      die "unable to merge bundled strings into $dest"
    fi
    if ! cmp -s "$dest" "$merged"; then
      log "backing up the operator string catalog to $backup"
      cp -a "$dest" "$backup"
      install -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" -m 0640 "$merged" "$dest"
    fi
    rm -f "$merged"
    install -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" -m 0640 "$src" "$baseline"
    return 0
  fi
  ts="$(timestamp_utc)"
  backup="$dest.invalid_$ts"
  warn "invalid strings.toml detected; backing it up to $backup and installing bundled defaults"
  cp -a "$dest" "$backup"
  install -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" -m 0640 "$src" "$dest"
  install -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" -m 0640 "$src" "$baseline"
}

normalize_country_data_config_paths() {
  [ -f "$PYCLUSTER_CONFIG_DEST" ] || return 0
  "$PYCLUSTER_PYTHON_LINK" - "$PYCLUSTER_CONFIG_DEST" <<'PY'
from pathlib import Path
import re
import sys

path = Path(sys.argv[1])
text = path.read_text(encoding="utf-8")
updated = text
for key, filename in (("cty_dat_path", "cty.dat"), ("wpxloc_raw_path", "wpxloc.raw")):
    pattern = re.compile(
        rf"^(\s*{re.escape(key)}\s*=\s*)([\"'])\.?/?fixtures/live/dxspider/{re.escape(filename)}\2\s*$",
        re.IGNORECASE | re.MULTILINE,
    )
    updated = pattern.sub(rf'\1"./data/{filename}"', updated)
if updated != text:
    backup = path.with_suffix(path.suffix + ".country-paths.bak")
    backup.write_text(text, encoding="utf-8")
    path.write_text(updated, encoding="utf-8")
PY
  chown "$PYCLUSTER_USER:$PYCLUSTER_GROUP" "$PYCLUSTER_CONFIG_DEST" "$PYCLUSTER_CONFIG_DEST.country-paths.bak" >/dev/null 2>&1 || true
}

install_or_refresh_service() {
  local root escaped_root escaped_app escaped_python unit target
  root="$(repo_root)"
  escaped_root="$(upgrade_source_root | sed 's/[\\&|]/\\&/g')"
  escaped_app="$(printf '%s' "$PYCLUSTER_APP_DIR" | sed 's/[\\&|]/\\&/g')"
  escaped_python="$(printf '%s' "$PYCLUSTER_PYTHON_LINK" | sed 's/[\\&|]/\\&/g')"
  install -d -o root -g root -m 0755 "$(dirname "$PYCLUSTER_UPGRADE_SOURCE_CHECK")"
  install -o root -g root -m 0755 "$root/deploy/check-upgrade-source.sh" "$PYCLUSTER_UPGRADE_SOURCE_CHECK"
  for unit in \
    pycluster.service \
    pyclusterweb.service \
    pycluster-data-refresh.service \
    pycluster-data-refresh.timer \
    pycluster-retention.service \
    pycluster-retention.timer \
    pycluster-registration-reminders.service \
    pycluster-registration-reminders.timer \
    pycluster-upgrade.service \
    pycluster-upgrade.path
  do
    case "$unit" in
      pycluster.service) target="$PYCLUSTER_SERVICE_NAME" ;;
      pyclusterweb.service) target="$PYCLUSTER_WEB_SERVICE_NAME" ;;
      pycluster-data-refresh.service) target="$PYCLUSTER_DATA_REFRESH_SERVICE_NAME" ;;
      pycluster-data-refresh.timer) target="$PYCLUSTER_DATA_REFRESH_TIMER_NAME" ;;
      pycluster-retention.service) target="$PYCLUSTER_RETENTION_SERVICE_NAME" ;;
      pycluster-retention.timer) target="$PYCLUSTER_RETENTION_TIMER_NAME" ;;
      pycluster-registration-reminders.service) target="$PYCLUSTER_REGISTRATION_REMINDERS_SERVICE_NAME" ;;
      pycluster-registration-reminders.timer) target="$PYCLUSTER_REGISTRATION_REMINDERS_TIMER_NAME" ;;
      pycluster-upgrade.service) target="$PYCLUSTER_UPGRADE_SERVICE_NAME" ;;
      pycluster-upgrade.path) target="$PYCLUSTER_UPGRADE_PATH_NAME" ;;
    esac
    install -o root -g root -m 0644 "$root/deploy/systemd/$unit" "$PYCLUSTER_SYSTEMD_DIR/$target"
    sed -i \
      -e "s|/usr/src/pyCluster|$escaped_root|g" \
      -e "s|/home/pycluster/pyCluster|$escaped_app|g" \
      -e "s|/usr/local/bin/pycluster-python|$escaped_python|g" \
      -e "s|/usr/local/libexec/pycluster-check-upgrade-source|$PYCLUSTER_UPGRADE_SOURCE_CHECK|g" \
      -e "s|pycluster.service|$PYCLUSTER_SERVICE_NAME|g" \
      -e "s|pyclusterweb.service|$PYCLUSTER_WEB_SERVICE_NAME|g" \
      -e "s|pycluster-data-refresh.service|$PYCLUSTER_DATA_REFRESH_SERVICE_NAME|g" \
      -e "s|pycluster-retention.service|$PYCLUSTER_RETENTION_SERVICE_NAME|g" \
      -e "s|pycluster-registration-reminders.service|$PYCLUSTER_REGISTRATION_REMINDERS_SERVICE_NAME|g" \
      -e "s|pycluster-upgrade.service|$PYCLUSTER_UPGRADE_SERVICE_NAME|g" \
      -e "s|^User=pycluster$|User=$PYCLUSTER_USER|" \
      -e "s|^Group=pycluster$|Group=$PYCLUSTER_GROUP|" \
      "$PYCLUSTER_SYSTEMD_DIR/$target"
  done
  remove_legacy_cty_refresh_units
  systemctl daemon-reload
}

service_is_active() {
  systemctl is-active --quiet "$PYCLUSTER_SERVICE_NAME"
}

web_service_is_active() {
  systemctl is-active --quiet "$PYCLUSTER_WEB_SERVICE_NAME"
}

wait_for_systemd_active() {
  local unit="$1"
  local timeout="${2:-30}"
  local start now state
  start="$(date +%s)"
  while true; do
    state="$(systemctl is-active "$unit" 2>/dev/null || true)"
    case "$state" in
      active)
        return 0
        ;;
      failed|inactive|deactivating)
        return 1
        ;;
    esac
    now="$(date +%s)"
    if [ $((now - start)) -ge "$timeout" ]; then
      return 1
    fi
    sleep 1
  done
}

wait_for_runtime_ready() {
  local timeout="${1:-45}" root
  root="$(repo_root)"
  (
    cd "$PYCLUSTER_APP_DIR" &&
    PYTHONPATH="$root/src" "$PYCLUSTER_PYTHON_LINK" "$root/deploy/runtime_health.py" \
      --config "$PYCLUSTER_CONFIG_DEST" --timeout "$timeout"
  )
}

report_runtime_failure() {
  warn "runtime health verification failed; recent service state follows"
  systemctl --no-pager --full status "$PYCLUSTER_SERVICE_NAME" "$PYCLUSTER_WEB_SERVICE_NAME" >&2 || true
  journalctl --no-pager -n 80 -u "$PYCLUSTER_SERVICE_NAME" -u "$PYCLUSTER_WEB_SERVICE_NAME" >&2 || true
}

restart_service_hard() {
  systemctl restart "$PYCLUSTER_SERVICE_NAME"
}

restart_web_service_hard() {
  systemctl restart "$PYCLUSTER_WEB_SERVICE_NAME"
}

enable_service() {
  systemctl enable "$PYCLUSTER_SERVICE_NAME" >/dev/null
  systemctl enable "$PYCLUSTER_WEB_SERVICE_NAME" >/dev/null
  systemctl enable --now "$PYCLUSTER_DATA_REFRESH_TIMER_NAME" >/dev/null
  systemctl enable --now "$PYCLUSTER_RETENTION_TIMER_NAME" >/dev/null
  systemctl enable --now "$PYCLUSTER_REGISTRATION_REMINDERS_TIMER_NAME" >/dev/null
  systemctl enable --now "$PYCLUSTER_UPGRADE_PATH_NAME" >/dev/null
}

disable_service() {
  systemctl disable "$PYCLUSTER_SERVICE_NAME" >/dev/null 2>&1 || true
  systemctl disable "$PYCLUSTER_WEB_SERVICE_NAME" >/dev/null 2>&1 || true
  systemctl disable --now "$PYCLUSTER_DATA_REFRESH_TIMER_NAME" >/dev/null 2>&1 || true
  systemctl disable --now "$PYCLUSTER_LEGACY_CTY_REFRESH_TIMER_NAME" >/dev/null 2>&1 || true
  systemctl disable --now "$PYCLUSTER_RETENTION_TIMER_NAME" >/dev/null 2>&1 || true
  systemctl disable --now "$PYCLUSTER_REGISTRATION_REMINDERS_TIMER_NAME" >/dev/null 2>&1 || true
  systemctl disable --now "$PYCLUSTER_UPGRADE_PATH_NAME" >/dev/null 2>&1 || true
}

stop_service() {
  systemctl stop "$PYCLUSTER_SERVICE_NAME" >/dev/null 2>&1 || true
  systemctl stop "$PYCLUSTER_WEB_SERVICE_NAME" >/dev/null 2>&1 || true
  systemctl stop "$PYCLUSTER_DATA_REFRESH_SERVICE_NAME" >/dev/null 2>&1 || true
  systemctl stop "$PYCLUSTER_DATA_REFRESH_TIMER_NAME" >/dev/null 2>&1 || true
  systemctl stop "$PYCLUSTER_LEGACY_CTY_REFRESH_TIMER_NAME" >/dev/null 2>&1 || true
  systemctl stop "$PYCLUSTER_RETENTION_SERVICE_NAME" >/dev/null 2>&1 || true
  systemctl stop "$PYCLUSTER_RETENTION_TIMER_NAME" >/dev/null 2>&1 || true
  systemctl stop "$PYCLUSTER_REGISTRATION_REMINDERS_SERVICE_NAME" >/dev/null 2>&1 || true
  systemctl stop "$PYCLUSTER_REGISTRATION_REMINDERS_TIMER_NAME" >/dev/null 2>&1 || true
  systemctl stop "$PYCLUSTER_UPGRADE_PATH_NAME" >/dev/null 2>&1 || true
}

capture_maintenance_service_state() {
  PYCLUSTER_CORE_WAS_ACTIVE=0
  PYCLUSTER_WEB_WAS_ACTIVE=0
  PYCLUSTER_DATA_TIMER_WAS_ACTIVE=0
  PYCLUSTER_RETENTION_TIMER_WAS_ACTIVE=0
  PYCLUSTER_REGISTRATION_REMINDERS_TIMER_WAS_ACTIVE=0
  PYCLUSTER_UPGRADE_PATH_WAS_ACTIVE=0
  systemctl is-active --quiet "$PYCLUSTER_SERVICE_NAME" && PYCLUSTER_CORE_WAS_ACTIVE=1 || true
  systemctl is-active --quiet "$PYCLUSTER_WEB_SERVICE_NAME" && PYCLUSTER_WEB_WAS_ACTIVE=1 || true
  systemctl is-active --quiet "$PYCLUSTER_DATA_REFRESH_TIMER_NAME" && PYCLUSTER_DATA_TIMER_WAS_ACTIVE=1 || true
  systemctl is-active --quiet "$PYCLUSTER_RETENTION_TIMER_NAME" && PYCLUSTER_RETENTION_TIMER_WAS_ACTIVE=1 || true
  systemctl is-active --quiet "$PYCLUSTER_REGISTRATION_REMINDERS_TIMER_NAME" && PYCLUSTER_REGISTRATION_REMINDERS_TIMER_WAS_ACTIVE=1 || true
  systemctl is-active --quiet "$PYCLUSTER_UPGRADE_PATH_NAME" && PYCLUSTER_UPGRADE_PATH_WAS_ACTIVE=1 || true
}

restore_maintenance_service_state() {
  local rc=$?
  trap - EXIT INT TERM
  if [ "$rc" -ne 0 ]; then
    warn "maintenance failed; restoring services that were active before shutdown"
    [ "${PYCLUSTER_CORE_WAS_ACTIVE:-0}" = "1" ] && systemctl start "$PYCLUSTER_SERVICE_NAME" >/dev/null 2>&1 || true
    [ "${PYCLUSTER_WEB_WAS_ACTIVE:-0}" = "1" ] && systemctl start "$PYCLUSTER_WEB_SERVICE_NAME" >/dev/null 2>&1 || true
    [ "${PYCLUSTER_DATA_TIMER_WAS_ACTIVE:-0}" = "1" ] && systemctl start "$PYCLUSTER_DATA_REFRESH_TIMER_NAME" >/dev/null 2>&1 || true
    [ "${PYCLUSTER_RETENTION_TIMER_WAS_ACTIVE:-0}" = "1" ] && systemctl start "$PYCLUSTER_RETENTION_TIMER_NAME" >/dev/null 2>&1 || true
    [ "${PYCLUSTER_REGISTRATION_REMINDERS_TIMER_WAS_ACTIVE:-0}" = "1" ] && systemctl start "$PYCLUSTER_REGISTRATION_REMINDERS_TIMER_NAME" >/dev/null 2>&1 || true
    [ "${PYCLUSTER_UPGRADE_PATH_WAS_ACTIVE:-0}" = "1" ] && systemctl start "$PYCLUSTER_UPGRADE_PATH_NAME" >/dev/null 2>&1 || true
  fi
  exit "$rc"
}

arm_maintenance_failure_recovery() {
  capture_maintenance_service_state
  trap restore_maintenance_service_state EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
}

disarm_maintenance_failure_recovery() {
  trap - EXIT INT TERM
}

refresh_runtime_data_best_effort() {
  local cmd
  cmd=("$PYCLUSTER_PYTHON_LINK" "$PYCLUSTER_APP_DIR/scripts/update_cty.py" --config "$PYCLUSTER_CONFIG_DEST")
  if cd "$PYCLUSTER_APP_DIR" && runuser -u "$PYCLUSTER_USER" -- "${cmd[@]}"; then
    log "Runtime data refresh succeeded"
  else
    log "Runtime data refresh skipped or failed; keeping existing local copies"
  fi
}

refresh_cty_best_effort() {
  refresh_runtime_data_best_effort
}

install_or_refresh_fail2ban() {
  local root
  root="$(repo_root)"
  install -d -m 0755 "$PYCLUSTER_FAIL2BAN_DIR/filter.d" "$PYCLUSTER_FAIL2BAN_DIR/jail.d" "$PYCLUSTER_FAIL2BAN_DIR/action.d"
  install -o root -g root -m 0644 \
    "$root/deploy/fail2ban/filter.d/pycluster-auth-core.conf" \
    "$PYCLUSTER_FAIL2BAN_DIR/filter.d/pycluster-auth-core.conf"
  install -o root -g root -m 0644 \
    "$root/deploy/fail2ban/filter.d/pycluster-auth-web.conf" \
    "$PYCLUSTER_FAIL2BAN_DIR/filter.d/pycluster-auth-web.conf"
  install -o root -g root -m 0644 \
    "$root/deploy/fail2ban/filter.d/pycluster-auth-telnet.conf" \
    "$PYCLUSTER_FAIL2BAN_DIR/filter.d/pycluster-auth-telnet.conf"
  install -o root -g root -m 0644 \
    "$root/deploy/fail2ban/filter.d/pycluster-auth-scanner.conf" \
    "$PYCLUSTER_FAIL2BAN_DIR/filter.d/pycluster-auth-scanner.conf"
  install -o root -g root -m 0644 \
    "$root/deploy/fail2ban/action.d/pycluster-lock-account.conf" \
    "$PYCLUSTER_FAIL2BAN_DIR/action.d/pycluster-lock-account.conf"
  install -o root -g root -m 0644 \
    "$root/deploy/fail2ban/jail.d/pycluster-core.local" \
    "$PYCLUSTER_FAIL2BAN_DIR/jail.d/pycluster-core.local"
  install -o root -g root -m 0644 \
    "$root/deploy/fail2ban/jail.d/pycluster-web.local" \
    "$PYCLUSTER_FAIL2BAN_DIR/jail.d/pycluster-web.local"
  install -o root -g root -m 0644 \
    "$root/deploy/fail2ban/jail.d/pycluster-telnet.local" \
    "$PYCLUSTER_FAIL2BAN_DIR/jail.d/pycluster-telnet.local"
  install -o root -g root -m 0644 \
    "$root/deploy/fail2ban/jail.d/pycluster-scanner.local" \
    "$PYCLUSTER_FAIL2BAN_DIR/jail.d/pycluster-scanner.local"
  # Clean up the legacy override without changing the host's SSH jail policy.
  rm -f "$PYCLUSTER_FAIL2BAN_DIR/jail.d/pycluster-disable-defaults.local"
}

install_or_refresh_logrotate() {
  local root
  root="$(repo_root)"
  install -d -m 0755 "$PYCLUSTER_LOGROTATE_DIR"
  if [ ! -f "$root/deploy/logrotate/pycluster" ]; then
    echo "[pycluster] warning: logrotate template is missing; leaving existing logrotate config in place" >&2
    return 0
  fi
  install -o root -g root -m 0644 \
    "$root/deploy/logrotate/pycluster" \
    "$PYCLUSTER_LOGROTATE_DIR/pycluster"
}

apply_imported_fail2ban_badips() {
  local client current prev tmp entry jail
  client="/usr/bin/fail2ban-client"
  if [ ! -x "$client" ]; then
    return 0
  fi
  if ! systemctl list-unit-files fail2ban.service >/dev/null 2>&1; then
    return 0
  fi
  install -d -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" "$PYCLUSTER_APP_DIR/data"
  tmp="$(mktemp)"
  if [ -f "$PYCLUSTER_FAIL2BAN_BADIP_LIST" ]; then
    grep -v '^[[:space:]]*#' "$PYCLUSTER_FAIL2BAN_BADIP_LIST" | sed '/^[[:space:]]*$/d' | sort -u >"$tmp" || true
  else
    : >"$tmp"
  fi
  if [ -f "$PYCLUSTER_FAIL2BAN_BADIP_STATE" ]; then
    prev="$(mktemp)"
    sort -u "$PYCLUSTER_FAIL2BAN_BADIP_STATE" >"$prev" || true
  else
    prev="$(mktemp)"
    : >"$prev"
  fi
  for entry in $(comm -23 "$prev" "$tmp"); do
    for jail in pycluster-core-auth pycluster-web-auth pycluster-telnet-auth pycluster-telnet-scanner; do
      "$client" set "$jail" unbanip "$entry" >/dev/null 2>&1 || true
    done
  done
  for entry in $(comm -13 "$prev" "$tmp"); do
    for jail in pycluster-core-auth pycluster-web-auth pycluster-telnet-auth pycluster-telnet-scanner; do
      "$client" set "$jail" banip "$entry" >/dev/null 2>&1 || true
    done
  done
  install -d -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" "$(dirname "$PYCLUSTER_FAIL2BAN_BADIP_STATE")"
  install -o "$PYCLUSTER_USER" -g "$PYCLUSTER_GROUP" -m 0640 "$tmp" "$PYCLUSTER_FAIL2BAN_BADIP_STATE"
  rm -f "$tmp" "$prev"
}

ensure_fail2ban_packages() {
  local mgr
  mgr="$(pkg_manager)" || die "no supported package manager found"
  case "$mgr" in
    apt)
      install_packages fail2ban
      ;;
    dnf|yum)
      if [ "$(os_id)" != "fedora" ]; then
        install_packages epel-release || true
      fi
      install_packages fail2ban
      ;;
  esac
}

enable_fail2ban_service() {
  if systemctl list-unit-files fail2ban.service >/dev/null 2>&1; then
    systemctl enable fail2ban >/dev/null 2>&1 || true
    systemctl restart fail2ban
  fi
}

bootstrap_sysop_account() {
  if (
    cd "$PYCLUSTER_APP_DIR" &&
    PYTHONPATH=src "$PYCLUSTER_PYTHON_LINK" scripts/bootstrap_sysop.py \
      --config "$PYCLUSTER_CONFIG_DEST" \
      --output "$PYCLUSTER_SYSOP_BOOTSTRAP_NOTE"
  ); then
    ensure_runtime_ownership
    chmod 0600 "$PYCLUSTER_SYSOP_BOOTSTRAP_NOTE" >/dev/null 2>&1 || true
    log "SYSOP bootstrap note available at $PYCLUSTER_SYSOP_BOOTSTRAP_NOTE"
  else
    die "failed to seed SYSOP bootstrap account"
  fi
}

run_legacy_state_migrations() {
  (
    cd "$PYCLUSTER_APP_DIR" &&
    PYTHONPATH=src "$PYCLUSTER_PYTHON_LINK" scripts/migrate_legacy_state.py \
      --config "$PYCLUSTER_CONFIG_DEST"
  )
  ensure_runtime_ownership
}

apply_py_protocol_defaults() {
  (
    cd "$PYCLUSTER_APP_DIR" &&
    PYTHONPATH=src "$PYCLUSTER_PYTHON_LINK" scripts/apply_py_protocol_defaults.py \
      --config "$PYCLUSTER_CONFIG_DEST"
  )
  ensure_runtime_ownership
}

cleanup_persisted_rbn_history() {
  (
    cd "$PYCLUSTER_APP_DIR" &&
    PYTHONPATH=src "$PYCLUSTER_PYTHON_LINK" scripts/cleanup_rbn_history.py \
      --config "$PYCLUSTER_CONFIG_DEST"
  )
  ensure_runtime_ownership
}

maybe_run_setup_nginx() {
  local root setup public_host sysop_host tls_mode email expose_sysop
  local -a cmd
  root="$(repo_root)"
  setup="$root/deploy/setup-nginx.sh"
  if [ ! -x "$setup" ]; then
    warn "setup-nginx.sh is missing or not executable; leaving web listeners bound to localhost only"
    return 0
  fi

  if ! is_interactive_tty; then
    log "web listeners remain on localhost only (127.0.0.1:8080 and 127.0.0.1:8081) until you run deploy/setup-nginx.sh"
    return 0
  fi

  if ! prompt_yes_no "Configure nginx reverse proxy for pyCluster now?" "y"; then
    log "skipping nginx setup; sysop web stays on 127.0.0.1:8080 and public web stays on 127.0.0.1:8081"
    return 0
  fi

  public_host="$(prompt_value "Public hostname for the user web UI (for example: cluster.example.net):")"
  [ -n "$public_host" ] || die "a public hostname is required for nginx setup"

  expose_sysop="n"
  if prompt_yes_no "Expose the sysop web UI through nginx on its own hostname?" "n"; then
    expose_sysop="y"
    sysop_host="$(prompt_value "Sysop hostname (for example: sysop.example.net):")"
    [ -n "$sysop_host" ] || die "a sysop hostname is required when sysop nginx exposure is enabled"
  else
    sysop_host=""
  fi

  tls_mode="none"
  if prompt_yes_no "Configure HTTPS on ports 80/443 with nginx?" "y"; then
    if prompt_yes_no "Use Let's Encrypt for TLS certificates?" "y"; then
      tls_mode="letsencrypt"
      email="$(prompt_value "Email address for Let's Encrypt notices:")"
      [ -n "$email" ] || die "an email address is required for Let's Encrypt"
    else
      tls_mode="self-signed"
      email=""
    fi
  else
    email=""
  fi

  log "running nginx setup"
  cmd=("$setup" --public-host "$public_host" --tls-mode "$tls_mode")
  if [ -n "$sysop_host" ]; then
    cmd+=(--sysop-host "$sysop_host")
  fi
  if [ -n "$email" ]; then
    cmd+=(--email "$email")
  fi
  "${cmd[@]}"
}

show_sysop_bootstrap_note() {
  if [ ! -f "$PYCLUSTER_SYSOP_BOOTSTRAP_NOTE" ]; then
    log "SYSOP bootstrap note not found at $PYCLUSTER_SYSOP_BOOTSTRAP_NOTE"
    return
  fi

  printf '\n'
  printf '################################################################################\n'
  printf '#                                                                              #\n'
  printf '#   READ THIS NOW: INITIAL SYSOP CREDENTIALS ARE PRINTED BELOW                 #\n'
  printf '#                                                                              #\n'
  printf '#   SAVE THESE CREDENTIALS BEFORE YOU LEAVE THIS INSTALLER                     #\n'
  printf '#                                                                              #\n'
  printf '################################################################################\n'
  printf '\n'
  printf '========================================================================\n'
  printf ' pyCluster Initial System Operator Credentials\n'
  printf '========================================================================\n'
  cat "$PYCLUSTER_SYSOP_BOOTSTRAP_NOTE"
  printf '\n'
  printf 'ACTION REQUIRED: review and save this file before continuing:\n'
  printf 'Backup file: %s\n' "$PYCLUSTER_SYSOP_BOOTSTRAP_NOTE"
  printf 'Suggested command: cat %s\n' "$PYCLUSTER_SYSOP_BOOTSTRAP_NOTE"
  printf '========================================================================\n'
  printf '\n'
  if [ -t 0 ]; then
    local ack=""
    while [ "$ack" != "READ" ]; do
      printf 'Type READ after you have reviewed and saved the bootstrap credentials: '
      IFS= read -r ack
    done
    printf '\n'
  fi
}

# ---------------------------------------------------------------------------
# Packages (shared by pyCluster, pyPBBS and pyAPRS: keep these in step).
# Installs only what is missing, so install.sh and upgrade.sh both use it.
# Set PYCLUSTER_PKG_AUTO_INSTALL=0 to manage packages yourself.
# ---------------------------------------------------------------------------
PYCLUSTER_WITH_RF="${PYCLUSTER_WITH_RF:-auto}"

package_installed() {
  case "$(pkg_manager)" in
    apt) dpkg-query -W -f='${Status}' "$1" 2>/dev/null | grep -q "install ok installed" ;;
    dnf|yum) rpm -q "$1" >/dev/null 2>&1 ;;
    *) return 1 ;;
  esac
}

install_packages() {
  [ "$PYCLUSTER_PKG_AUTO_INSTALL" = "1" ] || return 0
  [ "$#" -gt 0 ] || return 0
  local mgr pkg rc=0
  local -a missing=()
  mgr="$(pkg_manager)" || die "no supported package manager found"
  for pkg in "$@"; do
    package_installed "$pkg" || missing+=("$pkg")
  done
  [ "${#missing[@]}" -gt 0 ] || return 0
  log "installing packages: ${missing[*]}"
  case "$mgr" in
    apt)
      export DEBIAN_FRONTEND=noninteractive
      if [ -z "${PYCLUSTER_APT_UPDATED:-}" ]; then
        apt-get update -qq || warn "apt-get update failed; trying the existing package lists"
        PYCLUSTER_APT_UPDATED=1
      fi
      apt-get install -y -qq "${missing[@]}" || rc=$?
      ;;
    dnf)
      maybe_enable_temp_swap
      dnf install -y --setopt=install_weak_deps=False "${missing[@]}" || rc=$?
      disable_temp_swap
      ;;
    yum)
      maybe_enable_temp_swap
      yum install -y "${missing[@]}" || rc=$?
      disable_temp_swap
      ;;
  esac
  return "$rc"
}

install_optional_packages() {
  local pkg
  for pkg in "$@"; do
    install_packages "$pkg" || log "optional package not installed: $pkg"
  done
}

# The same baseline on every host of the suite.
ensure_base_packages() {
  case "$(pkg_manager)" in
    apt) install_packages rsync python3 ca-certificates curl git sudo tar gzip openssl iproute2 procps sqlite3 ;;
    dnf|yum) install_packages rsync python3 ca-certificates curl git sudo tar gzip openssl iproute procps-ng sqlite policycoreutils ;;
    *) die "no supported package manager found" ;;
  esac
}

# Radio hosts (a sound card present, or PYCLUSTER_WITH_RF=1): Dire Wolf, ALSA
# tools for levels, Hamlib's rigctl (SHARI PTT) and pyserial (SA818).
# Servers without audio (the ai3i.net VMs) skip this; PYCLUSTER_WITH_RF=0 forces it off.
radio_host() {
  case "$PYCLUSTER_WITH_RF" in
    1|yes|true) return 0 ;;
    0|no|false) return 1 ;;
  esac
  ls /proc/asound/card[0-9]* >/dev/null 2>&1
}

ensure_radio_packages() {
  radio_host || return 0
  case "$(pkg_manager)" in
    apt) install_optional_packages direwolf alsa-utils libhamlib-utils python3-serial ;;
    dnf|yum) install_optional_packages direwolf alsa-utils hamlib python3-pyserial ;;
  esac
}
