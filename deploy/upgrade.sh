#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=deploy/lib.sh
# Packages: only missing ones are installed (PYCLUSTER_PKG_AUTO_INSTALL=0 to skip).
. "$SCRIPT_DIR/lib.sh"

require_root
ensure_base_packages
ensure_time_sync_packages
ensure_radio_packages
ensure_supported_python
refresh_source_tags_best_effort
log "upgrading pyCluster in $PYCLUSTER_APP_DIR"
arm_maintenance_failure_recovery
stop_service
backup_runtime_snapshot upgrade-preflight
ensure_group
ensure_user
ensure_layout
sync_tree
install_config_if_missing
normalize_country_data_config_paths
install_optional_config_if_missing "config/strings.toml" "strings.toml"
install_optional_config_if_missing "config/pycluster.local.toml.example" "pycluster.local.toml.example"
validate_or_refresh_strings_toml
apply_py_protocol_defaults
ensure_selinux_contexts
install_or_refresh_service
install_sa818_support
ensure_fail2ban_packages
install_or_refresh_fail2ban
install_or_refresh_logrotate
enable_service
run_legacy_state_migrations
cleanup_persisted_rbn_history
refresh_runtime_data_best_effort
restart_service_hard
restart_web_service_hard
enable_fail2ban_service
enable_time_sync_service
apply_imported_fail2ban_badips
wait_for_systemd_active "$PYCLUSTER_SERVICE_NAME" 45 || die "service failed to restart"
wait_for_systemd_active "$PYCLUSTER_WEB_SERVICE_NAME" 45 || die "web service failed to restart"
wait_for_runtime_ready 45 || { report_runtime_failure; die "configured runtime listeners failed health verification"; }
write_deployment_state upgrade
disarm_maintenance_failure_recovery
log "upgrade complete"
