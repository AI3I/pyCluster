from __future__ import annotations

from dataclasses import asdict, replace

import asyncio
from datetime import datetime, timezone
import ipaddress
import json
import logging
from pathlib import Path
import re
import secrets
import subprocess
import time
import tomllib
from urllib.parse import parse_qs, urlparse

from . import __version__
from .access_policy import ACCESS_CAPABILITIES, ACCESS_CHANNELS, CLUSTER_NODE_FAMILIES, default_access_allowed
from .auth import hash_password, hash_password_async, is_password_hash, verify_password_async
from .config import AppConfig, RBNFeedConfig, apply_rf_settings, node_presentation_defaults, parse_telnet_ports, save_config
from .auth_logging import AUTHFAIL_LOG_PATH, log_auth_failure
from .geomag import canonicalize_wwv_text
from .httputil import RequestBodyTooLarge, read_body, request_content_length, with_head_deadline
from .maidenhead import extract_locator
from .mfa import EmailOtpManager, SMTPMailer, generate_totp_secret, totp_otpauth_uri, verify_totp_once
from .models import Spot, is_plausible_spot_call, is_valid_call, normalize_call
from .netutil import detected_public_ip_addresses
from .address_policy import client_address
from .rbn import is_rbn_spot
from .ctydat import is_loaded as cty_loaded, load_cty, lookup as cty_lookup
from .wpxloc import is_loaded as wpx_loaded, load_wpxloc, lookup as wpx_lookup
from .datafiles import describe_cty_file, describe_wpxloc_file, describe_keps_file
from .direwolf import apply_kiss_params, direwolf_report, probe_kiss
from .pathmeta import describe_session_path, describe_transport_dsn, normalize_recorded_path
from .peer_profiles import normalize_profile
from .public_web import _DEFAULT_ACTIVITY_RULES, _DEFAULT_COMMENT_TAGS, _DEFAULT_MODE_ORDER, _DEFAULT_MODE_RULES, _DEFAULT_RARE_ENTITIES
from .registration import has_valid_email, mark_email_unverified, mark_email_verified, registration_state
from .spot_throttle import check_spot_throttle
from .store import SpotStore
from .upgrade_manager import detect_upgrade_availability, migration_hooks, queue_upgrade_request, read_upgrade_status, repo_root_from_config, source_repo_root, upgrade_paths


LOG = logging.getLogger(__name__)
_MAX_REQUEST_HEADERS = 100
_AUTHFAIL_RE = re.compile(
    r"^(?P<when>\S+\s+\S+)\s+\w+\s+AUTHFAIL channel=(?P<channel>[a-z-]+)\s+ip=(?P<ip>\S+)\s+call=(?P<call>\S+)\s+reason=(?P<reason>[a-z_]+)$"
)
_CONFIG_AUTH_NODE_FIELDS = {
    "node_call",
    "node_alias",
    "owner_name",
    "qth",
    "node_locator",
    "branding_name",
    "welcome_title",
    "welcome_body",
    "login_tip",
    "show_status_after_login",
    "require_password",
    "registration_required",
    "verified_email_required_for_web",
    "verified_email_required_for_telnet",
    "initial_grace_logins",
    "support_contact",
    "website_url",
    "public_ip_address",
    "public_ipv6_address",
    "motd",
    "prompt_template",
    "telnet_ports",
}


def _is_valid_admin_record_call(call: str) -> bool:
    raw = str(call or "").strip().upper()
    return raw == "SYSOP" or is_valid_call(raw)


def _has_valid_email(email: str) -> bool:
    return has_valid_email(email)


def _spot_call_review(value: str, cty_status: dict[str, object] | None = None, *, spotter: bool = False) -> dict[str, object]:
    call = normalize_call(value)
    lookup_call = call.removesuffix("-#") if spotter else call
    reasons: list[str] = []
    advisory: list[str] = []
    cty_loaded = bool((cty_status or {}).get("loaded", False))
    cty_stale = bool((cty_status or {}).get("stale", False))
    if not is_plausible_spot_call(lookup_call):
        reasons.append("malformed")
    elif not cty_loaded and not wpx_loaded():
        advisory.append("prefix_data_unavailable")
    elif cty_stale and not wpx_loaded():
        advisory.append("prefix_data_stale")
    elif cty_lookup(lookup_call) is None and wpx_lookup(lookup_call) is None:
        reasons.append("unrecognized_prefix")
    return {
        "call": call,
        "suspicious": bool(reasons),
        "reasons": reasons,
        "advisory": advisory,
    }


class WebAdminServer:
    def __init__(
        self,
        config: AppConfig,
        store: SpotStore,
        started_at: datetime,
        session_count_fn,
        active_calls_fn=None,
        link_stats_fn=None,
        link_desired_peers_fn=None,
        link_clear_policy_fn=None,
        link_connect_fn=None,
        link_disconnect_fn=None,
        link_set_profile_fn=None,
        link_save_peer_fn=None,
        link_delete_peer_fn=None,
        publish_spot_fn=None,
        relay_spot_fn=None,
        publish_chat_fn=None,
        relay_chat_fn=None,
        publish_bulletin_fn=None,
        relay_bulletin_fn=None,
        telnet_rebind_fn=None,
        event_log_fn=None,
        audit_rows_fn=None,
        rbn_status_fn=None,
        rf_status_fn=None,
        rf_reconfigure_fn=None,
        rbn_reconfigure_fn=None,
        config_updated_fn=None,
        config_path: str | None = None,
        recent_rbn_spots_fn=None,
        security_failure_fn=None,
    ) -> None:
        self.config = config
        self._security_failure_fn = security_failure_fn
        self.store = store
        self.started_at = started_at
        self.session_count_fn = session_count_fn
        self.active_calls_fn = active_calls_fn
        self.link_stats_fn = link_stats_fn
        self.link_desired_peers_fn = link_desired_peers_fn
        self.link_clear_policy_fn = link_clear_policy_fn
        self.link_connect_fn = link_connect_fn
        self.link_disconnect_fn = link_disconnect_fn
        self.link_set_profile_fn = link_set_profile_fn
        self.link_save_peer_fn = link_save_peer_fn
        self.link_delete_peer_fn = link_delete_peer_fn
        self.publish_spot_fn = publish_spot_fn
        self.relay_spot_fn = relay_spot_fn
        self.publish_chat_fn = publish_chat_fn
        self.relay_chat_fn = relay_chat_fn
        self.publish_bulletin_fn = publish_bulletin_fn
        self.relay_bulletin_fn = relay_bulletin_fn
        self.telnet_rebind_fn = telnet_rebind_fn
        self.event_log_fn = event_log_fn
        self.audit_rows_fn = audit_rows_fn
        self.rbn_status_fn = rbn_status_fn
        self.rf_status_fn = rf_status_fn
        self.rf_reconfigure_fn = rf_reconfigure_fn
        self.recent_rbn_spots_fn = recent_rbn_spots_fn
        self.rbn_reconfigure_fn = rbn_reconfigure_fn
        self.config_updated_fn = config_updated_fn
        self.config_path = str(config_path).strip() if config_path else ""
        self.repo_root = repo_root_from_config(self.config_path)
        self.upgrade_source_root = source_repo_root(self.repo_root)
        self._upgrade_paths = upgrade_paths(self.repo_root)
        self._web_sessions: dict[str, tuple[str, int, bool]] = {}
        self._server: asyncio.AbstractServer | None = None
        self._cty_mtime_ns = 0
        self._wpx_mtime_ns = 0
        self._smtp = SMTPMailer(config.smtp)
        self._mfa = EmailOtpManager(config.mfa, self._smtp.send_code, store)

    def _audit(self, category: str, text: str) -> None:
        if self.event_log_fn:
            try:
                self.event_log_fn(category, text)
            except Exception:
                LOG.exception("web admin audit log failed")

    def _taxonomy_path(self) -> Path:
        return self.repo_root / "config" / "strings.toml"

    def _taxonomy_defaults(self) -> dict[str, object]:
        return {
            "mode_order": list(_DEFAULT_MODE_ORDER),
            "mode_rules": [dict(row) for row in _DEFAULT_MODE_RULES],
            "activity_rules": [dict(row) for row in _DEFAULT_ACTIVITY_RULES],
            "comment_tags": [dict(row) for row in _DEFAULT_COMMENT_TAGS],
            "rare_entities": list(_DEFAULT_RARE_ENTITIES),
        }

    def _taxonomy_json(self) -> dict[str, object]:
        raw = self._taxonomy_defaults()
        path = self._taxonomy_path()
        if path.exists():
            try:
                text = path.read_text(encoding="utf-8")
                marker = "[public_web.taxonomy]"
                idx = text.find(marker)
                if idx >= 0:
                    parsed = tomllib.loads(text[idx:])
                    node = parsed.get("public_web", {}).get("taxonomy", {})
                    if isinstance(node, dict):
                        raw = {
                            "mode_order": node.get("mode_order", raw["mode_order"]),
                            "mode_rules": node.get("mode_rules", raw["mode_rules"]),
                            "activity_rules": node.get("activity_rules", raw["activity_rules"]),
                            "comment_tags": node.get("comment_tags", raw["comment_tags"]),
                            "rare_entities": node.get("rare_entities", raw["rare_entities"]),
                        }
            except Exception:
                LOG.warning("taxonomy load failed for %s", path, exc_info=True)
        return {
            "mode_order": [str(item).strip().upper() for item in raw["mode_order"] if str(item).strip()],
            "mode_rules": [
                {
                    "pattern": str(row.get("pattern", "")).strip(),
                    "value": str(row.get("value", "")).strip().upper(),
                    "button": str(row.get("button", row.get("value", ""))).strip().upper(),
                }
                for row in raw["mode_rules"]
                if isinstance(row, dict) and str(row.get("pattern", "")).strip() and str(row.get("value", "")).strip()
            ],
            "activity_rules": [
                {
                    "pattern": str(row.get("pattern", "")).strip(),
                    "value": str(row.get("value", "")).strip().upper(),
                    "button": str(row.get("button", row.get("value", ""))).strip().upper(),
                }
                for row in raw["activity_rules"]
                if isinstance(row, dict) and str(row.get("pattern", "")).strip() and str(row.get("value", "")).strip()
            ],
            "comment_tags": [
                {
                    "pattern": str(row.get("pattern", "")).strip(),
                    "label": str(row.get("label", "")).strip(),
                    "button": str(row.get("button", row.get("label", ""))).strip(),
                    "color": str(row.get("color", "")).strip() or "#58a6ff",
                }
                for row in raw["comment_tags"]
                if isinstance(row, dict) and str(row.get("pattern", "")).strip() and str(row.get("label", "")).strip()
            ],
            "rare_entities": [str(item).strip() for item in raw["rare_entities"] if str(item).strip()],
            "strings_path": str(path),
        }

    def _dump_taxonomy_toml(self, payload: dict[str, object]) -> str:
        def _q(value: object) -> str:
            return json.dumps(str(value))

        lines = ["[public_web.taxonomy]"]
        mode_order = [str(item).strip().upper() for item in payload.get("mode_order", []) if str(item).strip()]
        rare_entities = [str(item).strip() for item in payload.get("rare_entities", []) if str(item).strip()]
        lines.append("mode_order = [" + ", ".join(_q(item) for item in mode_order) + "]")
        lines.append("rare_entities = [" + ", ".join(_q(item) for item in rare_entities) + "]")
        lines.append("")
        for row in payload.get("mode_rules", []):
            if not isinstance(row, dict):
                continue
            pattern = str(row.get("pattern", "")).strip()
            value = str(row.get("value", "")).strip().upper()
            button = str(row.get("button", value)).strip().upper() or value
            if not pattern or not value:
                continue
            lines.extend([
                "[[public_web.taxonomy.mode_rules]]",
                f"pattern = {_q(pattern)}",
                f"value = {_q(value)}",
                f"button = {_q(button)}",
                "",
            ])
        for row in payload.get("activity_rules", []):
            if not isinstance(row, dict):
                continue
            pattern = str(row.get("pattern", "")).strip()
            value = str(row.get("value", "")).strip().upper()
            button = str(row.get("button", value)).strip().upper() or value
            if not pattern or not value:
                continue
            lines.extend([
                "[[public_web.taxonomy.activity_rules]]",
                f"pattern = {_q(pattern)}",
                f"value = {_q(value)}",
                f"button = {_q(button)}",
                "",
            ])
        for row in payload.get("comment_tags", []):
            if not isinstance(row, dict):
                continue
            pattern = str(row.get("pattern", "")).strip()
            label = str(row.get("label", "")).strip()
            button = str(row.get("button", label)).strip() or label
            color = str(row.get("color", "")).strip() or "#58a6ff"
            if not pattern or not label:
                continue
            lines.extend([
                "[[public_web.taxonomy.comment_tags]]",
                f"pattern = {_q(pattern)}",
                f"label = {_q(label)}",
                f"button = {_q(button)}",
                f"color = {_q(color)}",
                "",
            ])
        return "\n".join(lines).rstrip() + "\n"

    def _save_taxonomy(self, payload: dict[str, object]) -> None:
        path = self._taxonomy_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        marker = "[public_web.taxonomy]"
        block = self._dump_taxonomy_toml(payload)
        existing = path.read_text(encoding="utf-8") if path.exists() else ""
        idx = existing.find(marker)
        if idx >= 0:
            text = existing[:idx].rstrip() + "\n\n" + block
        elif existing.strip():
            text = existing.rstrip() + "\n\n" + block
        else:
            text = block
        path.write_text(text, encoding="utf-8")

    def _dataset_status(self) -> dict[str, dict[str, object]]:
        self._refresh_datafiles_if_changed()
        return {
            "cty": describe_cty_file(self.config.public_web.cty_dat_path, loaded=cty_loaded()).to_json(),
            "wpxloc": describe_wpxloc_file(self.config.public_web.wpxloc_raw_path, loaded=wpx_loaded()).to_json(),
            "keps": describe_keps_file(self.config.satellite.keps_path),
        }

    def _refresh_datafiles_if_changed(self) -> None:
        cty_path = self.config.public_web.cty_dat_path.strip()
        if cty_path:
            try:
                mtime = Path(cty_path).stat().st_mtime_ns
                if mtime != self._cty_mtime_ns:
                    load_cty(cty_path)
                    self._cty_mtime_ns = mtime
            except Exception as exc:
                LOG.warning("web admin cty reload failed from %s: %s", cty_path, exc)
        wpx_path = self.config.public_web.wpxloc_raw_path.strip()
        if wpx_path:
            try:
                mtime = Path(wpx_path).stat().st_mtime_ns
                if mtime != self._wpx_mtime_ns:
                    load_wpxloc(wpx_path)
                    self._wpx_mtime_ns = mtime
            except Exception as exc:
                LOG.warning("web admin wpxloc reload failed from %s: %s", wpx_path, exc)

    async def _node_presentation(self) -> dict[str, str]:
        data = node_presentation_defaults(self.config.node)
        prefs = await self.store.list_user_prefs(self.config.node.node_call)
        for key in _CONFIG_AUTH_NODE_FIELDS:
            prefs.pop(key, None)
        data.update(prefs)
        return data

    async def _rf_status_json(self) -> dict[str, object]:
        rf = self.config.rf
        station = self.rf_status_fn() if self.rf_status_fn else None
        reach = await probe_kiss(rf.kiss_host, int(rf.kiss_port)) if rf.enabled else {"ok": False, "off": True}
        call = (rf.node_call or self.config.node.node_call).upper()
        report = direwolf_report(
            kiss_cfg=rf, host=rf.kiss_host, port=int(rf.kiss_port), conf_path=rf.direwolf_conf,
            node_call=call, reachable=reach, app_beacons=False, app_digipeats=False, app_igate=False,
            app_name="pyCluster",
        )
        return {
            "enabled": bool(rf.enabled),
            "config": asdict(rf),
            "call": call,
            "kiss": f"{rf.kiss_host}:{rf.kiss_port}",
            "channel": int(rf.kiss_channel),
            "station": station,
            "direwolf": report,
        }

    def _upgrade_status_json(self) -> dict[str, object]:
        self.upgrade_source_root = source_repo_root(self.repo_root)
        state = read_upgrade_status(self._upgrade_paths.status_path)
        availability = detect_upgrade_availability(self.upgrade_source_root, __version__)
        return {
            "status": state,
            "availability": availability,
            "migrations": migration_hooks(self.upgrade_source_root),
            "request_path": str(self._upgrade_paths.request_path),
            "source_repo_root": str(self.upgrade_source_root),
            "log_path": str(self._upgrade_paths.log_path),
            "service_unit": "pycluster-upgrade.service",
            "watch_unit": "pycluster-upgrade.path",
        }

    def _node_presentation_json(self, data: dict[str, str]) -> dict[str, object]:
        def _to_int(v: str | object, default: int = 0) -> int:
            try:
                return int(str(v or "").strip())
            except Exception:
                return default

        def _pref(*keys: str, default: str = "") -> str:
            for key in keys:
                if key in data:
                    return str(data.get(key, "")).strip()
            return default
        branding_name = str(data.get("branding_name", "")).strip() or "pyCluster"
        detected_ips = detected_public_ip_addresses()
        configured_ipv4 = str(data.get("public_ip_address", "")).strip()
        configured_ipv6 = str(data.get("public_ipv6_address", "")).strip()
        return {
            "node_call": str(data.get("node_call", "")).strip(),
            "node_alias": str(data.get("node_alias", "")).strip(),
            "owner_name": str(data.get("owner_name", "")).strip(),
            "qth": str(data.get("qth", "")).strip(),
            "node_locator": str(data.get("node_locator", "")).strip().upper(),
            "branding_name": branding_name,
            "software_version": f"{branding_name} {__version__}",
            "datasets": self._dataset_status(),
            "welcome_title": str(data.get("welcome_title", "")).strip(),
            "welcome_body": str(data.get("welcome_body", "")).strip(),
            "login_tip": str(data.get("login_tip", "")).strip(),
            "show_status_after_login": str(data.get("show_status_after_login", "")).strip().lower() in {"1", "on", "yes", "true"},
            "require_password": str(data.get("require_password", "")).strip().lower() in {"1", "on", "yes", "true"},
            "registration_required": str(data.get("registration_required", "")).strip().lower() in {"1", "on", "yes", "true"},
            "verified_email_required_for_web": str(data.get("verified_email_required_for_web", "")).strip().lower() in {"1", "on", "yes", "true"},
            "verified_email_required_for_telnet": str(data.get("verified_email_required_for_telnet", "")).strip().lower() in {"1", "on", "yes", "true"},
            "initial_grace_logins": max(0, min(100, _to_int(data.get("initial_grace_logins", "5"), 5))),
            "support_contact": str(data.get("support_contact", "")).strip(),
            "website_url": str(data.get("website_url", "")).strip(),
            "public_ip_address": configured_ipv4,
            "public_ipv6_address": configured_ipv6,
            "detected_public_ip_address": detected_ips["ipv4"],
            "detected_public_ipv6_address": detected_ips["ipv6"],
            "motd": str(data.get("motd", "")).rstrip(),
            "prompt_template": str(data.get("prompt_template", "")).strip(),
            "telnet_ports": (
                str(data.get("telnet_ports", "")).strip()
                or ",".join(str(p) for p in (self.config.telnet.ports or (self.config.telnet.port,)))
            ),
            "retention_enabled": _pref("retention.enabled", "retention_enabled", default="on").lower() in {"1", "on", "yes", "true"},
            "retention_spots_days": max(1, min(3650, _to_int(_pref("retention.spots_days", "retention_spots_days", default="30"), 30))),
            "retention_messages_days": max(1, min(3650, _to_int(_pref("retention.messages_days", "retention_messages_days", default="90"), 90))),
            "retention_bulletins_days": max(1, min(3650, _to_int(_pref("retention.bulletins_days", "retention_bulletins_days", default="30"), 30))),
            "retention_proto_logs_days": max(1, min(3650, _to_int(_pref("retention.proto_logs_days", "retention_proto_logs_days", default="14"), 14))),
            "retention_proto_log_level": (
                _pref("retention.proto_log_level", "retention_proto_log_level", default="full")
                if _pref("retention.proto_log_level", "retention_proto_log_level", default="full") in {"full", "events", "off"}
                else "full"
            ),
            "retention_stale_users_enabled": _pref("retention.stale_users_enabled", "retention_stale_users_enabled", default="off").lower() in {"1", "on", "yes", "true"},
            "retention_stale_users_days": max(1, min(3650, _to_int(_pref("retention.stale_users_days", "retention_stale_users_days", default="365"), 365))),
            "retention_last_run_epoch": _to_int(_pref("retention.last_run_epoch", "retention_last_run_epoch", default="0"), 0),
            "retention_last_result": _pref("retention.last_result", "retention_last_result"),
            "smtp_host": self.config.smtp.host,
            "smtp_port": int(self.config.smtp.port),
            "smtp_username": self.config.smtp.username,
            "smtp_password": self.config.smtp.password,
            "smtp_from_addr": self.config.smtp.from_addr,
            "smtp_from_name": self.config.smtp.from_name,
            "smtp_starttls": bool(self.config.smtp.starttls),
            "smtp_use_ssl": bool(self.config.smtp.use_ssl),
            "smtp_timeout_seconds": int(self.config.smtp.timeout_seconds),
            "qrz_username": self.config.qrz.username,
            "qrz_password": self.config.qrz.password,
            "qrz_agent": self.config.qrz.agent,
            "qrz_agent_default": f"pyCluster/{__version__}",
            "qrz_api_url": self.config.qrz.api_url,
            "satellite_keps_path": self.config.satellite.keps_path,
            "satellite_prediction_hours": int(self.config.satellite.prediction_hours),
            "satellite_pass_step_seconds": int(self.config.satellite.pass_step_seconds),
            "satellite_min_elevation_deg": float(self.config.satellite.min_elevation_deg),
            "rbn_enabled": bool(self.config.rbn.enabled),
            "rbn_host": self.config.rbn.host,
            "rbn_port": int(self.config.rbn.port),
            "rbn_ports": ",".join(str(port) for port in (self.config.rbn.ports or (self.config.rbn.port,))),
            "rbn_feeds": "\n".join(f"{feed.name},{feed.host},{int(feed.port)}" for feed in self.config.rbn.feeds),
            "rbn_callsign": self.config.rbn.callsign,
            "rbn_password": self.config.rbn.password,
            "rbn_source_node": self.config.rbn.source_node,
            "rbn_startup_commands": "\n".join(self.config.rbn.startup_commands),
            "rbn_reconnect_seconds": int(self.config.rbn.reconnect_seconds),
            "rbn_status": self.rbn_status_fn() if self.rbn_status_fn else {},
            "mfa_enabled": bool(self.config.mfa.enabled),
            "mfa_require_for_sysop": bool(self.config.mfa.require_for_sysop),
            "mfa_require_for_users": bool(self.config.mfa.require_for_users),
            "mfa_issuer": self.config.mfa.issuer,
            "mfa_otp_ttl_seconds": int(self.config.mfa.otp_ttl_seconds),
            "mfa_otp_length": int(self.config.mfa.otp_length),
            "mfa_max_attempts": int(self.config.mfa.max_attempts),
            "mfa_resend_cooldown_seconds": int(self.config.mfa.resend_cooldown_seconds),
        }

    async def _user_registry_json(self, row) -> dict[str, object]:
        call = str(row["call"] or "").strip().upper()
        password = await self.store.get_user_pref(call, "password")
        homenode_pref = await self.store.get_user_pref(call, "homenode")
        node_family = str(await self.store.get_user_pref(call, "node_family") or "").strip().lower()
        if node_family not in CLUSTER_NODE_FAMILIES:
            node_family = ""
        base_call = call.split("-", 1)[0]
        state_call = call
        blocked_login = False
        blocked_reason = ""
        user_note = ""
        for candidate in (call,):
            if not user_note:
                user_note = str(await self.store.get_user_pref(candidate, "note") or "").strip()
            raw_block = await self.store.get_user_pref(candidate, "blocked_login")
            if str(raw_block or "").strip().lower() in {"1", "on", "yes", "true"}:
                blocked_login = True
                blocked_reason = str(await self.store.get_user_pref(candidate, "blocked_reason") or "").strip()
                break
        privilege = str(row["privilege"] or "").strip().lower()
        if privilege == "admin":
            privilege = "sysop"
        if node_family:
            blocked_login = False
            blocked_reason = ""
            privilege = ""
        if blocked_login:
            access_label = "Blocked"
        elif privilege == "sysop":
            access_label = "System Operator"
        elif privilege == "user":
            access_label = "Authenticated"
        else:
            access_label = "Non-Authenticated"
        telnet_online = False
        if self.active_calls_fn:
            try:
                active_calls = {str(c).strip().upper() for c in self.active_calls_fn()}
                telnet_online = any(
                    active == call or active.split("-", 1)[0] == base_call
                    for active in active_calls
                )
            except Exception:
                telnet_online = False
        self._cleanup_web_sessions()
        web_online = any(
            (sess_call == call or sess_call.split("-", 1)[0] == base_call) and bool(is_sysop) and exp > int(time.time())
            for sess_call, exp, is_sysop in self._web_sessions.values()
        )
        if telnet_online and web_online:
            online_status = "Telnet + Web"
        elif telnet_online:
            online_status = "Telnet"
        elif web_online:
            online_status = "Operator Console"
        else:
            online_status = "Offline"
        access = await self._access_snapshot(call)
        inbox_total, inbox_unread = await self.store.message_counts(call)
        inbox_states = await self.store.message_state_counts(call)
        outbox_states = await self.store.sent_message_state_counts(call)
        sent_rows = await self.store.list_sent_messages(call, limit=50)
        outbox_pending = sum(1 for row in sent_rows if str(row["delivery_state"] or "").strip().lower() == "pending")
        outbox_issues = sum(1 for row in sent_rows if str(row["delivery_state"] or "").strip().lower() in {"failed", "undeliverable"})
        last_mail_error = ""
        for msg_row in sent_rows:
            err = str(msg_row["error_text"] or "").strip()
            if err:
                last_mail_error = err
                break
        mfa_email_otp = str(await self.store.get_user_pref(call, "mfa_email_otp") or "").strip().lower()
        if mfa_email_otp not in {"required", "off"}:
            mfa_email_otp = "default"
        mfa_totp_enabled = bool(str(await self.store.get_user_pref(state_call, "mfa_totp_secret") or "").strip())
        rbn_pref = str(await self.store.get_user_pref(state_call, "rbn") or "").strip().lower()
        rbn_enabled = rbn_pref in {"1", "on", "true", "yes"}
        if mfa_email_otp == "required":
            mfa_email_effective = True
        elif mfa_email_otp == "off":
            mfa_email_effective = False
        else:
            mfa_email_effective = self._mfa.required_for(is_sysop=privilege == "sysop")
        mfa_enabled = bool(mfa_totp_enabled or mfa_email_effective)
        mfa_methods = []
        if mfa_totp_enabled:
            mfa_methods.append("Authenticator")
        if mfa_email_effective:
            mfa_methods.append("Email OTP")
        if mfa_email_otp == "required":
            mfa_policy = "required override"
        elif mfa_email_otp == "off":
            mfa_policy = "off override"
        elif mfa_email_effective:
            mfa_policy = "node policy"
        else:
            mfa_policy = "not required by node policy"
        reg_state, email_verified_epoch, grace_logins_remaining = await registration_state(self.store, state_call)
        if node_family:
            blocked_login = False
            blocked_reason = ""
            mfa_email_otp = "off"
            mfa_totp_enabled = False
            mfa_email_effective = False
            mfa_enabled = False
            mfa_methods = []
            mfa_policy = "cluster peer"
            rbn_enabled = True
            reg_state = "verified"
            email_verified_epoch = int(row["updated_epoch"] or row["registered_epoch"] or time.time())
            grace_logins_remaining = 0
        return {
            "call": call,
            "principal_call": state_call,
            "display_name": str(row["display_name"] or ""),
            "home_node": str(homenode_pref or row["home_node"] or ""),
            "node_family": node_family,
            "address": str(row["address"] or ""),
            "qth": str(row["qth"] or ""),
            "qra": str(row["qra"] or ""),
            "email": str(row["email"] or ""),
            "location": str(await self.store.get_user_pref(call, "location") or ""),
            "privilege": privilege,
            "access_label": access_label,
            "last_login_epoch": int(row["last_login_epoch"] or 0),
            "last_login_peer": normalize_recorded_path(str(row["last_login_peer"] or "")),
            "registered_epoch": int(row["registered_epoch"] or 0),
            "updated_epoch": int(row["updated_epoch"] or 0),
            "has_password": bool(str(password or "").strip()),
            "blocked_login": blocked_login,
            "blocked_reason": blocked_reason or ("Blocked by local policy" if blocked_login else ""),
            "user_note": user_note or blocked_reason,
            "access": access,
            "rbn_enabled": rbn_enabled,
            "access_login_summary": self._access_login_summary(access),
            "access_post_summary": self._access_post_summary(access),
            "mail_inbox_total": inbox_total,
            "mail_inbox_unread": inbox_unread,
            "mail_inbox_states": inbox_states,
            "mail_outbox_states": outbox_states,
            "mail_outbox_pending": outbox_pending,
            "mail_outbox_issues": outbox_issues,
            "mail_last_error": last_mail_error,
            "mfa_email_otp": mfa_email_otp,
            "mfa_totp_enabled": mfa_totp_enabled,
            "mfa_email_effective": mfa_email_effective,
            "mfa_enabled": mfa_enabled,
            "mfa_status": "enabled" if mfa_enabled else "disabled",
            "mfa_methods": mfa_methods,
            "mfa_policy": mfa_policy,
            "registration_state": reg_state,
            "email_verified": email_verified_epoch > 0,
            "email_verified_epoch": email_verified_epoch,
            "grace_logins_remaining": grace_logins_remaining,
            "registration_locked": reg_state == "locked",
            "telnet_online": telnet_online,
            "web_online": web_online,
            "online_status": online_status,
        }

    async def start(self) -> None:
        cty_path = self.config.public_web.cty_dat_path.strip()
        if cty_path:
            try:
                load_cty(cty_path)
                self._cty_mtime_ns = Path(cty_path).stat().st_mtime_ns
            except Exception as exc:
                LOG.warning("web admin cty load failed from %s: %s", cty_path, exc)
        wpx_path = self.config.public_web.wpxloc_raw_path.strip()
        if wpx_path:
            try:
                load_wpxloc(wpx_path)
                self._wpx_mtime_ns = Path(wpx_path).stat().st_mtime_ns
            except Exception as exc:
                LOG.warning("web admin wpxloc load failed from %s: %s", wpx_path, exc)
        self._server = await asyncio.start_server(
            self._handle,
            host=self.config.web.host,
            port=self.config.web.port,
            limit=16384,
        )
        addrs = ", ".join(str(s.getsockname()) for s in (self._server.sockets or []))
        LOG.info("Web admin listening on %s", addrs)

    async def stop(self) -> None:
        if self._server:
            self._server.close()
            try:
                await asyncio.wait_for(self._server.wait_closed(), timeout=1.0)
            except (asyncio.TimeoutError, ConnectionError, OSError):
                pass

    async def _write_response(
        self,
        writer: asyncio.StreamWriter,
        status: int,
        body: bytes,
        content_type: str = "application/json; charset=utf-8",
    ) -> None:
        reason = {
            200: "OK",
            400: "Bad Request",
            401: "Unauthorized",
            403: "Forbidden",
            404: "Not Found",
            405: "Method Not Allowed",
            413: "Content Too Large",
            429: "Too Many Requests",
            500: "Internal Server Error",
        }.get(status, "OK")
        headers = [
            f"HTTP/1.1 {status} {reason}\r\n",
            f"Content-Type: {content_type}\r\n",
            f"Content-Length: {len(body)}\r\n",
            "Cache-Control: no-store, no-cache, must-revalidate, max-age=0\r\n",
            "Pragma: no-cache\r\n",
            "Expires: 0\r\n",
            "Connection: close\r\n",
            "\r\n",
        ]
        writer.write("".join(headers).encode("ascii") + body)
        await writer.drain()

    def _json(self, obj) -> bytes:
        return json.dumps(obj, separators=(",", ":"), ensure_ascii=True).encode("utf-8")

    def _parse_limit(self, q: dict[str, list[str]], key: str, default: int, low: int, high: int) -> int:
        if key not in q or not q[key]:
            return default
        try:
            n = int(q[key][0])
        except ValueError:
            return default
        return max(low, min(high, n))

    def _is_authorized(self, headers: dict[str, str]) -> bool:
        return self._admin_call_from_headers(headers) is not None

    def _authorized_call(self, headers: dict[str, str]) -> str:
        return self._admin_call_from_headers(headers) or "SYSOP"

    async def _email_for_call(self, call: str) -> str:
        exact = call.upper()
        base = exact.split("-", 1)[0]
        for candidate in (exact, base):
            row = await self.store.get_user_registry(candidate)
            email = str(row["email"] or "").strip() if row else ""
            if email:
                return email
        return ""

    async def _mfa_required_for_call(self, call: str, *, is_sysop: bool) -> bool:
        if await self._totp_secret_for_call(call):
            return True
        override = ""
        raw = await self.store.get_user_pref(call.upper(), "mfa_email_otp")
        txt = str(raw or "").strip().lower()
        if txt:
            override = txt
        if override == "required":
            return True
        if override == "off":
            return False
        if not self._mfa.required_for(is_sysop=is_sysop):
            return False
        return has_valid_email(await self._email_for_call(call.upper()))

    async def _totp_secret_for_call(self, call: str) -> str:
        raw = await self.store.get_user_pref(call.upper(), "mfa_totp_secret")
        secret = str(raw or "").strip()
        if secret:
            return secret
        return ""

    def _cleanup_web_sessions(self) -> None:
        now = int(time.time())
        stale = [k for k, (_call, exp, _is_sysop) in self._web_sessions.items() if exp <= now]
        for k in stale:
            self._web_sessions.pop(k, None)

    def _stale_user_seen_epoch(self, row) -> int:
        last_login = int(row["last_login_epoch"] or 0)
        if last_login > 0:
            return last_login
        updated = int(row["updated_epoch"] or 0)
        if updated > 0:
            return updated
        return int(row["registered_epoch"] or 0)

    async def _prune_stale_users(self, now_epoch: int, *, stale_days: int) -> int:
        cutoff = int(now_epoch - max(1, int(stale_days or 0)) * 86400)
        removed = 0
        rows = await self.store.list_user_registry(limit=5000, offset=0)
        for row in rows:
            call = str(row["call"] or "").strip().upper()
            if not call or call == self.config.node.node_call.upper():
                continue
            privilege = str(row["privilege"] or "").strip().lower()
            if privilege in {"sysop", "admin"}:
                continue
            user = await self._user_registry_json(row)
            if bool(user.get("blocked_login")):
                continue
            seen_epoch = self._stale_user_seen_epoch(row)
            if seen_epoch <= 0 or seen_epoch >= cutoff:
                continue
            counts = await self.store.delete_user_account(call)
            removed += int(counts.get("registry", 0))
        return removed

    def _issue_web_token(self, call: str, ttl_seconds: int = 8 * 3600, *, is_sysop: bool = False) -> tuple[str, int]:
        tok = secrets.token_urlsafe(24)
        exp = int(time.time()) + max(300, ttl_seconds)
        self._web_sessions[tok] = (call.upper(), exp, bool(is_sysop))
        return tok, exp

    def _revoke_web_token(self, headers: dict[str, str]) -> None:
        tok = headers.get("x-web-token", "").strip()
        auth = headers.get("authorization", "").strip()
        if not tok and auth.lower().startswith("bearer "):
            tok = auth[7:].strip()
        if tok:
            self._web_sessions.pop(tok, None)

    def _web_call_from_headers(self, headers: dict[str, str]) -> str | None:
        self._cleanup_web_sessions()
        tok = headers.get("x-web-token", "").strip()
        auth = headers.get("authorization", "").strip()
        if not tok and auth.lower().startswith("bearer "):
            tok = auth[7:].strip()
        if not tok:
            return None
        row = self._web_sessions.get(tok)
        if not row:
            return None
        call, exp, _is_sysop = row
        if exp <= int(time.time()):
            self._web_sessions.pop(tok, None)
            return None
        return call

    def _admin_call_from_headers(self, headers: dict[str, str]) -> str | None:
        self._cleanup_web_sessions()
        tok = headers.get("x-web-token", "").strip()
        auth = headers.get("authorization", "").strip()
        if not tok and auth.lower().startswith("bearer "):
            tok = auth[7:].strip()
        if not tok:
            return None
        row = self._web_sessions.get(tok)
        if not row:
            return None
        call, exp, is_sysop = row
        if exp <= int(time.time()):
            self._web_sessions.pop(tok, None)
            return None
        return call if is_sysop else None

    async def _admin_privileged_call(self, call: str) -> bool:
        node_family = str(await self.store.get_user_pref(call, "node_family") or "").strip().lower()
        if node_family in CLUSTER_NODE_FAMILIES:
            return False
        row = await self.store.get_user_registry(call)
        level = ""
        if row:
            level = str(row["privilege"] or "").strip().lower()
        if not level:
            level = str(await self.store.get_user_pref(call, "privilege") or "").strip().lower()
        return level == "sysop"

    def _is_on_value(self, value: str) -> bool:
        return str(value or "").strip().lower() in {"1", "on", "yes", "true"}

    def _access_pref_key(self, channel: str, capability: str) -> str:
        return f"access.{channel}.{capability}"

    async def _access_subject(self, call: str) -> tuple[str, bool]:
        target = call.upper()
        base = target.split("-", 1)[0]
        blocked_login = False
        target_row = await self.store.get_user_registry(target)
        target_exists = target_row is not None
        privilege = ""
        for candidate in ((target,) if target_exists else (target, base)):
            node_family = str(await self.store.get_user_pref(candidate, "node_family") or "").strip().lower()
            if node_family in CLUSTER_NODE_FAMILIES:
                return "", False
        block_candidates = (target,) if target_exists else (target, base)
        for candidate in block_candidates:
            raw_block = await self.store.get_user_pref(candidate, "blocked_login")
            if str(raw_block or "").strip().lower() in {"1", "on", "yes", "true"}:
                blocked_login = True
        if target_exists:
            privilege = str(target_row["privilege"] or "").strip().lower()
            if not privilege:
                privilege = str(await self.store.get_user_pref(target, "privilege") or "").strip().lower()
            return privilege, blocked_login
        for candidate in (target, base):
            row = await self.store.get_user_registry(candidate)
            if row and not privilege:
                privilege = str(row["privilege"] or "").strip().lower()
            if not privilege:
                privilege = str(await self.store.get_user_pref(candidate, "privilege") or "").strip().lower()
        return privilege, blocked_login

    async def _access_allowed(self, call: str, channel: str, capability: str) -> bool:
        target = call.upper()
        base = target.split("-", 1)[0]
        target_exists = await self.store.get_user_registry(target) is not None
        for candidate in ((target,) if target_exists else (target, base)):
            node_family = str(await self.store.get_user_pref(candidate, "node_family") or "").strip().lower()
            if node_family in CLUSTER_NODE_FAMILIES:
                return True
        candidates = (target,) if target_exists else (target, base)
        for candidate in candidates:
            raw = await self.store.get_user_pref(candidate, self._access_pref_key(channel, capability))
            if raw is None or str(raw).strip() == "":
                continue
            return self._is_on_value(str(raw))
        privilege, blocked_login = await self._access_subject(call)
        return default_access_allowed(privilege, blocked_login, channel, capability)

    def _access_channels(self) -> tuple[str, str]:
        return ACCESS_CHANNELS  # type: ignore[return-value]

    def _access_capabilities(self) -> tuple[str, str, str, str, str, str, str]:
        return ACCESS_CAPABILITIES  # type: ignore[return-value]

    async def _access_snapshot(self, call: str) -> dict[str, dict[str, bool]]:
        out: dict[str, dict[str, bool]] = {}
        for channel in self._access_channels():
            row: dict[str, bool] = {}
            for capability in self._access_capabilities():
                row[capability] = await self._access_allowed(call, channel, capability)
            out[channel] = row
        return out

    def _access_login_summary(self, access: dict[str, dict[str, bool]]) -> str:
        parts: list[str] = []
        for channel, label in (("telnet", "Telnet"), ("web", "Web")):
            allowed = (access.get(channel, {}) or {}).get("login")
            parts.append(f"{label}: {'allowed' if allowed else 'blocked'}")
        return "; ".join(parts)

    def _access_post_summary(self, access: dict[str, dict[str, bool]]) -> str:
        labels: list[str] = []
        for capability, label in (
            ("spots", "Spots"),
            ("rbn", "RBN"),
            ("chat", "Chat"),
            ("announce", "Announce"),
            ("wx", "WX"),
            ("wcy", "WCY"),
            ("wwv", "WWV"),
        ):
            channels = [
                channel.title()
                for channel in self._access_channels()
                if (access.get(channel, {}) or {}).get(capability)
            ]
            if channels:
                labels.append(f"{label}: {'/'.join(channels)}")
        return "; ".join(labels) if labels else "No posting access"

    def _read_recent_auth_failures(self, limit: int) -> list[dict[str, str]]:
        path = Path(AUTHFAIL_LOG_PATH)
        if not path.exists():
            return []
        try:
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        except Exception:
            return []
        rows: list[dict[str, str]] = []
        for line in reversed(lines):
            m = _AUTHFAIL_RE.match(line.strip())
            if not m:
                continue
            rows.append(
                {
                    "when": m.group("when"),
                    "channel": m.group("channel"),
                    "ip": m.group("ip"),
                    "call": m.group("call"),
                    "reason": m.group("reason"),
                }
            )
            if len(rows) >= limit:
                break
        return rows

    async def _recent_login_rows(self, limit: int) -> list[dict[str, object]]:
        rows = await self.store.recent_logins(limit)
        out: list[dict[str, object]] = []
        for row in rows:
            call = str(row["call"] or "")
            node_family = str(await self.store.get_user_pref(call, "node_family") or "").strip().lower()
            privilege = str(row["privilege"] or "").strip().lower()
            role = f"cluster / {node_family}" if node_family else ("system operator" if privilege == "sysop" else "standard user")
            out.append(
                {
                    "call": call,
                    "name": str(row["display_name"] or ""),
                    "privilege": privilege,
                    "role": role,
                    "when_epoch": int(row["last_login_epoch"] or 0),
                    "path": str(row["last_login_peer"] or ""),
                }
            )
        return out

    def _fail2ban_ban_rows(self) -> list[dict[str, str]]:
        client = Path("/usr/bin/fail2ban-client")
        sudo = Path("/usr/bin/sudo")
        if not client.exists():
            return []
        rows: list[dict[str, str]] = []
        for jail in ("pycluster-core-auth", "pycluster-web-auth", "pycluster-telnet-auth"):
            proc = None
            commands = [[str(client), "status", jail]]
            if sudo.exists():
                commands.append([str(sudo), "-n", str(client), "status", jail])
            for cmd in commands:
                try:
                    proc = subprocess.run(
                        cmd,
                        capture_output=True,
                        text=True,
                        timeout=3,
                        check=False,
                    )
                except (OSError, subprocess.SubprocessError):
                    proc = None
                    continue
                if proc.returncode == 0:
                    break
            if not proc or proc.returncode != 0:
                continue
            banned: list[str] = []
            for line in proc.stdout.splitlines():
                if "Banned IP list:" not in line:
                    continue
                banned = [item for item in line.split(":", 1)[1].strip().split() if item]
                break
            for ip in banned:
                rows.append({"jail": jail, "ip": ip})
        return rows

    def _client_ip(self, headers: dict[str, str], writer: asyncio.StreamWriter) -> str:
        peer = writer.get_extra_info("peername") if hasattr(writer, "get_extra_info") else None
        return client_address(peer, headers.get("x-forwarded-for", ""), self.config.web.trusted_proxies)

    def _auth_log_call(self, call: str) -> str:
        raw = str(call or "").strip().upper()
        if not raw:
            return "-"
        return re.sub(r"[^A-Z0-9/-]+", "_", raw)

    def _log_auth_failure(self, writer: asyncio.StreamWriter, headers: dict[str, str], channel: str, call: str, reason: str) -> None:
        ip = self._client_ip(headers, writer)
        log_auth_failure(LOG, channel, ip, self._auth_log_call(call), reason)
        if self._security_failure_fn:
            self._security_failure_fn(channel, ip, reason)

    def _parse_json_body(self, body: bytes) -> dict[str, object]:
        if not body:
            return {}
        try:
            obj = json.loads(body.decode("utf-8", errors="replace"))
        except Exception:
            return {}
        if not isinstance(obj, dict):
            return {}
        return obj

    async def _policy_drop_rows(self, peer_filter: str = "") -> list[dict[str, object]]:
        if not self.link_stats_fn:
            return []
        stats = await self.link_stats_fn()
        out: list[dict[str, object]] = []
        flt = peer_filter.lower()
        for name in sorted(stats):
            if flt and flt not in name.lower():
                continue
            st = stats[name]
            total = int(st.get("policy_dropped", 0))
            reasons_raw = st.get("policy_reasons") if isinstance(st, dict) else None
            reasons = reasons_raw if isinstance(reasons_raw, dict) else {}
            if total <= 0 and not reasons:
                continue
            out.append(
                {
                    "peer": name,
                    "total": total,
                    "loop_total": sum(
                        int(v)
                        for k, v in reasons.items()
                        if "loop" in str(k).lower()
                    ),
                    "reasons": {str(k): int(v) for k, v in reasons.items()},
                }
            )
        return out

    def _proto_thresholds(self, node_cfg: dict[str, str]) -> dict[str, int]:
        def _to_int(v: str | object, default: int) -> int:
            try:
                return int(str(v))
            except (TypeError, ValueError):
                return default

        return {
            "stale_mins": max(1, min(24 * 60, _to_int(node_cfg.get("proto.threshold.stale_mins"), 30))),
            "flap_score": max(1, min(999, _to_int(node_cfg.get("proto.threshold.flap_score"), 3))),
            "flap_window_secs": max(5, min(86400, _to_int(node_cfg.get("proto.threshold.flap_window_secs"), 300))),
        }

    @staticmethod
    def _py_conformance(
        py: dict[str, object], *, connected: bool, profile: str, policy_reasons: dict[str, object]
    ) -> dict[str, object]:
        """Explain PY eligibility and negotiation without guessing remote policy."""
        state = str(py.get("negotiation_state") or "not_identified")
        identified = bool(py.get("identified"))
        drops = {
            str(key): int(value or 0)
            for key, value in policy_reasons.items()
            if str(key).startswith("py_") or "_py_" in str(key)
               or str(key).startswith("invalid_py_")
               or str(key).startswith("unbound_py_") or str(key).startswith("replayed_py_")
               or str(key).startswith("stale_py_") or str(key).startswith("unsupported_py_")
        }
        if not connected:
            verdict, reason = "offline", "Peer is not connected; negotiation requires a new link session."
        elif not bool(py.get("local_enabled")):
            verdict, reason = "disabled", "PY protocol is disabled on this node."
        elif profile != "pycluster" and not identified:
            verdict, reason = "ineligible", "Peer is not configured or positively identified as pyCluster."
        elif state == "invalid_response":
            verdict = "failed"
            reason = f"Peer returned an invalid PY00 response: {py.get('handshake_error') or 'unknown error'}."
        elif state == "hello_sent":
            verdict, reason = "no-response", "PY00 was sent, but no compatible response was received."
        elif state == "awaiting_py00":
            verdict, reason = "pending", "Peer is identified as pyCluster; PY00 has not been sent in this session."
        elif state in {"negotiated", "nodeinfo_received"}:
            negotiated = {str(item) for item in (py.get("negotiated_capabilities") or [])}
            if "session-binding" not in negotiated:
                verdict, reason = "compatible", "PY v2 negotiated without session binding; rolling-upgrade compatibility is active."
            elif state == "negotiated":
                verdict, reason = "partial", "PY v2 and session binding negotiated; NODEINFO has not been received."
            else:
                verdict, reason = "pass", "PY v2, session binding, and NODEINFO are active for this session."
        else:
            verdict, reason = "pending", "Waiting for positive pyCluster identity and PY00 negotiation."
        return {"verdict": verdict, "reason": reason, "rejection_total": sum(drops.values()), "rejections": drops}

    def _proto_state_for_peer(self, node_cfg: dict[str, str], peer_name: str, now_epoch: int) -> dict[str, object]:
        ptag = re.sub(r"[^a-z0-9_.-]", "_", peer_name.lower())
        pfx = f"proto.peer.{ptag}."
        state = {
            "pc18_family": node_cfg.get(pfx + "pc18.family", ""),
            "pc18_proto": node_cfg.get(pfx + "pc18.proto", ""),
            "pc18_software": node_cfg.get(pfx + "pc18.software", ""),
            "pc18_summary": node_cfg.get(pfx + "pc18.summary", ""),
            "pc16_node": node_cfg.get(pfx + "pc16.node", ""),
            "pc16_user_count": node_cfg.get(pfx + "pc16.user_count", ""),
            "pc24_call": node_cfg.get(pfx + "pc24.call", ""),
            "pc24_flag": node_cfg.get(pfx + "pc24.flag", ""),
            "pc50_call": node_cfg.get(pfx + "pc50.call", ""),
            "pc50_count": node_cfg.get(pfx + "pc50.count", ""),
            "pc51_to": node_cfg.get(pfx + "pc51.to", ""),
            "pc51_from": node_cfg.get(pfx + "pc51.from", ""),
            "pc51_value": node_cfg.get(pfx + "pc51.value", ""),
            "py_protocol_version": node_cfg.get(pfx + "py.protocol_version", ""),
            "py_session_epoch": node_cfg.get(pfx + "py.session_epoch", ""),
            "py_hello_sent_epoch": node_cfg.get(pfx + "py.hello_sent_epoch", ""),
            "py_hello_received_epoch": node_cfg.get(pfx + "py.hello_received_epoch", ""),
            "py_handshake_error": node_cfg.get(pfx + "py.handshake_error", ""),
            "py_handshake_error_epoch": node_cfg.get(pfx + "py.handshake_error_epoch", ""),
            "py_node": node_cfg.get(pfx + "py.node", ""),
            "py_software_version": node_cfg.get(pfx + "py.software_version", ""),
            "py_capabilities": node_cfg.get(pfx + "py.capabilities", ""),
            "py_negotiated_capabilities": node_cfg.get(pfx + "py.negotiated_capabilities", ""),
            "py_announced_epoch": node_cfg.get(pfx + "py.announced_epoch", ""),
            "py_last_error_code": node_cfg.get(pfx + "py.last_error.code", ""),
            "py_last_error_type": node_cfg.get(pfx + "py.last_error.offending_type", ""),
            "py_last_error_detail": node_cfg.get(pfx + "py.last_error.detail", ""),
            "py_last_error_epoch": node_cfg.get(pfx + "py.last_error.announced_epoch", ""),
            "py_nodeinfo_node_id": node_cfg.get(pfx + "py.nodeinfo.node_id", ""),
            "py_nodeinfo_sequence": node_cfg.get(pfx + "py.nodeinfo.sequence", ""),
            "py_nodeinfo_software_version": node_cfg.get(pfx + "py.nodeinfo.software_version", ""),
            "py_nodeinfo_public_web_url": node_cfg.get(pfx + "py.nodeinfo.public_web_url", ""),
            "py_nodeinfo_locator": node_cfg.get(pfx + "py.nodeinfo.locator", ""),
            "py_nodeinfo_qth": node_cfg.get(pfx + "py.nodeinfo.qth", ""),
            "py_nodeinfo_sysop_contact": node_cfg.get(pfx + "py.nodeinfo.sysop_contact", ""),
            "py_nodeinfo_services": node_cfg.get(pfx + "py.nodeinfo.services", ""),
            "py_nodeinfo_capabilities": node_cfg.get(pfx + "py.nodeinfo.capabilities", ""),
            "py_nodeinfo_updated_epoch": node_cfg.get(pfx + "py.nodeinfo.updated_epoch", ""),
            "py_nodeinfo_received_epoch": node_cfg.get(pfx + "py.nodeinfo.received_epoch", ""),
            "py_nodeinfo_expires_epoch": node_cfg.get(pfx + "py.nodeinfo.expires_epoch", ""),
            "py_nodeinfo_learned_from": node_cfg.get(pfx + "py.nodeinfo.learned_from", ""),
            "py_nodeinfo_confidence": node_cfg.get(pfx + "py.nodeinfo.confidence", ""),
            "last_epoch": node_cfg.get(pfx + "last_epoch", ""),
            "last_pc_type": node_cfg.get(pfx + "last_pc_type", ""),
            "change_count": node_cfg.get(pfx + "change_count", ""),
            "flap_score": node_cfg.get(pfx + "flap_score", ""),
            "last_change_epoch": node_cfg.get(pfx + "last_change_epoch", ""),
            "history": node_cfg.get(pfx + "history", "[]"),
        }

        def _to_int(v: str | object, default: int = 0) -> int:
            try:
                return int(str(v))
            except (TypeError, ValueError):
                return default

        def _to_bool(v: str | object) -> bool:
            return str(v or "").strip().lower() in {"1", "true", "yes", "on"}

        def _json_value(key: str, default: object) -> object:
            try:
                return json.loads(str(node_cfg.get(pfx + key, "")))
            except (TypeError, ValueError, json.JSONDecodeError):
                return default

        thresholds = self._proto_thresholds(node_cfg)
        known = any(
            state[k]
            for k in (
                "pc18_family",
                "pc18_proto",
                "pc18_software",
                "pc18_summary",
                "pc16_node",
                "pc16_user_count",
                "pc24_call",
                "pc24_flag",
                "pc50_call",
                "pc50_count",
                "pc51_to",
                "pc51_from",
                "pc51_value",
                "py_protocol_version",
                "py_node",
                "py_software_version",
            )
        )
        health = "unknown"
        last_change_epoch = _to_int(state["last_change_epoch"], 0)
        flap_active = (
            last_change_epoch > 0
            and now_epoch - last_change_epoch <= thresholds["flap_window_secs"]
        )
        if known:
            health = "ok"
            if state["pc51_value"] and str(state["pc51_value"]).lower() in {"0", "off", "down", "fail"}:
                health = "degraded"
            if flap_active and _to_int(state["flap_score"], 0) >= thresholds["flap_score"]:
                health = "flapping"
        last_epoch = _to_int(state["last_epoch"], 0)
        age_min = ((now_epoch - last_epoch) // 60) if last_epoch > 0 else -1
        stale = last_epoch <= 0 or (now_epoch - last_epoch > thresholds["stale_mins"] * 60)
        if stale and known:
            health = "stale"
        hist: list[dict[str, object]] = []
        try:
            raw_hist = json.loads(str(state.get("history", "[]")))
            if isinstance(raw_hist, list):
                for item in raw_hist:
                    if isinstance(item, dict):
                        hist.append(
                            {
                                "epoch": _to_int(item.get("epoch", 0), 0),
                                "key": str(item.get("key", "")),
                                "from": str(item.get("from", "")),
                                "to": str(item.get("to", "")),
                            }
                        )
        except Exception:
            hist = []
        last_event = hist[-1] if hist else None
        py_identified = str(state["pc18_family"]).strip().lower() == "pycluster"
        py_session_epoch = _to_int(state["py_session_epoch"], 0)
        py_hello_sent_epoch = _to_int(state["py_hello_sent_epoch"], 0)
        py_hello_received_epoch = _to_int(state["py_hello_received_epoch"], 0)
        py_hello_validated = bool(
            state["py_protocol_version"]
            and state["py_node"]
            and (py_session_epoch <= 0 or py_hello_received_epoch >= py_session_epoch)
        )
        py_nodeinfo_received = bool(
            py_hello_validated
            and state["py_nodeinfo_node_id"]
            and (
                py_session_epoch <= 0
                or _to_int(state["py_nodeinfo_received_epoch"], 0) >= py_session_epoch
            )
        )
        if py_nodeinfo_received:
            py_negotiation_state = "nodeinfo_received"
        elif py_hello_validated:
            py_negotiation_state = "negotiated"
        elif state["py_handshake_error"]:
            py_negotiation_state = "invalid_response"
        elif py_hello_sent_epoch and (py_session_epoch <= 0 or py_hello_sent_epoch >= py_session_epoch):
            py_negotiation_state = "hello_sent"
        elif py_identified and not self.config.py_protocol.enabled:
            py_negotiation_state = "local_disabled"
        elif py_identified:
            py_negotiation_state = "awaiting_py00"
        else:
            py_negotiation_state = "not_identified"
        return {
            "known": bool(known),
            "health": health,
            "age_min": age_min,
            "last_epoch": last_epoch,
            "last_pc_type": state["last_pc_type"],
            "pc18_family": state["pc18_family"],
            "pc18_proto": state["pc18_proto"],
            "pc18_software": state["pc18_software"],
            "pc18_summary": state["pc18_summary"],
            "pc16": {"node": state["pc16_node"], "user_count": state["pc16_user_count"]},
            "change_count": _to_int(state["change_count"], 0),
            "flap_score": _to_int(state["flap_score"], 0),
            "last_change_epoch": last_change_epoch,
            "flap_active": flap_active,
            "history_count": len(hist),
            "last_event": last_event,
            "pc24": {"call": state["pc24_call"], "flag": state["pc24_flag"]},
            "pc50": {"call": state["pc50_call"], "count": state["pc50_count"]},
            "pc51": {"to": state["pc51_to"], "from": state["pc51_from"], "value": state["pc51_value"]},
            "py": {
                "identified": py_identified,
                "local_enabled": self.config.py_protocol.enabled,
                "hello_validated": py_hello_validated,
                "negotiation_state": py_negotiation_state,
                "session_epoch": py_session_epoch,
                "hello_sent_epoch": py_hello_sent_epoch,
                "hello_received_epoch": py_hello_received_epoch,
                "handshake_error": state["py_handshake_error"],
                "handshake_error_epoch": _to_int(state["py_handshake_error_epoch"], 0),
                "protocol_version": state["py_protocol_version"] if py_hello_validated else "",
                "node": state["py_node"],
                "software_version": state["py_software_version"],
                "capabilities": [item for item in str(state["py_capabilities"]).split(",") if item],
                "negotiated_capabilities": [
                    item for item in str(state["py_negotiated_capabilities"]).split(",") if item
                ],
                "announced_epoch": state["py_announced_epoch"],
                "session_id": node_cfg.get(pfx + "py.session_id", ""),
                "limits": {
                    "frame_bytes": _to_int(node_cfg.get(pfx + "py.limits.effective_frame_bytes", "0")),
                    "records": _to_int(node_cfg.get(pfx + "py.limits.effective_records", "0")),
                    "hops": _to_int(node_cfg.get(pfx + "py.limits.effective_hops", "0")),
                },
                "probe": {
                    "state": node_cfg.get(pfx + "py.probe.state", ""),
                    "rtt_ms": _to_int(node_cfg.get(pfx + "py.probe.rtt_ms", "0")),
                    "reply_epoch": _to_int(node_cfg.get(pfx + "py.probe.reply_epoch", "0")),
                },
                "sync": {
                    "state": node_cfg.get(pfx + "py.sync.state", ""),
                    "updated_epoch": _to_int(node_cfg.get(pfx + "py.sync.updated_epoch", "0")),
                    "converged_epoch": _to_int(node_cfg.get(pfx + "py.sync.converged_epoch", "0")),
                    "advertised_records": _to_int(node_cfg.get(pfx + "py.sync.advertised_records", "0")),
                    "requested_records": _to_int(node_cfg.get(pfx + "py.sync.requested_records", "0")),
                    "accepted_records": _to_int(node_cfg.get(pfx + "py.sync.accepted_records", "0")),
                },
                "last_error": {
                    "code": state["py_last_error_code"],
                    "offending_type": state["py_last_error_type"],
                    "detail": state["py_last_error_detail"],
                    "announced_epoch": state["py_last_error_epoch"],
                },
                "node_info": {
                    "node_id": state["py_nodeinfo_node_id"],
                    "sequence": _to_int(state["py_nodeinfo_sequence"], 0),
                    "software_version": state["py_nodeinfo_software_version"],
                    "public_web_url": state["py_nodeinfo_public_web_url"],
                    "locator": state["py_nodeinfo_locator"],
                    "qth": state["py_nodeinfo_qth"],
                    "sysop_contact": state["py_nodeinfo_sysop_contact"],
                    "services": [item for item in str(state["py_nodeinfo_services"]).split(",") if item],
                    "capabilities": [
                        item for item in str(state["py_nodeinfo_capabilities"]).split(",") if item
                    ],
                    "updated_epoch": _to_int(state["py_nodeinfo_updated_epoch"], 0),
                    "received_epoch": _to_int(state["py_nodeinfo_received_epoch"], 0),
                    "expires_epoch": _to_int(state["py_nodeinfo_expires_epoch"], 0),
                    "learned_from": state["py_nodeinfo_learned_from"],
                    "confidence": state["py_nodeinfo_confidence"],
                },
                "health": {
                    "state": node_cfg.get(pfx + "py.health.state", ""),
                    "services": _json_value("py.health.services", {}),
                    "link_state": node_cfg.get(pfx + "py.health.link_state", ""),
                    "last_rx_epoch": _to_int(node_cfg.get(pfx + "py.health.last_rx_epoch", "0")),
                    "last_tx_epoch": _to_int(node_cfg.get(pfx + "py.health.last_tx_epoch", "0")),
                    "receive_quiet": _to_bool(node_cfg.get(pfx + "py.health.receive_quiet", "0")),
                    "transmit_active": _to_bool(node_cfg.get(pfx + "py.health.transmit_active", "0")),
                    "flapping": _to_bool(node_cfg.get(pfx + "py.health.flapping", "0")),
                    "reconnecting": _to_bool(node_cfg.get(pfx + "py.health.reconnecting", "0")),
                    "last_error_category": node_cfg.get(pfx + "py.health.last_error_category", ""),
                    "generated_epoch": _to_int(node_cfg.get(pfx + "py.health.generated_epoch", "0")),
                    "expires_epoch": _to_int(node_cfg.get(pfx + "py.health.expires_epoch", "0")),
                },
                "datasets": {
                    "records": _json_value("py.datasets.records", []),
                    "generated_epoch": _to_int(node_cfg.get(pfx + "py.datasets.generated_epoch", "0")),
                    "expires_epoch": _to_int(node_cfg.get(pfx + "py.datasets.expires_epoch", "0")),
                },
                "rbn_status": {
                    "enabled": _to_bool(node_cfg.get(pfx + "py.rbn.enabled", "0")),
                    "modes": [item for item in node_cfg.get(pfx + "py.rbn.modes", "").split(",") if item],
                    "feed_count": _to_int(node_cfg.get(pfx + "py.rbn.feed_count", "0")),
                    "connected_count": _to_int(node_cfg.get(pfx + "py.rbn.connected_count", "0")),
                    "state": node_cfg.get(pfx + "py.rbn.state", ""),
                    "last_spot_epoch": _to_int(node_cfg.get(pfx + "py.rbn.last_spot_epoch", "0")),
                    "recent_spots_per_minute": _to_int(node_cfg.get(pfx + "py.rbn.recent_spots_per_minute", "0")),
                    "queue_state": node_cfg.get(pfx + "py.rbn.queue_state", ""),
                    "generated_epoch": _to_int(node_cfg.get(pfx + "py.rbn.generated_epoch", "0")),
                    "expires_epoch": _to_int(node_cfg.get(pfx + "py.rbn.expires_epoch", "0")),
                },
                "neighbors": {
                    "records": _json_value("py.neighbors.records", []),
                    "count": _to_int(node_cfg.get(pfx + "py.neighbors.count", "0")),
                    "generated_epoch": _to_int(node_cfg.get(pfx + "py.neighbors.generated_epoch", "0")),
                    "expires_epoch": _to_int(node_cfg.get(pfx + "py.neighbors.expires_epoch", "0")),
                },
                "notice": {
                    "notice_id": node_cfg.get(pfx + "py.notice.notice_id", ""),
                    "sequence": _to_int(node_cfg.get(pfx + "py.notice.sequence", "0")),
                    "active": _to_bool(node_cfg.get(pfx + "py.notice.active", "0")),
                    "severity": node_cfg.get(pfx + "py.notice.severity", ""),
                    "message": node_cfg.get(pfx + "py.notice.message", ""),
                    "created_epoch": _to_int(node_cfg.get(pfx + "py.notice.created_epoch", "0")),
                    "generated_epoch": _to_int(node_cfg.get(pfx + "py.notice.generated_epoch", "0")),
                    "expires_epoch": _to_int(node_cfg.get(pfx + "py.notice.expires_epoch", "0")),
                },
                "policy": {
                    "registration_required": _to_bool(node_cfg.get(pfx + "py.policy.registration_required", "0")),
                    "email_verification_web": _to_bool(node_cfg.get(pfx + "py.policy.email_verification_web", "0")),
                    "email_verification_telnet": _to_bool(node_cfg.get(pfx + "py.policy.email_verification_telnet", "0")),
                    "mfa_available": _to_bool(node_cfg.get(pfx + "py.policy.mfa_available", "0")),
                    "mfa_required_users": _to_bool(node_cfg.get(pfx + "py.policy.mfa_required_users", "0")),
                    "mfa_required_sysops": _to_bool(node_cfg.get(pfx + "py.policy.mfa_required_sysops", "0")),
                    "public_web_enabled": _to_bool(node_cfg.get(pfx + "py.policy.public_web_enabled", "0")),
                    "anonymous_web_enabled": _to_bool(node_cfg.get(pfx + "py.policy.anonymous_web_enabled", "0")),
                    "generated_epoch": _to_int(node_cfg.get(pfx + "py.policy.generated_epoch", "0")),
                    "expires_epoch": _to_int(node_cfg.get(pfx + "py.policy.expires_epoch", "0")),
                },
                "clock": {
                    "utc_epoch": _to_int(node_cfg.get(pfx + "py.clock.utc_epoch", "0")),
                    "offset_seconds": _to_int(node_cfg.get(pfx + "py.clock.offset_seconds", "0")),
                    "uptime_seconds": _to_int(node_cfg.get(pfx + "py.clock.uptime_seconds", "0")),
                    "boot_epoch": _to_int(node_cfg.get(pfx + "py.clock.boot_epoch", "0")),
                    "generated_epoch": _to_int(node_cfg.get(pfx + "py.clock.generated_epoch", "0")),
                    "expires_epoch": _to_int(node_cfg.get(pfx + "py.clock.expires_epoch", "0")),
                },
            },
        }

    def _link_activity_for_peer(self, st: dict[str, object], now_epoch: int) -> dict[str, object]:
        def _to_int(v: object, default: int = 0) -> int:
            try:
                return int(str(v))
            except (TypeError, ValueError):
                return default

        connected_epoch = _to_int(st.get("connected_epoch"), 0)
        last_rx_epoch = _to_int(st.get("last_rx_epoch"), 0)
        last_tx_epoch = _to_int(st.get("last_tx_epoch"), 0)
        parsed_frames = _to_int(st.get("parsed_frames"), 0)
        sent_frames = _to_int(st.get("sent_frames"), 0)
        rx_age_min = ((now_epoch - last_rx_epoch) // 60) if last_rx_epoch > 0 else -1
        tx_age_min = ((now_epoch - last_tx_epoch) // 60) if last_tx_epoch > 0 else -1
        connected_age_min = ((now_epoch - connected_epoch) // 60) if connected_epoch > 0 else -1
        recent_rx = last_rx_epoch > 0 and now_epoch - last_rx_epoch <= 30 * 60
        recent_tx = last_tx_epoch > 0 and now_epoch - last_tx_epoch <= 30 * 60

        if recent_rx and recent_tx:
            activity = "bidirectional"
            summary = "bidirectional traffic"
        elif recent_rx:
            activity = "receive_active"
            summary = "receive active"
        elif recent_tx:
            activity = "transmit_active"
            summary = "transmit active; receive quiet"
        elif parsed_frames > 0 or sent_frames > 0:
            activity = "idle"
            summary = "connected; no recent traffic"
        else:
            activity = "connected_quiet"
            summary = "connected; no protocol frames yet"

        return {
            "health": "connected",
            "activity": activity,
            "summary": summary,
            "connected_epoch": connected_epoch,
            "connected_age_min": connected_age_min,
            "last_rx_epoch": last_rx_epoch,
            "last_tx_epoch": last_tx_epoch,
            "rx_age_min": rx_age_min,
            "tx_age_min": tx_age_min,
            "recent_rx": recent_rx,
            "recent_tx": recent_tx,
        }

    def _render_index_html(self) -> str:
        return """<!doctype html>
<html lang="en" class="dark">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>pyCluster System Operator Console</title>
<link rel="icon" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><rect width='100' height='100' rx='16' fill='%230d6ea8'/><path d='M50 25 25 70h50L50 25Z' fill='none' stroke='white' stroke-width='8' stroke-linejoin='round'/><circle cx='50' cy='25' r='10' fill='white'/><circle cx='25' cy='70' r='10' fill='white'/><circle cx='75' cy='70' r='10' fill='white'/></svg>">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Exo:ital,wght@0,300;0,400;0,500;0,600;0,700;1,400&display=swap">
<style>
:root{
  --bg:#090d13;
  --panel:#0d1320;
  --panel-strong:#111827;
  --panel-soft:#0f1724;
  --panel-ink:#0b1018;
  --line:#1a2d42;
  --text:#e6edf3;
  --muted:#6e7f94;
  --accent:#58a6ff;
  --accent-soft:rgba(88,166,255,.12);
  --warn:#c96b49;
  --header-text:#e6edf3;
  --header-border:#1e3a5f;
  --header-subtle:#8ba5be;
  --pill-bg:rgba(255,255,255,.04);
  --pill-border:#1e2d40;
  --pill-text:#e6edf3;
  --input-bg:rgba(255,255,255,.04);
  --input-border:#1e2d3d;
  --button-text:#08111b;
  --button-primary-bg:#58a6ff;
  --button-primary-border:#3b82c4;
  --button-good-bg:#2f8f68;
  --button-good-border:#246f52;
  --button-warn-bg:#c96b49;
  --button-warn-border:#9f4f35;
  --button-info-bg:#2f91b5;
  --button-info-border:#236f8b;
  --button-attention-bg:#d99a2b;
  --button-attention-border:#aa741f;
  --button-attention-text:#1b1206;
  --button-special-bg:#7b61d1;
  --button-special-border:#604ba8;
  --button-on-color:#ffffff;
  --button-success-bg:#2f8f68;
  --button-success-border:#246f52;
  --button-failed-bg:#a33a3a;
  --button-failed-border:#812c2c;
  --secondary-bg:rgba(255,255,255,.03);
  --secondary-border:#1e2d3d;
  --theme-bg:rgba(255,255,255,.05);
  --theme-border:#1e2d40;
  --status-ok-text:#c9d8e8;
  --status-bad-bg:#f4ddd5;
  --status-bad-text:#7d2e17;
  --table-border:rgba(255,255,255,.04);
  --panel-header-border:rgba(255,255,255,.05);
  --tag-bg:rgba(255,255,255,.04);
  --tag-text:#c9d8e8;
  --unknown-bg:rgba(255,255,255,.06);
  --unknown-text:#c9d8e8;
  --header-bg:linear-gradient(160deg,#0d1420 0%,#111827 60%,#0a1628 100%);
  --header-wave:linear-gradient(90deg,transparent,#1d6fa4 30%,#58a6ff 50%,#1d6fa4 70%,transparent);
  --mono:"Iosevka Fixed","DejaVu Sans Mono",Consolas,monospace;
  --sans:"Exo",system-ui,Arial,sans-serif;
}
html.light{
  --bg:#f3f4f6;
  --panel:#ffffff;
  --panel-strong:#f0f5ff;
  --panel-soft:#ffffff;
  --panel-ink:#f3f4f6;
  --line:#e5e7eb;
  --text:#111827;
  --muted:#6b7280;
  --accent:#1d6fa4;
  --accent-soft:rgba(29,111,164,.10);
  --warn:#b95732;
  --header-text:#111827;
  --header-border:#d7e4f4;
  --header-subtle:#5a7a99;
  --pill-bg:rgba(0,0,0,.03);
  --pill-border:#d1d5db;
  --pill-text:#111827;
  --input-bg:rgba(0,0,0,.03);
  --input-border:#d1d5db;
  --button-text:#ffffff;
  --button-primary-bg:#1d6fa4;
  --button-primary-border:#175a85;
  --button-good-bg:#1f7a59;
  --button-good-border:#176247;
  --button-warn-bg:#b95732;
  --button-warn-border:#934326;
  --button-info-bg:#2b7f9f;
  --button-info-border:#21647d;
  --button-attention-bg:#b7791f;
  --button-attention-border:#8f5d16;
  --button-attention-text:#ffffff;
  --button-special-bg:#6657c8;
  --button-special-border:#5144a3;
  --button-on-color:#ffffff;
  --button-success-bg:#1f7a59;
  --button-success-border:#176247;
  --button-failed-bg:#9f3434;
  --button-failed-border:#7d2929;
  --secondary-bg:rgba(0,0,0,.03);
  --secondary-border:#d1d5db;
  --theme-bg:rgba(0,0,0,.04);
  --theme-border:#d1d5db;
  --status-ok-text:#174434;
  --status-bad-bg:#f4ddd5;
  --status-bad-text:#7d2e17;
  --table-border:#e5e7eb;
  --panel-header-border:#e5e7eb;
  --tag-bg:rgba(0,0,0,.06);
  --tag-text:#4b5563;
  --unknown-bg:rgba(0,0,0,.06);
  --unknown-text:#4b5563;
  --header-bg:linear-gradient(160deg,#ffffff 0%,#f0f5ff 60%,#e8f0fa 100%);
  --header-wave:linear-gradient(90deg,transparent,#5a90c8 30%,#1d6fa4 50%,#5a90c8 70%,transparent);
}
*{box-sizing:border-box}
body{
  margin:0;
  background:var(--bg);
  color:var(--text);
  font:15px/1.45 var(--sans);
  transition:background .25s,color .25s;
}
.shell{
  max-width:1400px;
  margin:0 auto;
  padding:18px 18px 34px;
}
.mast{
  display:flex;
  justify-content:space-between;
  gap:16px;
  align-items:flex-end;
  padding:18px 20px;
  background:var(--header-bg);
  color:var(--header-text);
  border-radius:18px;
  border:1px solid var(--header-border);
  box-shadow:0 14px 36px rgba(0,0,0,.28);
  position:relative;
  overflow:hidden;
}
.mast::after{
  content:'';
  position:absolute;
  left:0;
  right:0;
  bottom:0;
  height:2px;
  background:var(--header-wave);
  opacity:.75;
}
.mast h1{
  margin:0;
  font-size:30px;
  line-height:1.25;
  letter-spacing:.02em;
  background:linear-gradient(90deg,#58a6ff 20%,#c8e4ff 48%,#ffffff 52%,#c8e4ff 57%,#58a6ff 80%);
  background-size:400% auto;
  -webkit-background-clip:text;
  -webkit-text-fill-color:transparent;
  background-clip:text;
  filter:drop-shadow(0 0 10px rgba(88,166,255,.4));
}
.mast-actions{
  display:flex;
  flex-direction:column;
  gap:10px;
  align-items:flex-end;
  min-width:280px;
}
.mast p{
  margin:6px 0 0;
  color:var(--header-subtle);
}
.pillbar{
  display:flex;
  flex-wrap:wrap;
  gap:8px;
  justify-content:flex-end;
}
.pill{
  display:inline-flex;
  align-items:center;
  gap:6px;
  padding:7px 10px;
  border-radius:999px;
  background:var(--pill-bg);
  border:1px solid var(--pill-border);
  color:var(--pill-text);
  font-size:12px;
}
.stack{display:grid;gap:20px}
.workspace{
  display:grid;
  grid-template-columns:280px minmax(0,1fr);
  gap:18px;
  margin-top:18px;
  align-items:start;
}
.sidebar{
  position:sticky;
  top:18px;
  display:grid;
  gap:14px;
}
.sidebar-panel{
  background:var(--panel);
  border:1px solid var(--line);
  border-radius:16px;
  box-shadow:0 10px 22px rgba(0,0,0,.12);
  overflow:hidden;
}
html.light .sidebar-panel{ box-shadow:0 10px 24px rgba(17,24,39,.06); }
.sidebar-panel h2{
  margin:0;
  font-size:14px;
  letter-spacing:.03em;
  text-transform:uppercase;
}
.sidebar-panel header{
  padding:14px 16px 10px;
  background:linear-gradient(180deg,var(--panel-strong),var(--panel));
  border-bottom:1px solid var(--panel-header-border);
}
.sidebar-panel .body{
  padding:14px 16px 16px;
}
.sidebar-nav{
  display:grid;
  gap:8px;
}
.sidebar-nav a{
  display:flex;
  justify-content:space-between;
  align-items:center;
  gap:10px;
  padding:11px 12px;
  border-radius:12px;
  border:1px solid var(--line);
  text-decoration:none;
  color:var(--text);
  background:var(--panel-soft);
}
.sidebar-nav a:hover{
  border-color:var(--accent);
  background:var(--accent-soft);
}
.sidebar-nav a.active{
  border-color:var(--accent);
  background:var(--accent-soft);
}
.sidebar-nav span{
  font-size:11px;
  text-transform:uppercase;
  letter-spacing:.06em;
  color:var(--muted);
}
.sidebar-metrics{
  display:grid;
  grid-template-columns:repeat(2,minmax(0,1fr));
  gap:10px;
}
.sidebar-metric{
  padding:12px;
  border:1px solid var(--line);
  border-radius:12px;
  background:var(--panel-soft);
}
.sidebar-metric label{
  display:block;
  margin-bottom:6px;
  font-size:11px;
  text-transform:uppercase;
  letter-spacing:.06em;
  color:var(--muted);
}
.sidebar-metric strong{
  font-size:22px;
}
.sidebar-metric.wide{
  grid-column:span 2;
}
.dataset-pills{
  display:flex;
  flex-wrap:wrap;
  gap:8px;
  margin-top:10px;
}
.dataset-pill{
  display:inline-flex;
  align-items:center;
  gap:6px;
  padding:4px 9px;
  border-radius:999px;
  border:1px solid var(--line);
  background:var(--panel-ink);
  color:var(--text);
  font-size:11px;
  font-weight:700;
  letter-spacing:.03em;
}
.dataset-pill.ok{
  border-color:rgba(29,109,73,.45);
  background:rgba(29,109,73,.14);
  color:#9fe0ba;
}
.dataset-pill.warn{
  border-color:rgba(201,107,73,.45);
  background:rgba(201,107,73,.14);
  color:#ffd1bb;
}
html.light .dataset-pill.ok{
  color:#1d6d49;
  background:rgba(29,109,73,.10);
}
html.light .dataset-pill.warn{
  color:#8b472a;
  background:rgba(185,87,50,.10);
}
.sidebar-heading{
  display:flex;
  align-items:center;
  justify-content:space-between;
  gap:12px;
}
.node-badge{
  display:inline-block;
  font-size:16px;
  font-weight:900;
  letter-spacing:.1em;
  text-transform:uppercase;
  color:#ffde8a;
  text-shadow:0 0 10px rgba(255,212,111,.35), 0 0 18px rgba(255,212,111,.18);
}
html.light .node-badge{
  color:#8a5f00;
  text-shadow:0 0 8px rgba(166,118,0,.18);
}
.panel{
  background:var(--panel);
  border:1px solid var(--line);
  border-radius:16px;
  box-shadow:0 10px 22px rgba(0,0,0,.12);
  overflow:hidden;
}
html.light .panel{ box-shadow:0 10px 24px rgba(17,24,39,.06); }
.panel header{
  display:flex;
  justify-content:space-between;
  align-items:center;
  gap:10px;
  padding:15px 18px 11px;
  background:linear-gradient(180deg,var(--panel-strong),var(--panel));
  border-bottom:1px solid var(--panel-header-border);
}
.panel h2,.panel h3{
  margin:0;
  font-size:16px;
  letter-spacing:.01em;
}
.panel .body{
  padding:16px 18px 18px;
}
.subtle{
  color:var(--muted);
  font-size:12.5px;
}
.metric-grid{
  display:grid;
  grid-template-columns:repeat(6,minmax(0,1fr));
  gap:10px;
}
.metric{
  padding:12px;
  border:1px solid var(--line);
  border-radius:12px;
  background:var(--panel-soft);
}
.metric label{
  display:block;
  font-size:11px;
  text-transform:uppercase;
  letter-spacing:.06em;
  color:var(--muted);
  margin-bottom:6px;
}
.metric strong{
  font-size:24px;
  font-weight:600;
}
.form-grid{
  display:grid;
  grid-template-columns:repeat(2,minmax(0,1fr));
  gap:12px;
}
.form-grid.compact-controls{
  grid-template-columns:repeat(4,minmax(118px,1fr));
}
.form-grid.one{grid-template-columns:1fr}
/* RF Interfaces: short values (ports, timings, squelch) in narrow columns, like pyPBBS. */
#rf .form-grid{ grid-template-columns:repeat(auto-fill,minmax(170px,1fr)); gap:10px 14px; }
#rf .form-grid input[type=number]{ max-width:9rem; }
#rf .form-grid select{ max-width:16rem; }
.field.span2,.field.wide{grid-column:1 / -1}
.field{
  display:grid;
  gap:6px;
}
.checkgrid{
  display:grid;
  grid-template-columns:repeat(2,minmax(0,1fr));
  gap:12px;
}
.auth-layout{
  display:grid;
  grid-template-columns:minmax(280px,.9fr) minmax(360px,1.1fr);
  gap:12px;
}
.auth-layout .checkgrid{
  grid-template-columns:1fr;
}
.auth-layout .form-grid{
  margin-top:0;
}
.auth-layout .form-grid.compact-controls{
  grid-template-columns:repeat(2,minmax(0,1fr));
}
#node-group-auth .form-grid.compact-controls input:not([type="checkbox"]),
#node-group-auth .form-grid.compact-controls select{
  height:34px;
  min-height:34px;
  padding:5px 9px;
  border-radius:8px;
  line-height:1.15;
}
#node-group-auth .form-grid.compact-controls select{
  padding-right:32px;
}
#node-group-auth .form-grid.compact-controls .field{
  gap:4px;
}
.maintenance-toggle-row{
  margin-bottom:12px;
}
.checkrow{
  display:flex;
  align-items:flex-start;
  gap:10px;
  padding:11px 12px;
  border:1px solid var(--input-border);
  background:var(--input-bg);
  border-radius:10px;
}
.checkrow.attention{
  border-color:rgba(251,191,36,.5);
  background:linear-gradient(180deg, rgba(251,191,36,.14), rgba(245,158,11,.08));
  box-shadow:inset 0 0 0 1px rgba(251,191,36,.1);
}
.checkrow input{
  width:auto;
  margin:2px 0 0;
  padding:0;
}
.checkrow label{
  margin:0;
  font-size:13px;
  font-weight:600;
  color:var(--text);
}
.checkrow.attention label{
  color:var(--text-primary);
}
html.light .checkrow.attention{
  border-color:rgba(217,119,6,.38);
  background:linear-gradient(180deg, rgba(251,191,36,.20), rgba(251,191,36,.10));
}
.field label{
  font-size:12.5px;
  font-weight:600;
  color:var(--muted);
}
input,textarea,select,button{
  font:inherit;
}
input,textarea,select{
  width:100%;
  padding:11px 12px;
  border-radius:10px;
  border:1px solid var(--input-border);
  background:var(--input-bg);
  color:var(--text);
}
select{
  appearance:none;
  -webkit-appearance:none;
  -moz-appearance:none;
  display:block;
  box-sizing:border-box;
  min-width:0;
  height:44px;
  min-height:44px;
  line-height:1.2;
  padding-right:38px;
  background-color:var(--input-bg);
  background-image:
    linear-gradient(45deg, transparent 50%, var(--muted) 50%),
    linear-gradient(135deg, var(--muted) 50%, transparent 50%);
  background-position:
    calc(100% - 18px) calc(50% - 2px),
    calc(100% - 12px) calc(50% - 2px);
  background-size:6px 6px, 6px 6px;
  background-repeat:no-repeat;
}
select::-ms-expand{
  display:none;
}
.select-shell{
  position:relative;
}
.select-shell::after{
  content:"";
  position:absolute;
  right:14px;
  top:50%;
  width:8px;
  height:8px;
  border-right:2px solid var(--muted);
  border-bottom:2px solid var(--muted);
  transform:translateY(-60%) rotate(45deg);
  pointer-events:none;
}
.select-shell select{
  background-image:none !important;
}
select option{
  color:#111827;
  background:#ffffff;
}
#user_node_family{
  height:44px;
  min-height:44px;
  line-height:1.2;
}
#peerpass{
  display:block;
  box-sizing:border-box;
  min-width:0;
  max-width:100%;
  height:44px;
  min-height:44px;
  line-height:1.2;
  padding-right:12px;
  appearance:none;
  -webkit-appearance:none;
  font:inherit;
  -webkit-text-security:disc;
}
#peerpass::-ms-reveal,
#peerpass::-ms-clear{
  display:none;
}
#peerpass::-webkit-credentials-auto-fill-button,
#peerpass::-webkit-strong-password-auto-fill-button{
  visibility:hidden;
  display:none !important;
  pointer-events:none;
}
textarea{
  min-height:104px;
  resize:vertical;
}
button{
  cursor:pointer;
  padding:10px 14px;
  border-radius:10px;
  border:1px solid var(--button-primary-border);
  background:var(--button-primary-bg);
  color:var(--button-text);
  font-weight:600;
}
button:hover{ filter:brightness(1.04); }
button:active{
  transform:translateY(1px) scale(.99);
  filter:brightness(.96);
}
button:disabled{
  cursor:progress;
  opacity:.82;
}
button.busy{
  filter:saturate(1.15) brightness(.92);
  box-shadow:inset 0 0 0 999px rgba(255,255,255,.08);
}
button.done{
  background:var(--button-success-bg);
  border-color:var(--button-success-border);
  color:var(--button-on-color);
}
button.secondary.done{
  background:#234e3d;
  border-color:#234e3d;
}
button.warn.done{
  background:var(--button-success-bg);
  border-color:var(--button-success-border);
}
button.failed{
  background:var(--button-failed-bg);
  border-color:var(--button-failed-border);
  color:var(--button-on-color);
}
button.secondary.failed{
  background:#6f3232;
  border-color:#6f3232;
}
button.secondary{
  background:var(--secondary-bg);
  color:var(--text);
  border-color:var(--secondary-border);
}
button.warn{
  background:var(--button-warn-bg);
  border-color:var(--button-warn-border);
  color:var(--button-on-color);
}
button.good{
  background:var(--button-good-bg);
  border-color:var(--button-good-border);
  color:var(--button-on-color);
}
button.info{
  background:var(--button-info-bg);
  border-color:var(--button-info-border);
  color:var(--button-on-color);
}
button.attention{
  background:var(--button-attention-bg);
  border-color:var(--button-attention-border);
  color:var(--button-attention-text);
}
button.special{
  background:var(--button-special-bg);
  border-color:var(--button-special-border);
  color:var(--button-on-color);
}
.users-statusrow{
  display:flex;
  flex-wrap:wrap;
  gap:12px;
}
.users-statusrow .checkrow{
  min-width:180px;
}
.matrix-toggle{
  display:inline-flex;
  align-items:center;
  justify-content:center;
  min-width:34px;
  width:34px;
  height:34px;
  padding:0;
  border-radius:6px;
  font-size:18px;
  line-height:1;
}
.matrix-toggle.on{
  background:var(--button-good-bg);
  border-color:var(--button-good-border);
  color:var(--button-on-color);
}
.matrix-toggle.off{
  background:var(--button-warn-bg);
  border-color:var(--button-warn-border);
  color:var(--button-on-color);
}
.matrix-toggle:disabled{
  opacity:.55;
  cursor:not-allowed;
}
.user-status-detail{
  margin-bottom:12px;
  padding:12px;
  display:grid;
  grid-template-columns:repeat(3,minmax(0,1fr));
  gap:8px 10px;
  color:var(--text);
  border:1px solid rgba(88,166,255,.38);
  border-radius:10px;
  background:linear-gradient(180deg, rgba(88,166,255,.14), rgba(88,166,255,.06));
  box-shadow:inset 0 0 0 1px rgba(88,166,255,.08);
}
.status-cell{
  min-width:0;
}
.status-cell.wide{
  grid-column:1 / -1;
}
.status-cell label{
  display:block;
  margin-bottom:2px;
  color:var(--header-subtle);
  font-size:10.5px;
  font-weight:700;
  letter-spacing:.05em;
  text-transform:uppercase;
}
.status-cell span{
  display:block;
  color:var(--text);
  font-size:12.5px;
  font-weight:650;
  overflow-wrap:anywhere;
}
.access-summary-grid{
  display:grid;
  grid-template-columns:minmax(56px,.8fr) repeat(7,minmax(42px,1fr));
  gap:4px;
  align-items:stretch;
  font-size:11px;
}
.access-summary-grid .access-head,
.access-summary-grid .access-rowhead,
.access-summary-grid .access-state{
  min-width:0;
  padding:5px 6px;
  border-radius:999px;
  border:1px solid var(--border);
  text-align:center;
}
.access-summary-grid .access-head,
.access-summary-grid .access-rowhead{
  color:var(--header-subtle);
  background:var(--panel-soft);
  font-weight:800;
  text-transform:uppercase;
  letter-spacing:.03em;
}
.access-summary-grid .access-rowhead{
  text-align:left;
}
.access-summary-grid .access-state{
  font-weight:900;
}
.access-summary-grid .access-state.on{
  background:rgba(63,185,80,.18);
  border-color:rgba(63,185,80,.72);
  color:#3fb950;
}
.access-summary-grid .access-state.off{
  background:rgba(248,81,73,.18);
  border-color:rgba(248,81,73,.72);
  color:#ff7b72;
}
.themebtn{
  background:var(--theme-bg);
  border-color:var(--theme-border);
  color:var(--text);
}
.actions{
  display:flex;
  flex-wrap:wrap;
  gap:10px;
}
#addressBlockForm .actions{
  align-self:end;
  align-items:center;
  gap:8px;
}
#addressBlockForm .actions button{
  flex:0 0 auto;
  width:auto;
  min-height:36px;
  padding:7px 12px;
}
#addressBlockView{width:auto;max-width:100%;justify-self:start}
.mast-actions .actions{
  justify-content:flex-end;
}
.statusline{
  margin-top:12px;
  padding:4px 0;
  border-radius:0;
  background:transparent;
  border:0;
  color:var(--text-secondary);
  font-weight:600;
}
.mast-actions .statusline{
  margin-top:0;
  width:100%;
  padding:8px 12px;
  border-radius:10px;
  background:linear-gradient(180deg, rgba(88,166,255,.24), rgba(88,166,255,.14));
  border:1px solid rgba(88,166,255,.46);
  color:#d7ecff;
  font-weight:800;
  box-shadow:0 0 0 1px rgba(88,166,255,.12), 0 0 16px rgba(88,166,255,.10);
}
.light .statusline{
  color:#475569;
}
.light .mast-actions .statusline{
  background:linear-gradient(180deg, rgba(29,111,164,.16), rgba(29,111,164,.08));
  border-color:rgba(29,111,164,.35);
  color:#134d74;
}
.statusline.error{
  background:#f4ddd5;
  border-color:#e7b8a9;
  color:#7d2e17;
}
.statusline.loading{
  background:linear-gradient(180deg, rgba(251,191,36,.95), rgba(245,158,11,.88));
  border-color:rgba(251,191,36,.75);
  color:#2f2100;
  box-shadow:0 0 0 1px rgba(251,191,36,.22), 0 0 18px rgba(251,191,36,.2);
}
.taxonomy-editor textarea{
  font-family:ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace;
  font-size:12.5px;
  line-height:1.45;
}
.split{
  display:grid;
  grid-template-columns:repeat(2,minmax(0,1fr));
  gap:18px;
}
.split > *{min-width:0}
.node-tabs{
  display:flex;
  flex-wrap:wrap;
  gap:10px;
  margin-bottom:14px;
  min-width:0;
  max-width:100%;
}
.subtabs{
  display:flex;
  flex-wrap:wrap;
  gap:10px;
  margin-bottom:14px;
  min-width:0;
  max-width:100%;
}
.node-tab{
  background:var(--panel-soft);
  color:var(--text);
}
.subtab{
  background:var(--panel-soft);
  color:var(--text);
}
.node-tab.active{
  background:var(--accent);
  border-color:var(--accent);
  color:#fff;
}
.subtab.active{
  background:var(--accent);
  border-color:var(--accent);
  color:#fff;
}
.node-group{
  display:none;
}
.node-group.active{
  display:block;
}
.subpanel{
  display:none;
}
.subpanel.active{
  display:block;
}
.users-editor{
  display:grid;
  gap:18px;
}
.users-browser-topbar{
  display:flex;
  align-items:center;
  justify-content:space-between;
  gap:12px;
  margin-bottom:12px;
}
.users-browser-tabs{
  display:flex;
  flex-wrap:wrap;
  gap:8px;
  min-width:0;
}
.user-modal{
  position:fixed;
  inset:0;
  z-index:80;
  display:flex;
  align-items:flex-start;
  justify-content:center;
  padding:20px 12px;
  background:rgba(0,0,0,.68);
  overflow:auto;
}
.peer-toolbar{
  display:flex;
  align-items:flex-end;
  justify-content:space-between;
  gap:12px;
}
.peer-toolbar .field{
  flex:1 1 320px;
  max-width:440px;
}
.peer-toolbar .actions{
  margin-top:0;
  justify-content:flex-end;
}
.peer-modal .form-grid{
  grid-template-columns:repeat(2,minmax(0,1fr));
}
.peer-modal .field.wide{
  grid-column:1 / -1;
}
.rbn-modal .form-grid{
  grid-template-columns:repeat(2,minmax(0,1fr));
}
.rbn-modal .field.wide{
  grid-column:1 / -1;
}
.user-modal-panel{
  width:min(760px,100%);
  max-height:calc(100vh - 40px);
  overflow:auto;
  background:var(--panel);
  border:1px solid var(--line);
  border-radius:10px;
  box-shadow:0 24px 56px rgba(0,0,0,.45);
}
.user-modal-head{
  display:flex;
  align-items:center;
  justify-content:space-between;
  gap:12px;
  margin-bottom:10px;
}
.user-modal-head .users-action-group{
  display:flex;
  align-items:center;
  gap:8px;
}
.user-modal-head h3{
  margin:0;
}
.users-editor-side{
  gap:18px;
}
.users-editor-side section{
  padding:16px;
  background:var(--panel);
}
.user-modal .form-grid{
  grid-template-columns:repeat(3,minmax(0,1fr));
  gap:8px 10px;
}
.user-modal .field label{
  font-size:11px;
}
.user-modal input,
.user-modal select{
  padding:7px 9px;
  border-radius:8px;
}
.user-modal #user_node_family{
  height:34px;
  min-height:34px;
}
.user-modal .field.span2,
.user-modal .field.wide{
  grid-column:1 / -1;
}
.user-modal .checkrow{
  padding:8px 9px;
  border-radius:8px;
}
.user-modal .users-actionbar{
  gap:8px;
}
.user-modal .users-actionbar .users-action-group{
  gap:8px;
  flex-wrap:nowrap;
}
.user-modal button{
  padding:8px 10px;
}
.user-modal .iconbtn{
  width:36px;
  height:36px;
  padding:0;
  display:inline-flex;
  align-items:center;
  justify-content:center;
  font-size:16px;
  line-height:1;
}
.users-actionbar{
  display:grid;
  gap:10px;
  margin-top:12px;
}
.users-actionbar .users-action-group{
  display:flex;
  flex-wrap:wrap;
  gap:10px;
}
.users-columns{
  display:grid;
  gap:18px;
  margin-top:14px;
}
.protocol-glance{
  display:grid;
  grid-template-columns:repeat(6,minmax(0,1fr));
  gap:12px;
}
.protocol-glance .card{
  display:flex;
  flex-direction:column;
  gap:6px;
  padding:12px 14px;
  border:1px solid var(--line);
  border-radius:12px;
  background:var(--panel-soft);
  min-width:0;
}
.protocol-glance .label{
  display:block;
  font-size:11px;
  font-weight:700;
  letter-spacing:.06em;
  text-transform:uppercase;
  color:var(--muted);
}
.protocol-glance strong{
  display:block;
  font-size:20px;
  line-height:1.2;
  color:var(--text);
}
.protocol-glance .subtle{
  display:block;
  margin-top:2px;
  line-height:1.4;
}
.protocol-glance .card.compact{
  grid-column:span 1;
}
.protocol-glance .card.summary{
  grid-column:span 2;
}
.protocol-glance .card.summary.wide{
  grid-column:span 3;
}
.users-browser-tabs{
  display:flex;
  flex-wrap:wrap;
  gap:10px;
  margin-bottom:12px;
  min-width:0;
  max-width:100%;
}
.users-browser-stage{
  min-height:430px;
}
.users-browser-stage .tablewrap{
  min-height:356px;
}
.users-browser-panel{
  display:none;
}
.users-browser-panel.active{
  display:block;
}
.browser-toolbar{
  display:flex;
  align-items:center;
  justify-content:space-between;
  gap:8px;
  padding:6px 0 0;
}
.browser-toolbar .browser-search{
  display:flex;
  align-items:center;
  gap:8px;
  flex:1 1 auto;
}
.browser-toolbar .browser-nav{
  display:flex;
  align-items:center;
  gap:8px;
  margin-left:auto;
}
.browser-toolbar button{
  padding:6px 10px;
}
.browser-toolbar .subtle{
  margin:0;
}
.browser-toolbar input{
  max-width:320px;
  flex:1 1 280px;
}
#topology .browser-toolbar{flex-wrap:wrap}
#knownNodeSearch{flex:0 1 auto;width:240px;max-width:100%}
#topology .browser-nav{flex-direction:row;flex-wrap:wrap;min-width:0}
#knownNodePageSize{width:auto}
.tablewrap{
  overflow:auto;
  border:1px solid var(--line);
  border-radius:12px;
}
.tablewrap.compact{
  max-height:240px;
}
table{
  width:100%;
  border-collapse:collapse;
  background:var(--panel);
}
.peer-table{
  width:100%;
  min-width:100%;
  table-layout:fixed;
}
.peer-table th,
.peer-table td{
  white-space:normal;
  overflow-wrap:anywhere;
  vertical-align:top;
}
.peer-table th:nth-child(1){width:22%}
.peer-table th:nth-child(2){width:28%}
.peer-table th:nth-child(3){width:25%}
.peer-table th:nth-child(4){width:25%}
.proto-peer-table{
  table-layout:fixed;
}
.proto-peer-table th,
.proto-peer-table td{
  white-space:nowrap;
}
.proto-peer-table th:nth-child(1){width:15%}
.proto-peer-table th:nth-child(2){width:17%}
.proto-peer-table th:nth-child(3){width:24%}
.proto-peer-table th:nth-child(4){width:25%}
.proto-peer-table th:nth-child(5){width:19%}
.proto-peer-table td:nth-child(2),
.proto-peer-table td:nth-child(3),
.proto-peer-table td:nth-child(4),
.proto-peer-table td:nth-child(5){
  white-space:normal;
}
.known-node-table{
  width:100%;
  min-width:100%;
  table-layout:auto;
}
.known-node-table th,
.known-node-table td{
  white-space:normal;
  overflow-wrap:anywhere;
}
.known-node-table td > *{min-width:0;max-width:100%;white-space:normal;overflow-wrap:anywhere}
.known-node-table th:first-child,.known-node-table th:last-child{width:1%;white-space:nowrap}
.known-node-table td:first-child,.known-node-table td:last-child,
.known-node-table td:first-child > *,.known-node-table td:last-child > *{white-space:nowrap;overflow-wrap:normal}
.topology-tablewrap{overflow-x:hidden}
#telemetry .tablewrap{max-height:480px;overflow:auto}
#telemetry .tablewrap th{position:sticky;top:0;z-index:1}
#protocolHistory .tablewrap{max-height:480px;overflow:auto}
#protocolHistory .tablewrap th{position:sticky;top:0;z-index:1}
th,td{
  padding:10px 11px;
  border-bottom:1px solid var(--table-border);
  text-align:left;
  vertical-align:top;
  font-size:12px;
}
th{
  background:var(--panel-ink);
  color:var(--header-subtle);
  text-transform:uppercase;
  letter-spacing:.05em;
  font-size:11px;
}
tbody tr:hover{ background:rgba(88,166,255,.06); }
html.light tbody tr:hover{ background:rgba(29,111,164,.07); }
tbody tr.clickable{ cursor:pointer; }
tbody tr.selected{ background:rgba(88,166,255,.12); }
html.light tbody tr.selected{ background:rgba(29,111,164,.14); }
tbody tr.filler:hover,
html.light tbody tr.filler:hover,
tbody tr.filler.selected{
  background:transparent;
}
tbody tr.filler td{
  color:transparent;
}
.tag{
  display:inline-block;
  padding:2px 7px;
  border-radius:999px;
  background:var(--tag-bg);
  color:var(--tag-text);
  font-size:11px;
  font-weight:700;
}
.known-node-versions .tag[data-confidence="local"]{background:#174b38;color:#b8f5d5}
.known-node-versions .tag[data-confidence="direct"]{background:#173e68;color:#c7e5ff}
.known-node-versions .tag[data-confidence="reported"]{background:#594313;color:#ffe8a6}
html.light .known-node-versions .tag[data-confidence="local"]{background:#d5f1e2;color:#145238}
html.light .known-node-versions .tag[data-confidence="direct"]{background:#dcecff;color:#194e80}
html.light .known-node-versions .tag[data-confidence="reported"]{background:#fff0c2;color:#684900}
.known-node-versions .tag[data-confidence="legacy"]{background:#4a2d5c;color:#e9d2ff}
html.light .known-node-versions .tag[data-confidence="legacy"]{background:#efdcff;color:#4b2266}
.presence{
  font-size:16px;
  font-weight:700;
  line-height:1;
}
.presence.on{ color:#1d6d49; }
.presence.off{ color:#8b2e2e; }
.presence.now{ color:#d4a72c; }
.presence.idle{ color:var(--text); font-size:12px; font-weight:600; }
.mini{
  font-size:12px;
  color:var(--muted);
}
.py-route-detail{
  padding:1px 6px;
  min-height:0;
  font-size:11px;
}
.health{
  display:inline-block;
  padding:3px 8px;
  border-radius:999px;
  font-size:11px;
  font-weight:700;
  text-transform:uppercase;
}
.health.ok{background:rgba(88,166,255,.14);color:#9ed0ff}
.health.degraded,.health.stale{background:rgba(201,107,73,.14);color:#f3bb9e}
.health.flapping{background:rgba(201,107,73,.22);color:#ffd1bb}
.health.unknown{background:rgba(255,255,255,.06);color:#c9d8e8}
.health.unknown{background:var(--unknown-bg);color:var(--unknown-text)}
html.light .health.ok{background:rgba(29,111,164,.12);color:#1d6fa4}
html.light .health.degraded,
html.light .health.stale{background:rgba(185,87,50,.12);color:#8b472a}
html.light .health.flapping{background:rgba(185,87,50,.18);color:#6e341e}
.empty{
  padding:14px;
  border:1px dashed var(--line);
  border-radius:12px;
  color:var(--muted);
  background:var(--panel-soft);
}
.gate{
  max-width:540px;
  margin:48px auto 24px;
}
.hidden{
  display:none !important;
}
.view-section{
  display:none;
}
.view-section.active{
  display:block;
}
.gate .body{
  display:grid;
  gap:14px;
}
.gate-note{
  font-size:13px;
  color:var(--muted);
  line-height:1.5;
}
@media (max-width: 1080px){
  .workspace,.split{grid-template-columns:1fr}
  .sidebar{position:static}
  .metric-grid{grid-template-columns:repeat(3,minmax(0,1fr))}
  .proto-grid,.protocol-glance{grid-template-columns:repeat(2,minmax(0,1fr))}
  .users-editor,.users-columns{grid-template-columns:1fr}
}
@media (max-width: 900px){
  .users-browser-topbar{align-items:stretch;flex-direction:column}
  .peer-toolbar{align-items:stretch;flex-direction:column}
  .peer-toolbar .field{max-width:none}
  .peer-toolbar .actions{justify-content:stretch}
  .users-browser-tabs{width:100%}
  .users-browser-tabs .subtab{flex:1 1 140px}
  .user-modal{padding:12px}
  .user-modal-panel{max-height:calc(100vh - 24px)}
  .shell{padding:12px 12px 24px}
  .mast{
    padding:16px 16px;
    align-items:flex-start;
    flex-direction:column;
  }
  .mast-actions{
    width:100%;
    min-width:0;
    align-items:stretch;
  }
  .sidebar-metrics{grid-template-columns:repeat(2,minmax(0,1fr))}
  .auth-layout{grid-template-columns:1fr}
  .form-grid.compact-controls{grid-template-columns:repeat(2,minmax(0,1fr))}
  .actions{flex-wrap:wrap}
  .actions button{flex:1 1 160px}
  .tablewrap{
    overflow:auto;
    -webkit-overflow-scrolling:touch;
  }
}
@media (max-width: 720px){
  .shell{padding:10px 10px 20px}
  .mast{padding:16px}
  .mast-actions{align-items:stretch}
  .mast h1{font-size:24px}
  .sidebar-panel header,.sidebar-panel .body,.panel .body{padding-left:12px;padding-right:12px}
  .sidebar-nav a{padding:10px}
  .sidebar-metrics{grid-template-columns:repeat(2,minmax(0,1fr))}
  .metric-grid,.form-grid,.form-grid.compact-controls,.checkgrid,.proto-grid,.protocol-glance{grid-template-columns:1fr}
  .actions button{flex:1 1 100%; width:100%}
  input,textarea,select{font-size:16px}
  .tablewrap table{min-width:720px}
  .tablewrap.compact table{min-width:640px}
  .tablewrap .responsive-records{min-width:100%;table-layout:fixed}
  .responsive-records thead{display:none}
  .responsive-records,.responsive-records tbody,.responsive-records tr{display:block}
  .responsive-records tr{padding:8px 0;border-bottom:1px solid var(--line)}
  .responsive-records td{display:grid;grid-template-columns:90px minmax(0,1fr);width:100%;white-space:normal;overflow-wrap:anywhere}
  .responsive-records td::before{content:attr(data-label);font-weight:700}
  .responsive-records td > *{grid-column:2}
  .responsive-records td[colspan]{display:block}
  .tablewrap .known-node-table{min-width:100%}
  .known-node-table thead{display:none}
  .known-node-table,
  .known-node-table tbody,
  .known-node-table tr{display:block}
  .known-node-table tr{padding:8px 0;border-bottom:1px solid var(--table-border)}
  .known-node-table td{
    display:grid;
    grid-template-columns:92px minmax(0,1fr);
    gap:8px;
    width:100%;
    padding:5px 8px;
    border-bottom:0;
  }
  .known-node-table td::before{
    content:attr(data-label);
    color:var(--header-subtle);
    font-size:10px;
    font-weight:700;
    text-transform:uppercase;
  }
  .known-node-table td > *{grid-column:2}
  .known-node-table td:first-child,.known-node-table td:last-child,
  .known-node-table td:first-child > *,.known-node-table td:last-child > *{white-space:normal;overflow-wrap:anywhere}
  .known-node-table td > .tag{justify-self:start}
  .known-node-table td[colspan]{display:block}
  .known-node-table td[colspan]::before{content:none}
  .users-statusrow button{flex:1 1 100%}
}
@media (max-width: 560px){
  .shell{padding:8px 8px 18px}
  .mast{padding:14px}
  .mast h1{font-size:21px}
  .mast-actions .actions{width:100%}
  .mast-actions .actions button{flex:1 1 100%; width:100%}
  .statusline{font-size:12px; text-align:left}
  .node-tabs,.subtabs,.users-browser-tabs{
    display:grid;
    grid-template-columns:repeat(2,minmax(0,1fr));
    gap:8px;
    width:100%;
    min-width:0;
  }
  .node-tab,.subtab{width:100%; min-width:0; justify-content:center; min-height:38px; padding-left:8px; padding-right:8px; white-space:normal}
  .users-browser-tabs .subtab{overflow-wrap:anywhere}
  .browser-toolbar,
  .browser-toolbar .browser-search,
  .browser-toolbar .browser-nav{
    flex-direction:column;
    align-items:stretch;
  }
  .browser-toolbar .browser-nav{margin-left:0}
  .browser-toolbar input{max-width:none; width:100%}
  .sidebar-metrics,.metric-grid,.protocol-glance,.proto-grid{grid-template-columns:1fr}
  .dataset-pills{flex-direction:column; align-items:flex-start}
  .users-actionbar .users-action-group{flex-direction:column}
  .users-actionbar .users-action-group button{width:100%}
}
@media (max-width: 380px){
  .node-tabs,.subtabs,.users-browser-tabs{grid-template-columns:1fr}
}
.help-indicator{display:inline-flex;align-items:center;justify-content:center;width:16px;height:16px;margin-left:6px;border:1px solid currentColor;border-radius:50%;font-size:11px;line-height:1;cursor:help;vertical-align:middle;flex-shrink:0}
.help-indicator:focus-visible{outline:2px solid currentColor;outline-offset:2px}
#controlHelp{position:fixed;inset:auto;margin:0;padding:12px;max-width:min(360px,calc(100vw - 24px));background:var(--panel,#202020);color:var(--text,#fff);border:1px solid currentColor;border-radius:6px;z-index:10000;font-size:13px;line-height:1.5;box-shadow:0 4px 16px #0006}
#pyNoticeFields{grid-template-columns:repeat(4,minmax(0,1fr))}
#pyNoticeFields .notice-sharing{grid-column:span 2}
@media(max-width:760px){#pyNoticeFields{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media(max-width:420px){#pyNoticeFields{grid-template-columns:minmax(0,1fr)}#pyNoticeFields .notice-sharing{grid-column:auto}}
.rf-panel{ margin-top:18px; }
.rf-group{ display:none; }
.rf-group.active{ display:block; }
#rf .rf-group > .rf-panel{ margin-top:14px; }
.sa818-boxes{ display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:14px; }
.sa818-boxes .sa818-radio{ grid-column:1 / -1; }
@media (max-width:760px){ .sa818-boxes{ grid-template-columns:1fr; } }
/* Two fields per row inside each box, as in pyPBBS and pyAPRS. */
.sa818-box{ border:1px solid var(--line); border-radius:10px; padding:12px 14px; background:var(--panel-soft); display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:10px 14px; align-content:start; }
.sa818-box h4, .sa818-box .actions, .sa818-box .rf-conf, .sa818-box .sa818-log{ grid-column:1 / -1; }
.sa818-box h4{ margin:0; }
.sa818-box .actions{ display:flex; flex-wrap:wrap; gap:8px; }
.sa818-log{ margin:10px 0 0; padding:10px; border-radius:8px; border:1px solid var(--line); background:var(--panel-soft); font-size:13px; white-space:pre-wrap; }
.rf-panel h3{ margin:0 0 4px; }
.rf-panel .user-modal-head{ align-items:flex-start; }
.rf-panel .user-modal-head > div:first-child{ flex:1 1 auto; min-width:0; }
.rf-panel .user-modal-head .users-action-group{ flex:0 0 auto; }
.rf-panel .user-modal-head .users-action-group button{ white-space:nowrap; }
.rf-warn{ list-style:none; margin:10px 0; padding:0; display:grid; gap:6px; }
.rf-warn li{ padding:6px 10px; border-radius:8px; border:1px solid var(--line); background:var(--panel-soft); }
.rf-warn li.rf-bad{ border-color:var(--button-warn-border); }
.rf-warn li.rf-ok{ border-color:var(--button-good-border); }
.rf-grid{ display:grid; grid-template-columns:repeat(auto-fit,minmax(300px,1fr)); gap:14px; margin-top:10px; }
.rf-conf{ display:grid; grid-template-columns:max-content 1fr; gap:4px 14px; margin:0; }
.rf-conf dt{ color:var(--muted); }
.rf-conf dd{ margin:0; overflow-wrap:anywhere; }
</style>
</head>
<body>
<div class="shell hidden" id="sysopApp">
  <section class="mast">
    <div>
      <h1>&#128225; pyCluster System Operator Console</h1>
      <p>Private system operator workspace for node settings, peer links, protocol health, and live cluster operations.</p>
    </div>
      <div class="mast-actions">
      <div class="statusline" id="who">System Operator session ready.</div>
      <div class="actions">
        <button class="secondary" id="reload" title="Reload all live admin views from the backend APIs.">Refresh Console</button>
        <button id="themeToggle" class="themebtn" title="Switch between the dark and light theme families used by the public dxcluster.ai3i.net UI.">Toggle Theme</button>
        <button class="secondary" id="logout" title="End the current System Operator web session.">Log Out</button>
      </div>
    </div>
  </section>

  <div class="workspace">
    <aside class="sidebar">
      <section class="sidebar-panel">
        <header><div class="sidebar-heading"><h2>Navigate</h2><span class="node-badge" id="navNodeBadge">-</span></div></header>
        <div class="body">
          <nav class="sidebar-nav">
            <a href="#node" data-view="node" class="active"><strong>Node Settings</strong><span>Branding</span></a>
            <a href="#users" data-view="users"><strong>Users</strong><span>Registry</span></a>
            <a href="#links" data-view="links"><strong>Peers and Links</strong><span>Connectivity</span></a>
            <a href="#rf" data-view="rf"><strong>RF Interfaces</strong><span>Dire Wolf / SA818</span></a>
            <a href="#protocol" data-view="protocol"><strong>Protocol Health</strong><span>State</span></a>
            <a href="#topology" data-view="topology"><strong>Topology</strong><span>Known Nodes</span></a>
            <a href="#publish" data-view="publish"><strong>Operator Tools</strong><span>Posting</span></a>
            <a href="#telemetry" data-view="telemetry"><strong>Telemetry</strong><span>Runtime</span></a>
            <a href="#taxonomy" data-view="taxonomy"><strong>Taxonomy</strong><span>Public Web</span></a>
          </nav>
        </div>
      </section>
      <section class="sidebar-panel">
        <header><h2>At A Glance</h2></header>
        <div class="body">
          <div class="sidebar-metrics">
            <div class="sidebar-metric wide"><label>Software</label><strong id="navVersion">-</strong><div class="dataset-pills"><span class="dataset-pill warn" id="navCty">CTY.DAT · -</span><span class="dataset-pill warn" id="navWpx">wpxloc.raw · -</span><span class="dataset-pill warn" id="navKeps">KEPS · -</span></div></div>
            <div class="sidebar-metric"><label>Uptime</label><strong id="navUptime">-</strong></div>
            <div class="sidebar-metric"><label>Spots</label><strong id="navSpots">-</strong></div>
            <div class="sidebar-metric"><label>Peers</label><strong id="navPeers">-</strong></div>
            <div class="sidebar-metric"><label>RBN</label><strong id="navRbn">-</strong></div>
            <div class="sidebar-metric"><label>Telnet</label><strong id="navTelnet">-</strong></div>
            <div class="sidebar-metric"><label>Web</label><strong id="navWeb">-</strong></div>
          </div>
        </div>
      </section>
    </aside>

    <main class="stack">
      <section class="panel view-section active" id="node">
        <header>
          <div>
            <h2>Node Settings</h2>
            <div class="subtle">Controls telnet welcome flow, MOTD, operator-facing branding, and contact metadata.</div>
          </div>
        </header>
        <div class="body">
          <div class="node-tabs" role="tablist" aria-label="Node Settings groups">
            <button class="node-tab active" type="button" data-node-group="general">General</button>
            <button class="node-tab" type="button" data-node-group="auth">Authentication</button>
            <button class="node-tab" type="button" data-node-group="smtp">SMTP</button>
            <button class="node-tab" type="button" data-node-group="qrz">QRZ Lookup</button>
            <button class="node-tab" type="button" data-node-group="satellite">Satellite</button>
            <button class="node-tab" type="button" data-node-group="rbn">RBN</button>
            <button class="node-tab" type="button" data-node-group="pyprotocol">pyCluster Protocol</button>
            <button class="node-tab" type="button" data-node-group="maintenance">Maintenance</button>
          </div>
          <div class="node-group active" id="node-group-general">
            <div class="form-grid">
              <div class="field"><label for="node_call" title="Displayed node callsign and SSID used in the telnet prompt and welcome text.">Node Call / SSID</label><input id="node_call" placeholder="Node callsign" title="This changes the operator-facing node identity shown in the prompt and welcome flow."></div>
              <div class="field"><label for="node_alias" title="Short alias for the node, useful for UI and descriptive displays.">Node Alias</label><input id="node_alias" placeholder="Short alias" title="A shorter alias for the node; distinct from the full prompt callsign if desired."></div>
              <div class="field"><label for="owner_name" title="Name of the system operator or primary operator shown in node identity details.">Owner Name (QRA)</label><input id="owner_name" placeholder="Primary operator" title="Primary operator or system operator name for this node."></div>
              <div class="field"><label for="qth" title="Displayed node location used in the welcome text and status views.">Location (QTH)</label><input id="qth" placeholder="Location" title="Operator-facing location string for the node."></div>
              <div class="field"><label for="node_locator" title="Node Maidenhead grid square shown in public branding and node details.">Grid Square</label><input id="node_locator" placeholder="Grid square" title="Displayed in the public footer and operator-facing node identity details."></div>
              <div class="field"><label for="telnet_ports" title="Comma-separated list of telnet listener ports the cluster should bind.">Telnet Ports</label><input id="telnet_ports" placeholder="7300,7373,8000" title="Comma-separated list of listener ports. Saving applies the listener set live if the new ports can be bound."></div>
              <div class="field"><label for="branding_name" title="Short product or node brand shown in the telnet welcome experience.">Node Brand</label><input id="branding_name" placeholder="Node brand" title="Short product or node brand shown in the telnet welcome experience."></div>
              <div class="field"><label for="welcome_title" title="First line shown after telnet login. Ham Radio Deluxe (HRD) requires this to begin with Hello; changing it can prevent HRD from completing session initialization.">Welcome Title</label><input id="welcome_title" placeholder="Hello" title="Keep this set to Hello for Ham Radio Deluxe (HRD) compatibility. Changing it can prevent HRD from completing session initialization."></div>
              <div class="field"><label for="website_url" title="Optional URL shown in the telnet welcome block and useful for directing operators to documentation or a public site.">Website URL</label><input id="website_url" placeholder="https://example.org" title="Shown as a reference URL in the login welcome text if set."></div>
              <div class="field"><label for="support_contact" title="Contact string displayed to operators who need help with the node.">Support Contact</label><input id="support_contact" placeholder="support@example.org" title="Email address or other support contact shown in the telnet welcome block."></div>
              <div class="field"><label for="public_ip_address" title="Public IPv4 address substituted into outbound cluster path messages when a local private IPv4 address would otherwise be advertised.">Public IPv4 Address</label><input id="public_ip_address" placeholder="Auto-detect when blank" title="Used only to replace private, loopback, link-local, or otherwise non-public IPv4 literals in outbound PC92 path data."></div>
              <div class="field"><label for="public_ipv6_address" title="Public IPv6 address substituted into outbound cluster path messages when a local private IPv6 address would otherwise be advertised.">Public IPv6 Address</label><input id="public_ipv6_address" placeholder="Auto-detect when blank" title="Used only to replace private, loopback, link-local, or otherwise non-public IPv6 literals in outbound PC92 path data."></div>
              <div class="field"><label for="prompt_template" title="Prompt format shown to telnet operators. Available tokens: {timestamp}, {node}, {callsign}, {suffix}.">Prompt Template</label><input id="prompt_template" placeholder="[{timestamp}] {node}{suffix}" title="Use {timestamp}, {node}, {callsign}, and {suffix}. Example: [{timestamp}] {node}{suffix}"></div>
              <div class="field">
                <label title="Optional telnet presentation behavior for the node welcome flow.">Options</label>
                <div class="checkrow attention" title="When enabled, telnet users see a short node status line after the MOTD.">
                  <input id="show_status_after_login" type="checkbox">
                  <label for="show_status_after_login">Show node status after MOTD</label>
                </div>
              </div>
            </div>
            <div class="form-grid one" style="margin-top:12px">
              <div class="field"><label for="welcome_body" title="Main human-facing introduction shown after login and before the MOTD.">Welcome Body</label><textarea id="welcome_body" placeholder="Short human introduction shown after login." title="Use this for a friendly introduction, operating notes, or local node character."></textarea></div>
              <div class="field"><label for="motd" title="Message of the day shown in telnet and by show/motd.">MOTD</label><textarea id="motd" placeholder="Node notices and operating guidance." title="Operational notes, etiquette, maintenance notices, or other important daily information."></textarea></div>
              <div class="field"><label for="login_tip" title="Short tip line shown near the end of the telnet welcome flow.">Login Tip</label><input id="login_tip" placeholder="Short operator tip" title="Keep this to one concise sentence with a useful first-step hint."></div>
            </div>
          </div>
          <div class="node-group" id="node-group-auth">
            <div class="auth-layout">
              <div class="checkgrid">
                <div class="checkrow attention" title="Telnet-only fallback password policy. This affects older telnet login paths when the stronger registration model is not already requiring a password. Node-classified callsigns skip this path.">
                  <input id="require_password" type="checkbox">
                  <label for="require_password">Require telnet password on fallback paths</label>
                </div>
                <div class="checkrow attention" title="Ordinary human users must already have a local user record before they can activate an account. Node-classified peers are exempt.">
                  <input id="registration_required" type="checkbox">
                  <label for="registration_required">Require registration for users</label>
                </div>
                <div class="checkrow attention" title="Ordinary web logins require a verified email address before access is granted.">
                  <input id="verified_email_required_for_web" type="checkbox">
                  <label for="verified_email_required_for_web">Require verified email for web</label>
                </div>
                <div class="checkrow attention" title="Ordinary telnet logins require a verified email address. Unverified users must complete email verification on telnet before access is granted.">
                  <input id="verified_email_required_for_telnet" type="checkbox">
                  <label for="verified_email_required_for_telnet">Require verified email for telnet</label>
                </div>
                <div class="checkrow attention" title="When enabled, web and telnet logins can require a one-time code after password verification, using the account's configured authenticator or email method.">
                  <input id="mfa_enabled" type="checkbox">
                  <label for="mfa_enabled">Enable MFA login challenges</label>
                </div>
                <div class="checkrow attention" title="Strongly recommended. Applies to sysop web and sysop telnet logins after password verification.">
                  <input id="mfa_require_for_sysop" type="checkbox">
                  <label for="mfa_require_for_sysop">Require MFA challenge for sysop logins</label>
                </div>
                <div class="checkrow attention" title="Enable only after confirming user email records and SMTP delivery are reliable. This applies after password verification.">
                  <input id="mfa_require_for_users" type="checkbox">
                  <label for="mfa_require_for_users">Require MFA challenge for user logins</label>
                </div>
              </div>
              <div class="form-grid compact-controls">
                <div class="field"><label for="initial_grace_logins" title="Number of failed or skipped email-verification attempts allowed before a pending account is locked.">Registration Grace Logins</label><input id="initial_grace_logins" type="number" min="0" max="100" value="5" title="When verified email is required, unverified users consume one grace login per failed verification attempt until the account locks."></div>
                <div class="field"><label for="mfa_issuer" title="Short label shown in OTP email subject lines and body text.">MFA Issuer</label><input id="mfa_issuer" placeholder="pyCluster" title="Brand or node label used in MFA login challenge messages."></div>
                <div class="field"><label for="mfa_otp_ttl_seconds" title="How long each emailed OTP remains valid.">OTP TTL (seconds)</label><input id="mfa_otp_ttl_seconds" type="number" min="60" max="3600" value="600" title="Validity window for issued one-time codes."></div>
                <div class="field"><label for="mfa_otp_length" title="Number of digits generated for each OTP.">OTP Length</label><input id="mfa_otp_length" type="number" min="6" max="8" value="6" title="Recommended range is 6 to 8 digits."></div>
                <div class="field"><label for="mfa_max_attempts" title="How many wrong OTP submissions are allowed before the challenge is invalidated.">OTP Attempts</label><input id="mfa_max_attempts" type="number" min="1" max="10" value="5" title="Maximum verification attempts per OTP challenge."></div>
                <div class="field"><label for="mfa_resend_cooldown_seconds" title="Minimum delay before a new OTP can be issued for the same login purpose.">OTP Resend Cooldown (seconds)</label><input id="mfa_resend_cooldown_seconds" type="number" min="0" max="600" value="30" title="Prevents repeated password submissions from sending OTP emails too frequently."></div>
              </div>
            </div>
          </div>
          <div class="node-group" id="node-group-smtp">
            <div class="form-grid compact-controls">
              <div class="field"><label for="smtp_host" title="SMTP host used to send MFA email codes.">SMTP Host</label><input id="smtp_host" placeholder="smtp.example.net" title="Node-wide SMTP relay hostname for MFA delivery."></div>
              <div class="field"><label for="smtp_port" title="SMTP port for the configured relay.">SMTP Port</label><div class="select-shell"><select id="smtp_port" title="Use Submission for authenticated outbound mail, implicit TLS for SMTPS, or SMTP for a plain relay."><option value="587">Submission / STARTTLS (587)</option><option value="465">Implicit TLS / SMTPS (465)</option><option value="25">SMTP (25)</option></select></div></div>
              <div class="field"><label for="smtp_username" title="Optional SMTP username when the relay requires authentication.">SMTP Username</label><input id="smtp_username" placeholder="mailer" title="Leave blank for relays that do not require SMTP AUTH."></div>
              <div class="field"><label for="smtp_password" title="SMTP password or app password for the configured relay.">SMTP Password</label><input id="smtp_password" type="password" placeholder="SMTP password" title="Stored in local config for MFA delivery."></div>
              <div class="field"><label for="smtp_from_addr" title="From address used in MFA email delivery.">From Address</label><input id="smtp_from_addr" placeholder="pycluster@example.net" title="Envelope/display sender for OTP messages."></div>
              <div class="field"><label for="smtp_from_name" title="Display name used in MFA email delivery.">From Name</label><input id="smtp_from_name" placeholder="pyCluster" title="Display name shown with the MFA sender address."></div>
              <div class="field"><label for="smtp_timeout_seconds" title="Socket timeout for SMTP delivery attempts.">SMTP Timeout (seconds)</label><input id="smtp_timeout_seconds" type="number" min="1" max="120" value="10" title="Keep this modest so failed relays do not hang login flows for long."></div>
            </div>
            <div class="checkgrid" style="margin-top:12px">
              <div class="checkrow attention" title="Use STARTTLS after connecting to the SMTP relay.">
                <input id="smtp_starttls" type="checkbox">
                <label for="smtp_starttls">Use STARTTLS</label>
              </div>
              <div class="checkrow attention" title="Use implicit TLS from connect time, typically on port 465.">
                <input id="smtp_use_ssl" type="checkbox">
                <label for="smtp_use_ssl">Use implicit TLS (SSL)</label>
              </div>
            </div>
            <div class="form-grid" style="margin-top:12px">
              <div class="field"><label for="smtp_test_email" title="Recipient address for a one-click SMTP delivery test using the current Mail settings.">SMTP Test Recipient</label><input id="smtp_test_email" placeholder="sysop@example.net" title="Sends a test email without changing user records. Save changed Mail settings first."></div>
            </div>
            <div class="actions" style="margin-top:12px">
              <button class="info" id="sendSmtpTest" title="Send a test email using the current node SMTP configuration.">Send SMTP Test Email</button>
            </div>
          </div>
          <div class="node-group" id="node-group-qrz">
            <div class="form-grid compact-controls">
              <div class="field"><label for="qrz_username" title="QRZ XML username used by show/qrz lookups.">QRZ Username</label><input id="qrz_username" placeholder="QRZ username" title="Node-wide QRZ XML username used by telnet show/qrz."></div>
              <div class="field"><label for="qrz_password" title="QRZ XML password used by show/qrz lookups.">QRZ Password</label><input id="qrz_password" type="password" placeholder="QRZ password" title="Stored in local config for QRZ XML lookups."></div>
              <div class="field"><label for="qrz_agent" title="Optional QRZ XML agent string.">QRZ Agent</label><input id="qrz_agent" placeholder="Automatic" title="Optional QRZ XML agent string. Leave blank to use pyCluster's current runtime version automatically."></div>
              <div class="field"><label for="qrz_api_url" title="QRZ XML API endpoint.">QRZ API URL</label><input id="qrz_api_url" placeholder="https://xmldata.qrz.com/xml/current/" title="QRZ XML API endpoint."></div>
            </div>
          </div>
          <div class="node-group" id="node-group-satellite">
            <div class="form-grid compact-controls">
              <div class="field"><label for="satellite_keps_path" title="Local TLE/keps file used by show/satellite target pass prediction.">Keps Path</label><input id="satellite_keps_path" placeholder="./data/keps.txt" title="Local TLE file read by show/satellite &lt;target&gt;."></div>
              <div class="field"><label for="satellite_prediction_hours" title="How far ahead show/satellite searches for passes.">Prediction Window (hours)</label><input id="satellite_prediction_hours" type="number" min="1" max="168" value="24" title="Search window for upcoming satellite passes."></div>
              <div class="field"><label for="satellite_pass_step_seconds" title="Sampling interval for pass prediction. Smaller values are slower but more precise.">Pass Step (seconds)</label><input id="satellite_pass_step_seconds" type="number" min="15" max="600" value="60" title="Sampling interval for pass prediction."></div>
              <div class="field"><label for="satellite_min_elevation_deg" title="Minimum elevation angle needed for a pass to be reported.">Minimum Elevation</label><input id="satellite_min_elevation_deg" type="number" min="0" max="90" value="0" title="Only passes above this elevation are shown."></div>
            </div>
          </div>
          <div class="node-group" id="node-group-rbn">
            <div class="form-grid">
              <div class="field">
                <label for="rbn_enabled" title="Enable direct telnet ingestion from an RBN-enabled cluster or feed.">Reverse Beacon Network</label>
                <div class="checkrow attention" title="Enable direct telnet ingestion from an RBN-enabled cluster or feed.">
                  <input id="rbn_enabled" type="checkbox">
                  <label for="rbn_enabled">Enable RBN Feed</label>
                </div>
              </div>
              <div class="field"><label title="Predefined public RBN feeds.">Public Feeds</label>
                <div class="checkgrid">
                  <div class="checkrow"><input id="rbn_feed_cw" type="checkbox"><label for="rbn_feed_cw">CW/RTTY 7000</label></div>
                  <div class="checkrow"><input id="rbn_feed_ft8" type="checkbox"><label for="rbn_feed_ft8">FT8 7001</label></div>
                </div>
              </div>
              <div class="field">
                <label>Advanced Configuration</label>
                <div class="actions" style="margin-top:0">
                  <button class="secondary" id="rbnAdvanced" type="button" title="Edit RBN host, port, password, named-feed, and startup-command settings.">Advanced Options</button>
                </div>
              </div>
              <div class="field wide"><label title="Current direct RBN feed state.">Feed Status</label>
                <div class="user-status-detail" id="rbnStatus">
                  <div class="status-cell"><label>State</label><span id="rbnStatusState">Unavailable</span></div>
                  <div class="status-cell"><label>Endpoint</label><span id="rbnStatusEndpoint">-</span></div>
                  <div class="status-cell"><label>Feeds</label><span id="rbnStatusFeeds">-</span></div>
                  <div class="status-cell"><label>Connected</label><span id="rbnStatusConnected">-</span></div>
                  <div class="status-cell"><label>Last Spot</label><span id="rbnStatusLastSpot">-</span></div>
                  <div class="status-cell"><label>Last Error</label><span id="rbnStatusError">-</span></div>
                </div>
              </div>
            </div>
            <div class="user-modal rbn-modal hidden" id="rbnAdvancedModal" role="dialog" aria-modal="true" aria-labelledby="rbnAdvancedTitle">
              <div class="users-editor-side user-modal-panel">
                <section>
                  <div class="user-modal-head">
                    <h3 id="rbnAdvancedTitle">RBN Advanced Options</h3>
                    <div class="users-action-group">
                      <button class="secondary" id="closeRbnAdvanced" type="button" title="Close RBN advanced options">Close</button>
                    </div>
                  </div>
                  <div class="form-grid">
                    <div class="field"><label for="rbn_host" title="RBN-enabled telnet feed hostname.">Feed Host</label><input id="rbn_host" placeholder="rbn-enabled-cluster.example" title="Hostname for an RBN-enabled telnet cluster or feed."></div>
                    <div class="field"><label for="rbn_port" title="Legacy single RBN-enabled telnet feed port.">Default Port</label><input id="rbn_port" type="number" min="1" max="65535" value="7000" title="Legacy/default feed port used when Feed Ports is blank."></div>
                    <div class="field"><label for="rbn_ports" title="Comma-separated RBN feed ports to connect at the same host. Use 7000,7001 for public CW/RTTY plus FT8.">Feed Ports</label><input id="rbn_ports" placeholder="7000,7001" title="Comma-separated feed ports. Public RBN uses 7000 for CW/RTTY and 7001 for FT8."></div>
                    <div class="field"><label for="rbn_callsign" title="Callsign used to log in to the feed.">Login Call</label><input id="rbn_callsign" placeholder="N0CALL" title="Callsign sent at the feed login prompt. Defaults to the node call if blank."></div>
                    <div class="field"><label for="rbn_password" title="Optional feed password.">Feed Password</label><input id="rbn_password" type="password" placeholder="Feed password" title="Optional password sent if the feed prompts for one."></div>
                    <div class="field"><label for="rbn_source_node" title="Source label stored on locally ingested RBN spots.">Source Node</label><input id="rbn_source_node" placeholder="RBN" title="Source node label stored with locally ingested RBN spots."></div>
                    <div class="field"><label for="rbn_reconnect_seconds" title="Delay before reconnecting after feed disconnect.">Reconnect Seconds</label><input id="rbn_reconnect_seconds" type="number" min="5" max="3600" value="60" title="Delay before retrying a disconnected RBN feed."></div>
                    <div class="field wide"><label for="rbn_feeds" title="Optional named feeds, one per line: name,host,port. Named feeds override Feed Host/Ports when set.">Named Feeds</label><textarea id="rbn_feeds" rows="4" placeholder="CW/RTTY,telnet.reversebeacon.net,7000&#10;FT8,telnet.reversebeacon.net,7001" title="Optional named feeds, one per line: name,host,port. Add future public feeds such as FT4 or FT2 here when available."></textarea></div>
                    <div class="field wide"><label for="rbn_startup_commands" title="Commands sent after login, one per line.">Startup Commands</label><textarea id="rbn_startup_commands" rows="3" placeholder="set/skimmer" title="Commands sent after feed login, one per line."></textarea></div>
                  </div>
                </section>
              </div>
            </div>
          </div>
          <div class="node-group" id="node-group-pyprotocol">
            <section>
              <h3>PY Sharing Policy</h3>
              <div class="subtle">Controls decentralized metadata shared only with authenticated, negotiated pyCluster peers.</div>
              <div class="checkgrid" style="margin-top:12px">
                <div class="checkrow attention"><input id="pyEnabled" type="checkbox"><label for="pyEnabled" title="Allow PY negotiation and metadata exchange with authenticated pyCluster peers. Legacy PC traffic remains separate.">Enable private pyCluster protocol</label></div>
                <div class="checkrow"><input id="pyShareNodeInfo" type="checkbox"><label for="pyShareNodeInfo" title="Share this node's identity, software version, and advertised services.">Node information</label></div>
                <div class="checkrow"><input id="pyShareTopology" type="checkbox"><label for="pyShareTopology" title="Exchange known-node records and routes for decentralized discovery.">Known-node topology</label></div>
                <div class="checkrow"><input id="pyShareHealth" type="checkbox"><label for="pyShareHealth" title="Share reported service health; this does not expose logs or user sessions.">Health</label></div>
                <div class="checkrow"><input id="pyShareDatasets" type="checkbox"><label for="pyShareDatasets" title="Share dataset age and version metadata, not dataset contents.">Dataset freshness</label></div>
                <div class="checkrow"><input id="pyShareRbn" type="checkbox"><label for="pyShareRbn" title="Share feed state and ingest telemetry. This does not enable RBN or forward the spot stream.">RBN status</label></div>
                <div class="checkrow"><input id="pySharePolicy" type="checkbox"><label for="pySharePolicy" title="Advertise a summary of local access requirements without changing another node's policy.">Access policy</label></div>
                <div class="checkrow"><input id="pyShareClock" type="checkbox"><label for="pyShareClock" title="Share clock and uptime metadata for diagnostics; this does not synchronize clocks.">Clock and uptime</label></div>
                <div class="checkrow"><input id="pyShareNeighbors" type="checkbox"><label for="pyShareNeighbors" title="Share the callsign and software of non-pyCluster nodes this node links to directly, so peers can see the wider network. Never relayed.">Non-pyCluster neighbors</label></div>
                <div class="checkrow"><input id="pyShareSecurity" type="checkbox"><label for="pyShareSecurity" title="Exchange public IP login abuse summaries with directly authenticated pyCluster peers. Disabled by default. Reports never apply local blocks automatically.">Security advisories (PY15)</label></div>
                <div class="checkrow"><input id="pySharePublicUrl" type="checkbox"><label for="pySharePublicUrl" title="Include the configured public user-facing URL in shared node information.">Public web URL</label></div>
                <div class="checkrow"><input id="pyShareLocator" type="checkbox"><label for="pyShareLocator" title="Include this node's configured grid locator in shared node information.">Grid locator</label></div>
                <div class="checkrow"><input id="pyShareQth" type="checkbox"><label for="pyShareQth" title="Include this node's configured location description in shared node information.">QTH</label></div>
                <div class="checkrow"><input id="pyShareContact" type="checkbox"><label for="pyShareContact" title="Include the configured operator contact in shared metadata. Enable only for contact details intended to be shared.">System Operator contact</label></div>
              </div>
              <div class="form-grid" style="margin-top:12px">
                <div class="field wide">
                  <label for="pyPublicUrl">Shared Public Web URL</label>
                  <div class="subtle" id="pyPublicUrlHelp">The public URL end users open to access this node's pyCluster web interface, not the System Operator console. Shared with other pyCluster nodes when public web URL sharing is enabled.</div>
                  <input id="pyPublicUrl" type="url" placeholder="https://cluster.example.net/" aria-describedby="pyPublicUrlHelp">
                </div>
              </div>
              <div class="actions" style="margin-top:12px"><button class="good" id="pySharingSave" type="button">Save Sharing Policy</button></div>
              <div class="user-status-detail" id="pySharingPreview" style="margin-top:12px"><div class="status-cell wide"><label>Shared Metadata Preview</label><span>No metadata preview loaded.</span></div></div>
            </section>
            <section style="margin-top:14px">
              <h3>Network Notice</h3>
              <div class="form-grid compact-controls" id="pyNoticeFields">
                <div class="field notice-sharing">
                  <label for="pyNoticeShare">Notice Sharing</label>
                  <div class="checkrow attention"><input id="pyNoticeShare" type="checkbox"><label for="pyNoticeShare" title="Share the operator notice with negotiated pyCluster peers. This does not send a public cluster announcement.">Advertise on negotiated pyCluster links</label></div>
                </div>
                <div class="field"><label for="pyNoticeSeverity">Severity</label><div class="select-shell"><select id="pyNoticeSeverity"><option value="normal">Normal</option><option value="maintenance">Maintenance</option><option value="upgrading">Upgrading</option><option value="degraded">Degraded</option><option value="testing">Testing</option></select></div></div>
                <div class="field"><label for="pyNoticeExpires" title="Notice expiry in your browser's local time zone.">Expires</label><input id="pyNoticeExpires" type="datetime-local"></div>
                <div class="field wide"><label for="pyNoticeMessage" title="Up to 240 characters describing this node's operational state. Shared with negotiated pyCluster peers when notice sharing is enabled; do not include private information.">Operator Message</label><input id="pyNoticeMessage" maxlength="240" placeholder="Short operational notice"></div>
              </div>
              <div class="actions" style="margin-top:12px">
                <button class="good" id="pyNoticeSave" type="button">Save Notice</button>
                <button class="warn" id="pyNoticeClear" type="button">Clear Notice</button>
              </div>
              <div class="user-status-detail" id="pyNoticeStatus" style="margin-top:12px"><div class="status-cell wide"><label>Status</label><span>No active network notice.</span></div></div>
            </section>
          </div>
          <div class="node-group" id="node-group-maintenance">
            <div class="checkgrid maintenance-toggle-row">
              <div class="checkrow attention" title="Enable daily retention cleanup for spots, messages, and bulletins.">
                <input id="retention_enabled" type="checkbox" checked>
                <label for="retention_enabled" title="When enabled, pyCluster runs age-based cleanup daily using the day counts below.">Automatic Cleanup</label>
              </div>
              <div class="checkrow attention" title="Remove non-sysop, non-blocked local users whose last login or last local update is older than the threshold below.">
                <input id="retention_stale_users_enabled" type="checkbox">
                <label for="retention_stale_users_enabled" title="When enabled, cleanup also removes inactive non-sysop, non-blocked local users.">Stale User Cleanup</label>
              </div>
            </div>
            <div class="form-grid compact-controls">
              <div class="field"><label for="retention_spots_days" title="Keep DX spots for this many days before purging old rows.">Keep Spots For (days)</label><input id="retention_spots_days" type="number" min="1" max="3650" value="30" title="Older spots are removed during the daily cleanup run."></div>
              <div class="field"><label for="retention_messages_days" title="Keep private messages for this many days before purging old rows.">Keep Messages For (days)</label><input id="retention_messages_days" type="number" min="1" max="3650" value="90" title="Older messages are removed during the daily cleanup run."></div>
              <div class="field"><label for="retention_bulletins_days" title="Keep bulletins for this many days before purging old rows.">Keep Bulletins For (days)</label><input id="retention_bulletins_days" type="number" min="1" max="3650" value="30" title="Older bulletins are removed during the daily cleanup run."></div>
              <div class="field"><label for="retention_proto_logs_days" title="Keep daily peer protocol trace files for this many days.">Keep Protocol Logs For (days)</label><input id="retention_proto_logs_days" type="number" min="1" max="3650" value="14" title="Protocol trace files older than this are removed by the daily retention timer even when database cleanup is disabled."></div>
              <div class="field"><label for="retention_proto_log_level" title="Choose whether peer protocol logs contain complete frames, operational events only, or no new entries.">Protocol Log Detail</label><select id="retention_proto_log_level" title="Events Only retains connection, disconnection, and dropped-frame diagnostics without recording every received and transmitted frame."><option value="full">Full Frames</option><option value="events">Events Only</option><option value="off">Disabled</option></select></div>
              <div class="field"><label for="retention_stale_users_days" title="Inactive local users older than this threshold are removed during cleanup when stale-user pruning is enabled.">Keep User Records For (days)</label><input id="retention_stale_users_days" type="number" min="1" max="3650" value="365" title="Based on last login when available, otherwise the last local record update."></div>
            </div>
            <div class="user-status-detail" id="maintenanceStatus" style="margin-top:12px">
              <div class="status-cell"><label>Cleanup Policy</label><span id="retentionStatus">Automatic cleanup is disabled.</span></div>
              <div class="status-cell"><label>Last Cleanup</label><span id="retentionLastRun">Never</span></div>
              <div class="status-cell"><label>Last Result</label><span id="retentionLastResult">No cleanup result is available.</span></div>
              <div class="status-cell wide"><label>Files Updated (UTC)</label><span id="maintenanceDatasetFiles">-</span></div>
              <div class="status-cell wide"><label>Upgrade</label><span id="upgradeStatus">Upgrade status is unavailable.</span></div>
              <div class="status-cell"><label>Version Tags</label><span id="upgradeMetaTag">Version check and migration status will appear here.</span></div>
              <div class="status-cell"><label>Upgrade Target</label><span id="upgradeMetaPath">-</span></div>
              <div class="status-cell"><label>Log</label><span id="upgradeMetaLog">-</span></div>
              <div class="status-cell wide"><label>Remote Check</label><span id="upgradeMetaRemote">-</span></div>
            </div>
            <div class="actions" style="margin-top:12px">
            <button class="good" id="saveNodeMaintenance" title="Persist the current Node Settings configuration.">Save Node Settings</button>
            <button class="attention" id="runCleanup" title="Run the current age-based cleanup settings immediately.">Run Cleanup Now</button>
            <button class="attention" id="checkUpgrade" title="Check whether a newer pyCluster version is available from the configured git remote.">Check for Upgrade</button>
            <button class="warn" id="runUpgrade" title="Queue a root-owned upgrade job that survives restarting this console.">Run Upgrade</button>
            </div>
          </div>
          <div class="actions" id="nodeSettingsSaveActions" style="margin-top:12px">
            <button class="good" id="saveNode" title="Persist these telnet presentation settings for this node.">Save Node Settings</button>
          </div>
        </div>
      </section>

      <section class="panel view-section" id="users">
        <header>
          <div>
            <h2>Users</h2>
            <div class="subtle">Click on a user to edit account details.</div>
          </div>
        </header>
        <div class="body">
          <div class="users-editor">
            <section>
              <div class="users-browser-topbar">
                <div class="users-browser-tabs" aria-label="User browser panels">
                  <button class="subtab" data-user-browser="local">Users</button>
                  <button class="subtab" data-user-browser="blocked">Blocked</button>
                  <button class="subtab" data-user-browser="locked">Locked</button>
                  <button class="subtab" data-user-browser="clusters">Clusters</button>
                  <button class="subtab" data-user-browser="sysops">System Operators</button>
                  <button class="subtab" data-user-browser="requests">Requests</button>
                </div>
                <button class="attention" id="newUser">New User</button>
              </div>
              <div class="users-browser-stage">
                <div class="users-browser-panel" id="user-browser-local">
                  <h3>Users</h3>
                  <div class="tablewrap">
                    <table>
                      <thead><tr><th>Callsign</th><th>Verified</th><th>Locked</th><th>MFA</th><th>Blocked</th><th>Login</th><th>Spots</th><th>RBN</th><th>Chat</th><th>Annc</th><th>WX</th><th>WCY</th><th>WWV</th></tr></thead>
                      <tbody id="userRows"><tr><td colspan="13">Loading users...</td></tr></tbody>
                    </table>
                  </div>
                </div>
                <div class="users-browser-panel" id="user-browser-blocked">
                  <h3>Blocked Users</h3>
                  <div class="tablewrap">
                    <table>
                      <thead><tr><th>Callsign</th><th>Verified</th><th>Locked</th><th>MFA</th><th>Blocked</th><th>Login</th><th>Spots</th><th>RBN</th><th>Chat</th><th>Annc</th><th>WX</th><th>WCY</th><th>WWV</th></tr></thead>
                      <tbody id="blockedRows"><tr><td colspan="13">Loading blocked users...</td></tr></tbody>
                    </table>
                  </div>
                </div>
                <div class="users-browser-panel" id="user-browser-locked">
                  <h3>Locked Users</h3>
                  <div class="tablewrap">
                    <table>
                      <thead><tr><th>Callsign</th><th>Verified</th><th>Locked</th><th>MFA</th><th>Blocked</th><th>Login</th><th>Spots</th><th>RBN</th><th>Chat</th><th>Annc</th><th>WX</th><th>WCY</th><th>WWV</th></tr></thead>
                      <tbody id="lockedRows"><tr><td colspan="13">Loading locked users...</td></tr></tbody>
                    </table>
                  </div>
                </div>
                <div class="users-browser-panel" id="user-browser-clusters">
                  <h3>Clusters</h3>
                  <div class="tablewrap">
                    <table>
                      <thead><tr><th>Callsign</th><th>Verified</th><th>Locked</th><th>MFA</th><th>Blocked</th><th>Login</th><th>Spots</th><th>RBN</th><th>Chat</th><th>Annc</th><th>WX</th><th>WCY</th><th>WWV</th></tr></thead>
                      <tbody id="clusterRows"><tr><td colspan="13">Loading cluster peers...</td></tr></tbody>
                    </table>
                  </div>
                </div>
                <div class="users-browser-panel" id="user-browser-sysops">
                  <h3>System Operators</h3>
                  <div class="tablewrap compact">
                  <table>
                      <thead><tr><th>Callsign</th><th>Name</th><th>Email</th><th>Telnet</th><th>Web</th><th>Last Path</th></tr></thead>
                      <tbody id="sysopRows"><tr><td colspan="6">Loading System Operators...</td></tr></tbody>
                  </table>
                </div>
                </div>
                <div class="users-browser-panel" id="user-browser-requests">
                  <h3>Pending Registration Requests</h3>
                  <div class="statusline hidden" id="registrationStaleNotice"></div>
                  <div class="tablewrap compact">
                  <table>
                      <thead><tr><th>Callsign</th><th>Name</th><th>Email</th><th>Source</th><th>Requested</th><th>Actions</th></tr></thead>
                      <tbody id="registrationRows"><tr><td colspan="6">Loading registration requests...</td></tr></tbody>
                  </table>
                </div>
              </div>
            </div>
              <div class="browser-toolbar">
                <div class="browser-search">
                  <input id="user_search" placeholder="Filter users by callsign, name, home node, QTH, email" title="Search the current user-browser tab by callsign, name, home node, QTH, or email when available.">
                  <button class="secondary" id="userSearch">Search</button>
                </div>
                <div class="browser-nav">
                  <span class="subtle" id="userPageInfo">Page 1</span>
                  <button class="secondary" id="userPrev">Previous</button>
                  <button class="secondary" id="userNext">Next</button>
                </div>
              </div>
            </section>
            <div class="user-modal hidden" id="userModal" role="dialog" aria-modal="true" aria-labelledby="userEditorTitle">
            <div class="users-editor-side user-modal-panel">
              <section>
                <div class="user-modal-head">
                  <h3 id="userEditorTitle">User Details</h3>
                  <div class="users-action-group">
                    <button class="warn iconbtn" id="deleteUser" disabled title="Remove user" aria-label="Remove user">🗑</button>
                    <button class="iconbtn" id="saveUser" title="Save user" aria-label="Save user">💾</button>
                    <button class="secondary" id="closeUserModal" type="button" title="Close the user editor">Close</button>
                  </div>
                </div>
                <div class="user-status-detail" id="userPathStatus"><div class="status-cell wide"><label>Status</label><span>Last login and path for the selected user will appear here.</span></div></div>
                <div class="form-grid">
                <div class="field"><label for="user_call" title="Local callsign record to create or edit on this node.">Callsign</label><input id="user_call" placeholder="N0CALL" title="Use the base callsign or an SSID variant for the exact local record you want to manage."></div>
                <div class="field"><label for="user_node_family" title="Select whether this record is a standard user, System Operator, or a managed cluster peer.">User Type</label><div class="select-shell"><select id="user_node_family" title="System Operator grants console/sysop command access. Cluster records are verified, unblocked, MFA-off, and all access is enabled."><option value="">Standard User</option><option value="sysop">System Operator</option><option value="pycluster">Cluster &gt; pyCluster</option><option value="dxspider">Cluster &gt; DXSpider</option><option value="dxnet">Cluster &gt; DxNet</option><option value="arcluster">Cluster &gt; AR-Cluster</option><option value="clx">Cluster &gt; CLX</option></select></div></div>
                <div class="field"><label for="user_name" title="Operator name shown in local account details for this callsign.">Name (QRA)</label><input id="user_name" placeholder="Operator name" title="Friendly operator name stored for this local callsign record."></div>
                <div class="field"><label for="user_qth" title="Operator location for this local callsign record.">Location (QTH)</label><input id="user_qth" placeholder="Location" title="Human-readable location used for local operator details on this node."></div>
                <div class="field"><label for="user_grid" title="Grid square for this local user record.">Grid Square</label><input id="user_grid" placeholder="FN31PR" title="Maidenhead grid square for this local user record."></div>
                <div class="field"><label for="user_home_node" title="Authoritative home node for this callsign. This maps to set/homenode.">Home Node</label><input id="user_home_node" placeholder="N0CALL-1" title="The home node is the source of truth for this callsign and will be used by future federation features."></div>
                <div class="field"><label for="user_email" title="Optional contact email for this local callsign record.">Email</label><input id="user_email" placeholder="operator@example.org" title="Optional contact address used for local account details and future federation/contact features."></div>
                <div class="field"><label for="user_password" title="Change or set the local password for this callsign. Enter CLEAR to remove it.">Password</label><input id="user_password" type="password" placeholder="Change/Set or CLEAR to clear" title="Set or change the local password for this callsign. Enter CLEAR and then Set Password to remove it."></div>
                <div class="field"><label for="user_mfa_email_otp" title="Optional per-user override for email OTP MFA. Default follows the node-wide MFA policy.">Email MFA Override</label><div class="select-shell"><select id="user_mfa_email_otp" title="Use Default to follow node policy, Required to always require email OTP for this user, or Off to exempt this user."><option value="default">Default</option><option value="required">Required</option><option value="off">Off</option></select></div></div>
                <div class="field span2"><label for="user_block_reason" title="Short operator notes for this local user. Blocking is controlled from the Users matrix.">Notes / Block Reason</label><input id="user_block_reason" maxlength="80" placeholder="General notes or a block reason" title="Keep this brief. It can hold general notes for the local user; blocking is controlled from the Users matrix."></div>
                </div>
                <div class="users-actionbar">
                  <div class="users-action-group">
                    <button id="saveUserPassword">Set Password</button>
                    <button id="enrollTotp">Enroll Authenticator</button>
                    <button id="resetUserMfa">Reset MFA</button>
                    <button id="sendVerification">Send Verification</button>
                    <button id="sendMfaTest">Send MFA Test Email</button>
                  </div>
                </div>
              </section>
            </div>
            </div>
          </div>
        </div>
      </section>

      <section class="panel view-section" id="links">
        <header>
          <div>
            <h2 id="peerEditorTitle">Peers and Links</h2>
            <div class="subtle">Shows which cluster peers are connected, whether reconnect is enabled, and what kind of traffic is moving across each link.</div>
          </div>
        </header>
        <div class="body">
          <div class="peer-toolbar">
            <div class="field"><label for="peer" title="Optional filter applied to policy-drop and protocol-history views.">Peer Filter</label><input id="peer" placeholder="Peer name" title="Enter part of a peer name to narrow protocol and policy-drop views."></div>
            <div class="actions">
              <button class="info" id="peerRefresh" title="Reload live peer connection details in the table below.">Refresh</button>
              <button class="attention" id="newPeer" title="Create a new outbound peer definition.">New Peer</button>
              <button class="good" id="pconnect" title="Create an outbound node-link connection to the selected peer DSN.">Connect</button>
              <button class="warn" id="pdisconnect" title="Disconnect the selected live peer session.">Disconnect</button>
            </div>
          </div>
          <div class="user-modal peer-modal hidden" id="peerModal" role="dialog" aria-modal="true" aria-labelledby="peerModalTitle">
            <div class="users-editor-side user-modal-panel">
              <section>
                <div class="user-modal-head">
                  <h3 id="peerModalTitle">Peer Details</h3>
                  <div class="users-action-group">
                    <button class="warn iconbtn" id="peerDelete" disabled title="Delete peer" aria-label="Delete peer">🗑</button>
                    <button class="iconbtn" id="peerSave" title="Save peer" aria-label="Save peer">💾</button>
                    <button class="secondary" id="closePeerModal" type="button" title="Close the peer editor">Close</button>
                  </div>
                </div>
                <div class="user-status-detail" id="peerPathStatus"><div class="status-cell wide"><label>Status</label><span>Select a peer to review link status and traffic details.</span></div></div>
                <div class="form-grid">
                  <div class="field"><label for="peername" title="Logical name for the peer you want to manage.">Peer Name</label><input id="peername" placeholder="Peer name" title="Used for connect, disconnect, and profile-change actions."></div>
                  <div class="field"><label for="peerpass" title="Optional. Use this only when the remote peer is configured to require a node password.">Peer Password (Optional)</label><input id="peerpass" name="peer_secret" type="text" placeholder="Only if the peer requires it" title="Optional. If the remote peer is configured to require a node password, set it here. pyCluster stores it separately from the transport address and injects it only when connecting." autocomplete="off" autocapitalize="off" autocorrect="off" data-lpignore="true" data-1p-ignore="true" spellcheck="false"></div>
                  <div class="field"><label for="peerprof" title="Cluster family/profile used once the link is established.">Cluster Family</label><div class="select-shell"><select id="peerprof" title="This is the peer behavior family, not the transport. For example: family pycluster with transport pycluster://host:7300?login=LOCALCALL&client=PEERCALL for pyCluster-to-pyCluster linking, or family dxspider with transport dxspider://host:7300?login=LOCALCALL&client=PEERCALL for DXSpider-style peers."><option value="pycluster">pyCluster</option><option value="dxspider">DXSpider</option><option value="dxnet">DxNet</option><option value="arcluster">AR-Cluster</option><option value="clx">CLX</option></select></div></div>
                  <div class="field wide"><label for="peerdsn" title="Transport address used to open the link to this peer.">Transport Address</label><input id="peerdsn" placeholder="pycluster://host:7300?login=LOCALNODE-1&client=PEERNODE-1" title="This is the connection method, not the cluster family. Use an explicit transport such as pycluster://host:7300?login=LOCALCALL&client=PEERCALL for pyCluster peers, dxspider://host:7300?login=LOCALCALL&client=PEERCALL for DXSpider peers, or tcp://host:7300. Bare host:port values are not accepted. Leave this blank only for an inbound peer."></div>
                  <div class="field">
                    <label for="peerretry" title="When enabled, pyCluster will keep trying to re-establish this saved outbound peer.">Retry Automatically</label>
                    <div class="checkrow attention" title="Outbound peers retry with exponential backoff from 5 seconds up to 5 minutes. Inbound peers connect on their own and do not use local retry.">
                      <input id="peerretry" type="checkbox" checked>
                      <label for="peerretry">Reconnect this outbound peer automatically</label>
                    </div>
                  </div>
                  <div class="field wide"><label>Peer Notes</label><div class="subtle" id="peerRetryHint">Outbound peers retry with backoff from 5s to 5m. Inbound peers connect to us and do not require a DSN transport address or use local retry.</div></div>
                </div>
              </section>
            </div>
          </div>
          <div class="tablewrap" style="margin-top:14px">
            <table class="peer-table responsive-records">
              <thead><tr><th>Peer</th><th>Connection</th><th>Activity</th><th>Operations</th></tr></thead>
              <tbody id="peerRows"><tr><td colspan="4">Loading peers...</td></tr></tbody>
            </table>
          </div>
        </div>
      </section>

      <section class="panel view-section" id="rf">
        <header>
          <div>
            <h2>RF Interfaces</h2>
            <div class="subtle">Cluster users on packet radio through Dire Wolf, and the SA818 radio module on Kits4Hams SHARI micro nodes.</div>
          </div>
        </header>
        <div class="body">
          <div class="node-tabs" role="tablist" aria-label="RF Interfaces groups">
            <button class="node-tab active" type="button" data-rf-group="direwolf">Dire Wolf</button>
            <button class="node-tab hidden" type="button" data-rf-group="sa818" id="rfTabSa818" title="Shown on hosts with an SA818 radio module.">SA818</button>
          </div>
          <div class="rf-group active" id="rf-group-direwolf">
          <section class="rf-panel" id="rfPanel">
            <div class="user-modal-head">
              <div>
                <h3>RF Interface (Dire Wolf)</h3>
                <div class="subtle">Cluster users on packet radio, through Dire Wolf (KISS TCP). Stations connect to the RF callsign and are logged in by their AX.25 callsign: no passwords go over the air, and RF sessions never get SysOp rights. Cluster node links are not offered over RF.</div>
              </div>
              <div class="users-action-group">
                <button class="info" id="rfRefresh" type="button" title="Re-read direwolf.conf and check the KISS port again.">Check Again</button>
                <button class="good" id="rfApply" type="button" title="Send the configured TXDELAY, TXTAIL, PERSIST and SLOTTIME to Dire Wolf now. pyCluster also sends them every time it connects.">Apply Timing Now</button>
              </div>
            </div>
            <ul class="rf-warn" id="rfWarnings"><li>Loading RF status...</li></ul>
            <form id="rfForm" class="form-grid" autocomplete="off">
              <div class="field wide">
                <label for="rfEnabled" title="Offer the cluster to users on packet radio through Dire Wolf.">RF Interface</label>
                <div class="checkrow attention" title="When on, pyCluster connects to Dire Wolf's KISS TCP port and answers AX.25 connects to the RF callsign with a cluster user session.">
                  <input id="rfEnabled" type="checkbox">
                  <label for="rfEnabled">Offer the cluster to users on packet radio through Dire Wolf</label>
                </div>
              </div>
              <div class="field"><label for="rfCall" title="Callsign-SSID this node answers on RF. Blank uses the node callsign. Give each application on the same Dire Wolf its own SSID.">RF Callsign</label><input id="rfCall" placeholder="Node callsign" title="AX.25 callsign with optional -SSID 0-15, for example N0CALL-2. Blank uses the node callsign."></div>
              <div class="field"><label for="rfHost" title="Host where Dire Wolf's KISS TCP port listens.">KISS Host</label><input id="rfHost" placeholder="127.0.0.1" title="Usually 127.0.0.1 when Dire Wolf runs on this machine."></div>
              <div class="field"><label for="rfPort" title="Dire Wolf's KISSPORT.">KISS Port</label><input id="rfPort" type="number" min="1" max="65535" title="Must match KISSPORT in direwolf.conf (Dire Wolf's default is 8001)."></div>
              <div class="field"><label for="rfChannel" title="Dire Wolf radio channel for the RF interface.">KISS Channel</label><input id="rfChannel" type="number" min="0" max="15" title="0 for a single-radio Dire Wolf; matches CHANNEL in direwolf.conf for multi-radio setups."></div>
              <div class="field"><label for="rfPaclen" title="Largest data field per AX.25 frame, in bytes.">PACLEN</label><input id="rfPaclen" type="number" min="32" max="256" title="128 suits 1200 baud; larger frames are more likely to be lost on a noisy channel."></div>
              <div class="field"><label for="rfMaxframe" title="Frames sent before waiting for an acknowledgement.">MAXFRAME</label><input id="rfMaxframe" type="number" min="1" max="7" title="1-7. Lower is more reliable on busy or marginal channels; 4 is a good start."></div>
              <div class="field"><label for="rfTxdelay" title="Key-up delay before data, in ms. 0 leaves Dire Wolf's own TXDELAY.">TXDELAY (ms)</label><input id="rfTxdelay" type="number" min="0" max="2550" step="10" title="Time from PTT to data. SA818/SHARI radios usually need 300 ms or more. 0 = use direwolf.conf."></div>
              <div class="field"><label for="rfTxtail" title="Carrier held after data, in ms. 0 leaves Dire Wolf's own TXTAIL.">TXTAIL (ms)</label><input id="rfTxtail" type="number" min="0" max="2550" step="10" title="0 = use direwolf.conf."></div>
              <div class="field"><label for="rfPersist" title="CSMA persistence, 0-255. 0 leaves Dire Wolf's own PERSIST.">PERSIST</label><input id="rfPersist" type="number" min="0" max="255" title="Chance of transmitting when the channel clears is (PERSIST+1)/256. 0 = use direwolf.conf (default 63)."></div>
              <div class="field"><label for="rfSlottime" title="CSMA slot time, in ms. 0 leaves Dire Wolf's own SLOTTIME.">SLOTTIME (ms)</label><input id="rfSlottime" type="number" min="0" max="2550" step="10" title="0 = use direwolf.conf (default 100 ms)."></div>
              <div class="field wide">
                <label for="rfSpotPacing" title="Ration live spots to RF users so they never monopolise the channel.">Spot Pacing</label>
                <div class="checkrow attention" title="On: spots go out in batches with quiet gaps, yield to other traffic and drop when stale. Off (broadcast): every spot is transmitted the moment it arrives; only the stale-spot limit still applies. Leave on unless the channel is dedicated to this link.">
                  <input id="rfSpotPacing" type="checkbox">
                  <label for="rfSpotPacing">Pace live spots to RF users (recommended)</label>
                </div>
                <div class="checkrow" title="Hold spot batches while other stations are using the channel, then catch up with one larger batch.">
                  <input id="rfSpotYieldOn" type="checkbox">
                  <label for="rfSpotYieldOn">Yield to other traffic on the channel</label>
                </div>
              </div>
              <div class="field"><label for="rfSpotBatch" title="Live spots to RF users go out in groups: as soon as this many are waiting for any user.">Spot Batch Size</label><input id="rfSpotBatch" type="number" min="2" max="50" title="2-50. One batch is one write, so AX.25 packs several spots per frame and up to MAXFRAME frames per key-up. Applies without dropping links."></div>
              <div class="field"><label for="rfSpotWait" title="A smaller group goes out once its oldest spot has waited this long.">Longest Spot Wait (s)</label><input id="rfSpotWait" type="number" min="15" max="600" title="The most a spot waits for its batch to fill before it is sent anyway. Applies without dropping links."></div>
              <div class="field"><label for="rfSpotGap" title="Quiet time between spot batches, so spots never monopolise the channel.">Gap Between Batches (s)</label><input id="rfSpotGap" type="number" min="15" max="600" title="At most one spot batch per this many seconds; the channel stays free for other stations in between. Keep it no longer than the longest wait. Applies without dropping links."></div>
              <div class="field"><label for="rfSpotAge" title="Spots waiting longer than this are dropped instead of sent late.">Drop Spots Older Than (s)</label><input id="rfSpotAge" type="number" min="60" max="3600" title="When spots arrive faster than the gaps allow, old ones are dropped rather than queued for later: a backlog would tie up the channel long after a pileup ends. Applies without dropping links."></div>
              <div class="field"><label for="rfSpotYield" title="Hold spot batches while other stations are using the channel.">Yield to Traffic (s)</label><input id="rfSpotYield" type="number" min="5" max="300" title="5-300. Spots wait until the channel has been free of other traffic (data, connects, disconnects from any station) for this many seconds, then catch up with a batch up to twice the normal size. Applies without dropping links."></div>
              <div class="field wide"><label for="rfConfPath" title="Path to Dire Wolf's config file, read for the checks above. pyCluster never writes it.">direwolf.conf Path</label><input id="rfConfPath" placeholder="/etc/direwolf.conf" title="pyCluster reads this file to compare settings and warn about conflicts. It never changes it."></div>
              <div class="field wide">
                <div class="subtle">Saving restarts the RF interface (connected RF users are dropped), unless only the spot settings changed. Paced spot settings have minimums (batch 2, waits and gaps 15 s, yield 5 s, age 60 s); turn pacing off to broadcast instead.</div>
                <div class="actions"><button class="good" id="rfSave" type="submit" title="Save RF settings; restarts the RF interface unless only spot settings changed.">Save RF Settings</button></div>
              </div>
            </form>
            <div class="rf-grid">
              <div>
                <dl class="rf-conf" id="rfStation"></dl>
                <div class="tablewrap compact" style="margin-top:10px">
                  <table>
                    <thead><tr><th>RF User</th><th>Path</th><th>State</th><th title="Live spots waiting for the next paced burst to this user.">Spots Waiting</th></tr></thead>
                    <tbody id="rfLinks"><tr><td colspan="4">No RF users connected.</td></tr></tbody>
                  </table>
                </div>
              </div>
              <div>
                <div class="tablewrap compact">
                  <table>
                    <thead><tr><th>Timing</th><th title="The value in direwolf.conf, or Dire Wolf's built-in default.">direwolf.conf</th><th title="What pyCluster sends to Dire Wolf each time it connects ([rf] section).">pyCluster Sends</th><th title="What the radio channel is using now.">In Use</th></tr></thead>
                    <tbody id="rfTiming"></tbody>
                  </table>
                </div>
                <dl class="rf-conf" id="rfConf" style="margin-top:10px"></dl>
              </div>
            </div>
          </section>
          </div>
          <div class="rf-group" id="rf-group-sa818">
          <section class="rf-panel" id="sa818Panel">
            <div class="user-modal-head">
              <div>
                <h3>SA818 Radio Module</h3>
                <div class="subtle">For SA818 radio modules (NiceRF SA818/SA818S, or the compatible Dorji DRA818), as on Kits4Hams SHARI boards: 1 W modules meant for micro nodes and testing, not a full-power station. Settings go to the radio over its serial port and are saved in <code id="sa818Conf">/etc/sa818.conf</code>, which <code>sa818.service</code> re-sends at boot. Seldom needed after setup. The SA818 tab appears only on hosts with a radio module.</div>
              </div>
            </div>
            <ul class="rf-warn" id="sa818Warnings"></ul>
            <form id="sa818Form" autocomplete="off">
              <div class="sa818-boxes">
                <div class="sa818-box"><h4>Channel</h4>
                  <div class="field"><label for="sa818Rx">Receive (MHz)</label><input id="sa818Rx" type="number" step="0.0001" min="134" max="480" title="134-174 MHz (SA818-V) or 400-480 MHz (SA818-U)."></div>
                  <div class="field"><label for="sa818Tx">Transmit (MHz)</label><input id="sa818Tx" type="number" step="0.0001" min="134" max="480" title="Same as receive for simplex; different for a repeater split."></div>
                  <div class="field"><label for="sa818TxTone">Transmit Tone</label><select id="sa818TxTone" title="CTCSS or DCS sent with the transmission. Packet normally uses none."></select></div>
                  <div class="field"><label for="sa818RxTone">Receive Tone</label><select id="sa818RxTone" title="Only open the squelch for signals carrying this tone. Packet normally uses none."></select></div>
                  <div class="field"><label for="sa818Squelch">Squelch (0-8)</label><input id="sa818Squelch" type="number" min="0" max="8" title="0 is open (Dire Wolf does its own carrier detect). 1 is the usual setting for packet."></div>
                  <div class="field"><label for="sa818Bw">Bandwidth</label><select id="sa818Bw"><option value="wide">Wide (25 kHz)</option><option value="narrow">Narrow (12.5 kHz)</option></select></div>
                </div>
                <div class="sa818-box"><h4>Audio</h4>
                  <div class="field"><label for="sa818Volume">Volume (1-8)</label><select id="sa818Volume" title="Receive audio level from the module."><option value="">Leave Unchanged</option><option>1</option><option>2</option><option>3</option><option>4</option><option>5</option><option>6</option><option>7</option><option>8</option></select></div>
                  <div class="field"><label for="sa818Emphasis">Pre/De-emphasis</label><select id="sa818Emphasis"><option value="">Leave Unchanged</option><option value="on">On</option><option value="off">Off (Flat)</option></select></div>
                  <div class="field"><label for="sa818Highpass">High-pass Filter</label><select id="sa818Highpass"><option value="">Leave Unchanged</option><option value="on">On</option><option value="off">Off</option></select></div>
                  <div class="field"><label for="sa818Lowpass">Low-pass Filter</label><select id="sa818Lowpass"><option value="">Leave Unchanged</option><option value="on">On</option><option value="off">Off</option></select></div>
                  <div class="field"><label for="sa818Port">Serial Port</label><input id="sa818Port" placeholder="/dev/ttyUSB0" title="The module's serial port (a CH340 USB serial adapter on Kits4Hams SHARI boards)."></div>
                </div>
                <div class="sa818-box sa818-radio"><h4>Radio</h4>
                  <dl class="rf-conf" id="sa818Radio"><dt>Radio</dt><dd>Not read yet.</dd></dl>
                  <div class="actions">
                    <button class="good" id="sa818Program" type="submit" title="Send these settings to the radio. They are saved only if the radio accepts every one.">Program Radio</button>
                    <button class="info" id="sa818Query" type="button" title="Ask the radio whether it answers, its firmware version, and the signal level now.">Read Radio</button>
                    <button class="info" id="sa818Reload" type="button" title="Put the saved settings back in the form.">Reload Saved</button>
                  </div>
                  <pre class="sa818-log hidden" id="sa818Log"></pre>
                </div>
              </div>
            </form>
          </section>
          </div>
        </div>
      </section>

      <section class="panel view-section" id="protocol">
        <header>
          <div>
            <h2>Protocol Health</h2>
            <div class="subtle">Connection health, PC traffic, PY negotiation, rejected frames, and event history.</div>
          </div>
        </header>
        <div class="body">
          <div class="form-grid compact-controls">
            <div class="field"><label for="pstale" title="Minutes before a peer with known protocol state is considered stale.">Stale Minutes</label><input id="pstale" value="30" title="If no protocol updates arrive within this window, the peer health becomes stale."></div>
            <div class="field"><label for="pflap" title="Threshold at which repeated state changes mark a peer as flapping.">Flap Score</label><input id="pflap" value="3" title="Higher values make flap detection less sensitive."></div>
            <div class="field"><label for="pwindow" title="Time window used when evaluating protocol flap behavior.">Flap Window Seconds</label><input id="pwindow" value="300" title="Protocol state changes inside this window contribute to flap scoring."></div>
            <div class="field"><label for="phlim" title="Maximum number of retained state changes to load. This is not a raw frame log. Up to 200 events per family are retained for each peer.">History Limit</label><select id="phlim"><option>20</option><option>50</option><option>100</option><option>200</option></select></div>
          </div>
          <div class="card-grid protocol-glance" style="margin-top:12px">
            <article class="card compact"><span class="label">Peers</span><strong id="protoPeers">-</strong><span class="subtle" id="protoKnown">Known: -</span></article>
            <article class="card compact"><span class="label">Healthy</span><strong id="protoOk">-</strong><span class="subtle" id="protoUnknown">Unknown: -</span></article>
            <article class="card compact"><span class="label">History</span><strong id="protoHistoryEvents">-</strong><span class="subtle" id="protoHistoryPeers">Peers with history: -</span></article>
            <article class="card summary wide"><span class="label">Alerts</span><strong id="protoAlertSummary">-</strong><span class="subtle" id="protoLatestEvent">Latest event: -</span></article>
          </div>
          <div class="actions" style="margin-top:12px">
            <button class="good" id="protoSave" title="Persist the current protocol health thresholds.">Save Thresholds</button>
            <button class="info" id="phload" title="Reload protocol history using the current peer filter and history limit.">Reload History</button>
            <button class="special" id="phreset" title="Delete stored protocol history for the current peer filter, or for all peers if no filter is set.">Reset Protocol History</button>
            <button class="special" id="reset" title="Clear policy-drop counters, optionally limited by the current peer filter.">Reset Policy Drops</button>
          </div>
          <section class="protocol-peer-state" style="margin-top:14px">
            <h3>Peer State</h3>
            <div class="tablewrap">
              <table class="proto-peer-table responsive-records">
                <thead><tr><th>Peer</th><th>Connection</th><th>PC Protocol</th><th>PY Protocol</th><th>Activity</th></tr></thead>
                <tbody id="protoPeerRows"><tr><td colspan="5">Loading peer state...</td></tr></tbody>
              </table>
            </div>
          </section>
          <section id="protocolHistory" style="margin-top:14px">
            <h3>Protocol History</h3>
            <div class="subtabs" aria-label="Protocol history family">
              <button class="subtab active" type="button" data-history-family="py">PY</button>
              <button class="subtab" type="button" data-history-family="pc">PC</button>
              <button class="subtab" type="button" data-history-family="all">All</button>
            </div>
            <div class="tablewrap">
              <table class="responsive-records">
                <thead><tr><th>Peer</th><th>When</th><th>Key</th><th>From</th><th>To</th></tr></thead>
                <tbody id="histRows"><tr><td colspan="5">Loading history...</td></tr></tbody>
              </table>
            </div>
          </section>
          <div class="split" id="protocolDiagnostics" style="margin-top:14px">
            <section>
              <h3>Connection Alerts</h3>
              <div class="tablewrap">
                <table>
                  <thead><tr><th>Peer</th><th>Health</th><th>Age</th><th>Flap</th><th>Status</th></tr></thead>
                  <tbody id="protoAlertRows"><tr><td colspan="5">Loading protocol alerts...</td></tr></tbody>
                </table>
              </div>
            </section>
            <section>
              <h3>Rejected Frames</h3>
              <div class="tablewrap">
                <table>
                  <thead><tr><th>Peer</th><th>Total</th><th>Loop</th><th>Reasons</th></tr></thead>
                  <tbody id="policyDropRows"><tr><td colspan="4">Loading policy drops...</td></tr></tbody>
                </table>
              </div>
            </section>
          </div>
        </div>
      </section>

      <section class="panel view-section" id="topology">
        <header>
          <div>
            <h2>Known pyCluster Nodes</h2>
            <div class="subtle">Direct pyCluster peers and nodes learned through negotiated topology exchange.</div>
          </div>
          <div class="actions">
            <button class="secondary" id="knownNodesExport" type="button" title="Download the sanitized known-node and route catalog as JSON">Export JSON</button>
            <button class="secondary" id="knownNodesReload" type="button" title="Reload the local known-node catalog">Reload</button>
          </div>
        </header>
        <div class="body">
          <div class="tablewrap topology-tablewrap">
            <table class="known-node-table">
              <thead><tr><th>Node</th><th>Path &amp; Services</th><th>Last Seen</th></tr></thead>
              <tbody id="knownNodeRows"><tr><td colspan="3">Loading known pyCluster nodes...</td></tr></tbody>
            </table>
          </div>
          <div class="browser-toolbar">
            <input id="knownNodeSearch" type="search" placeholder="Filter nodes" aria-label="Filter known nodes">
            <div class="browser-nav"><select id="knownNodePageSize" aria-label="Nodes per page"><option value="5">5</option><option value="15" selected>15</option><option value="30">30</option><option value="50">50</option></select><span id="knownNodePageInfo" class="subtle" aria-live="polite"></span><button id="knownNodePrev" class="secondary" type="button">Previous</button><button id="knownNodeNext" class="secondary" type="button">Next</button></div>
          </div>
        </div>
        <div class="user-modal hidden" id="pyRouteModal" role="dialog" aria-modal="true" aria-labelledby="pyRouteTitle">
          <div class="users-editor-side user-modal-panel">
            <section>
              <div class="user-modal-head">
                <h3 id="pyRouteTitle">Topology Routes</h3>
                <button class="secondary" id="knownNodeAddPeer" type="button">Add Peer...</button>
                <button class="secondary" id="closePyRouteModal" type="button" title="Close topology route details">Close</button>
              </div>
              <div class="subtle" id="pyRouteSummary">Live routes retained for this reported node.</div>
              <div class="tablewrap" style="margin-top:12px">
                <table>
                  <thead><tr><th>Selection</th><th>Learned From</th><th>Confidence</th><th>Hops</th><th>Sequence</th><th>Last Seen</th><th>Expires</th></tr></thead>
                  <tbody id="pyRouteRows"><tr><td colspan="7">Select a known node to inspect routes.</td></tr></tbody>
                </table>
              </div>
            </section>
          </div>
        </div>
      </section>

      <section class="panel view-section" id="publish">
        <header>
          <div>
            <h2>Operator Tools</h2>
            <div class="subtle">Authenticated posting for spots, chat, bulletins, and operational notices.</div>
          </div>
        </header>
        <div class="body">
          <div class="form-grid compact-controls">
            <div class="field"><label for="dx" title="DX callsign for a manually posted spot.">DX Call</label><input id="dx" placeholder="K1ABC" title="Destination or DX station being spotted."></div>
            <div class="field"><label for="freq" title="Frequency in kilohertz for a manual spot.">Frequency kHz</label><input id="freq" placeholder="14074.0" title="Use kilohertz, for example 14074.0 or 18100.0."></div>
            <div class="field"><label for="info" title="Comment, mode, or context for the manual spot. Supported modes include CW, WSPR, RTTY, FT8, FT4, FT2, JS8, JT9, JT65, Q65, MSK144, FSK441, MFSK, OLIVIA, DOMINO, THOR, HELL, ROS, VARA, PACTOR, WINMOR, ARDOP, PSK, FAX, SSTV, ATV, SSB, AM, FM, and DATA. Activity keywords include RARE, EME, SAT, WWFF, POTA, SOTA, IOTA, BOTA, and GMA.">Spot Info</label><input id="info" placeholder="FT8, split up 2, POTA" title="Supported modes include CW, WSPR, RTTY, FT8, FT4, FT2, JS8, JT9, JT65, Q65, MSK144, FSK441, MFSK, OLIVIA, DOMINO, THOR, HELL, ROS, VARA, PACTOR, WINMOR, ARDOP, PSK, FAX, SSTV, ATV, SSB, AM, FM, and DATA. Activity keywords include RARE, EME, SAT, WWFF, POTA, SOTA, IOTA, BOTA, and GMA."></div>
            <div class="field"><label for="scope" title="Distribution scope for announce messages only.">Announce Scope</label><input id="scope" placeholder="LOCAL | FULL | SYSOP" title="Used only for announce. WWV, WX, and chat are always local-category posts here."></div>
          </div>
          <div class="field" style="margin-top:12px"><label for="text" title="Text body for chat, announce, WWV, or WX posts.">Message / Bulletin Text</label><textarea id="text" placeholder="Enter chat, announce, WWV, or WX text here before posting." title="Required for Chat, Announce, WWV, and WX actions."></textarea></div>
          <div class="actions" style="margin-top:12px">
            <button id="spot">Post Spot</button>
            <button class="secondary" id="chat">Chat</button>
            <button class="secondary" id="announce">Announce</button>
            <button class="secondary" id="wwv">WWV</button>
            <button class="secondary" id="wx">WX</button>
          </div>
          <div class="subtle" style="margin-top:12px">Posting identity: <strong id="postingCall">-</strong></div>
        </div>
      </section>

      <section class="panel view-section" id="telemetry">
        <header>
          <div>
            <h2>Telemetry</h2>
            <div class="subtle">Live stats, recent spots, and policy-drop details for troubleshooting.</div>
          </div>
        </header>
        <div class="body">
          <div class="subtabs" aria-label="Telemetry panels">
            <button class="subtab" data-telemetry-panel="overview">Overview</button>
            <button class="subtab" data-telemetry-panel="audit">Audit</button>
            <button class="subtab" data-telemetry-panel="security">Security</button>
          </div>
          <div class="actions" style="margin-bottom:12px"><label for="telemetryLimit">Recent records</label><select id="telemetryLimit" style="width:auto"><option value="20">20</option><option value="50">50</option><option value="100">100</option><option value="200">200</option></select></div>
          <div class="subpanel" id="telemetry-panel-overview">
            <section>
              <h3>Runtime Stats</h3>
              <div class="metric-grid">
                <div class="metric"><label>Uptime</label><strong id="statUptime">-</strong></div>
                <div class="metric"><label>Stored Spots</label><strong id="statSpots">-</strong></div>
                <div class="metric"><label>Telnet Sessions</label><strong id="statSessions">-</strong></div>
                <div class="metric"><label>Web Sessions</label><strong id="statWebSessions">-</strong></div>
              </div>
            </section>
            <section style="margin-top:14px">
              <div class="users-browser-topbar">
                <h3>Recent Spots</h3>
                <div class="users-browser-tabs" aria-label="Recent spot source filter">
                  <button class="subtab active" data-spot-source="all">All</button>
                  <button class="subtab" data-spot-source="cluster">Cluster</button>
                  <button class="subtab" data-spot-source="rbn">RBN</button>
                </div>
              </div>
              <div class="tablewrap">
                <table>
                  <thead><tr><th>Type</th><th>Freq</th><th>DX</th><th>When</th><th>Spotter</th><th>Info</th><th>Node</th></tr></thead>
                  <tbody id="spotRows"><tr><td colspan="7">Loading spots...</td></tr></tbody>
                </table>
              </div>
            </section>
          </div>
          <div class="subpanel" id="telemetry-panel-audit">
            <section>
              <h3>Recent Audit</h3>
              <div class="actions" style="margin-bottom:12px">
                <select id="auditCategory" style="max-width:220px">
                  <option value="">All Categories</option>
                  <option value="sysop">System Operator</option>
                  <option value="user">User</option>
                  <option value="web">Web Activity</option>
                  <option value="config">Config</option>
                  <option value="control">Control</option>
                  <option value="connect">Connect</option>
                  <option value="disconnect">Disconnect</option>
                </select>
                <button class="secondary" id="auditReload">Reload</button>
              </div>
              <div class="tablewrap">
                <table>
                  <thead><tr><th>When</th><th>Category</th><th>Activity</th></tr></thead>
                  <tbody id="auditRows"><tr><td colspan="3">Loading audit activity...</td></tr></tbody>
                </table>
              </div>
            </section>
            <section style="margin-top:14px">
              <h3>Current Bans</h3>
              <div class="tablewrap">
                <table>
                  <thead><tr><th>Jail</th><th>IP</th></tr></thead>
                  <tbody id="banRows"><tr><td colspan="2">Loading bans...</td></tr></tbody>
                </table>
              </div>
            </section>
          </div>
          <div class="subpanel" id="telemetry-panel-security">
            <section>
              <h3>Security Advisories</h3>
              <p class="mini">Reports from direct pyCluster peers are informational. A local block requires a System Operator action and expires after the chosen duration.</p>
              <div class="actions"><button type="button" id="advisoriesReload">Reload Advisories</button></div>
              <div class="tablewrap"><table class="responsive-records"><thead><tr><th>Address / Service</th><th>Event</th><th>Reporter / Provenance</th><th>When</th><th>Status</th><th>Action</th></tr></thead><tbody id="advisoryRows"><tr><td colspan="6">Loading advisories...</td></tr></tbody></table></div>
            </section>
            <section>
              <h3>Address Blocks</h3>
              <form id="addressBlockForm" class="form-grid compact-controls">
                <div class="field"><label for="blockNetwork" title="An IPv4 or IPv6 address or CIDR network. Blocks apply to new telnet and web connections, including System Operator access.">IP / CIDR</label><input id="blockNetwork" required></div>
                <div class="field"><label for="blockMinutes" title="How long the block lasts. Zero keeps it active until manually removed.">Minutes (0 = permanent)</label><input id="blockMinutes" type="number" min="0" max="525600" value="1440" required></div>
                <div class="field"><label for="blockReason" title="Required local explanation for the block, up to 500 characters. Recorded with the block for operator review.">Reason</label><input id="blockReason" maxlength="500" required></div>
                <div class="actions"><button type="submit">Add Block</button><button type="button" id="blocksReload">Refresh</button></div>
              </form>
              <div class="field"><label for="addressBlockView">View</label><select id="addressBlockView"><option value="active">Active Blocks</option><option value="history">History</option></select></div>
              <div class="tablewrap"><table class="responsive-records"><thead><tr><th>Network</th><th>Reason / Author</th><th>Expires</th><th>Status</th><th>Action</th></tr></thead><tbody id="addressBlockRows"></tbody></table></div>
            </section>
            <section>
              <h3>Security</h3>
              <div class="actions" style="margin:8px 0 12px">
                <button class="info" id="securityReload" title="Reload recent login failures and current fail2ban bans.">Reload Security</button>
              </div>
              <section>
                <h3>Recent Authentication Failures</h3>
                <div class="tablewrap">
                  <table>
                    <thead><tr><th>When</th><th>Channel</th><th>IP</th><th>Call</th><th>Reason</th></tr></thead>
                    <tbody id="authFailRows"><tr><td colspan="5">Loading auth failures...</td></tr></tbody>
                  </table>
                </div>
              </section>
              <section style="margin-top:14px">
                <h3>Recent Logins</h3>
                <div class="tablewrap">
                  <table>
                    <thead><tr><th>When</th><th>Call</th><th>Name</th><th>Role</th><th>Path</th></tr></thead>
                    <tbody id="loginRows"><tr><td colspan="5">Loading logins...</td></tr></tbody>
                  </table>
                </div>
              </section>
            </section>
          </div>
        </div>
      </section>

      <section class="panel view-section" id="taxonomy">
        <header>
          <div>
            <h2>Taxonomy</h2>
            <div class="subtle">Manage the public-web taxonomy here instead of hand-editing <code>config/strings.toml</code>.</div>
          </div>
        </header>
        <div class="body">
          <div class="form-grid one taxonomy-editor" style="margin-top:12px">
            <div class="field"><label for="taxonomy_mode_order" title="JSON array controlling mode filter order in the public web UI.">Mode Order (JSON)</label><textarea id="taxonomy_mode_order" placeholder='["CW","FT8","SSB"]' title="JSON array controlling mode filter order in the public web UI."></textarea></div>
            <div class="field"><label for="taxonomy_mode_rules" title="JSON array of mode rules with pattern, value, and optional button.">Mode Rules (JSON)</label><textarea id="taxonomy_mode_rules" placeholder='[{"pattern":"\\\\bFT8\\\\b","value":"FT8","button":"FT8"}]' title="Each object should include pattern and value; button is optional."></textarea></div>
            <div class="field"><label for="taxonomy_activity_rules" title="JSON array of activity rules with pattern, value, and optional button.">Activity Rules (JSON)</label><textarea id="taxonomy_activity_rules" placeholder='[{"pattern":"\\\\bPOTA\\\\b","value":"POTA","button":"POTA"}]' title="Each object should include pattern and value; button is optional."></textarea></div>
            <div class="field"><label for="taxonomy_comment_tags" title="JSON array of comment tag rules with pattern, label, optional button, and optional color.">Comment Tags (JSON)</label><textarea id="taxonomy_comment_tags" placeholder='[{"pattern":"\\\\bcq\\\\b","label":"CQ","color":"#10b981"}]' title="Each object should include pattern and label; color defaults to #58a6ff."></textarea></div>
            <div class="field"><label for="taxonomy_rare_entities" title="JSON array of entity names treated as rare by the public web UI.">Rare Entities (JSON)</label><textarea id="taxonomy_rare_entities" placeholder='["Bouvet Island","Peter 1 Island"]' title="JSON array of entity names treated as rare by the public web UI."></textarea></div>
          </div>
          <div class="subtle" id="taxonomyStatus" style="margin-top:8px;font-weight:700">Taxonomy editor is ready.</div>
          <div class="actions" style="margin-top:12px">
            <button class="good" id="saveTaxonomy" title="Persist the public-web taxonomy to config/strings.toml.">Save Taxonomy</button>
          </div>
        </div>
      </section>
    </main>
  </div>
</div>
<section class="panel gate" id="loginGate">
  <header>
    <div>
      <h2 id="sysopLoginHeading">System Operator Login</h2>
      <div class="subtle">pyCluster System Operator Console</div>
    </div>
  </header>
  <div class="body">
    <div class="gate-note">Use a callsign with System Operator access on this node.</div>
    <form id="sysopLoginForm" action="/api/auth/login" method="post" autocomplete="on">
    <div class="form-grid" id="sysopCredentials">
      <div class="field">
        <label for="call">Callsign</label>
        <input id="call" name="username" type="text" autocomplete="username" autocapitalize="none" spellcheck="false" placeholder="callsign">
      </div>
      <div class="field">
        <label for="pass">Password</label>
        <input id="pass" name="password" type="password" autocomplete="current-password" placeholder="password">
      </div>
    </div>
    <div id="sysopMfaStep" class="hidden">
      <div class="gate-note" id="sysopMfaDescription"></div>
      <div class="field"><label for="sysopOtp">MFA Code</label><input id="sysopOtp" name="otp" type="text" inputmode="numeric" autocomplete="one-time-code" maxlength="12" aria-describedby="sysopMfaDescription"></div>
    </div>
    <div class="actions">
      <button id="sysopMfaBack" type="button" class="secondary hidden">Back</button>
      <button id="login" type="submit">Sign In</button>
    </div>
    </form>
    <div class="statusline hidden" id="loginStatus"></div>
    <div class="statusline" id="who">Awaiting System Operator login.</div>
  </div>
</section>
<script>
let webTok = '';
let webCall = '';
let webIsSysop = false;
let sysopLoginChallenge = null;
let sysopLoginBusy = false;
let userOffset = 0;
let currentUserBrowser = 'local';
let spotSourceFilter = 'all';
let selectedUserCall = '';
let selectedPeerName = '';
let protocolHistoryRows = [];
let protocolHistoryFamily = 'py';
let protocolHistoryLimit = 20;
const USER_PAGE_SIZE = 10;
const SYSOP_SESSION_KEY = 'pycluster-sysop-session';
const API_BASE = window.location.pathname.startsWith('/sysop')
  ? '/sysop'
  : (window.location.pathname.startsWith('/admin') ? '/admin' : '');
const byId = (id) => document.getElementById(id);
const THEME_KEY = 'pycluster-admin-theme';
function applyTheme(theme) {
  const root = document.documentElement;
  const next = theme === 'light' ? 'light' : 'dark';
  root.classList.remove('light','dark');
  root.classList.add(next);
  localStorage.setItem(THEME_KEY, next);
  byId('themeToggle').textContent = next === 'dark' ? 'Switch to Light' : 'Switch to Dark';
}
function setConsoleVisible(visible) {
  byId('sysopApp').classList.toggle('hidden', !visible);
  byId('loginGate').classList.toggle('hidden', visible);
}
function setView(view) {
  const target = String(view || 'node');
  document.querySelectorAll('.view-section').forEach((el) => {
    el.classList.toggle('active', el.id === target);
  });
  document.querySelectorAll('.sidebar-nav a').forEach((el) => {
    el.classList.toggle('active', el.dataset.view === target);
  });
  if (window.location.hash !== '#' + target) {
    history.replaceState(null, '', '#' + target);
  }
  if (target === 'rf' && typeof loadRfStatus === 'function') {
    loadRfStatus();
    loadSa818();
  }
}
function setNodeGroup(group) {
  const target = String(group || 'general').toLowerCase();
  document.querySelectorAll('.node-group').forEach((el) => {
    el.classList.toggle('active', el.id === `node-group-${target}`);
  });
  document.querySelectorAll('.node-tab[data-node-group]').forEach((el) => {
    el.classList.toggle('active', el.dataset.nodeGroup === target);
  });
  byId('nodeSettingsSaveActions').classList.toggle('hidden', target === 'pyprotocol' || target === 'maintenance');
}
// RF Interfaces sub-tabs: Dire Wolf, and SA818 on hosts with a radio module.
function setRfGroup(group) {
  let target = String(group || 'direwolf').toLowerCase();
  if (target === 'sa818' && byId('rfTabSa818').classList.contains('hidden')) target = 'direwolf';
  document.querySelectorAll('.rf-group').forEach((el) => el.classList.toggle('active', el.id === `rf-group-${target}`));
  document.querySelectorAll('.node-tab[data-rf-group]').forEach((el) => el.classList.toggle('active', el.dataset.rfGroup === target));
}
function setTelemetryPanel(panel) {
  const target = String(panel || 'overview').toLowerCase();
  if (target === 'security' && webTok) {
    loadAddressBlocks().catch((err) => say(errText(err), false));
    loadAdvisories().catch((err) => say(errText(err), false));
  }
  document.querySelectorAll('.subpanel[id^="telemetry-panel-"]').forEach((el) => {
    el.classList.toggle('active', el.id === `telemetry-panel-${target}`);
  });
  document.querySelectorAll('.subtab[data-telemetry-panel]').forEach((el) => {
    el.classList.toggle('active', el.dataset.telemetryPanel === target);
  });
}
function setUserBrowserPanel(panel) {
  const target = String(panel || 'local').toLowerCase();
  currentUserBrowser = target;
  document.querySelectorAll('.users-browser-panel').forEach((el) => {
    el.classList.toggle('active', el.id === `user-browser-${target}`);
  });
  document.querySelectorAll('.subtab[data-user-browser]').forEach((el) => {
    el.classList.toggle('active', el.dataset.userBrowser === target);
  });
  const pageInfo = byId('userPageInfo');
  const prev = byId('userPrev');
  const next = byId('userNext');
  const paged = target === 'local' || target === 'blocked' || target === 'locked';
  if (pageInfo && !paged) pageInfo.textContent = 'Filtered view';
  if (prev) prev.disabled = !paged;
  if (next) next.disabled = !paged;
}
async function loadUserBrowser(panel = currentUserBrowser) {
  const target = String(panel || currentUserBrowser || 'local').toLowerCase();
  const userSearch = encodeURIComponent(byId('user_search').value.trim());
  if (target === 'local') {
    const payload = await j('/api/users?exclude_privilege=sysop&exclude_clusters=1&limit=' + USER_PAGE_SIZE + '&offset=' + encodeURIComponent(userOffset) + (userSearch ? '&search=' + userSearch : ''));
    if (normalizeUserPage(payload || {})) {
      await loadUserBrowser(target);
      return;
    }
    setUserRows(payload || {});
    return;
  }
  if (target === 'blocked') {
    const payload = await j('/api/users?blocked=1&exclude_clusters=1&limit=' + USER_PAGE_SIZE + '&offset=' + encodeURIComponent(userOffset) + (userSearch ? '&search=' + userSearch : ''));
    if (normalizeUserPage(payload || {})) {
      await loadUserBrowser(target);
      return;
    }
    setBlockedRows(payload || {});
    return;
  }
  if (target === 'locked') {
    const payload = await j('/api/users?locked=1&exclude_clusters=1&limit=' + USER_PAGE_SIZE + '&offset=' + encodeURIComponent(userOffset) + (userSearch ? '&search=' + userSearch : ''));
    if (normalizeUserPage(payload || {})) {
      await loadUserBrowser(target);
      return;
    }
    setLockedRows(payload || {});
    return;
  }
  if (target === 'clusters') {
    const payload = await j('/api/users?clusters=1&limit=200' + (userSearch ? '&search=' + userSearch : ''));
    setClusterRows(payload || {});
    return;
  }
  if (target === 'sysops') {
    const payload = await j('/api/users?privilege=sysop&limit=100' + (userSearch ? '&search=' + userSearch : ''));
    setSysopRows((payload || {}).rows || []);
    return;
  }
  if (target === 'requests') {
    const payload = await j('/api/registrations?status=pending&limit=100');
    setRegistrationRows(payload || {});
  }
}
function apiUrl(u) {
  const txt = String(u || '');
  if (!txt.startsWith('/')) return txt;
  return API_BASE + txt;
}
function setText(id, value) {
  const el = byId(id);
  if (!el) return;
  el.textContent = value;
}
const RBN_PRESET_FEEDS = [
  {id: 'rbn_feed_cw', key: 'cw/rtty,telnet.reversebeacon.net,7000', line: 'CW/RTTY,telnet.reversebeacon.net,7000'},
  {id: 'rbn_feed_ft8', key: 'ft8,telnet.reversebeacon.net,7001', line: 'FT8,telnet.reversebeacon.net,7001'},
];
let lastRbnEnabled = false;
function rbnFeedKey(line) {
  return String(line || '').split(',').map(part => part.trim().toLowerCase()).join(',');
}
function rbnFeedLines() {
  const field = byId('rbn_feeds');
  return field ? String(field.value || '').split('\\n').map(line => line.trim()).filter(Boolean) : [];
}
function syncRbnPresetFeeds() {
  const presetKeys = new Set(RBN_PRESET_FEEDS.map(feed => feed.key));
  const customFeeds = rbnFeedLines().filter(line => !presetKeys.has(rbnFeedKey(line)));
  const feeds = [];
  RBN_PRESET_FEEDS.forEach((feed) => {
    const el = byId(feed.id);
    if (el && el.checked) feeds.push(feed.line);
  });
  feeds.push(...customFeeds);
  if (byId('rbn_feeds')) byId('rbn_feeds').value = feeds.join('\\n');
}
function syncRbnPresetTogglesFromFeeds(feedText) {
  const feedKeys = String(feedText || '').split('\\n').map(rbnFeedKey);
  RBN_PRESET_FEEDS.forEach((feed) => {
    const el = byId(feed.id);
    if (el) el.checked = feedKeys.includes(feed.key);
  });
}
function applyRbnEnableDefaults() {
  const enabled = !!(byId('rbn_enabled') && byId('rbn_enabled').checked);
  if (enabled && !lastRbnEnabled) {
    const cw = byId('rbn_feed_cw');
    const ft8 = byId('rbn_feed_ft8');
    if (cw) cw.checked = true;
    if (ft8) ft8.checked = false;
    syncRbnPresetFeeds();
  }
  lastRbnEnabled = enabled;
}
const hdr = () => {
  return webIsSysop && webTok ? {'X-Web-Token': webTok} : {};
};
const whdr = () => {
  const h = hdr();
  if (webTok) h['X-Web-Token'] = webTok;
  return h;
};
async function j(u, o = {}) {
  const r = await fetch(apiUrl(u), {...o, headers: {...(o.headers || {}), ...hdr()}});
  const data = await r.json();
  if (!r.ok) {
    const msg = data && data.error ? String(data.error) : `HTTP ${r.status}`;
    const err = new Error(msg);
    err.status = r.status;
    if (r.status === 401) {
      clearWebSession();
      say('System Operator session expired. Please sign in again.', false);
    }
    throw err;
  }
  return data;
}
async function jw(u, o = {}) {
  const r = await fetch(apiUrl(u), {...o, headers: {...(o.headers || {}), ...whdr()}});
  const data = await r.json();
  if (!r.ok) {
    const msg = data && data.error ? String(data.error) : `HTTP ${r.status}`;
    const err = new Error(msg);
    err.status = r.status;
    if (r.status === 401 && !o.skipAuthReset) {
      clearWebSession();
      say('System Operator session expired. Please sign in again.', false);
    }
    throw err;
  }
  return data;
}
function errText(err) {
  if (!err) return 'request failed';
  if (typeof err === 'string') return err;
  if (err && typeof err.message === 'string' && err.message) return err.message;
  return 'request failed';
}
function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
async function runButtonAction(id, fn) {
  const btn = byId(id);
  if (!btn) return fn();
  const originalText = btn.textContent;
  btn.disabled = true;
  btn.classList.remove('done', 'failed');
  btn.classList.add('busy');
  try {
    const result = await fn();
    btn.classList.remove('busy');
    btn.classList.add('done');
    await wait(300);
    return result;
  } catch (err) {
    btn.classList.remove('busy');
    btn.classList.add('failed');
    await wait(650);
    throw err;
  } finally {
    btn.classList.remove('busy', 'done', 'failed');
    btn.disabled = false;
    btn.textContent = originalText;
  }
}
function say(text, ok = true) {
  const el = byId('who');
  el.classList.remove('loading', 'error');
  el.textContent = text;
  if (ok) {
    el.style.background = 'linear-gradient(180deg, rgba(38,130,190,.96), rgba(22,96,150,.92))';
    el.style.borderColor = 'rgba(112,190,255,.8)';
    el.style.color = '#ffffff';
    el.style.boxShadow = '0 0 0 1px rgba(112,190,255,.24), 0 0 18px rgba(88,166,255,.22)';
  } else {
    el.style.background = '';
    el.style.borderColor = '';
    el.style.color = '';
    el.style.boxShadow = '';
    el.classList.add('error');
  }
}
function sayLoading(text) {
  const el = byId('who');
  el.classList.remove('error');
  el.classList.add('loading');
  el.textContent = text;
  el.style.background = '';
  el.style.borderColor = '';
  el.style.color = '';
  el.style.boxShadow = '';
}
function sayLogin(text, ok = true) {
  const el = byId('loginStatus');
  if (!el) return;
  if (!text) {
    el.classList.add('hidden');
    el.textContent = '';
    el.classList.remove('error');
    return;
  }
  el.classList.remove('hidden');
  el.textContent = text;
  el.classList.toggle('error', !ok);
}
function clearWebSession() {
  resetSysopLoginStep();
  webTok = '';
  webCall = '';
  webIsSysop = false;
  sessionStorage.removeItem(SYSOP_SESSION_KEY);
  setConsoleVisible(false);
  const callEl = byId('call');
  const passEl = byId('pass');
  if (callEl) callEl.disabled = false;
  if (passEl) passEl.disabled = false;
  if (passEl) passEl.value = '';
}
function persistWebSession() {
  if (!webTok || !webCall || !webIsSysop) {
    sessionStorage.removeItem(SYSOP_SESSION_KEY);
    return;
  }
  sessionStorage.setItem(SYSOP_SESSION_KEY, JSON.stringify({token: webTok, call: webCall, sysop: webIsSysop}));
}
function restoreWebSession() {
  try {
    const raw = sessionStorage.getItem(SYSOP_SESSION_KEY);
    if (!raw) return false;
    const parsed = JSON.parse(raw);
    webTok = String(parsed.token || '');
    webCall = String(parsed.call || '');
    webIsSysop = !!parsed.sysop;
    if (!webTok || !webCall || !webIsSysop) {
      clearWebSession();
      return false;
    }
    setConsoleVisible(true);
    say('System Operator session restored for ' + webCall + '.');
    return true;
  } catch {
    clearWebSession();
    return false;
  }
}
async function logoutSysop() {
  try {
    if (webTok) {
      await jw('/api/auth/logout', {method:'POST', skipAuthReset:true});
    }
  } catch {}
  clearWebSession();
  sayLogin('');
  say('System Operator session ended.');
}
function fmtUptime(sec) {
  sec = Number(sec || 0);
  const d = Math.floor(sec / 86400);
  const h = Math.floor((sec % 86400) / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = Math.floor(sec % 60);
  if (d > 0) return `${d}d ${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}`;
  if (h > 0) return `${h}h ${String(m).padStart(2, '0')}m`;
  if (m > 0) return `${m}m ${String(s).padStart(2, '0')}s`;
  return `${s}s`;
}
function fmtEpoch(epoch) {
  if (!epoch) return '-';
  const d = new Date(Number(epoch) * 1000);
  if (Number.isNaN(d.getTime())) return '-';
  return d.toISOString().replace('T', ' ').replace('.000Z', 'Z');
}
function fmtBytes(value) {
  const bytes = Number(value || 0);
  if (!Number.isFinite(bytes) || bytes <= 0) return '0 B';
  if (bytes < 1024) return `${Math.round(bytes)} B`;
  if (bytes < 1048576) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / 1048576).toFixed(1)} MiB`;
}
function esc(v) {
  return String(v ?? '').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;').replaceAll("'",'&#39;');
}
function healthBadge(v) {
  const txt = String(v || 'unknown').toLowerCase();
  const klass = ['ok','connected','degraded','stale','flapping'].includes(txt) ? (txt === 'connected' ? 'ok' : txt) : (txt === 'disconnected' ? 'stale' : 'unknown');
  return `<span class="health ${klass}">${esc(txt)}</span>`;
}
function summarizeTypes(map) {
  const entries = Object.entries(map || {}).filter(([, v]) => Number(v || 0) > 0);
  if (!entries.length) return '-';
  return entries
    .sort((a, b) => Number(b[1] || 0) - Number(a[1] || 0) || String(a[0]).localeCompare(String(b[0])))
    .slice(0, 4)
    .map(([k, v]) => `${k}:${v}`)
    .join(', ');
}
function splitPeerPassword(dsn) {
  const raw = String(dsn || '').trim();
  if (!raw || !raw.includes('?')) return {dsn: raw, password: ''};
  const qpos = raw.indexOf('?');
  const base = raw.slice(0, qpos);
  const query = raw.slice(qpos + 1);
  const params = new URLSearchParams(query);
  const password = params.get('password') || '';
  if (password) params.delete('password');
  const clean = params.toString();
  return {dsn: clean ? `${base}?${clean}` : base, password};
}
function mergePeerPassword(dsn, password) {
  const raw = String(dsn || '').trim();
  if (!raw) return raw;
  const qpos = raw.indexOf('?');
  const base = qpos >= 0 ? raw.slice(0, qpos) : raw;
  const query = qpos >= 0 ? raw.slice(qpos + 1) : '';
  const params = new URLSearchParams(query);
  if (String(password || '').trim()) params.set('password', String(password || '').trim());
  else params.delete('password');
  const merged = params.toString();
  return merged ? `${base}?${merged}` : base;
}
function fillPeerForm(peer) {
  const data = peer || {};
  const auth = splitPeerPassword(data.dsn || '');
  selectedPeerName = String(data.peer || '');
  byId('peername').value = data.peer || '';
  byId('peerdsn').value = auth.dsn || '';
  byId('peerprof').value = data.profile || 'pycluster';
  byId('peerpass').value = '';
  byId('peerpass').placeholder = data.has_password ? 'Saved password; leave blank to keep' : 'Optional peer password';
  byId('peerretry').checked = data.reconnect_enabled !== false;
  const editable = !!data.desired || !data.inbound;
  byId('peerdsn').disabled = !editable;
  byId('peerprof').disabled = !editable;
  byId('peerpass').disabled = !editable;
  byId('peerretry').disabled = !!data.inbound && !data.desired;
  const roleText = data.inbound ? 'Inbound peers connect to us and do not require a DSN transport address or use local retry.' : 'Outbound peers are initiated by this node and can retry automatically.';
  setText('peerRetryHint', roleText + ' Backoff runs from 5s up to 5m.');
  const direction = data.inbound ? 'Inbound' : 'Outbound';
  const connection = data.connected === false ? 'Disconnected' : 'Connected';
  const link = data.link || {};
  const linkHealth = data.connected === false ? 'disconnected' : (link.health || 'connected');
  const transport = String(data.transport || data.profile || '-').trim() || '-';
  const dsnText = String(auth.dsn || data.path_hint || '').trim() || (data.inbound ? 'inbound peer' : '-');
  const retryText = data.inbound ? 'no local retry' : (data.reconnect_enabled === false ? 'manual retry' : 'auto retry');
  const queueText = data.inbound ? 'mail n/a' : `${Number(data.pending_mail || 0)} queued`;
  const lastError = data.last_error ? String(data.last_error) : 'none';
  byId('peerPathStatus').innerHTML = `
    <div class="status-cell"><label>Connection</label><span>${esc(connection)}</span></div>
    <div class="status-cell"><label>Direction</label><span>${esc(direction)}</span></div>
    <div class="status-cell"><label>Family</label><span>${esc(data.profile || '-')}</span></div>
    <div class="status-cell"><label>Transport</label><span>${esc(transport)}</span></div>
    <div class="status-cell"><label>Retry</label><span>${esc(retryText)}</span></div>
    <div class="status-cell"><label>Mail Queue</label><span>${esc(queueText)}</span></div>
    <div class="status-cell"><label>Last Error</label><span>${esc(lastError)}</span></div>
    <div class="status-cell"><label>Link Health</label><span>${esc(linkHealth)}</span></div>
    <div class="status-cell wide"><label>Address</label><span>${esc(dsnText)}</span></div>`;
  setText('peerEditorTitle', selectedPeerName ? `Editing ${selectedPeerName}` : 'Peers and Links');
  setText('peerModalTitle', selectedPeerName ? `Editing ${selectedPeerName}` : 'Peer Details');
  byId('peerDelete').disabled = !selectedPeerName;
  byId('peerSave').title = selectedPeerName ? 'Update peer' : 'Save peer';
  byId('peerSave').setAttribute('aria-label', selectedPeerName ? 'Update peer' : 'Save peer');
}
function clearPeerForm() {
  selectedPeerName = '';
  byId('peer').value = '';
  byId('peername').value = '';
  byId('peerdsn').value = '';
  byId('peerprof').value = 'pycluster';
  byId('peerpass').value = '';
  byId('peerpass').placeholder = 'Optional peer password';
  byId('peerretry').checked = true;
  byId('peerdsn').disabled = false;
  byId('peerprof').disabled = false;
  byId('peerpass').disabled = false;
  byId('peerretry').disabled = false;
  byId('peerPathStatus').innerHTML = '<div class="status-cell wide"><label>Status</label><span>Select a peer to review link status and traffic details.</span></div>';
  setText('peerRetryHint', 'Outbound peers retry with backoff from 5s to 5m. Inbound peers connect to us and do not require a DSN transport address or use local retry.');
  setText('peerEditorTitle', 'Peers and Links');
  setText('peerModalTitle', 'Peer Details');
  byId('peerDelete').disabled = true;
  byId('peerSave').title = 'Save peer';
  byId('peerSave').setAttribute('aria-label', 'Save peer');
}
function openPeerModal() {
  byId('peerModal').classList.remove('hidden');
}
function closePeerModal() {
  byId('peerModal').classList.add('hidden');
}
function bindSelectablePeerRows(body, rows) {
  body.querySelectorAll('tr[data-peer]').forEach((tr) => {
    tr.classList.add('clickable');
    tr.classList.toggle('selected', tr.dataset.peer === selectedPeerName);
    tr.addEventListener('click', () => {
      const row = rows.find((item) => item.peer === tr.dataset.peer);
      fillPeerForm(row || {});
      body.querySelectorAll('tr[data-peer]').forEach((other) => {
        other.classList.toggle('selected', other.dataset.peer === tr.dataset.peer);
      });
      if (row && row.inbound && !row.desired) {
        say(`Loaded ${tr.dataset.peer}. This is a live inbound peer and is read-only here.`);
      } else {
        say('Loaded peer ' + tr.dataset.peer + ' for editing.');
      }
      openPeerModal();
    });
  });
}
function setPeerRows(peers) {
  const body = byId('peerRows');
  if (!Array.isArray(peers) || !peers.length) {
    body.innerHTML = '<tr><td colspan="4">No peers configured.</td></tr>';
    return;
  }
  body.innerHTML = peers.map((peer) => {
    const direction = peer.inbound ? 'Inbound' : 'Outbound';
    const status = peer.connected === false ? 'Disconnected' : 'Connected';
    const transport = String(peer.transport || '').trim();
    const reconnect = peer.inbound ? 'no local retry' : (peer.reconnect_enabled ? 'auto retry' : 'manual retry');
    const retry = peer.inbound ? 'n/a' : (peer.next_retry_epoch ? `next ${fmtEpoch(peer.next_retry_epoch)}` : 'ready');
    const queue = peer.inbound ? 'mail n/a' : `mail ${esc(String(peer.pending_mail || 0))} queued`;
    let err = '';
    if (peer.last_error) {
      let errText = String(peer.last_error);
      if (errText.startsWith('unsupported transport scheme: ')) {
        errText = `Unsupported peer address format. Use pycluster://host:7300?login=LOCALCALL&client=PEERCALL, dxspider://host:7300?login=LOCALCALL&client=PEERCALL, or tcp://host:7300.`;
      } else if (errText === 'dxspider dsn requires ?login=CALL' || errText === 'pycluster dsn requires ?login=CALL') {
        errText = 'This transport requires a login callsign, for example ?login=LOCALNODE-1.';
      } else if (errText === 'dxspider dsn requires ?client=PEERCALL' || errText === 'pycluster dsn requires ?client=PEERCALL') {
        errText = 'This transport requires the remote node callsign, for example ?client=PEERNODE-1.';
      }
      err = `<div class="mini">${esc(errText)}</div>`;
    }
    const observedFamily = String((peer.proto && peer.proto.pc18_family) || '').trim().toLowerCase();
    const normalizedProfile = observedFamily || String(peer.profile || 'dxspider').trim().toLowerCase();
    const normalizedTransport = transport.toLowerCase();
    const transportMeta = transport && normalizedTransport !== normalizedProfile ? ` • ${esc(transport)}` : '';
    const familyMeta = `<div class="mini"><strong>${esc(normalizedProfile)}</strong>${transportMeta}</div>`;
    const rxTime = peer.last_rx_epoch ? fmtEpoch(peer.last_rx_epoch) : 'none';
    const txTime = peer.last_tx_epoch ? fmtEpoch(peer.last_tx_epoch) : 'none';
    const connectionMeta = peer.connected === false
      ? (peer.inbound ? 'waiting for remote node' : `${reconnect} • ${retry}`)
      : `${direction} • ${peer.desired ? 'configured' : 'observed'}`;
    return `<tr data-peer="${esc(peer.peer || '')}">
      <td><strong>${esc(peer.peer || '')}</strong>${familyMeta}</td>
      <td>${healthBadge(status)}<div class="mini">${esc(connectionMeta)}</div>${err}</td>
      <td><div class="mini">RX ${esc(rxTime)}</div><div class="mini">TX ${esc(txTime)}</div></td>
      <td><div class="mini">${queue}</div><div class="mini">${esc(reconnect)} • ${esc(retry)}</div></td>
    </tr>`;
  }).join('');
  bindSelectablePeerRows(body, peers);
  labelTableCells(body);
}
function labelTableCells(body) {
  const labels = Array.from(body.closest('table').querySelectorAll('thead th'), (cell) => cell.textContent);
  body.querySelectorAll('tr').forEach((row) => Array.from(row.cells).forEach((cell, index) => {
    if (!cell.hasAttribute('colspan')) {
      cell.dataset.label = labels[index] || '';
      const value = document.createElement('div');
      while (cell.firstChild) value.appendChild(cell.firstChild);
      cell.appendChild(value);
    }
  }));
}
function setProtoPeerRows(peers) {
  const body = byId('protoPeerRows');
  if (!body) return;
  if (!Array.isArray(peers) || !peers.length) {
    body.innerHTML = '<tr><td colspan="5">No peer state is available.</td></tr>';
    return;
  }
  body.innerHTML = peers.map((row) => {
    const proto = row.proto || {};
    const link = row.link || {};
    const pc18 = String(proto.pc18_summary || proto.pc18_software || '').trim();
    const py = proto.py || {};
    const pcRx = Object.fromEntries(Object.entries(row.rx_by_type || {}).filter(([type]) => /^PC[0-9]+$/.test(type)));
    const pcTx = Object.fromEntries(Object.entries(row.tx_by_type || {}).filter(([type]) => /^PC[0-9]+$/.test(type)));
    const pyWarning = py.identity_warning || py.capability_warning || py.handshake_error || '';
    const conformance = py.conformance || {};
    const pyRx = Object.entries(row.rx_bytes_by_type || {}).filter(([type]) => String(type).startsWith('PY')).reduce((sum, [, value]) => sum + Number(value || 0), 0);
    const pyTx = Object.entries(row.tx_bytes_by_type || {}).filter(([type]) => String(type).startsWith('PY')).reduce((sum, [, value]) => sum + Number(value || 0), 0);
    const pyRxFrames = Object.entries(row.rx_by_type || {}).filter(([type]) => String(type).startsWith('PY')).reduce((sum, [, value]) => sum + Number(value || 0), 0);
    const pyTxFrames = Object.entries(row.tx_by_type || {}).filter(([type]) => String(type).startsWith('PY')).reduce((sum, [, value]) => sum + Number(value || 0), 0);
    const pyLabels = {
      offline:'Disconnected', disabled:'Disabled locally', ineligible:'Not identified as pyCluster',
      failed:'Invalid PY00 response', 'no-response':'PY00 sent; no response', pending:'Negotiation pending',
      compatible:'Negotiated (compatibility mode)', partial:'Negotiated; awaiting NODEINFO', pass:'Negotiated'
    };
    const pyState = pyLabels[String(conformance.verdict || '')] || 'No PY state reported';
    const pyTraffic = py.identified || pyRx || pyTx
      ? `<div class="mini">RX ${esc(String(pyRxFrames))} / ${esc(fmtBytes(pyRx))} • TX ${esc(String(pyTxFrames))} / ${esc(fmtBytes(pyTx))} • rejected ${esc(String(conformance.rejection_total || 0))}</div>`
      : '';
    const linkText = link.summary || (row.connected ? 'connected' : 'down');
    const lastPc = row.last_pc_type || proto.last_pc_type || '-';
    return `<tr>
      <td><strong>${esc(row.peer || '')}</strong></td>
      <td>${healthBadge(row.connected === false ? 'disconnected' : (link.health || 'connected'))}<div class="mini">${esc(linkText)}</div></td>
      <td><strong>Last ${esc(lastPc)}</strong><div class="mini">${esc(pc18 || 'No PC18 version advertised')}</div><div class="mini">RX ${esc(summarizeTypes(pcRx))}</div><div class="mini">TX ${esc(summarizeTypes(pcTx))}</div></td>
      <td><strong>${esc(pyState)}</strong><div class="mini">${esc(conformance.reason || 'No negotiation evidence recorded.')}</div>${pyTraffic}${pyWarning ? `<div class="mini warntext">${esc(pyWarning)}</div>` : ''}</td>
      <td><strong>RX</strong> ${esc(fmtEpoch(row.last_rx_epoch || 0))}<div class="mini"><strong>TX</strong> ${esc(fmtEpoch(row.last_tx_epoch || 0))}</div></td>
    </tr>`;
  }).join('');
  labelTableCells(body);
}
async function loadPeerRows() {
  const peers = await j('/api/peers');
  setPeerRows(peers);
  setProtoPeerRows(peers);
}
let knownNodePayload = {};
let knownNodePeers = [];
let knownNodeCatalog = [];
let knownNodePage = 0;
let selectedKnownNode = '';
const LEGACY_NODE_FAMILIES = new Set(['dxspider', 'arcluster', 'clx', 'dxnet']);
const LEGACY_FAMILY_LABELS = {dxspider:'DXSpider', arcluster:'AR-Cluster', clx:'CLX', dxnet:'DX-NET'};
function familyLabel(family) {
  return LEGACY_FAMILY_LABELS[String(family || '').toLowerCase()] || 'Unknown software';
}
function setKnownNodeRows(payload, peers) {
  knownNodePayload = payload || {};
  knownNodePeers = Array.isArray(peers) ? peers : [];
  const body = byId('knownNodeRows');
  if (!body) return;
  const peerRows = Array.isArray(peers) ? peers : [];
  const rows = (Array.isArray(payload && payload.nodes) ? payload.nodes : []).map((row) => ({...row}));
  const peerMap = new Map(peerRows.map((peer) => [String(peer.peer || '').toUpperCase(), peer]));
  const knownCalls = new Set(rows.map((row) => String(row.node_call || '').toUpperCase()).filter(Boolean));
  peerRows.forEach((peer) => {
    const call = String(peer && peer.peer || '').toUpperCase();
    const proto = peer && peer.proto ? peer.proto : {};
    const peerPy = proto.py || {};
    const nodeInfo = peerPy.node_info || {};
    const pc18Family = String(proto.pc18_family || '').toLowerCase();
    const positivelyIdentified = peerPy.identified === true || pc18Family === 'pycluster' || !!peerPy.node;
    if (!call || !positivelyIdentified || knownCalls.has(call)) return;
    const protocolVersion = String(peerPy.protocol_version || '');
    rows.push({
      node_call:call,
      node_id:String(nodeInfo.node_id || ''),
      confidence:'identified',
      software_version:String(nodeInfo.software_version || peerPy.software_version || proto.pc18_summary || proto.pc18_software || ''),
      protocol_version:protocolVersion,
      public_web_url:String(nodeInfo.public_web_url || ''),
      locator:String(nodeInfo.locator || ''),
      qth:String(nodeInfo.qth || ''),
      services:Array.isArray(nodeInfo.services) ? nodeInfo.services : [],
      source_node:call,
      learned_from:call,
      hop_count:0,
      last_seen:Number(proto.last_epoch || peer.last_rx_epoch || peer.connected_epoch || 0),
      expires_at:Number(nodeInfo.expires_epoch || 0),
      discovery_state:peerPy.negotiation_state === 'local_disabled'
        ? 'PC18 identified; PY disabled locally'
        : peerPy.negotiation_state === 'invalid_response'
          ? String(peerPy.handshake_error || '').startsWith('unsupported_protocol_v')
            ? `Incompatible ${String(peerPy.handshake_error).replace('unsupported_protocol_v', 'PY v')} response; PC fallback active`
            : `Invalid PY00 received: ${String(peerPy.handshake_error || 'invalid response')}`
          : peerPy.negotiation_state === 'hello_sent'
            ? peer.connected
              ? 'PY00 sent; no compatible response received'
              : 'PY00 sent; peer disconnected before a valid response'
          : peerPy.negotiation_state === 'awaiting_py00'
              ? String(peer.profile || '').toLowerCase() === 'pycluster'
                ? 'PC18 identified; PY00 not sent yet'
                : `PC18 identified; PY00 blocked by ${String(peer.profile || 'unknown')} peer profile`
            : protocolVersion
                ? `PY ${protocolVersion} negotiated; NODEINFO not received`
                : 'PC18 identified; PY00 not sent yet',
    });
    knownCalls.add(call);
  });
  // Non-pyCluster cluster software this node links to directly. These never
  // appear in the PY catalog, which by definition only holds PY-speaking nodes.
  peerRows.forEach((peer) => {
    const call = String(peer && peer.peer || '').toUpperCase();
    if (!call || knownCalls.has(call)) return;
    const proto = peer && peer.proto ? peer.proto : {};
    const family = String(proto.pc18_family || peer.profile || '').toLowerCase();
    if (!LEGACY_NODE_FAMILIES.has(family)) return;
    rows.push({
      node_call:call,
      node_id:'',
      confidence:'legacy',
      software_version:String(proto.pc18_summary || proto.pc18_software || ''),
      protocol_version:'',
      services:[],
      source_node:call,
      learned_from:call,
      hop_count:0,
      legacy_family:family,
      last_seen:Number(proto.last_epoch || peer.last_rx_epoch || peer.connected_epoch || 0),
      expires_at:0,
      discovery_state:`${familyLabel(family)} node linked directly to this node`,
    });
    knownCalls.add(call);
  });
  // Non-pyCluster nodes our pyCluster peers report through PY14 NEIGHBORS. One
  // hop of provenance only: PY14 is never relayed.
  peerRows.forEach((peer) => {
    const reporter = String(peer && peer.peer || '').toUpperCase();
    const peerPy = peer && peer.proto ? (peer.proto.py || {}) : {};
    const neighbors = peerPy.neighbors || {};
    const records = Array.isArray(neighbors.records) ? neighbors.records : [];
    records.forEach((record) => {
      const call = String(record && record.call || '').toUpperCase();
      if (!call || knownCalls.has(call)) return;
      const family = String(record.family || 'unknown').toLowerCase();
      rows.push({
        node_call:call,
        node_id:'',
        confidence:'legacy',
        software_version:String(record.software || ''),
        protocol_version:'',
        services:[],
        source_node:reporter,
        learned_from:reporter,
        hop_count:1,
        legacy_family:family,
        last_seen:Number(neighbors.generated_epoch || 0),
        expires_at:Number(neighbors.expires_epoch || 0),
        discovery_state:`${familyLabel(family)} node reported by ${reporter}${record.state ? ` (${record.state})` : ''}`,
      });
      knownCalls.add(call);
    });
  });
  rows.sort((a, b) => String(a.node_call || '').localeCompare(String(b.node_call || '')));
  knownNodeCatalog = rows;
  const search = byId('knownNodeSearch').value.trim().toLowerCase();
  const matching = rows.filter(row => [row.node_call, row.node_id, row.locator, row.qth, row.legacy_family, row.software_version].some(value => String(value || '').toLowerCase().includes(search)));
  const pageSize = Number(byId('knownNodePageSize').value);
  const pages = Math.max(1, Math.ceil(matching.length / pageSize));
  knownNodePage = Math.max(0, Math.min(knownNodePage, pages - 1));
  setText('knownNodePageInfo', `Page ${knownNodePage + 1} of ${pages} • ${matching.length} nodes`);
  byId('knownNodePrev').disabled = knownNodePage === 0;
  byId('knownNodeNext').disabled = knownNodePage >= pages - 1;
  if (!matching.length) {
    body.innerHTML = '<tr><td colspan="3">No nodes are known yet.</td></tr>';
    return;
  }
  body.innerHTML = matching.slice(knownNodePage * pageSize, (knownNodePage + 1) * pageSize).map((row) => {
    const call = String(row.node_call || '').toUpperCase();
    const confidence = String(row.confidence || 'reported').toLowerCase();
    const directPeer = peerMap.get(call);
    const peerPy = directPeer && directPeer.proto ? (directPeer.proto.py || {}) : {};
    const health = peerPy.health || {};
    const downServices = Object.entries(health.services || {}).filter(([, state]) => state === 'down').map(([name]) => name);
    const healthState = String(health.state || 'unknown');
    const healthLabel = healthState.charAt(0).toUpperCase() + healthState.slice(1) + (downServices.length ? ` (${downServices.join(', ')} down)` : '');
    const rbn = peerPy.rbn_status || {};
    const probe = peerPy.probe || {};
    const sync = peerPy.sync || {};
    const location = [row.locator, row.qth].filter(Boolean).join(' • ') || '-';
    const learned = confidence === 'local'
      ? 'This node'
      : confidence === 'identified'
        ? `${directPeer && directPeer.connected ? 'Connected direct peer' : 'Direct peer'} • PC18 identified`
        : confidence === 'legacy'
          ? Number(row.hop_count || 0) === 0
            ? `${directPeer && directPeer.connected ? 'Connected direct link' : 'Direct link'} • not a PY node`
            : `${row.learned_from || '-'} reports a direct link • not a PY node`
          : `${row.learned_from || row.source_node || '-'} • ${Number(row.hop_count || 0)} hop${Number(row.hop_count || 0) === 1 ? '' : 's'}`;
    const services = Array.isArray(row.services) ? row.services.join(', ') : '-';
    const serviceMeta = row.discovery_state
      ? `<div class="mini">${esc(row.discovery_state)}</div>`
      : directPeer
        ? `<div class="mini"><strong>Health</strong> ${esc(healthLabel)} • RBN ${esc(rbn.state || 'unknown')} • sync ${esc(sync.state || 'pending')} • RTT ${probe.state === 'responsive' ? esc(String(probe.rtt_ms || 0)) + ' ms' : esc(probe.state || 'pending')}</div>`
      : '';
    const rawPublicUrl = String(row.public_web_url || '').trim();
    // Peer-advertised; only ever render it as a link when it is plainly http(s).
    const publicUrlLower = rawPublicUrl.toLowerCase();
    const publicUrl = (publicUrlLower.startsWith('http://') || publicUrlLower.startsWith('https://')) ? rawPublicUrl : '';
    const callText = publicUrl
      ? `<a href="${esc(publicUrl)}" target="_blank" rel="noopener noreferrer"><strong>${esc(call)}</strong></a>`
      : `<strong>${esc(call)}</strong>`;
    return `<tr>
      <td data-label="Node">${callText}<div class="mini">${esc(String(row.node_id || ''))}</div><div class="mini"><strong>Location</strong> ${esc(location)}</div></td>
      <td data-label="Path &amp; Services">${esc(learned)}<div class="mini">${row.node_id ? `<button class="secondary py-route-detail" type="button" data-call="${esc(call)}" title="Inspect retained topology routes">${esc(String(row.route_count || 1))} route${Number(row.route_count || 1) === 1 ? '' : 's'}</button>` : 'No retained routes'}${(row.one_sided_peers || []).length ? ` • one-sided: ${esc(row.one_sided_peers.join(', '))}` : ''}${(row.unknown_peers || []).length ? ` • unknown: ${esc(row.unknown_peers.join(', '))}` : ''}</div><div class="mini"><strong>Services</strong> ${esc(services)}</div>${serviceMeta}</td>
      <td data-label="Last Seen">${esc(fmtEpoch(row.last_seen || 0))}<div class="mini">${row.expires_at ? `Expires ${esc(fmtEpoch(row.expires_at))}` : confidence === 'identified' ? 'No NODEINFO lease' : 'No expiry reported'}</div><div class="known-node-versions"><span class="tag" data-confidence="${esc(confidence)}">${esc(confidence)}</span> <span class="tag">${row.protocol_version ? `PY ${esc(row.protocol_version)}` : confidence === 'identified' ? 'PY not negotiated' : confidence === 'legacy' ? esc(familyLabel(row.legacy_family)) : 'PY -'}</span> <span class="tag">${esc(row.software_version || '-')}</span></div></td>
    </tr>`;
  }).join('');
  body.querySelectorAll('.py-route-detail').forEach((button) => {
    button.addEventListener('click', () => openPyRouteModal(button.dataset.call || ''));
  });
}
async function openPyRouteModal(call) {
  const nodeCall = String(call || '').trim().toUpperCase();
  if (!nodeCall) return;
  selectedKnownNode = nodeCall;
  const node = knownNodeCatalog.find(row => String(row.node_call || '').toUpperCase() === nodeCall);
  byId('knownNodeAddPeer').disabled = !node || node.confidence === 'local';
  setText('knownNodeAddPeer', knownNodePeers.some(peer => String(peer.peer || '').toUpperCase() === nodeCall) ? 'Edit Peer...' : 'Add Peer...');
  setText('pyRouteTitle', `Topology Routes • ${nodeCall}`);
  setText('pyRouteSummary', 'Loading retained routes...');
  byId('pyRouteRows').innerHTML = '<tr><td colspan="7">Loading...</td></tr>';
  byId('pyRouteModal').classList.remove('hidden');
  try {
    const payload = await j('/api/py-nodes/routes?call=' + encodeURIComponent(nodeCall));
    const routes = Array.isArray(payload.routes) ? payload.routes : [];
    setText('pyRouteSummary', `${routes.length} live route${routes.length === 1 ? '' : 's'} retained. The selected route is used for topology reporting.`);
    byId('pyRouteRows').innerHTML = routes.length ? routes.map((route) => `<tr>
      <td><span class="${route.selected ? 'health ok' : 'tag'}">${route.selected ? 'Selected' : 'Alternate'}</span></td>
      <td>${esc(route.learned_from || '-')}<div class="mini">Source ${esc(route.source_node || '-')}</div></td>
      <td>${esc(route.confidence || '-')}</td><td>${esc(String(route.hop_count ?? '-'))}</td>
      <td>${esc(String(route.sequence || '-'))}</td><td>${esc(fmtEpoch(route.last_seen || 0))}</td>
      <td>${esc(fmtEpoch(route.expires_at || 0))}</td>
    </tr>`).join('') : '<tr><td colspan="7">No live retained routes.</td></tr>';
  } catch (err) {
    setText('pyRouteSummary', 'Unable to load topology routes: ' + errText(err));
    byId('pyRouteRows').innerHTML = '<tr><td colspan="7">Route details unavailable.</td></tr>';
  }
}
function localDateTimeValue(epoch) {
  const date = new Date(Number(epoch || 0) * 1000);
  if (!Number.isFinite(date.getTime()) || Number(epoch || 0) <= 0) return '';
  const shifted = new Date(date.getTime() - date.getTimezoneOffset() * 60000);
  return shifted.toISOString().slice(0, 16);
}
function fillPyNotice(data) {
  const row = data || {};
  byId('pyNoticeShare').checked = !!row.share_notices;
  byId('pyNoticeSeverity').value = row.severity || 'normal';
  byId('pyNoticeMessage').value = row.message || '';
  byId('pyNoticeExpires').value = localDateTimeValue(row.expires_epoch || 0);
  const active = !!row.active;
  byId('pyNoticeStatus').innerHTML = `<div class="status-cell wide"><label>Status</label><span>${active
    ? `${esc(row.severity || 'normal')} notice active until ${esc(fmtEpoch(row.expires_epoch || 0))}`
    : 'No active network notice.'}</span></div>`;
}
function fillPySharing(data) {
  const row = data || {};
  const fields = {
    pyEnabled:'enabled', pyShareNodeInfo:'share_node_info', pyShareTopology:'share_topology',
    pyShareHealth:'share_health', pyShareDatasets:'share_datasets', pyShareRbn:'share_rbn_status',
    pySharePolicy:'share_policy', pyShareClock:'share_clock', pyShareNeighbors:'share_neighbors', pyShareSecurity:'share_security_advisories',
    pySharePublicUrl:'share_public_web_url', pyShareLocator:'share_locator', pyShareQth:'share_qth',
    pyShareContact:'share_sysop_contact',
  };
  Object.entries(fields).forEach(([id, key]) => { if (byId(id)) byId(id).checked = !!row[key]; });
  byId('pyPublicUrl').value = row.public_web_url || '';
  const preview = row.preview || {};
  const values = [
    preview.public_web_url ? `URL ${preview.public_web_url}` : '',
    preview.locator ? `Locator ${preview.locator}` : '',
    preview.qth ? `QTH ${preview.qth}` : '',
    preview.sysop_contact ? `Contact ${preview.sysop_contact}` : '',
  ].filter(Boolean);
  byId('pySharingPreview').innerHTML = `<div class="status-cell wide"><label>Shared Metadata Preview</label><span>${esc(values.join(' • ') || 'Identity and software version only.')}</span></div>`;
  byId('pyNoticeShare').checked = !!row.share_notices;
}
async function reloadKnownNodes() {
  const [nodes, peers] = await Promise.all([j('/api/py-nodes'), j('/api/peers')]);
  setKnownNodeRows(nodes, peers);
}
function setSpotRows(spots) {
  const body = byId('spotRows');
  if (!Array.isArray(spots) || !spots.length) {
    body.innerHTML = '<tr><td colspan="7">No spots match this source filter.</td></tr>';
    return;
  }
  const reviewText = (review) => {
    if (!review || !review.suspicious) return '';
    const reasons = Array.isArray(review.reasons) ? review.reasons.join(', ') : 'needs review';
    return ` <span class="tag warn" title="${esc(reasons)}">Review</span>`;
  };
  body.innerHTML = spots.map((spot) => `<tr>
    <td><span class="tag ${spot.is_rbn ? 'info' : ''}">${spot.is_rbn ? 'RBN' : 'Cluster'}</span></td>
    <td>${esc(Number(spot.freq_khz || 0).toFixed(1))}</td>
    <td><strong>${esc(spot.dx_call || '')}</strong>${reviewText(spot.dx_review)}</td>
    <td>${esc(fmtEpoch(spot.epoch))}</td>
    <td>${esc(spot.spotter || '')}${reviewText(spot.spotter_review)}</td>
    <td>${esc(spot.info || '')}</td>
    <td>${esc(spot.source_node || '-')}</td>
  </tr>`).join('');
}
function setAuditRows(rows) {
  const body = byId('auditRows');
  if (!Array.isArray(rows) || !rows.length) {
    body.innerHTML = '<tr><td colspan="3">No recent audit activity.</td></tr>';
    return;
  }
  body.innerHTML = rows.map((row) => `<tr>
    <td>${esc(fmtEpoch(row.epoch))}</td>
    <td><span class="tag">${esc(row.category || '')}</span></td>
    <td>${esc(row.text || '')}</td>
  </tr>`).join('');
}
function prettyAuthChannel(channel) {
  const key = String(channel || '').toLowerCase();
  if (key === 'sysop-web') return 'Operator Console';
  if (key === 'public-web') return 'Public Web';
  if (key === 'telnet') return 'Telnet';
  return channel || '-';
}
function prettyAuthReason(reason) {
  const key = String(reason || '').toLowerCase();
  if (key === 'bad_password') return 'Bad password';
  if (key === 'invalid_credentials') return 'Invalid credentials';
  if (key === 'invalid_callsign') return 'Invalid callsign';
  if (key === 'blocked_login') return 'Blocked login';
  if (key === 'web_login_not_allowed') return 'Web login not allowed';
  if (key === 'telnet_login_not_allowed') return 'Telnet login not allowed';
  if (key === 'registration_request_required') return 'Registration request required';
  if (key === 'valid_email_required') return 'Valid email required';
  return reason || '-';
}
function setAuthFailRows(rows) {
  const body = byId('authFailRows');
  if (!Array.isArray(rows) || !rows.length) {
    body.innerHTML = '<tr><td colspan="5">No recent auth failures recorded.</td></tr>';
    return;
  }
  body.innerHTML = rows.map((row) => `<tr>
    <td>${esc(row.when || '-')}</td>
    <td><span class="tag">${esc(prettyAuthChannel(row.channel || ''))}</span></td>
    <td>${esc(row.ip || '-')}</td>
    <td>${esc(row.call || '-')}</td>
    <td>${esc(prettyAuthReason(row.reason || '-'))}</td>
  </tr>`).join('');
}
function setLoginRows(rows) {
  const body = byId('loginRows');
  if (!Array.isArray(rows) || !rows.length) {
    body.innerHTML = '<tr><td colspan="5">No recent logins recorded.</td></tr>';
    return;
  }
  body.innerHTML = rows.map((row) => `<tr>
    <td>${esc(fmtEpoch(row.when_epoch || 0))}</td>
    <td><strong>${esc(row.call || '-')}</strong></td>
    <td>${esc(row.name || '-')}</td>
    <td><span class="tag">${esc(row.role || 'standard user')}</span></td>
    <td>${esc(row.path || '-')}</td>
  </tr>`).join('');
}
function setBanRows(rows) {
  const body = byId('banRows');
  if (!Array.isArray(rows) || !rows.length) {
    body.innerHTML = '<tr><td colspan="2">No current fail2ban bans.</td></tr>';
    return;
  }
  body.innerHTML = rows.map((row) => `<tr>
    <td><span class="tag">${esc(row.jail || '-')}</span></td>
    <td>${esc(row.ip || '-')}</td>
  </tr>`).join('');
}
async function reloadAudit() {
  const category = byId('auditCategory')?.value || '';
  const path = '/api/audit?limit=' + byId('telemetryLimit').value + (category ? '&category=' + encodeURIComponent(category) : '');
  const rows = await j(path);
  setAuditRows(rows);
}
function setProtoAlertRows(rows) {
  const body = byId('protoAlertRows');
  if (!Array.isArray(rows) || !rows.length) {
    body.innerHTML = '<tr><td colspan="5">No active protocol alerts.</td></tr>';
    return;
  }
  body.innerHTML = rows.map((row) => {
    let status = 'Active';
    if (row.suppressed || String(row.health || '').toLowerCase() === 'acked') {
      status = row.ack_epoch ? `Acknowledged at ${fmtEpoch(row.ack_epoch)}` : 'Acknowledged';
    } else if (row.last_pc_type) {
      status = `Last ${row.last_pc_type}`;
    }
    return `<tr>
      <td><strong>${esc(String(row.peer || '').toUpperCase())}</strong></td>
      <td>${healthBadge(row.health)}</td>
      <td>${row.age_min >= 0 ? esc(row.age_min + 'm') : '-'}</td>
      <td>${esc(row.flap_score || 0)}</td>
      <td>${esc(status)}</td>
    </tr>`;
  }).join('');
}
function setProtoSummary(summary) {
  const data = summary || {};
  setText('protoPeers', String(data.peers ?? '-'));
  setText('protoKnown', `Known: ${Number(data.known || 0)}`);
  setText('protoOk', String(data.ok ?? 0));
  setText('protoUnknown', `Unknown: ${Number(data.unknown || 0)}`);
  setText(
    'protoAlertSummary',
    `${Number(data.degraded || 0)} degraded, ${Number(data.flapping || 0)} flapping, ${Number(data.stale || 0)} stale`
  );
  setText(
    'protoLatestEvent',
    data.latest_history_epoch ? `Latest event: ${fmtEpoch(data.latest_history_epoch)}` : 'Latest event: none recorded'
  );
  setText('protoHistoryEvents', String(data.history_events ?? 0));
  setText('protoHistoryPeers', `Peers with history: ${Number(data.history_peers || 0)}`);
}
function setHistRows(rows) {
  protocolHistoryRows = Array.isArray(rows) ? rows : [];
  renderHistoryRows();
}
function historyFamily(row) {
  const key = String((row && row.key) || '').toLowerCase();
  if (key.startsWith('py_') || key.startsWith('py.') || key.includes('.py_')) return 'py';
  if (key.startsWith('pc') || key.includes('.pc')) return 'pc';
  return 'other';
}
function renderHistoryRows() {
  const body = byId('histRows');
  const matchingRows = protocolHistoryFamily === 'all'
    ? protocolHistoryRows
    : protocolHistoryRows.filter((row) => historyFamily(row) === protocolHistoryFamily);
  const rows = matchingRows.slice(0, protocolHistoryLimit);
  if (!rows.length) {
    body.innerHTML = `<tr><td colspan="5">No ${esc(protocolHistoryFamily === 'all' ? 'protocol' : protocolHistoryFamily.toUpperCase())} history for this filter.</td></tr>`;
    return;
  }
  body.innerHTML = rows.map((row) => `<tr>
    <td><strong>${esc(String(row.peer || '').toUpperCase())}</strong></td>
    <td>${esc(fmtEpoch(row.epoch))}</td>
    <td>${esc(row.key || '')}</td>
    <td>${esc(String(row.from || ''))}</td>
    <td>${esc(String(row.to || ''))}</td>
  </tr>`).join('');
  labelTableCells(body);
}
async function setProtocolHistoryFamily(family) {
  protocolHistoryFamily = ['py','pc','all'].includes(family) ? family : 'py';
  document.querySelectorAll('[data-history-family]').forEach((button) => {
    button.classList.toggle('active', button.dataset.historyFamily === protocolHistoryFamily);
  });
  byId('histRows').innerHTML = '<tr><td colspan="5">Loading history...</td></tr>';
  try {
    const selectedFamily = protocolHistoryFamily;
    const rows = await j(protocolHistoryUrl());
    if (selectedFamily === protocolHistoryFamily) setHistRows(rows);
  } catch (err) {
    say('Loading protocol history failed: ' + errText(err), false);
  }
}
function protocolHistoryUrl() {
  const params = new URLSearchParams({family: protocolHistoryFamily, limit: String(protocolHistoryLimit)});
  const peer = byId('peer').value.trim();
  if (peer) params.set('peer', peer);
  return '/api/proto/history?' + params.toString();
}
function setPolicyDropRows(rows) {
  const body = byId('policyDropRows');
  if (!Array.isArray(rows) || !rows.length) {
    body.innerHTML = '<tr><td colspan="4">No policy drops for this filter.</td></tr>';
    return;
  }
  body.innerHTML = rows.map((row) => {
    const reasons = row && row.reasons && typeof row.reasons === 'object'
      ? Object.entries(row.reasons).map(([k, v]) => `${k}: ${v}`).join(', ')
      : '';
    return `<tr>
      <td><strong>${esc(String(row.peer || '').toUpperCase())}</strong></td>
      <td>${esc(String(row.total ?? 0))}</td>
      <td>${esc(String(row.loop_total ?? 0))}</td>
      <td>${esc(reasons || 'none recorded')}</td>
    </tr>`;
  }).join('');
}
function renderPostingAccessMatrix(access, fallback='-') {
  const caps = [
    ['spots', 'Spots'],
    ['rbn', 'RBN'],
    ['chat', 'Chat'],
    ['announce', 'Annc'],
    ['wx', 'WX'],
    ['wcy', 'WCY'],
    ['wwv', 'WWV'],
  ];
  const channels = [
    ['telnet', 'Telnet'],
    ['web', 'Web'],
  ];
  if (!access || typeof access !== 'object') return `<span>${esc(fallback || '-')}</span>`;
  const head = `<div class="access-head">Channel</div>${caps.map(([, label]) => `<div class="access-head">${esc(label)}</div>`).join('')}`;
  const rows = channels.map(([channel, label]) => {
    const row = access[channel] || {};
    return `<div class="access-rowhead">${esc(label)}</div>${caps.map(([cap]) => {
      const on = !!row[cap];
      return `<div class="access-state ${on ? 'on' : 'off'}" title="${esc(label)} ${esc(cap.toUpperCase())} ${on ? 'allowed' : 'blocked'}">${on ? 'Yes' : 'No'}</div>`;
    }).join('')}`;
  }).join('');
  return `<div class="access-summary-grid">${head}${rows}</div>`;
}
function fillUserForm(row) {
  const data = row || {};
  selectedUserCall = String(data.call || '').toUpperCase();
  byId('user_call').value = data.call || '';
  const nodeFamily = String(data.node_family || '').toLowerCase();
  byId('user_node_family').value = nodeFamily || (String(data.privilege || '').toLowerCase() === 'sysop' ? 'sysop' : '');
  byId('user_name').value = data.display_name || '';
  byId('user_qth').value = data.qth || '';
  byId('user_email').value = data.email || '';
  byId('user_home_node').value = data.home_node || '';
  byId('user_grid').value = data.qra || '';
  byId('user_block_reason').value = data.user_note || data.blocked_reason || '';
  byId('user_mfa_email_otp').value = data.mfa_email_otp || 'default';
  byId('user_password').value = '';
  const inboxStates = Object.entries(data.mail_inbox_states || {}).map(([k, v]) => `${k}=${v}`).join(', ') || 'none';
  const outboxStates = Object.entries(data.mail_outbox_states || {}).map(([k, v]) => `${k}=${v}`).join(', ') || 'none';
  let mailStatus = `Inbox ${Number(data.mail_inbox_total || 0)} total, ${Number(data.mail_inbox_unread || 0)} unread`;
  mailStatus += ` • inbox states: ${inboxStates}`;
  mailStatus += ` • outbox states: ${outboxStates}`;
  if (Number(data.mail_outbox_pending || 0) > 0) mailStatus += ` • pending routes: ${Number(data.mail_outbox_pending || 0)}`;
  if (Number(data.mail_outbox_issues || 0) > 0) mailStatus += ` • delivery issues: ${Number(data.mail_outbox_issues || 0)}`;
  if (data.mail_last_error) mailStatus += ` • last error: ${data.mail_last_error}`;
  const mfaMethods = Array.isArray(data.mfa_methods) && data.mfa_methods.length ? data.mfa_methods.join(', ') : 'none';
  let mfaStatus = `MFA ${data.mfa_enabled ? 'enabled' : 'disabled'} • methods: ${mfaMethods}`;
  mfaStatus += ` • policy: ${data.mfa_policy || 'not required by node policy'}`;
  if (data.mfa_email_otp) mfaStatus += ` • email override: ${data.mfa_email_otp}`;
  let regStatus = `Principal ${data.principal_call || data.call || '-'}`;
  regStatus += ` • state: ${data.registration_state || 'pending'}`;
  regStatus += ` • email verified: ${data.email_verified ? 'yes' : 'no'}`;
  if (data.email_verified_epoch) regStatus += ` • verified: ${fmtEpoch(data.email_verified_epoch)}`;
  regStatus += ` • grace logins remaining: ${Number(data.grace_logins_remaining || 0)}`;
  if (data.registration_locked) regStatus += ' • account locked';
  const lastLogin = data.last_login_epoch ? fmtEpoch(data.last_login_epoch) : '-';
  const lastPath = data.last_login_peer || '-';
  const inboxSummary = `${Number(data.mail_inbox_unread || 0)}/${Number(data.mail_inbox_total || 0)} unread/total`;
  const outboxSummary = `${Number(data.mail_outbox_pending || 0)}/${Number(data.mail_outbox_total || 0)} pending/total`;
  byId('userPathStatus').innerHTML = `
    <div class="status-cell"><label>Online</label><span>${esc(data.online_status || 'Offline')}</span></div>
    <div class="status-cell"><label>Last Login</label><span>${esc(lastLogin)}</span></div>
    <div class="status-cell"><label>Last Path</label><span>${esc(lastPath)}</span></div>
    <div class="status-cell"><label>Inbox</label><span>${esc(inboxSummary)}</span></div>
    <div class="status-cell"><label>Outbox</label><span>${esc(outboxSummary)}</span></div>
    <div class="status-cell"><label>Login Access</label><span>${esc(data.access_login_summary || '-')}</span></div>
    <div class="status-cell wide"><label>Posting Access</label>${renderPostingAccessMatrix(data.access, data.access_post_summary || '-')}</div>
    <div class="status-cell wide"><label>MFA</label><span>${esc(mfaStatus)}</span></div>
    <div class="status-cell wide"><label>Registration</label><span>${esc(regStatus)}</span></div>`;
  applyClusterEditorRules();
  setText('userEditorTitle', selectedUserCall ? `Editing ${selectedUserCall}` : 'User Details');
  setText('registrationSelectionHint', selectedUserCall ? `Selected user: ${selectedUserCall}. Pending requests stay here while the editor remains in the modal.` : 'Approve requests here, or select an existing user from the other tabs to edit details.');
  const saveLabel = selectedUserCall ? 'Update user' : 'Save user';
  byId('saveUser').title = saveLabel;
  byId('saveUser').setAttribute('aria-label', saveLabel);
  byId('deleteUser').disabled = !selectedUserCall;
}
function clearUserForm(defaultCall='') {
  selectedUserCall = '';
  byId('user_call').value = defaultCall || '';
  byId('user_name').value = '';
  byId('user_qth').value = '';
  byId('user_email').value = '';
  byId('user_home_node').value = '';
  byId('user_grid').value = '';
  byId('user_block_reason').value = '';
  byId('user_node_family').value = '';
  byId('user_mfa_email_otp').value = 'default';
  byId('user_password').value = '';
  byId('userPathStatus').innerHTML = '<div class="status-cell wide"><label>Status</label><span>Last login and path for the selected user will appear here.</span></div>';
  setText('registrationSelectionHint', 'Approve requests here, or select an existing user from the other tabs to edit details on the right.');
  setText('userEditorTitle', 'User Details');
  byId('saveUser').title = 'Save user';
  byId('saveUser').setAttribute('aria-label', 'Save user');
  byId('deleteUser').disabled = true;
  applyClusterEditorRules();
}
function applyClusterEditorRules() {
  const userType = byId('user_node_family').value.trim();
  const isCluster = !!userType && userType !== 'sysop';
  byId('user_mfa_email_otp').disabled = isCluster;
  byId('resetUserMfa').disabled = isCluster;
  byId('sendMfaTest').disabled = isCluster;
  byId('enrollTotp').disabled = isCluster;
  if (isCluster) {
    byId('user_mfa_email_otp').value = 'off';
  }
}
function openUserModal() {
  byId('userModal').classList.remove('hidden');
}
function closeUserModal() {
  byId('userModal').classList.add('hidden');
}
function bindSelectableRows(body, rows) {
  body.querySelectorAll('tr[data-call]').forEach((tr) => {
    tr.classList.add('clickable');
    tr.classList.toggle('selected', tr.dataset.call === selectedUserCall);
    tr.addEventListener('click', () => {
      const row = rows.find((item) => item.call === tr.dataset.call);
      fillUserForm(row || {});
      openUserModal();
      body.querySelectorAll('tr[data-call]').forEach((other) => {
        other.classList.toggle('selected', other.dataset.call === tr.dataset.call);
      });
      say('Opened user ' + tr.dataset.call + ' for editing.');
    });
  });
}
function mark(enabled, onTitle, offTitle) {
  return enabled
    ? `<span class="presence on" title="${esc(onTitle || 'Allowed')}">✓</span>`
    : `<span class="presence off" title="${esc(offTitle || 'Disabled')}">✗</span>`;
}
function fillerRows(count, columns) {
  const rows = [];
  const cols = Math.max(1, Number(columns || 1));
  for (let i = 0; i < count; i += 1) {
    rows.push('<tr class="filler">' + Array.from({length: cols}, () => '<td>&nbsp;</td>').join('') + '</tr>');
  }
  return rows;
}
function fmtAgeEpoch(epoch) {
  if (!epoch) return '—';
  const now = Math.floor(Date.now() / 1000);
  const age = Math.max(0, now - Number(epoch || 0));
  if (age < 60) return 'now';
  const mins = Math.floor(age / 60);
  if (mins < 60) return `${mins}m ago`;
  const hours = Math.floor(mins / 60);
  if (hours < 48) return `${hours}h ago`;
  const days = Math.floor(hours / 24);
  return `${days}d ago`;
}
function seenText(active, lastEpoch, activeTitle, inactiveTitle) {
  return active
    ? `<span class="presence now" title="${esc(activeTitle || 'Active now')}">now</span>`
    : (lastEpoch
      ? `<span class="presence idle" title="${esc(inactiveTitle || 'Last seen')}">${esc(fmtAgeEpoch(lastEpoch))}</span>`
      : `<span class="subtle" title="${esc(inactiveTitle || 'No current session')}">—</span>`);
}
function dxPostingEnabled(access) {
  const channels = ['telnet','web'];
  const caps = ['spots','announce'];
  return channels.some((channel) => caps.some((cap) => !!(((access || {})[channel] || {})[cap])));
}
function rbnAccessEnabled(access) {
  return ['telnet','web'].some((channel) => !!(((access || {})[channel] || {})['rbn']));
}
function bulletinPostingEnabled(access) {
  const channels = ['telnet','web'];
  const caps = ['chat','wx','wcy','wwv'];
  return channels.some((channel) => caps.some((cap) => !!(((access || {})[channel] || {})[cap])));
}
function mfaStatusMark(row) {
  const methods = Array.isArray(row.mfa_methods) && row.mfa_methods.length ? row.mfa_methods.join(', ') : 'none';
  const title = `MFA ${row.mfa_enabled ? 'enabled' : 'disabled'}; methods: ${methods}; policy: ${row.mfa_policy || 'not required by node policy'}`;
  const enabled = !!row.mfa_enabled;
  if (row.node_family) return matrixStatus(false, 'Cluster peer records cannot use MFA');
  return matrixToggle(row, 'mfa', enabled, `${title}; tap to disable MFA`, `${title}; tap to enable email MFA`);
}
function masterAccessEnabled(access, capability) {
  return !!(((access || {}).telnet || {})[capability]) && !!(((access || {}).web || {})[capability]);
}
function matrixToggle(row, kind, enabled, onTitle, offTitle, capability='') {
  const call = String((row || {}).call || '').toUpperCase();
  const cls = enabled ? 'on' : 'off';
  const title = enabled ? onTitle : offTitle;
  return `<button type="button" class="matrix-toggle ${cls}" data-call="${esc(call)}" data-toggle-kind="${esc(kind)}" data-toggle-value="${enabled ? '1' : '0'}" data-toggle-capability="${esc(capability)}" title="${esc(title)}">${enabled ? '✓' : '✗'}</button>`;
}
function matrixStatus(enabled, title) {
  return `<span class="matrix-toggle ${enabled ? 'on' : 'off'}" title="${esc(title || '')}">${enabled ? '✓' : '✗'}</span>`;
}
function bindMatrixToggles(body) {
  body.querySelectorAll('button.matrix-toggle').forEach((btn) => {
    btn.addEventListener('click', async (event) => {
      event.preventDefault();
      event.stopPropagation();
      const call = btn.dataset.call || '';
      const kind = btn.dataset.toggleKind || '';
      const capability = btn.dataset.toggleCapability || '';
      const current = btn.dataset.toggleValue === '1';
      if (!call || !kind) return;
      btn.disabled = true;
      try {
        const payload = {call, kind, value: !current};
        if (capability) payload.capability = capability;
        const r = await j('/api/users/toggle', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
        if (r && r.user && selectedUserCall === String(r.user.call || '').toUpperCase()) fillUserForm(r.user);
        say(r && r.ok ? `Updated ${call}.` : `Updating ${call} failed.`, !!(r && r.ok));
        await loadUserBrowser(currentUserBrowser);
      } catch (err) {
        say('Updating user matrix failed: ' + errText(err), false);
      } finally {
        btn.disabled = false;
      }
    });
  });
}
function setSysopRows(rows) {
  const body = byId('sysopRows');
  if (!Array.isArray(rows) || !rows.length) {
    body.innerHTML = '<tr><td colspan="6">No System Operators registered yet.</td></tr>';
    return;
  }
  const rendered = rows.map((row) => `<tr data-call="${esc(row.call || '')}">
    <td><strong>${esc(row.call || '')}</strong></td>
    <td>${esc(row.display_name || '-')}</td>
    <td>${esc(row.email || '-')}</td>
    <td>${seenText(!!row.telnet_online, String(row.last_login_peer || '').toLowerCase().startsWith('sysop-web') ? 0 : row.last_login_epoch, 'Telnet session active now', `Last telnet login${row.last_login_peer ? ` via ${row.last_login_peer}` : ''}`)}</td>
    <td>${seenText(!!row.web_online, String(row.last_login_peer || '').toLowerCase().startsWith('sysop-web') ? row.last_login_epoch : 0, 'System Operator web session active now', `Last System Operator web login${row.last_login_peer ? ` via ${row.last_login_peer}` : ''}`)}</td>
    <td>${esc(row.last_login_peer || '-')}</td>
  </tr>`);
  body.innerHTML = rendered.concat(fillerRows(Math.max(0, USER_PAGE_SIZE - rendered.length), 6)).join('');
  bindSelectableRows(body, rows);
}
function setUserRows(payload) {
  setRegistryRows('userRows', 'userPageInfo', 'userPrev', 'userNext', payload, 'No users match this filter.');
}
function setBlockedRows(payload) {
  setRegistryRows('blockedRows', 'userPageInfo', 'userPrev', 'userNext', payload, 'No blocked users match this filter.');
}
function setLockedRows(payload) {
  setRegistryRows('lockedRows', 'userPageInfo', 'userPrev', 'userNext', payload, 'No locked users match this filter.');
}
function normalizeUserPage(payload) {
  const total = Number((payload && payload.total) || 0);
  const offset = Number((payload && payload.offset) || 0);
  const limit = Math.max(1, Number((payload && payload.limit) || USER_PAGE_SIZE));
  if (total <= 0) {
    if (offset !== 0) {
      userOffset = 0;
      return true;
    }
    return false;
  }
  if (offset < total) return false;
  userOffset = Math.max(0, (Math.ceil(total / limit) - 1) * limit);
  return true;
}
function setClusterRows(payload) {
  setRegistryRows('clusterRows', 'userPageInfo', 'userPrev', 'userNext', payload, 'No cluster-peer records match this filter.');
}
function setRegistrationRows(payload) {
  const body = byId('registrationRows');
  const rows = Array.isArray(payload && payload.rows) ? payload.rows : [];
  const notice = byId('registrationStaleNotice');
  const staleCount = Number((payload && payload.stale_count) || 0);
  const oldestHours = Number((payload && payload.oldest_pending_age_hours) || 0);
  if (notice) {
    if (staleCount > 0) {
      notice.className = 'statusline warn';
      notice.textContent = `${staleCount} pending registration request${staleCount === 1 ? '' : 's'} older than 24 hours. Oldest pending request is ${oldestHours} hour${oldestHours === 1 ? '' : 's'} old.`;
    } else {
      notice.className = 'statusline hidden';
      notice.textContent = '';
    }
  }
  if (!rows.length) {
    body.innerHTML = '<tr><td colspan="6">No pending registration requests.</td></tr>';
    return;
  }
  const rendered = rows.map((row) => `<tr data-call="${esc(row.call || '')}" class="${row.stale ? 'attention' : ''}">
    <td><strong>${esc(row.call || '')}</strong></td>
    <td>${esc(row.display_name || '-')}</td>
    <td title="${esc(row.note || '')}">${esc(row.email || '-')}</td>
    <td>${esc(row.source || '-')}</td>
    <td>${esc(fmtEpoch(row.requested_epoch))}</td>
    <td>
      <button class="good reg-approve" data-call="${esc(row.call || '')}">Approve</button>
      <button class="warn reg-deny" data-call="${esc(row.call || '')}">Deny</button>
    </td>
  </tr>`);
  body.innerHTML = rendered.concat(fillerRows(Math.max(0, USER_PAGE_SIZE - rendered.length), 6)).join('');
  body.querySelectorAll('button.reg-approve').forEach((btn) => {
    btn.addEventListener('click', async () => {
      const call = btn.dataset.call || '';
      try {
        const result = await j('/api/registrations/approve', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({call})});
        say(result && result.verification_sent
          ? `Registration approved for ${call}; an email verification code was sent.`
          : `Registration approved for ${call}.`);
        await load();
      } catch (err) {
        say('Approving registration failed: ' + errText(err), false);
      }
    });
  });
  body.querySelectorAll('button.reg-deny').forEach((btn) => {
    btn.addEventListener('click', async () => {
      const call = btn.dataset.call || '';
      try {
        await j('/api/registrations/deny', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({call})});
        say('Registration denied for ' + call + '.');
        await load();
      } catch (err) {
        say('Denying registration failed: ' + errText(err), false);
      }
    });
  });
}
function setRegistryRows(bodyId, pageInfoId, prevId, nextId, payload, emptyText) {
  const body = byId(bodyId);
  const rows = Array.isArray(payload && payload.rows) ? payload.rows : [];
  const total = Number((payload && payload.total) || 0);
  const offset = Number((payload && payload.offset) || 0);
  const limit = Number((payload && payload.limit) || USER_PAGE_SIZE);
  const page = Math.floor(offset / Math.max(limit, 1)) + 1;
  const pages = Math.max(1, Math.ceil(total / Math.max(limit, 1)));
  if (pageInfoId) setText(pageInfoId, `Page ${page} of ${pages} • ${total} users`);
  if (prevId && byId(prevId)) byId(prevId).disabled = offset <= 0;
  if (nextId && byId(nextId)) byId(nextId).disabled = offset + limit >= total;
  if (!rows.length) {
    body.innerHTML = `<tr><td colspan="13">${esc(emptyText)}</td></tr>`;
    return;
  }
  const rendered = rows.map((row) => `<tr data-call="${esc(row.call || '')}">
    <td><strong>${esc(row.call || '')}</strong></td>
    <td>${row.node_family ? matrixStatus(true, 'Cluster peer records are treated as verified') : matrixToggle(row, 'verified', !!row.email_verified, 'Verified email; tap to mark unverified', 'Email not verified; tap to mark verified')}</td>
    <td>${row.node_family ? matrixStatus(false, 'Cluster peer records cannot be locked') : matrixToggle(row, 'locked', !!row.registration_locked, 'Locked; tap to unlock account', 'Unlocked; tap to lock account')}</td>
    <td>${mfaStatusMark(row)}</td>
    <td>${row.node_family ? matrixStatus(false, 'Cluster peer records cannot be blocked') : matrixToggle(row, 'blocked', !!row.blocked_login, 'Blocked; tap to unblock login', 'Unblocked; tap to block login')}</td>
    <td>${row.node_family ? matrixStatus(true, 'Cluster peer login is always allowed') : matrixToggle(row, 'access', masterAccessEnabled(row.access, 'login'), 'Login allowed; tap to disable login', 'Login disabled; tap to enable login', 'login')}</td>
    <td>${row.node_family ? matrixStatus(true, 'Cluster peer spots are always allowed') : matrixToggle(row, 'access', masterAccessEnabled(row.access, 'spots'), 'DX spots allowed; tap to disable spots', 'DX spots disabled; tap to enable spots', 'spots')}</td>
    <td>${row.node_family ? matrixStatus(true, 'Cluster peer RBN is always allowed') : matrixToggle(row, 'rbn', !!row.rbn_enabled, 'RBN stream enabled; tap to disable RBN', 'RBN stream disabled; tap to enable RBN')}</td>
    <td>${row.node_family ? matrixStatus(true, 'Cluster peer chat is always allowed') : matrixToggle(row, 'access', masterAccessEnabled(row.access, 'chat'), 'Chat allowed; tap to disable chat', 'Chat disabled; tap to enable chat', 'chat')}</td>
    <td>${row.node_family ? matrixStatus(true, 'Cluster peer announce is always allowed') : matrixToggle(row, 'access', masterAccessEnabled(row.access, 'announce'), 'Announce allowed; tap to disable announce', 'Announce disabled; tap to enable announce', 'announce')}</td>
    <td>${row.node_family ? matrixStatus(true, 'Cluster peer WX is always allowed') : matrixToggle(row, 'access', masterAccessEnabled(row.access, 'wx'), 'WX allowed; tap to disable WX', 'WX disabled; tap to enable WX', 'wx')}</td>
    <td>${row.node_family ? matrixStatus(true, 'Cluster peer WCY is always allowed') : matrixToggle(row, 'access', masterAccessEnabled(row.access, 'wcy'), 'WCY allowed; tap to disable WCY', 'WCY disabled; tap to enable WCY', 'wcy')}</td>
    <td>${row.node_family ? matrixStatus(true, 'Cluster peer WWV is always allowed') : matrixToggle(row, 'access', masterAccessEnabled(row.access, 'wwv'), 'WWV allowed; tap to disable WWV', 'WWV disabled; tap to enable WWV', 'wwv')}</td>
  </tr>`);
  const fillers = [];
  for (let i = rendered.length; i < USER_PAGE_SIZE; i += 1) {
    fillers.push('<tr class="filler">' + Array.from({length: 13}, () => '<td>&nbsp;</td>').join('') + '</tr>');
  }
  body.innerHTML = rendered.concat(fillers).join('');
  bindSelectableRows(body, rows);
  bindMatrixToggles(body);
}
function fillNodeForm(data) {
  if (!data) return;
  ['node_call','node_alias','owner_name','qth','node_locator','telnet_ports','branding_name','welcome_title','welcome_body','login_tip','support_contact','website_url','public_ip_address','public_ipv6_address','motd','prompt_template','smtp_host','smtp_username','smtp_password','smtp_from_addr','smtp_from_name','qrz_username','qrz_password','qrz_agent','qrz_api_url','satellite_keps_path','rbn_host','rbn_ports','rbn_feeds','rbn_callsign','rbn_password','rbn_source_node','rbn_startup_commands','mfa_issuer'].forEach((key) => {
    if (byId(key) && data[key] !== undefined) byId(key).value = data[key];
  });
  if (byId('public_ip_address') && !byId('public_ip_address').value && data.detected_public_ip_address) {
    byId('public_ip_address').value = data.detected_public_ip_address;
  }
  if (byId('public_ipv6_address') && !byId('public_ipv6_address').value && data.detected_public_ipv6_address) {
    byId('public_ipv6_address').value = data.detected_public_ipv6_address;
  }
  byId('show_status_after_login').checked = !!data.show_status_after_login;
  byId('require_password').checked = !!data.require_password;
  byId('registration_required').checked = !!data.registration_required;
  byId('verified_email_required_for_web').checked = !!data.verified_email_required_for_web;
  byId('verified_email_required_for_telnet').checked = !!data.verified_email_required_for_telnet;
  byId('smtp_starttls').checked = !!data.smtp_starttls;
  byId('smtp_use_ssl').checked = !!data.smtp_use_ssl;
  byId('rbn_enabled').checked = !!data.rbn_enabled;
  byId('mfa_enabled').checked = !!data.mfa_enabled;
  byId('mfa_require_for_sysop').checked = !!data.mfa_require_for_sysop;
  byId('mfa_require_for_users').checked = !!data.mfa_require_for_users;
  byId('retention_enabled').checked = !!data.retention_enabled;
  byId('retention_stale_users_enabled').checked = !!data.retention_stale_users_enabled;
  if (data.smtp_port !== undefined) byId('smtp_port').value = data.smtp_port;
  if (data.smtp_timeout_seconds !== undefined) byId('smtp_timeout_seconds').value = data.smtp_timeout_seconds;
  if (data.satellite_prediction_hours !== undefined) byId('satellite_prediction_hours').value = data.satellite_prediction_hours;
  if (data.satellite_pass_step_seconds !== undefined) byId('satellite_pass_step_seconds').value = data.satellite_pass_step_seconds;
  if (data.satellite_min_elevation_deg !== undefined) byId('satellite_min_elevation_deg').value = data.satellite_min_elevation_deg;
  if (data.rbn_port !== undefined) byId('rbn_port').value = data.rbn_port;
  if (data.rbn_reconnect_seconds !== undefined) byId('rbn_reconnect_seconds').value = data.rbn_reconnect_seconds;
  if (data.mfa_otp_ttl_seconds !== undefined) byId('mfa_otp_ttl_seconds').value = data.mfa_otp_ttl_seconds;
  if (data.mfa_otp_length !== undefined) byId('mfa_otp_length').value = data.mfa_otp_length;
  if (data.mfa_max_attempts !== undefined) byId('mfa_max_attempts').value = data.mfa_max_attempts;
  if (data.mfa_resend_cooldown_seconds !== undefined) byId('mfa_resend_cooldown_seconds').value = data.mfa_resend_cooldown_seconds;
  if (data.retention_spots_days !== undefined) byId('retention_spots_days').value = data.retention_spots_days;
  if (data.retention_messages_days !== undefined) byId('retention_messages_days').value = data.retention_messages_days;
  if (data.retention_bulletins_days !== undefined) byId('retention_bulletins_days').value = data.retention_bulletins_days;
  if (data.retention_proto_logs_days !== undefined) byId('retention_proto_logs_days').value = data.retention_proto_logs_days;
  if (data.retention_proto_log_level !== undefined) byId('retention_proto_log_level').value = data.retention_proto_log_level;
  if (data.retention_stale_users_days !== undefined) byId('retention_stale_users_days').value = data.retention_stale_users_days;
  if (data.initial_grace_logins !== undefined) byId('initial_grace_logins').value = data.initial_grace_logins;
  const lastRun = Number(data.retention_last_run_epoch || 0);
  let status = byId('retention_enabled').checked ? 'Automatic database cleanup is enabled.' : 'Automatic database cleanup is disabled.';
  const protoLevel = {full: 'full frames', events: 'events only', off: 'disabled'}[data.retention_proto_log_level] || 'full frames';
  status += ` Protocol logging is ${protoLevel}; retained files are kept for ${Number(data.retention_proto_logs_days || 14)} days.`;
  if (byId('retention_stale_users_enabled').checked) {
    status += ` Stale-user pruning is enabled at ${Number(data.retention_stale_users_days || 365)} days.`;
  }
  let cleanupLastRun = 'Never';
  let cleanupResult = 'No cleanup result is available.';
  if (lastRun > 0) {
    cleanupLastRun = fmtEpoch(lastRun);
  }
  if (data.retention_last_result) {
    try {
      const parsed = JSON.parse(data.retention_last_result);
      cleanupResult = `Removed ${Number(parsed.spots || 0)} spots, ${Number(parsed.messages || 0)} messages, ${Number(parsed.bulletins || 0)} bulletins, and ${Number(parsed.users || 0)} users.`;
    } catch {}
  }
  setText('retentionStatus', status);
  setText('retentionLastRun', cleanupLastRun);
  setText('retentionLastResult', cleanupResult);
  const rbnFeedsText = String(data.rbn_feeds || '');
  byId('qrz_agent').placeholder = data.qrz_agent_default || 'Automatic';
  syncRbnPresetTogglesFromFeeds(rbnFeedsText);
  lastRbnEnabled = !!data.rbn_enabled;
  renderRbnStatus(data);
  renderDatasetStatus(data.datasets || {});
}
function renderDatasetStatus(datasets) {
  const cty = datasets.cty || {};
  const wpxloc = datasets.wpxloc || {};
  const setDatasetPill = (id, label, row) => {
    const el = byId(id);
    if (!el) return;
    const status = String((row && row.status) || 'unknown');
    const version = String((row && (row.version || row.version_date)) || '').trim();
    el.textContent = `${label} · ${version || status}`;
    el.classList.remove('ok', 'warn');
    el.classList.add(['loaded','available'].includes(status) ? 'ok' : 'warn');
    const note = String((row && row.note) || '').trim();
    el.title = `${note || label + ': ' + status} Release: ${version || 'unknown'}. File updated: ${row.modified_iso || 'unknown'}.`;
  };
  setDatasetPill('navCty', 'CTY.DAT', cty);
  setDatasetPill('navWpx', 'wpxloc.raw', wpxloc);
  setDatasetPill('navKeps', 'KEPS', datasets.keps || {});
  const fileDate = row => String(row.modified_iso || '').slice(0,10) || '-';
  setText('maintenanceDatasetFiles', `CTY ${fileDate(cty)}; WPX ${fileDate(wpxloc)}; KEPS ${fileDate(datasets.keps || {})}`);
}
let datasetStatusPending = false;
async function refreshDatasetStatus() {
  if (!webTok || !webIsSysop || document.hidden || datasetStatusPending) return;
  const token = webTok;
  datasetStatusPending = true;
  try {
    const data = await j('/api/datasets', {signal:AbortSignal.timeout(10000)});
    if (webTok === token) renderDatasetStatus(data);
  } catch (error) {
    if (webTok === token) setText('maintenanceDatasetFiles', 'Dataset status refresh failed.');
  } finally {datasetStatusPending = false;}
}
setInterval(refreshDatasetStatus, 60000);
function renderRbnStatus(data) {
  const rbnStatus = data.rbn_status || {};
  const rbnState = String(rbnStatus.state || (data.rbn_enabled ? 'stopped' : 'disabled'));
  const rbnHost = String(rbnStatus.host || data.rbn_host || '').trim();
  const namedFeeds = Array.isArray(rbnStatus.feeds) && rbnStatus.feeds.length ? rbnStatus.feeds.map(f => `${f.name || f.port}:${f.state || 'stopped'}`).join(', ') : '';
  const rbnPorts = Array.isArray(rbnStatus.ports) && rbnStatus.ports.length ? rbnStatus.ports.join(',') : String(data.rbn_ports || data.rbn_port || 7000);
  setText('rbnStatusState', rbnState);
  setText('rbnStatusEndpoint', rbnHost ? `${rbnHost}:${rbnPorts}` : '-');
  setText('rbnStatusFeeds', namedFeeds || '-');
  setText('rbnStatusConnected', rbnStatus.last_connected_at || '-');
  setText('rbnStatusLastSpot', rbnStatus.last_spot_at ? `${rbnStatus.last_spot_at} ${rbnStatus.last_spot || ''}` : '-');
  setText('rbnStatusError', rbnStatus.last_error || 'none');
  setText('navRbn', rbnState === 'connected' ? 'Online' : rbnState);
  byId('navRbn').title = `${rbnState}${namedFeeds ? ': ' + namedFeeds : ''}`;
}
let rbnStatusPending = false;
async function refreshRbnStatus() {
  if (!webTok || !webIsSysop || document.hidden || rbnStatusPending) return;
  const token = webTok;
  rbnStatusPending = true;
  try {
    const status = await j('/api/rbn/status', {signal:AbortSignal.timeout(10000)});
    if (webTok === token) renderRbnStatus({rbn_status:status, rbn_enabled:status.enabled});
  } catch (error) {
    if (webTok === token) {
      setText('navRbn', '-');
      setText('rbnStatusState', 'Unavailable');
      setText('rbnStatusFeeds', '-');
      byId('navRbn').title = errText(error);
    }
  } finally {rbnStatusPending = false;}
}
setInterval(refreshRbnStatus, 5000);
function renderUpgradeStatus(payload) {
  const status = (payload && payload.status) || {};
  const availability = (payload && payload.availability) || {};
  const migrations = Array.isArray(payload && payload.migrations) ? payload.migrations : [];
  let lead = 'Upgrade status is unavailable.';
  if (status.state === 'running') {
    lead = `Upgrade is running for ${status.requested_by || 'unknown requester'}.`;
  } else if (status.state === 'complete') {
    lead = `Last upgrade completed successfully at ${fmtEpoch(status.finished_at_epoch || 0)}.`;
  } else if (status.state === 'failed') {
    lead = `Last upgrade failed at ${fmtEpoch(status.finished_at_epoch || 0)}.`;
  } else if (availability.available) {
    lead = `Upgrade available: pyCluster ${availability.available_version}.`;
  } else if (availability.remote_checked) {
    lead = `No newer upgrade is available. Current version is ${availability.current_version || '-'}.`;
  } else {
    lead = `Current version is ${availability.current_version || '-'}. Remote upgrade status is unavailable.`;
  }
  setText('upgradeStatus', lead);
  const tags = [];
  if (availability.latest_remote_tag) tags.push(`Latest remote tag: ${availability.latest_remote_tag}`);
  if (availability.latest_local_tag) tags.push(`Cached source tag: ${availability.latest_local_tag}`);
  setText('upgradeMetaTag', tags.join(' • ') || 'No upgrade metadata is available.');
  const target = availability.available
    ? `${availability.current_version || '-'} → ${availability.available_version || '-'}`
    : `${availability.current_version || '-'} current`;
  const hookText = migrations.length ? `State migration: ${migrations.join(', ')}` : 'State migration: none required';
  setText('upgradeMetaPath', `${target}; ${hookText}`);
  setText('upgradeMetaLog', status.log_path ? `Log: ${status.log_path}` : '-');
  setText('upgradeMetaRemote', availability.remote_error ? `Remote check note: ${availability.remote_error}` : '-');
  const runBtn = byId('runUpgrade');
  if (runBtn) {
    runBtn.disabled = status.state === 'running' || !availability.source_checkout || !availability.source_secure || !!availability.source_dirty;
    runBtn.title = !availability.source_secure
      ? 'The upgrade source must be root-owned and not group/world-writable.'
      : availability.source_dirty
      ? 'The upgrade source checkout has local changes. Commit or clean them before upgrading.'
      : 'Queue a root-owned upgrade job that survives restarting this console.';
  }
}
function setJsonEditor(id, value) {
  const el = byId(id);
  if (!el) return;
  el.value = JSON.stringify(value, null, 2);
}
function loadTaxonomyEditor(data) {
  if (!data) return;
  setJsonEditor('taxonomy_mode_order', data.mode_order || []);
  setJsonEditor('taxonomy_mode_rules', data.mode_rules || []);
  setJsonEditor('taxonomy_activity_rules', data.activity_rules || []);
  setJsonEditor('taxonomy_comment_tags', data.comment_tags || []);
  setJsonEditor('taxonomy_rare_entities', data.rare_entities || []);
  setText('taxonomyStatus', data.strings_path ? `Editing taxonomy in ${data.strings_path}` : 'Taxonomy editor is ready.');
}
async function load() {
  sayLoading('Loading dashboard data...');
  loadRfStatus();   // RF Interfaces view; a form being edited is left alone
  if (!sa818Loaded) loadSa818();   // SA818 panel (RF Interfaces), radio hosts only
  const peer = encodeURIComponent(byId('peer').value.trim());
  const lim = parseInt(byId('phlim').value.trim(), 10) || 20;
  protocolHistoryLimit = Math.max(1, Math.min(200, lim));
  const historyFamilyAtLoad = protocolHistoryFamily;
  const results = await Promise.allSettled([
    j('/api/stats'),
    j('/api/spots?limit=' + byId('telemetryLimit').value + '&source=' + encodeURIComponent(spotSourceFilter)),
    j('/api/peers'),
    j('/api/proto/summary'),
    j('/api/proto/alerts?include_acked=1' + (peer ? '&peer=' + peer : '')),
    j(protocolHistoryUrl()),
    j('/api/proto/thresholds'),
    j('/api/policydrop' + (peer ? '?peer=' + peer : '')),
    j('/api/node/presentation'),
    j('/api/node/taxonomy'),
    j('/api/upgrade/status'),
    j('/api/audit?limit=' + byId('telemetryLimit').value + '&category=' + encodeURIComponent(byId('auditCategory').value)),
    j('/api/security?limit=' + byId('telemetryLimit').value),
    j('/api/py-nodes'),
    j('/api/py-notice'),
    j('/api/py-sharing'),
  ]);

  const [
    statsRes,
    spotsRes,
    peersRes,
    protoSummaryRes,
    protoAlertsRes,
    histRes,
    thresholdsRes,
    policyDropRes,
    nodeUiRes,
    taxonomyRes,
    upgradeRes,
    auditRes,
    securityRes,
    pyNodesRes,
    pyNoticeRes,
    pySharingRes,
  ] = results;

  const failures = results.filter((r) => r.status === 'rejected');

  if (statsRes.status === 'fulfilled') {
    const stats = statsRes.value || {};
    setText('navNodeBadge', stats.node || '-');
    setText('navUptime', fmtUptime(stats.uptime_seconds || 0));
    setText('navSpots', String(stats.spots || 0));
    setText('navTelnet', String(stats.sessions || 0));
    setText('navWeb', String(stats.web_sessions || 0));
    setText('statSessions', String(stats.sessions || 0));
    setText('statWebSessions', String(stats.web_sessions || 0));
    setText('statSpots', String(stats.spots || 0));
    setText('statUptime', fmtUptime(stats.uptime_seconds || 0));
  }

  if (spotsRes.status === 'fulfilled') setSpotRows(spotsRes.value);
  if (peersRes.status === 'fulfilled') setPeerRows(peersRes.value);
  if (peersRes.status === 'fulfilled') setProtoPeerRows(peersRes.value);
  if (peersRes.status === 'fulfilled') {
    const peers = Array.isArray(peersRes.value) ? peersRes.value : [];
    const connected = peers.filter((peer) => peer && peer.connected !== false).length;
    setText('navPeers', String(peers.length));
    byId('navPeers').title = `${connected} connected, ${peers.length - connected} disconnected`;
  }
  if (protoSummaryRes.status === 'fulfilled') setProtoSummary(protoSummaryRes.value);
  if (protoAlertsRes.status === 'fulfilled') setProtoAlertRows(protoAlertsRes.value);
  if (histRes.status === 'fulfilled' && historyFamilyAtLoad === protocolHistoryFamily) setHistRows(histRes.value);
  if (thresholdsRes.status === 'fulfilled') {
    const thresholds = thresholdsRes.value || {};
    if (thresholds.stale_mins !== undefined) byId('pstale').value = thresholds.stale_mins;
    if (thresholds.flap_score !== undefined) byId('pflap').value = thresholds.flap_score;
    if (thresholds.flap_window_secs !== undefined) byId('pwindow').value = thresholds.flap_window_secs;
  }
  if (policyDropRes.status === 'fulfilled') setPolicyDropRows(policyDropRes.value);
  if (nodeUiRes.status === 'fulfilled') fillNodeForm(nodeUiRes.value);
  if (nodeUiRes.status === 'fulfilled') setText('navVersion', (nodeUiRes.value && nodeUiRes.value.software_version) || '-');
  if (taxonomyRes.status === 'fulfilled') loadTaxonomyEditor(taxonomyRes.value);
  if (upgradeRes.status === 'fulfilled') renderUpgradeStatus(upgradeRes.value);
  if (auditRes.status === 'fulfilled') setAuditRows(auditRes.value);
  if (securityRes.status === 'fulfilled') {
    setAuthFailRows((securityRes.value || {}).auth_failures || []);
    setLoginRows((securityRes.value || {}).logins || []);
    setBanRows((securityRes.value || {}).bans || []);
  }
  if (pyNodesRes.status === 'fulfilled') {
    setKnownNodeRows(pyNodesRes.value, peersRes.status === 'fulfilled' ? peersRes.value : []);
  }
  if (pyNoticeRes.status === 'fulfilled') fillPyNotice(pyNoticeRes.value);
  if (pySharingRes.status === 'fulfilled') fillPySharing(pySharingRes.value);
  await loadUserBrowser(currentUserBrowser);
  setText('postingCall', webCall || '-');

  if (failures.length) {
    console.error(failures);
    say('Some System Operator data failed to load.', false);
  } else {
    say('Console data refreshed.');
  }
}

byId('reload').onclick = load;
byId('knownNodePrev').onclick = () => {knownNodePage--; setKnownNodeRows(knownNodePayload, knownNodePeers);};
byId('knownNodeNext').onclick = () => {knownNodePage++; setKnownNodeRows(knownNodePayload, knownNodePeers);};
byId('knownNodeSearch').oninput = () => {knownNodePage = 0; setKnownNodeRows(knownNodePayload, knownNodePeers);};
byId('knownNodePageSize').onchange = () => {knownNodePage = 0; setKnownNodeRows(knownNodePayload, knownNodePeers);};
byId('knownNodeAddPeer').onclick = async () => {
  const nodeCall = selectedKnownNode;
  const node = knownNodeCatalog.find(row => String(row.node_call || '').toUpperCase() === nodeCall);
  if (!node || node.confidence === 'local') return;
  try {
    const peers = await j('/api/peers');
    if (selectedKnownNode !== nodeCall) return;
    const existing = peers.find(peer => String(peer.peer || '').toUpperCase() === nodeCall);
    byId('pyRouteModal').classList.add('hidden');
    setView('links');
    if (existing) fillPeerForm(existing);
    else {
      clearPeerForm();
      byId('peername').value = nodeCall;
      byId('peerprof').value = 'pycluster';
      byId('peerretry').checked = false;
      setText('peerModalTitle', `New Peer • ${nodeCall}`);
      byId('peerPathStatus').innerHTML = `<div class="status-cell"><label>Discovery</label><span>${esc(node.confidence || 'reported')}</span></div><div class="status-cell"><label>Learned From</label><span>${esc(node.learned_from || node.source_node || '-')}</span></div><div class="status-cell wide"><label>Node UUID</label><span>${esc(node.node_id || '-')}</span></div>`;
    }
    openPeerModal();
  } catch (err) {say(errText(err), false);}
};
byId('knownNodesReload').onclick = async () => {
  try {
    await reloadKnownNodes();
    say('Known pyCluster nodes refreshed.');
  } catch (err) {
    say('Known-node refresh failed: ' + errText(err), false);
  }
};
byId('knownNodesExport').onclick = async () => {
  try {
    const payload = await j('/api/py-nodes/export');
    const blob = new Blob([JSON.stringify(payload, null, 2)], {type:'application/json'});
    const link = document.createElement('a');
    link.href = URL.createObjectURL(blob);
    link.download = `pycluster-topology-${String(payload.node_call || 'node').toLowerCase()}-${new Date().toISOString().slice(0, 10)}.json`;
    document.body.appendChild(link);
    link.click();
    link.remove();
    URL.revokeObjectURL(link.href);
    say('Known-node topology exported.');
  } catch (err) {
    say('Known-node export failed: ' + errText(err), false);
  }
};
byId('pySharingSave').onclick = async () => {
  try {
    const result = await j('/api/py-sharing', {
      method:'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify({
        enabled:byId('pyEnabled').checked,
        share_node_info:byId('pyShareNodeInfo').checked,
        share_topology:byId('pyShareTopology').checked,
        share_health:byId('pyShareHealth').checked,
        share_datasets:byId('pyShareDatasets').checked,
        share_rbn_status:byId('pyShareRbn').checked,
        share_policy:byId('pySharePolicy').checked,
        share_clock:byId('pyShareClock').checked,
        share_neighbors:byId('pyShareNeighbors').checked,
        share_security_advisories:byId('pyShareSecurity').checked,
        share_notices:byId('pyNoticeShare').checked,
        share_public_web_url:byId('pySharePublicUrl').checked,
        share_locator:byId('pyShareLocator').checked,
        share_qth:byId('pyShareQth').checked,
        share_sysop_contact:byId('pyShareContact').checked,
        public_web_url:byId('pyPublicUrl').value.trim(),
      }),
    });
    fillPySharing(result);
    say('PY sharing policy saved. Active links renegotiate after reconnect.');
  } catch (err) {
    say('Saving PY sharing policy failed: ' + errText(err), false);
  }
};
byId('pyNoticeSave').onclick = async () => {
  const expiryValue = byId('pyNoticeExpires').value;
  const expiresEpoch = expiryValue ? Math.floor(new Date(expiryValue).getTime() / 1000) : 0;
  try {
    const result = await j('/api/py-notice', {
      method:'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify({
        share_notices: byId('pyNoticeShare').checked,
        severity: byId('pyNoticeSeverity').value,
        message: byId('pyNoticeMessage').value.trim(),
        expires_epoch: expiresEpoch,
      }),
    });
    fillPyNotice(result);
    say(result.active ? 'Network notice saved.' : 'Notice sharing settings saved.');
  } catch (err) {
    say('Saving network notice failed: ' + errText(err), false);
  }
};
byId('pyNoticeClear').onclick = async () => {
  try {
    const result = await j('/api/py-notice', {
      method:'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify({share_notices: byId('pyNoticeShare').checked, severity:'normal', message:'', expires_epoch:0}),
    });
    fillPyNotice(result);
    say('Network notice cleared.');
  } catch (err) {
    say('Clearing network notice failed: ' + errText(err), false);
  }
};
document.querySelectorAll('.sidebar-nav a').forEach((el) => {
  el.addEventListener('click', (ev) => {
    ev.preventDefault();
    setView(el.dataset.view || 'node');
  });
});
document.querySelectorAll('.node-tab[data-node-group]').forEach((el) => {
  el.addEventListener('click', () => setNodeGroup(el.dataset.nodeGroup || 'general'));
});
document.querySelectorAll('.node-tab[data-rf-group]').forEach((el) => {
  el.addEventListener('click', () => setRfGroup(el.dataset.rfGroup));
});
document.querySelectorAll('.subtab[data-user-browser]').forEach((el) => {
  el.addEventListener('click', async () => {
    setUserBrowserPanel(el.dataset.userBrowser || 'local');
    await loadUserBrowser(currentUserBrowser);
  });
});
document.querySelectorAll('.subtab[data-telemetry-panel]').forEach((el) => {
  el.addEventListener('click', () => setTelemetryPanel(el.dataset.telemetryPanel || 'overview'));
});
document.querySelectorAll('.subtab[data-spot-source]').forEach((el) => {
  el.addEventListener('click', async () => {
    spotSourceFilter = String(el.dataset.spotSource || 'all').toLowerCase();
    document.querySelectorAll('.subtab[data-spot-source]').forEach((btn) => btn.classList.toggle('active', btn === el));
    const spots = await j('/api/spots?limit=' + byId('telemetryLimit').value + '&source=' + encodeURIComponent(spotSourceFilter));
    setSpotRows(spots);
  });
});
['rbn_feed_cw','rbn_feed_ft8'].forEach((id) => {
  const el = byId(id);
  if (el) el.addEventListener('change', syncRbnPresetFeeds);
});
if (byId('rbn_enabled')) byId('rbn_enabled').addEventListener('change', applyRbnEnableDefaults);
if (byId('rbnAdvanced')) byId('rbnAdvanced').onclick = () => {
  byId('rbnAdvancedModal').classList.remove('hidden');
};
if (byId('closeRbnAdvanced')) byId('closeRbnAdvanced').onclick = () => {
  byId('rbnAdvancedModal').classList.add('hidden');
};
if (byId('rbnAdvancedModal')) byId('rbnAdvancedModal').addEventListener('click', (event) => {
  if (event.target === byId('rbnAdvancedModal')) byId('rbnAdvancedModal').classList.add('hidden');
});
byId('auditReload').onclick = async () => {
  await reloadAudit();
  say('Audit reloaded.');
};
byId('securityReload').onclick = async () => {
  const payload = await j('/api/security?limit=' + byId('telemetryLimit').value);
  setAuthFailRows((payload || {}).auth_failures || []);
  setLoginRows((payload || {}).logins || []);
  setBanRows((payload || {}).bans || []);
  say('Security data refreshed.');
};
byId('auditCategory').onchange = async () => {
  await reloadAudit();
};
byId('telemetryLimit').onchange = async () => {
  try {
    const limit = byId('telemetryLimit').value;
    const spots = await j('/api/spots?limit=' + limit + '&source=' + encodeURIComponent(spotSourceFilter));
    setSpotRows(spots);
    await reloadAudit();
    const security = await j('/api/security?limit=' + limit);
    setAuthFailRows(security.auth_failures || []);
    setLoginRows(security.logins || []);
    setBanRows(security.bans || []);
  } catch (err) { say(errText(err), false); }
};
byId('themeToggle').onclick = () => {
  const current = document.documentElement.classList.contains('light') ? 'light' : 'dark';
  applyTheme(current === 'light' ? 'dark' : 'light');
};
byId('logout').onclick = async () => {
  await logoutSysop();
};
function resetSysopLoginStep() {
  sysopLoginChallenge = null;
  byId('sysopCredentials').classList.remove('hidden');
  byId('sysopMfaStep').classList.add('hidden');
  byId('sysopMfaBack').classList.add('hidden');
  byId('sysopOtp').value = '';
  byId('sysopOtp').disabled = true;
  byId('sysopOtp').required = false;
  setText('sysopLoginHeading', 'System Operator Login');
  setText('login', 'Sign In');
}
byId('sysopMfaBack').onclick = () => {
  if (sysopLoginBusy) return;
  resetSysopLoginStep();
  byId('pass').value = '';
  sayLogin('');
  byId('pass').focus();
};
async function loginSysop() {
  if (sysopLoginBusy) return;
  sysopLoginBusy = true;
  byId('login').disabled = true;
  byId('sysopMfaBack').disabled = true;
  try {
    sayLogin('');
    const call = byId('call').value.trim();
    const password = byId('pass').value;
    let payload = {call, password};
    if (sysopLoginChallenge) payload = {...sysopLoginChallenge, otp:byId('sysopOtp').value.trim()};
    let r = await jw('/api/auth/login', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload), skipAuthReset:true});
    if (r && r.mfa_required) {
      sysopLoginChallenge = {call:payload.call, password:payload.password, challenge_id:r.challenge_id || ''};
      byId('sysopCredentials').classList.add('hidden');
      byId('sysopMfaStep').classList.remove('hidden');
      byId('sysopMfaBack').classList.remove('hidden');
      setText('sysopLoginHeading', 'System Operator Verification');
      setText('sysopMfaDescription', r.mfa_method === 'totp' ? 'Enter the code from your authenticator app.' : 'Enter the code sent to your email.');
      setText('login', 'Verify');
      byId('sysopOtp').disabled = false;
      byId('sysopOtp').required = true;
      byId('sysopOtp').value = '';
      byId('sysopOtp').focus();
      return;
    }
    if (r && r.ok) {
      resetSysopLoginStep();
      byId('pass').value = '';
      webTok = r.token;
      webCall = r.call;
      webIsSysop = !!r.sysop;
      if (webIsSysop) {
        persistWebSession();
        setConsoleVisible(true);
        sayLogin('');
        say('System Operator login established for ' + webCall + '.');
        await load();
      } else {
        setConsoleVisible(false);
        sayLogin('That callsign does not have System Operator access.', false);
        say('That callsign does not have System Operator access.', false);
      }
    } else {
      clearWebSession();
      setConsoleVisible(false);
      sayLogin('Login failed. Check your callsign and password.', false);
      say('Login failed. Check your callsign and password.', false);
    }
  } catch (err) {
    clearWebSession();
    setConsoleVisible(false);
    const message = errText(err);
    if (message === 'login failed') {
      sayLogin('Login failed. Check your callsign and password.', false);
      say('Login failed. Check your callsign and password.', false);
    } else if (message === 'login blocked') {
      sayLogin('Login blocked for this callsign.', false);
      say('Login blocked for this callsign.', false);
    } else if (message === 'web login not allowed') {
      sayLogin('Web login is not allowed for this callsign.', false);
      say('Web login is not allowed for this callsign.', false);
    } else if (message === 'password setup required') {
      sayLogin('Password setup is required before System Operator login.', false);
      say('Password setup is required before System Operator login.', false);
    } else {
      sayLogin('Login failed: ' + message, false);
      say('Login failed: ' + message, false);
    }
  } finally {
    sysopLoginBusy = false;
    byId('login').disabled = false;
    byId('sysopMfaBack').disabled = false;
  }
}
byId('sysopLoginForm').onsubmit = (event) => {
  event.preventDefault();
  loginSysop();
};
async function saveNodeSettings(actionId) {
  try {
    await runButtonAction(actionId, async () => {
      syncRbnPresetFeeds();
      const payload = {
        branding_name: byId('branding_name').value.trim(),
        node_call: byId('node_call').value.trim(),
        node_alias: byId('node_alias').value.trim(),
        owner_name: byId('owner_name').value.trim(),
        qth: byId('qth').value.trim(),
        node_locator: byId('node_locator').value.trim().toUpperCase(),
        telnet_ports: byId('telnet_ports').value.trim(),
        welcome_title: byId('welcome_title').value.trim(),
        welcome_body: byId('welcome_body').value,
        login_tip: byId('login_tip').value.trim(),
        show_status_after_login: byId('show_status_after_login').checked,
        require_password: byId('require_password').checked,
        registration_required: byId('registration_required').checked,
        verified_email_required_for_web: byId('verified_email_required_for_web').checked,
        verified_email_required_for_telnet: byId('verified_email_required_for_telnet').checked,
        initial_grace_logins: parseInt(byId('initial_grace_logins').value.trim(), 10) || 5,
        smtp_host: byId('smtp_host').value.trim(),
        smtp_port: parseInt(byId('smtp_port').value.trim(), 10) || 587,
        smtp_username: byId('smtp_username').value.trim(),
        smtp_password: byId('smtp_password').value,
        smtp_from_addr: byId('smtp_from_addr').value.trim(),
        smtp_from_name: byId('smtp_from_name').value.trim(),
        smtp_starttls: byId('smtp_starttls').checked,
        smtp_use_ssl: byId('smtp_use_ssl').checked,
        smtp_timeout_seconds: parseInt(byId('smtp_timeout_seconds').value.trim(), 10) || 10,
        qrz_username: byId('qrz_username').value.trim(),
        qrz_password: byId('qrz_password').value,
        qrz_agent: byId('qrz_agent').value.trim(),
        qrz_api_url: byId('qrz_api_url').value.trim(),
        satellite_keps_path: byId('satellite_keps_path').value.trim(),
        satellite_prediction_hours: parseInt(byId('satellite_prediction_hours').value.trim(), 10) || 24,
        satellite_pass_step_seconds: parseInt(byId('satellite_pass_step_seconds').value.trim(), 10) || 60,
        satellite_min_elevation_deg: parseFloat(byId('satellite_min_elevation_deg').value.trim()) || 0,
        rbn_enabled: byId('rbn_enabled').checked,
        rbn_host: byId('rbn_host').value.trim(),
        rbn_port: parseInt(byId('rbn_port').value.trim(), 10) || 7000,
        rbn_ports: byId('rbn_ports').value.trim(),
        rbn_feeds: byId('rbn_feeds').value,
        rbn_callsign: byId('rbn_callsign').value.trim(),
        rbn_password: byId('rbn_password').value,
        rbn_source_node: byId('rbn_source_node').value.trim(),
        rbn_startup_commands: byId('rbn_startup_commands').value,
        rbn_reconnect_seconds: parseInt(byId('rbn_reconnect_seconds').value.trim(), 10) || 60,
        mfa_enabled: byId('mfa_enabled').checked,
        mfa_require_for_sysop: byId('mfa_require_for_sysop').checked,
        mfa_require_for_users: byId('mfa_require_for_users').checked,
        mfa_issuer: byId('mfa_issuer').value.trim(),
        mfa_otp_ttl_seconds: parseInt(byId('mfa_otp_ttl_seconds').value.trim(), 10) || 600,
        mfa_otp_length: parseInt(byId('mfa_otp_length').value.trim(), 10) || 6,
        mfa_max_attempts: parseInt(byId('mfa_max_attempts').value.trim(), 10) || 5,
        mfa_resend_cooldown_seconds: parseInt(byId('mfa_resend_cooldown_seconds').value.trim(), 10) || 30,
        retention_enabled: byId('retention_enabled').checked,
        retention_spots_days: parseInt(byId('retention_spots_days').value.trim(), 10) || 30,
        retention_messages_days: parseInt(byId('retention_messages_days').value.trim(), 10) || 90,
        retention_bulletins_days: parseInt(byId('retention_bulletins_days').value.trim(), 10) || 30,
        retention_proto_logs_days: parseInt(byId('retention_proto_logs_days').value.trim(), 10) || 14,
        retention_proto_log_level: byId('retention_proto_log_level').value,
        retention_stale_users_enabled: byId('retention_stale_users_enabled').checked,
        retention_stale_users_days: parseInt(byId('retention_stale_users_days').value.trim(), 10) || 365,
        support_contact: byId('support_contact').value.trim(),
        website_url: byId('website_url').value.trim(),
        public_ip_address: byId('public_ip_address').value.trim(),
        public_ipv6_address: byId('public_ipv6_address').value.trim(),
        motd: byId('motd').value,
        prompt_template: byId('prompt_template').value.trim()
      };
      const r = await j('/api/node/presentation', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
      say(r && r.ok ? 'Node settings saved.' : 'Saving node settings failed.', !!(r && r.ok));
      await load();
    });
  } catch (err) {
    say('Saving node settings failed: ' + errText(err), false);
  }
}
byId('saveNode').onclick = () => saveNodeSettings('saveNode');
byId('saveNodeMaintenance').onclick = () => saveNodeSettings('saveNodeMaintenance');
byId('runCleanup').onclick = async () => {
  const r = await j('/api/maintenance/cleanup', {method:'POST'});
  const removed = r && r.removed ? r.removed : {};
  say(`Cleanup removed ${Number(removed.spots || 0)} spots, ${Number(removed.messages || 0)} messages, ${Number(removed.bulletins || 0)} bulletins, and ${Number(removed.users || 0)} users.`, !!(r && r.ok));
  await load();
};
byId('checkUpgrade').onclick = async () => {
  const r = await j('/api/upgrade/status');
  renderUpgradeStatus(r);
  const availability = (r && r.availability) || {};
  if (availability.available) say(`Upgrade available: pyCluster ${availability.available_version || '?'}.`);
  else if (availability.remote_checked) say(`No newer upgrade is available. Current version is ${availability.current_version || '-'}.`);
  else if (availability.remote_error) say(`Upgrade check failed: ${availability.remote_error}`, false);
  else say('Upgrade status refreshed.');
};
byId('saveTaxonomy').onclick = async () => {
  try {
    const payload = {
      mode_order: JSON.parse(byId('taxonomy_mode_order').value || '[]'),
      mode_rules: JSON.parse(byId('taxonomy_mode_rules').value || '[]'),
      activity_rules: JSON.parse(byId('taxonomy_activity_rules').value || '[]'),
      comment_tags: JSON.parse(byId('taxonomy_comment_tags').value || '[]'),
      rare_entities: JSON.parse(byId('taxonomy_rare_entities').value || '[]'),
    };
    const r = await j('/api/node/taxonomy', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
    loadTaxonomyEditor(r);
    say(r && r.ok ? 'Taxonomy saved.' : 'Saving taxonomy failed.', !!(r && r.ok));
  } catch (err) {
    say('Saving taxonomy failed: ' + errText(err), false);
  }
};
byId('runUpgrade').onclick = async () => {
  if (!window.confirm('Queue a root-owned upgrade? The System Operator console and services may restart during the process.')) return;
  const r = await j('/api/upgrade/request', {method:'POST'});
  say(r && r.ok ? 'Upgrade request queued.' : 'Upgrade request failed.', !!(r && r.ok));
  await load();
};
byId('userSearch').onclick = async () => {
  userOffset = 0;
  await loadUserBrowser(currentUserBrowser);
};
byId('newUser').onclick = async () => {
  clearUserForm('');
  openUserModal();
  say('Ready to add a new local callsign.');
};
byId('closeUserModal').onclick = () => {
  closeUserModal();
};
byId('userModal').addEventListener('click', (event) => {
  if (event.target === byId('userModal')) closeUserModal();
});
byId('closePyRouteModal').onclick = () => byId('pyRouteModal').classList.add('hidden');
byId('pyRouteModal').addEventListener('click', (event) => {
  if (event.target === byId('pyRouteModal')) byId('pyRouteModal').classList.add('hidden');
});
document.addEventListener('keydown', (event) => {
  if (event.key === 'Escape' && !byId('userModal').classList.contains('hidden')) closeUserModal();
  if (event.key === 'Escape' && byId('rbnAdvancedModal') && !byId('rbnAdvancedModal').classList.contains('hidden')) byId('rbnAdvancedModal').classList.add('hidden');
  if (event.key === 'Escape' && !byId('pyRouteModal').classList.contains('hidden')) byId('pyRouteModal').classList.add('hidden');
});
byId('user_node_family').onchange = () => {
  applyClusterEditorRules();
  const userType = byId('user_node_family').value.trim();
  if (userType && userType !== 'sysop') say('Cluster peer selected. Access is forced on, MFA is off, and the record is treated as verified.');
};
byId('userPrev').onclick = async () => {
  userOffset = Math.max(0, userOffset - USER_PAGE_SIZE);
  await loadUserBrowser('local');
};
byId('userNext').onclick = async () => {
  userOffset += USER_PAGE_SIZE;
  await loadUserBrowser('local');
};
function userEditorPayload() {
  const userType = byId('user_node_family').value.trim();
  const clusterFamily = userType === 'sysop' ? '' : userType;
  return {
    original_call: selectedUserCall || '',
    call: byId('user_call').value.trim(),
    display_name: byId('user_name').value.trim(),
    home_node: byId('user_home_node').value.trim(),
    node_family: clusterFamily,
    mfa_email_otp: byId('user_mfa_email_otp').value.trim(),
    qth: byId('user_qth').value.trim(),
    qra: byId('user_grid').value.trim().toUpperCase(),
    location: '',
    email: byId('user_email').value.trim(),
    privilege: userType === 'sysop' ? 'sysop' : '',
    blocked_reason: byId('user_block_reason').value.trim().slice(0, 80),
  };
}
async function saveUserEditor(successMessage, failureMessage) {
  try {
    const payload = userEditorPayload();
    const r = await j('/api/users', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
    if (r && r.ok && r.user) fillUserForm(r.user);
    say(r && r.ok ? successMessage : failureMessage, !!(r && r.ok));
    await load();
  } catch (err) {
    say(failureMessage + ': ' + errText(err), false);
  }
}
byId('saveUser').onclick = async () => {
  await saveUserEditor('User record saved.', 'Saving user failed');
};
byId('saveUserPassword').onclick = async () => {
  const call = byId('user_call').value.trim();
  const password = byId('user_password').value;
  if (!call) {
    say('A callsign is required before setting a password.', false);
    return;
  }
  try {
    const clearRequested = password.trim().toUpperCase() === 'CLEAR';
    if (!clearRequested && !password.trim()) {
      say('A password is required. Enter CLEAR to remove it.', false);
      return;
    }
    const path = clearRequested ? '/api/users/password/clear' : '/api/users/password';
    const payload = clearRequested ? {call} : {call, password};
    const r = await j(path, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
    if (r && r.ok && r.user) fillUserForm(r.user);
    byId('user_password').value = '';
    say(r && r.ok ? (clearRequested ? 'Password cleared.' : 'Password updated.') : (clearRequested ? 'Password clear failed.' : 'Password update failed.'), !!(r && r.ok));
    await load();
  } catch (err) {
    say('Password update failed: ' + errText(err), false);
  }
};
byId('sendMfaTest').onclick = async () => {
  const email = byId('user_email').value.trim();
  const call = byId('user_call').value.trim();
  if (!email) {
    say('A user email is required before sending an MFA test email.', false);
    return;
  }
  try {
    const r = await j('/api/mfa/test-email', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({email, call})});
    say(r && r.ok ? 'MFA test email queued for ' + email + '.' : 'MFA test email failed.', !!(r && r.ok));
  } catch (err) {
    say('MFA test email failed: ' + errText(err), false);
  }
};
byId('sendSmtpTest').onclick = async () => {
  const email = byId('smtp_test_email').value.trim();
  if (!email) {
    say('A test recipient email is required before sending an SMTP test email.', false);
    return;
  }
  try {
    const r = await j('/api/node/smtp-test', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({email})});
    say(r && r.ok ? 'SMTP test email queued for ' + email + '.' : 'SMTP test email failed.', !!(r && r.ok));
  } catch (err) {
    say('SMTP test email failed: ' + errText(err), false);
  }
};
byId('sendVerification').onclick = async () => {
  const call = byId('user_call').value.trim();
  if (!call) {
    say('A callsign is required before sending verification.', false);
    return;
  }
  try {
    const r = await j('/api/users/verification/send', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({call})});
    if (r && r.ok && r.user) fillUserForm(r.user);
    say(r && r.ok ? 'Verification email sent for ' + call + '.' : 'Sending verification failed.', !!(r && r.ok));
    await load();
  } catch (err) {
    say('Sending verification failed: ' + errText(err), false);
  }
};
byId('resetUserMfa').onclick = async () => {
  const call = byId('user_call').value.trim();
  if (!call) {
    say('A callsign is required before resetting MFA.', false);
    return;
  }
  try {
    const r = await j('/api/users/mfa/reset', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({call})});
    if (r && r.ok && r.user) fillUserForm(r.user);
    say(r && r.ok ? 'MFA reset applied for ' + call + '.' : 'MFA reset failed.', !!(r && r.ok));
    await load();
  } catch (err) {
    say('MFA reset failed: ' + errText(err), false);
  }
};
byId('enrollTotp').onclick = async () => {
  const call = byId('user_call').value.trim();
  if (!call) {
    say('A callsign is required before enrolling authenticator MFA.', false);
    return;
  }
  try {
    const r = await j('/api/users/mfa/totp/enroll', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({call})});
    if (r && r.ok && r.user) fillUserForm(r.user);
    if (r && r.ok) {
      window.prompt('Authenticator setup key for ' + call + ':', r.secret || '');
    }
    say(r && r.ok ? 'Authenticator MFA enrolled for ' + call + '.' : 'Authenticator MFA enrollment failed.', !!(r && r.ok));
    await load();
  } catch (err) {
    say('Authenticator MFA enrollment failed: ' + errText(err), false);
  }
};
byId('deleteUser').onclick = async () => {
  try {
    const call = byId('user_call').value.trim();
    if (!call) {
      say('A callsign is required before removing a user.', false);
      return;
    }
    if (!window.confirm('Remove user ' + call + '? This cannot be undone.')) return;
    const r = await j('/api/users/delete', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({call})});
    if (r && r.ok) {
      clearUserForm(webCall || '');
      closeUserModal();
    }
    say(r && r.ok ? 'User record removed.' : 'Removing user failed.', !!(r && r.ok));
    await load();
  } catch (err) {
    say('Removing user failed: ' + errText(err), false);
  }
};
byId('pconnect').onclick = async () => {
  const peer = byId('peername').value.trim();
  const dsn = byId('peerdsn').value.trim();
  const password = byId('peerpass').value;
  const profile = byId('peerprof').value.trim();
  const reconnect = !!byId('peerretry').checked;
  const savePayload = {peer, dsn, profile, reconnect};
  const connectPayload = {peer, dsn, profile};
  if (password) {
    savePayload.password = password;
    connectPayload.password = password;
  }
  await j('/api/peer/save', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(savePayload)});
  const r = await j('/api/peer/connect', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(connectPayload)});
  say(r && r.ok ? 'Connected ' + peer + '.' : 'Peer connect failed.', !!(r && r.ok));
  await load();
};
byId('peerSave').onclick = async () => {
  const peer = byId('peername').value.trim();
  const dsn = byId('peerdsn').value.trim();
  const password = byId('peerpass').value;
  const profile = byId('peerprof').value.trim();
  const reconnect = !!byId('peerretry').checked;
  const payload = {peer, dsn, profile, reconnect};
  if (password) payload.password = password;
  const r = await j('/api/peer/save', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
  if (r && r.ok) closePeerModal();
  say(r && r.ok ? 'Saved peer ' + peer + '.' : 'Saving peer failed.', !!(r && r.ok));
  await load();
};
async function loadRfStatus() {
  if (!webTok) return;
  const warn = byId('rfWarnings');
  try {
    const r = await j('/api/rf/status', {signal:AbortSignal.timeout(10000)});
    const dw = r.direwolf || {};
    fillRfForm(r.config);
    byId('rfCall').placeholder = r.call ? `${r.call} (node callsign)` : 'Node callsign';
    const items = [];
    if (r.config && r.config.enabled && !r.config.spot_pacing) {
      items.push(['bad', 'Spot pacing is off (broadcast): every live spot goes to every RF user as it arrives, which can tie up the channel for other stations.']);
    }
    if (!r.enabled) {
      items.push(['note', 'The RF interface is off. Turn it on below and save.']);
    } else {
      (dw.warnings || []).forEach((w) => items.push(['bad', w]));
      (dw.notes || []).forEach((n) => items.push(['note', n]));
      const st = r.station || {};
      if (st.last_error && !st.connected) items.push(['bad', `KISS link: ${st.last_error}`]);
      if (st.connected && !(dw.warnings || []).length) items.unshift(['ok', `Connected to Dire Wolf at ${r.kiss} as ${r.call}.`]);
    }
    warn.innerHTML = items.map(([c, t]) => `<li class="rf-${c}">${esc(t)}</li>`).join('');
    const st = r.station || {};
    const rows = [['RF callsign', r.call], ['KISS TNC', `${r.kiss} channel ${r.channel}`]];
    if (r.enabled) {
      rows.push(['Frames', `${st.frames_rx || 0} received, ${st.frames_tx || 0} sent`]);
      rows.push(['Spots to RF users', `${st.spots_sent || 0} in ${st.spot_batches_sent || 0} batch${st.spot_batches_sent === 1 ? '' : 'es'}, ${st.spots_dropped || 0} dropped as stale`]);
      rows.push(['Channel', st.spots_yielding ? `busy, spots held (last traffic ${st.channel_idle_seconds}s ago)` : (st.channel_idle_seconds === null ? 'no traffic heard yet' : `quiet for ${st.channel_idle_seconds}s`)]);
    }
    byId('rfStation').innerHTML = rows.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(String(v))}</dd>`).join('');
    const users = st.sessions || [];
    byId('rfLinks').innerHTML = users.length
      ? users.map((l) => `<tr><td>${esc(l.call)}</td><td>${esc((l.via || []).join(',') || 'Direct')}</td><td>${esc(l.state)}</td><td>${l.pending_spots || 0}</td></tr>`).join('')
      : '<tr><td colspan="4">No RF users connected.</td></tr>';
    const fmt = (v, u) => (v === null || v === undefined) ? '-' : `${v}${u ? ' ' + u : ''}`;
    byId('rfTiming').innerHTML = (dw.timing || []).map((t) =>
      `<tr><th>${esc(t.name)}</th><td>${fmt(t.conf, t.unit)}${t.conf_is_default ? ' (default)' : ''}</td><td>${fmt(t.app, t.unit)}</td><td>${fmt(t.effective, t.unit)}</td></tr>`).join('');
    const keys = ['MYCALL', 'MODEM', 'ADEVICE', 'PTT', 'KISSPORT', 'AGWPORT', 'IGSERVER'];
    const conf = dw.conf || {};
    const crow = keys.filter((k) => conf[k]).map((k) => [k, conf[k]]);
    Object.entries(dw.conf_counts || {}).forEach(([k, n]) => crow.push([k, `${n} line${n === 1 ? '' : 's'}`]));
    if (crow.length) crow.unshift(['File', dw.conf_path]);
    else crow.push(['direwolf.conf', dw.conf_error || 'not read']);
    byId('rfConf').innerHTML = crow.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(String(v))}</dd>`).join('');
  } catch (err) {
    warn.innerHTML = `<li class="rf-bad">${esc(errText(err))}</li>`;
  }
}
let rfFormDirty = false;
function syncRfSpotFields() {
  const pacing = byId('rfSpotPacing').checked;
  ['rfSpotYieldOn', 'rfSpotBatch', 'rfSpotWait', 'rfSpotGap'].forEach((id) => { byId(id).disabled = !pacing; });
  byId('rfSpotYield').disabled = !pacing || !byId('rfSpotYieldOn').checked;
}
function fillRfForm(c) {
  if (!c || rfFormDirty) return;
  byId('rfEnabled').checked = !!c.enabled;
  byId('rfCall').value = c.node_call || '';
  byId('rfHost').value = c.kiss_host || '';
  byId('rfPort').value = c.kiss_port;
  byId('rfChannel').value = c.kiss_channel;
  byId('rfPaclen').value = c.paclen;
  byId('rfMaxframe').value = c.maxframe;
  byId('rfTxdelay').value = c.txdelay_ms;
  byId('rfTxtail').value = c.txtail_ms;
  byId('rfPersist').value = c.persist;
  byId('rfSlottime').value = c.slottime_ms;
  byId('rfConfPath').value = c.direwolf_conf || '';
  byId('rfSpotPacing').checked = !!c.spot_pacing;
  byId('rfSpotYieldOn').checked = !!c.spot_yield;
  syncRfSpotFields();
  byId('rfSpotBatch').value = c.spot_batch_size;
  byId('rfSpotWait').value = c.spot_max_wait;
  byId('rfSpotGap').value = c.spot_min_gap;
  byId('rfSpotAge').value = c.spot_max_age;
  byId('rfSpotYield').value = c.spot_yield_seconds;
}
byId('rfForm').addEventListener('input', () => { rfFormDirty = true; });
byId('rfSpotPacing').addEventListener('change', syncRfSpotFields);
byId('rfSpotYieldOn').addEventListener('change', syncRfSpotFields);
byId('rfForm').onsubmit = async (ev) => {
  ev.preventDefault();
  const payload = {
    enabled: byId('rfEnabled').checked,
    node_call: byId('rfCall').value.trim().toUpperCase(),
    kiss_host: byId('rfHost').value.trim(),
    kiss_port: byId('rfPort').value,
    kiss_channel: byId('rfChannel').value,
    paclen: byId('rfPaclen').value,
    maxframe: byId('rfMaxframe').value,
    txdelay_ms: byId('rfTxdelay').value,
    txtail_ms: byId('rfTxtail').value,
    persist: byId('rfPersist').value,
    slottime_ms: byId('rfSlottime').value,
    direwolf_conf: byId('rfConfPath').value.trim(),
    spot_pacing: byId('rfSpotPacing').checked,
    spot_yield: byId('rfSpotYieldOn').checked,
    spot_batch_size: byId('rfSpotBatch').value,
    spot_max_wait: byId('rfSpotWait').value,
    spot_min_gap: byId('rfSpotGap').value,
    spot_max_age: byId('rfSpotAge').value,
    spot_yield_seconds: byId('rfSpotYield').value,
  };
  try {
    const r = await j('/api/rf/config', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
    rfFormDirty = false;
    say(r.restarted ? 'RF settings saved; RF interface restarted.' : 'RF settings saved.');
    setTimeout(loadRfStatus, 1500);
    fillRfForm(r.config);
  } catch (err) {
    say(errText(err), false);
  }
};
const SA818_FIELDS = {RX:'sa818Rx', TX:'sa818Tx', TX_TONE:'sa818TxTone', RX_TONE:'sa818RxTone',
  SQUELCH:'sa818Squelch', BW:'sa818Bw', VOLUME:'sa818Volume', EMPHASIS:'sa818Emphasis',
  HIGHPASS:'sa818Highpass', LOWPASS:'sa818Lowpass', PORT:'sa818Port'};
let sa818Loaded = false;
function sa818Fill(c) {
  Object.entries(SA818_FIELDS).forEach(([k, id]) => {
    const el = byId(id);
    let v = c[k] || '';
    if ((k === 'RX' || k === 'TX') && v) v = String(Number(v));
    if (el.tagName === 'SELECT' && v && ![...el.options].some(o => o.value === v)) el.append(new Option(v, v));
    el.value = v;
  });
}
function sa818Log(rows) {
  const pre = byId('sa818Log');
  pre.textContent = (rows || []).map(r => `${r.command} -> ${r.reply || '(no reply)'}${r.ok ? '' : '   <-- refused'}`).join('\\n');
  pre.classList.toggle('hidden', !pre.textContent);
}
async function loadSa818() {
  try {
    const r = await j('/api/sa818', {signal:AbortSignal.timeout(10000)});
    sa818Loaded = true;
    // Only hosts with a radio module (a saved config or the serial port) get the SA818 tab.
    byId('rfTabSa818').classList.toggle('hidden', !(r.conf_exists || r.port_present));
    if (!(r.conf_exists || r.port_present)) setRfGroup('direwolf');
    if (byId('sa818TxTone').options.length === 0) {
      for (const id of ['sa818TxTone', 'sa818RxTone']) {
        const sel = byId(id);
        sel.append(new Option('None', 'none'));
        const ct = document.createElement('optgroup'); ct.label = 'CTCSS (Hz)';
        r.ctcss.forEach(t => ct.append(new Option(t, t)));
        const dcs = document.createElement('optgroup'); dcs.label = 'DCS';
        r.dcs.forEach(d => { dcs.append(new Option(`${d}N`, `${d}N`)); dcs.append(new Option(`${d}I (inverted)`, `${d}I`)); });
        sel.append(ct, dcs);
      }
    }
    byId('sa818Conf').textContent = r.conf_path;
    sa818Fill(r.config);
    const notes = [];
    if (!r.port_present) notes.push(['rf-bad', `No serial port at ${r.port}. Is the radio board plugged in?`]);
    else if (!r.port_usable) notes.push(['rf-bad', `${r.port} is there, but pyCluster may not open it (needs the dialout group).`]);
    if (r.conf_exists && !r.conf_writable) notes.push(['', `${r.conf_path} is read-only for pyCluster: the radio can be programmed, but settings will not be saved. Re-run the installer to fix.`]);
    byId('sa818Warnings').replaceChildren(...notes.map(([cls, text]) => { const li = document.createElement('li'); if (cls) li.className = cls; li.textContent = text; return li; }));
    sa818Log([]);
  } catch (err) {
    if (err && err.status === 401) return;
    byId('sa818Warnings').innerHTML = `<li class="rf-bad">${esc(errText(err))}</li>`;
  }
}
byId('sa818Reload').onclick = () => loadSa818();
byId('sa818Query').onclick = async () => {
  try {
    const r = await j('/api/sa818/query', {method:'POST', headers:{'Content-Type':'application/json'}, body:'{}'});
    const rows = r.ok
      ? [['Radio', r.answers ? 'answers' : `no answer (${r.connect || 'silent'})`], ['Firmware', r.version || '-'],
         ['Signal Now', r.rssi === null ? (r.rssi_raw || '-') : `RSSI ${r.rssi}`]]
      : [['Radio', r.error]];
    byId('sa818Radio').replaceChildren(...rows.flatMap(([k, v]) => { const dt = document.createElement('dt'); dt.textContent = k; const dd = document.createElement('dd'); dd.textContent = v; return [dt, dd]; }));
  } catch (err) { say(errText(err), false); }
};
byId('sa818Form').onsubmit = async (ev) => {
  ev.preventDefault();
  const body = {};
  Object.entries(SA818_FIELDS).forEach(([k, id]) => { body[k] = byId(id).value.trim(); });
  if (!confirm(`Program the radio: receive ${body.RX} MHz, transmit ${body.TX} MHz, tones ${body.TX_TONE}/${body.RX_TONE}? A wrong frequency takes the RF interface off its channel.`)) return;
  try {
    const r = await j('/api/sa818/program', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body)});
    sa818Log(r.log);
    if (r.config) sa818Fill(r.config);
    say(r.ok ? (r.saved ? 'The radio took the settings and they are saved.' : r.error) : r.error, !!r.ok);
  } catch (err) { say(errText(err), false); }
};
byId('rfRefresh').onclick = () => loadRfStatus();
byId('rfApply').onclick = async () => {
  try {
    const r = await j('/api/rf/apply', {method:'POST', headers:{'Content-Type':'application/json'}, body:'{}'});
    say(r.ok ? `Sent to Dire Wolf: ${r.sent}` : (r.error || 'Nothing sent.'), !!r.ok);
    await loadRfStatus();
  } catch (err) {
    say(errText(err), false);
  }
};
byId('peerRefresh').onclick = async () => {
  await loadPeerRows();
  loadRfStatus();
  say('Peer table refreshed.');
};
byId('closePeerModal').onclick = closePeerModal;
byId('newPeer').onclick = () => {
  clearPeerForm();
  openPeerModal();
  say('Ready to create a new outbound peer.');
};
byId('pdisconnect').onclick = async () => {
  const peer = byId('peername').value.trim();
  const r = await j('/api/peer/disconnect', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({peer})});
  say(r && r.ok ? 'Disconnected ' + peer + '.' : 'Peer disconnect failed.', !!(r && r.ok));
  await load();
};
byId('peerDelete').onclick = async () => {
  const peer = byId('peername').value.trim();
  if (!peer) {
    say('A peer name is required before deleting a saved peer.', false);
    return;
  }
  if (!window.confirm('Delete saved peer ' + peer + '? Any live session for this peer will also be disconnected.')) return;
  const r = await j('/api/peer/delete', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({peer})});
  if (r && r.ok) {
    clearPeerForm();
    closePeerModal();
  }
  say(r && r.ok ? 'Deleted peer ' + peer + '.' : 'Peer delete failed.', !!(r && r.ok));
  await load();
};
byId('reset').onclick = async () => {
  const peer = encodeURIComponent(byId('peer').value.trim());
  const r = await j('/api/policydrop/reset' + (peer ? '?peer=' + peer : ''), {method:'POST'});
  say(r && r.ok ? 'Policy drop counters reset.' : 'Policy drop reset failed.', !!(r && r.ok));
  await load();
};
async function postText(path, obj, label) {
  const text = String((obj && obj.text) || '').trim();
  if (!text) {
    say(label + ' text is required.', false);
    return;
  }
  try {
    const r = await jw(path, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(obj)});
    say(r && r.ok ? label + ' posted by ' + r.posted_by + '.' : label + ' failed.', !!(r && r.ok));
    await load();
  } catch (err) {
    say(label + ' failed: ' + errText(err), false);
  }
}
byId('spot').onclick = async () => {
  try {
    const dx_call = byId('dx').value.trim();
    const freq_khz = parseFloat(byId('freq').value.trim());
    const info = byId('info').value;
    const r = await jw('/api/spot', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({freq_khz, dx_call, info})});
    say(r && r.ok ? 'Spot posted by ' + r.posted_by + '.' : 'Spot post failed.', !!(r && r.ok));
    await load();
  } catch (err) {
    say('Spot post failed: ' + errText(err), false);
  }
};
byId('chat').onclick = async () => { await postText('/api/chat', {text: byId('text').value}, 'Chat'); };
byId('announce').onclick = async () => { await postText('/api/announce', {text: byId('text').value, scope: byId('scope').value || 'LOCAL'}, 'Announce'); };
byId('wwv').onclick = async () => { await postText('/api/wwv', {text: byId('text').value}, 'WWV'); };
byId('wx').onclick = async () => { await postText('/api/wx', {text: byId('text').value}, 'WX'); };
byId('protoSave').onclick = async () => {
  const stale_mins = parseInt(byId('pstale').value.trim(), 10);
  const flap_score = parseInt(byId('pflap').value.trim(), 10);
  const flap_window_secs = parseInt(byId('pwindow').value.trim(), 10);
  const r = await j('/api/proto/thresholds', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({stale_mins, flap_score, flap_window_secs})});
  say(r && r.ok ? 'Protocol thresholds saved.' : 'Threshold update failed.', !!(r && r.ok));
  await load();
};
byId('phreset').onclick = async () => {
  const peer = byId('peer').value.trim();
  const url = peer ? '/api/proto/history/reset?peer=' + encodeURIComponent(peer) : '/api/proto/history/reset?all=1';
  const r = await j(url, {method:'POST'});
  say(r && r.ok ? 'Protocol history reset.' : 'Protocol history reset failed.', !!(r && r.ok));
  await load();
};
byId('phload').onclick = load;
async function loadAddressBlocks() {
  const view = byId('addressBlockView').value;
  const rows = await j('/api/address-blocks?view=' + encodeURIComponent(view));
  if (byId('addressBlockView').value !== view) return;
  const now = Date.now() / 1000;
  byId('addressBlockRows').innerHTML = rows.map((row) => {
    const active = !row.removed_epoch && (!row.expires_epoch || row.expires_epoch > now);
    return `<tr><td>${esc(row.network)}</td><td>${esc(row.reason)}<div class="mini">${esc(row.created_by)} • ${esc(fmtEpoch(row.created_epoch))}</div></td><td>${row.expires_epoch ? esc(fmtEpoch(row.expires_epoch)) : 'Permanent'}</td><td>${row.removed_epoch ? 'Removed' : active ? 'Active' : 'Expired'}</td><td>${active ? `<button type="button" data-remove-block="${esc(row.id)}">Remove</button>` : ''}</td></tr>`;
  }).join('') || `<tr><td colspan="5">${view === 'history' ? 'No removed or expired address blocks.' : 'No active address blocks.'}</td></tr>`;
  labelTableCells(byId('addressBlockRows'));
}
byId('blocksReload').onclick = () => loadAddressBlocks().catch((err) => say(errText(err), false));
byId('addressBlockView').onchange = () => loadAddressBlocks().catch((err) => say(errText(err), false));
byId('addressBlockForm').onsubmit = async (event) => {
  event.preventDefault();
  if (!window.confirm('Apply this address block to new telnet connections and web requests, including System Operator access?')) return;
  try {
    await j('/api/address-blocks', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({action:'add', network:byId('blockNetwork').value.trim(), minutes:Number(byId('blockMinutes').value), reason:byId('blockReason').value.trim()})});
    byId('addressBlockView').value = 'active';
    await loadAddressBlocks();
  } catch (err) { say(errText(err), false); }
};
byId('addressBlockRows').onclick = async (event) => {
  const button = event.target.closest('[data-remove-block]');
  if (!button || !window.confirm('Remove this address block?')) return;
  try {
    await j('/api/address-blocks', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({action:'remove', id:Number(button.dataset.removeBlock)})});
    await loadAddressBlocks();
  } catch (err) { say(errText(err), false); }
};
async function loadAdvisories() {
  const rows = await j('/api/py-security-advisories?limit=200');
  const body = byId('advisoryRows');
  body.innerHTML = rows.map((row) => {
    const local = row.local;
    const blocks = row.local_blocks || [];
    const activeBlock = blocks.find((block) => !block.removed_epoch);
    const status = row.disposition === 'dismissed' ? 'Dismissed' : activeBlock ? 'Locally blocked' : row.active ? 'Active' : 'Expired';
    const action = activeBlock && row.block_id === activeBlock.id
      ? `<button type="button" data-advisory-action="unblock" data-advisory-id="${row.id}">Unblock</button>`
      : row.active && !activeBlock && row.disposition !== 'dismissed'
        ? `<button type="button" data-advisory-action="block" data-advisory-id="${row.id}">Block Locally</button>` : '';
    return `<tr><td>${esc(row.address)}<div class="mini">${esc(row.service)}</div></td><td>${esc(row.category)} · ${row.event_count} in ${row.window_seconds}s</td><td>${esc(row.origin_node)} (${local ? 'local' : 'direct peer'})<div class="mini">via ${esc(row.learned_from)} · ${row.reporter_count} reporter(s) · peer blocked: ${row.reporter_local_blocked ? 'yes' : 'no'}</div></td><td>${esc(fmtEpoch(row.first_seen))} – ${esc(fmtEpoch(row.last_seen))}<div class="mini">Expires ${esc(fmtEpoch(row.expires_epoch))}; retained until ${esc(fmtEpoch(row.retained_until))}</div></td><td>${status}${activeBlock ? `<div class="mini">Block #${activeBlock.id}, expires ${activeBlock.expires_epoch ? esc(fmtEpoch(activeBlock.expires_epoch)) : 'never'}</div>` : ''}</td><td>${action} ${row.disposition !== 'dismissed' ? `<button type="button" data-advisory-action="dismiss" data-advisory-id="${row.id}">Dismiss</button>` : ''}</td></tr>`;
  }).join('') || '<tr><td colspan="6">No security advisories in the last 72 hours.</td></tr>';
  labelTableCells(body);
}
byId('advisoriesReload').onclick = () => loadAdvisories().catch((err) => say(errText(err), false));
byId('advisoryRows').onclick = async (event) => {
  const button = event.target.closest('[data-advisory-action]');
  if (!button) return;
  const action = button.dataset.advisoryAction;
  let minutes = 0;
  if (action === 'block') {
    const raw = window.prompt('Local block duration in minutes (1–10080):', '1440');
    if (raw === null) return;
    minutes = Number(raw);
    if (!Number.isInteger(minutes) || minutes < 1 || minutes > 10080) { say('Enter a duration from 1 to 10080 minutes.', false); return; }
  }
  if (!window.confirm(action === 'block' ? 'Apply this local address block to telnet and web access?' : action === 'unblock' ? 'Remove the local block created from this advisory?' : 'Dismiss this advisory?')) return;
  try {
    await j('/api/py-security-advisories', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({id:Number(button.dataset.advisoryId), action, minutes})});
    await loadAdvisories();
    await loadAddressBlocks();
  } catch (err) { say(errText(err), false); }
};
document.querySelectorAll('[data-history-family]').forEach((button) => {
  button.onclick = () => setProtocolHistoryFamily(button.dataset.historyFamily || 'py');
});
const controlHelp = document.createElement('div');
controlHelp.id = 'controlHelp';
controlHelp.hidden = true;
controlHelp.setAttribute('role', 'tooltip');
document.body.appendChild(controlHelp);
let activeHelp = null;
function hideControlHelp() {
  controlHelp.hidden = true;
  if (activeHelp) activeHelp.removeAttribute('aria-describedby');
  activeHelp = null;
}
function showControlHelp(indicator) {
  hideControlHelp();
  activeHelp = indicator;
  indicator.setAttribute('aria-describedby', 'controlHelp');
  controlHelp.textContent = indicator.dataset.help;
  controlHelp.hidden = false;
  const rect = indicator.getBoundingClientRect();
  controlHelp.style.left = Math.max(12, Math.min(rect.left, window.innerWidth - controlHelp.offsetWidth - 12)) + 'px';
  controlHelp.style.top = Math.max(12, Math.min(rect.bottom + 8, window.innerHeight - controlHelp.offsetHeight - 12)) + 'px';
}
function addHelpIndicators() {
  document.querySelectorAll('label[title],button[title],a[title],input[title],select[title],textarea[title],.checkrow[title]').forEach((control) => {
    if (control.closest('.matrix-toggle')) return;
    if (control.closest('#loginGate')) return;
    if (control.matches('button,a') && !['runCleanup','runUpgrade','phreset','reset','rbnAdvanced'].includes(control.id)) {
      if (control.matches('button') && !control.matches('.iconbtn,.py-route-detail')) control.removeAttribute('title');
      return;
    }
    const label = control.matches('.checkrow') ? control.querySelector('label') : control.labels && control.labels[0];
    const host = label || control;
    if (host.matches('input,select,textarea') || host.querySelector('.help-indicator')) return;
    const tip = host.getAttribute('title') || control.getAttribute('title');
    if (!tip) return;
    const indicator = document.createElement('span');
    indicator.className = 'help-indicator';
    indicator.textContent = '?';
    indicator.dataset.help = tip;
    indicator.setAttribute('aria-label', tip);
    if (!host.matches('button,a')) {
      indicator.tabIndex = 0;
      indicator.setAttribute('role', 'button');
    } else {
      host.addEventListener('focus', () => showControlHelp(indicator));
      host.addEventListener('blur', hideControlHelp);
    }
    indicator.addEventListener('mouseenter', () => showControlHelp(indicator));
    indicator.addEventListener('mouseleave', hideControlHelp);
    indicator.addEventListener('focus', () => showControlHelp(indicator));
    indicator.addEventListener('blur', hideControlHelp);
    indicator.addEventListener('click', (event) => {
      event.preventDefault();
      event.stopPropagation();
      showControlHelp(indicator);
    });
    indicator.addEventListener('keydown', (event) => {
      if (event.key === 'Enter' || event.key === ' ') {
        event.preventDefault();
        event.stopPropagation();
        showControlHelp(indicator);
      }
    });
    host.appendChild(indicator);
  });
}
addHelpIndicators();
new MutationObserver(addHelpIndicators).observe(document.body, {childList:true, subtree:true});
document.addEventListener('keydown', (event) => { if (event.key === 'Escape') hideControlHelp(); });
document.addEventListener('click', (event) => { if (!event.target.closest('.help-indicator')) hideControlHelp(); });
window.addEventListener('resize', hideControlHelp);
document.addEventListener('scroll', hideControlHelp, true);
applyTheme(localStorage.getItem(THEME_KEY) || 'dark');
setView((window.location.hash || '#node').slice(1) || 'node');
setNodeGroup('general');
setUserBrowserPanel('local');
setTelemetryPanel('overview');
if (restoreWebSession()) {
  load().catch(() => {
    clearWebSession();
    say('System Operator session expired. Please sign in again.', false);
  });
} else {
  clearWebSession();
}
</script>
</body>
</html>"""

    async def _read_head(self, reader: asyncio.StreamReader) -> tuple[bytes, dict[str, str]]:
        req_line = await reader.readline()
        headers: dict[str, str] = {}
        if not req_line:
            return req_line, headers
        while True:
            line = await reader.readline()
            if line in {b"\r\n", b"\n", b""}:
                break
            if len(headers) >= _MAX_REQUEST_HEADERS:
                raise ValueError("too many request headers")
            text = line.decode("ascii", errors="replace").strip()
            if ":" in text:
                k, v = text.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        return req_line, headers

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            try:
                req_line, headers = await with_head_deadline(self._read_head(reader))
            except Exception:
                writer.close()
                await writer.wait_closed()
                return
            if not req_line:
                writer.close()
                await writer.wait_closed()
                return

            try:
                method, target, _version = req_line.decode("ascii", errors="replace").strip().split(" ", 2)
            except ValueError:
                await self._write_response(writer, 400, self._json({"error": "malformed request"}))
                return

            body = b""
            if await self.store.address_blocked(self._client_ip(headers, writer)):
                self._log_auth_failure(writer, headers, "sysop-web", "", "blocked_ip")
                await self._write_response(writer, 403, self._json({"error": "access denied"}))
                return
            if method == "POST":
                try:
                    content_len = request_content_length(headers.get("content-length"))
                except RequestBodyTooLarge:
                    await self._write_response(writer, 413, self._json({"error": "request body too large"}))
                    return
                except ValueError:
                    await self._write_response(writer, 400, self._json({"error": "invalid content length"}))
                    return
                body = await read_body(reader, content_len)

            if method not in {"GET", "POST"}:
                await self._write_response(writer, 405, self._json({"error": "only GET/POST are supported"}))
                return

            parsed = urlparse(target)
            path = parsed.path
            q = parse_qs(parsed.query)

            if path == "/health":
                await self._write_response(writer, 200, self._json({"ok": True}))
                return

            if path == "/api/auth/login":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                payload = self._parse_json_body(body)
                raw_call = str(payload.get("call", "")).strip()
                special_sysop = raw_call.upper() == "SYSOP"
                call = "SYSOP" if special_sysop else normalize_call(raw_call)
                base_call = call.split("-", 1)[0]
                password = str(payload.get("password", ""))
                if not special_sysop and not is_valid_call(call):
                    self._log_auth_failure(writer, headers, "sysop-web", call, "invalid_callsign")
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                blocked = False
                for candidate in (call, base_call):
                    raw_block = await self.store.get_user_pref(candidate, "blocked_login")
                    if str(raw_block or "").strip().lower() in {"1", "on", "yes", "true"}:
                        blocked = True
                        break
                if blocked:
                    self._log_auth_failure(writer, headers, "sysop-web", call, "blocked_login")
                    await self._write_response(writer, 401, self._json({"error": "login blocked"}))
                    return
                if not await self._access_allowed(call, "web", "login"):
                    self._log_auth_failure(writer, headers, "sysop-web", call, "web_login_not_allowed")
                    await self._write_response(writer, 401, self._json({"error": "web login not allowed"}))
                    return
                is_admin_candidate = False if special_sysop else await self._admin_privileged_call(call)
                reg = await self.store.get_user_registry(call)
                if not special_sysop and not is_admin_candidate and reg is None:
                    self._log_auth_failure(writer, headers, "sysop-web", call, "registration_required")
                    await self._write_response(writer, 403, self._json({"error": "registration required"}))
                    return
                if not special_sysop and not is_admin_candidate and not _has_valid_email(str(reg["email"] or "")):
                    self._log_auth_failure(writer, headers, "sysop-web", call, "valid_email_required")
                    await self._write_response(writer, 403, self._json({"error": "valid email required"}))
                    return
                if not special_sysop and not is_admin_candidate and self.config.node.verified_email_required_for_web:
                    state, verified_epoch, _remaining = await registration_state(self.store, call)
                    if verified_epoch <= 0 or state != "verified":
                        self._log_auth_failure(writer, headers, "sysop-web", call, "email_verification_required")
                        await self._write_response(writer, 403, self._json({"error": "email verification required"}))
                        return
                expected = await self.store.get_user_pref(call, "password")
                # A stored password is mandatory for every account, SYSOP included.
                # Exempting SYSOP here would hand out a session to any caller on a
                # node whose bootstrap password had never been seeded.
                if expected is None or not str(expected).strip():
                    self._log_auth_failure(writer, headers, "sysop-web", call, "password_setup_required")
                    await self._write_response(writer, 403, self._json({"error": "password setup required"}))
                    return
                stored_password = str(expected)
                if not await verify_password_async(password, stored_password):
                    self._log_auth_failure(writer, headers, "sysop-web", call, "bad_password")
                    await self._write_response(writer, 401, self._json({"error": "login failed"}))
                    return
                is_sysop = is_admin_candidate or await self._admin_privileged_call(call)
                if not is_password_hash(stored_password):
                    await self.store.set_user_pref(call, "password", await hash_password_async(password), int(time.time()))
                if await self._mfa_required_for_call(call, is_sysop=is_sysop):
                    challenge_id = str(payload.get("challenge_id", "")).strip()
                    otp = str(payload.get("otp", "")).strip()
                    totp_secret = await self._totp_secret_for_call(call)
                    if totp_secret:
                        if not otp:
                            LOG.info("sysop web mfa required call=%s method=totp", call)
                            await self._write_response(
                                writer,
                                202,
                                self._json({"ok": False, "mfa_required": True, "mfa_method": "totp"}),
                            )
                            return
                        if not await verify_totp_once(self.store, call, totp_secret, otp):
                            self._log_auth_failure(writer, headers, "sysop-web", call, "mfa_invalid_totp")
                            await self._write_response(writer, 401, self._json({"error": "invalid code"}))
                            return
                    else:
                        email = await self._email_for_call(call)
                        if not email:
                            self._log_auth_failure(writer, headers, "sysop-web", call, "mfa_email_missing")
                            await self._write_response(writer, 401, self._json({"error": "mfa email not configured"}))
                            return
                        if not self._smtp.enabled():
                            await self._write_response(writer, 503, self._json({"error": "mfa delivery not configured"}))
                            return
                        if not challenge_id or not otp:
                            try:
                                challenge_id, expires_epoch = await self._mfa.issue(call=call, email=email, purpose="sysop-web")
                            except Exception:
                                LOG.exception("sysop web mfa delivery failed call=%s", call)
                                await self._write_response(writer, 503, self._json({"error": "mfa delivery failed"}))
                                return
                            LOG.info("sysop web mfa required call=%s method=email", call)
                            await self._write_response(
                                writer,
                                202,
                                self._json({"ok": False, "mfa_required": True, "mfa_method": "email", "challenge_id": challenge_id, "expires_epoch": expires_epoch}),
                            )
                            return
                        ok, reason = await self._mfa.verify(challenge_id=challenge_id, call=call, purpose="sysop-web", otp=otp)
                        if not ok:
                            self._log_auth_failure(writer, headers, "sysop-web", call, "mfa_" + reason.replace(" ", "_"))
                            await self._write_response(writer, 401, self._json({"error": reason}))
                            return
                token, exp = self._issue_web_token(call, is_sysop=is_sysop)
                await self.store.record_login(
                    call,
                    int(time.time()),
                    describe_session_path(
                        "sysop-web",
                        writer.get_extra_info("peername") if hasattr(writer, "get_extra_info") else None,
                        writer.get_extra_info("sockname") if hasattr(writer, "get_extra_info") else None,
                        self._client_ip(headers, writer),
                    ),
                )
                self._audit("sysop", f"{call} logged in to System Operator web")
                await self._write_response(
                    writer,
                    200,
                    self._json({"ok": True, "call": call, "token": token, "expires_epoch": exp, "sysop": is_sysop}),
                )
                return

            if path == "/api/auth/logout":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                self._revoke_web_token(headers)
                await self._write_response(writer, 200, self._json({"ok": True}))
                return

            if path == "/api/stats":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                uptime = datetime.now(timezone.utc) - self.started_at
                self._cleanup_web_sessions()
                body = {
                    "node": self.config.node.node_call,
                    "uptime_seconds": int(uptime.total_seconds()),
                    "sessions": int(self.session_count_fn()),
                    "web_sessions": int(len(self._web_sessions)),
                    "spots": await self.store.count_spots(),
                }
                await self._write_response(writer, 200, self._json(body))
                return

            if path == "/api/audit":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                limit = self._parse_limit(q, "limit", default=20, low=1, high=200)
                category = str(q.get("category", [""])[0]).strip().lower()
                allowed = {"sysop", "user", "web", "config", "control", "connect", "disconnect"}
                categories = {category} if category in allowed else None
                rows = self.audit_rows_fn(limit, categories) if self.audit_rows_fn else []
                await self._write_response(writer, 200, self._json(rows))
                return

            if path == "/api/rbn/status":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                status = self.rbn_status_fn() if self.rbn_status_fn else {"enabled": bool(self.config.rbn.enabled), "state": "unavailable"}
                await self._write_response(writer, 200, self._json(status))
                return

            if path.startswith("/api/sa818"):
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                from . import sa818
                if path == "/api/sa818" and method == "GET":
                    await self._write_response(writer, 200, self._json(await asyncio.to_thread(sa818.report)))
                    return
                if path == "/api/sa818/query" and method == "POST":
                    await self._write_response(writer, 200, self._json(await asyncio.to_thread(sa818.console_query)))
                    return
                if path == "/api/sa818/program" and method == "POST":
                    payload = self._parse_json_body(body)
                    if not isinstance(payload, dict):
                        await self._write_response(writer, 400, self._json({"error": "bad request"}))
                        return
                    result = await asyncio.to_thread(sa818.console_program, payload)
                    if result.get("ok"):
                        c = result["config"]
                        self._audit("config", f"{self._authorized_call(headers)} programmed the SA818: rx {c['RX']} tx {c['TX']} "
                                              f"tones {c['TX_TONE']}/{c['RX_TONE']} squelch {c['SQUELCH']} {c['BW']}")
                    await self._write_response(writer, 200, self._json(result))
                    return
                await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                return

            if path == "/api/rf/status":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                await self._write_response(writer, 200, self._json(await self._rf_status_json()))
                return

            if path == "/api/rf/config":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                payload = self._parse_json_body(body)
                candidate = replace(self.config.rf)
                try:
                    apply_rf_settings(candidate, payload)
                except ValueError as exc:
                    await self._write_response(writer, 400, self._json({"error": str(exc)}))
                    return
                previous = self.config.rf
                self.config.rf = candidate
                if self.config_path:
                    try:
                        save_config(self.config_path, self.config)
                    except Exception as exc:
                        self.config.rf = previous
                        await self._write_response(writer, 500, self._json({"error": f"config save failed: {exc}"}))
                        return
                restarted = False
                # Spot pacing applies to sessions already up; anything else restarts the RF interface.
                link_changed = replace(candidate, spot_pacing=previous.spot_pacing, spot_yield=previous.spot_yield,
                                       spot_batch_size=previous.spot_batch_size,
                                       spot_max_wait=previous.spot_max_wait, spot_min_gap=previous.spot_min_gap,
                                       spot_max_age=previous.spot_max_age,
                                       spot_yield_seconds=previous.spot_yield_seconds) != previous
                if self.rf_reconfigure_fn and candidate != previous:
                    try:
                        await self.rf_reconfigure_fn(restart=link_changed)
                        restarted = link_changed
                    except Exception as exc:
                        await self._write_response(writer, 500, self._json({"error": f"RF restart failed: {exc}"}))
                        return
                self._audit("config", f"{self._authorized_call(headers)} updated RF settings (enabled={candidate.enabled})")
                await self._write_response(writer, 200, self._json({"ok": True, "restarted": restarted, **(await self._rf_status_json())}))
                return

            if path == "/api/rf/apply":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                rf = self.config.rf
                if not rf.enabled:
                    await self._write_response(writer, 200, self._json({"ok": False, "error": "The RF interface is off."}))
                    return
                result = await apply_kiss_params(rf.kiss_host, int(rf.kiss_port), rf, int(rf.kiss_channel))
                if result.get("ok"):
                    self._audit("config", f"{self._authorized_call(headers)} sent KISS timing to the RF TNC")
                await self._write_response(writer, 200, self._json(result))
                return

            if path == "/api/address-blocks":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if method == "POST":
                    payload = self._parse_json_body(body)
                    actor = self._authorized_call(headers)
                    try:
                        if payload.get("action") == "remove":
                            block_id = int(payload["id"])
                            if await self.store.remove_address_block(block_id, actor):
                                self._audit("sysop", f"{actor} removed address block {block_id}")
                        elif payload.get("action") == "add":
                            block_id = await self.store.add_address_block(str(payload.get("network", "")), str(payload.get("reason", "")), actor, int(payload.get("minutes", 0)))
                            self._audit("sysop", f"{actor} applied address block {block_id} for {payload.get('network', '')}")
                        else:
                            raise ValueError("Invalid address block action")
                    except (ValueError, TypeError, KeyError) as exc:
                        await self._write_response(writer, 400, self._json({"error": str(exc)}))
                        return
                history = q.get("view", ["active"])[0] == "history"
                rows = await self.store.list_address_blocks(history=history)
                if history:
                    now = int(time.time())
                    rows = [row for row in rows if row["removed_epoch"] or (row["expires_epoch"] and row["expires_epoch"] <= now)]
                await self._write_response(writer, 200, self._json(rows))
                return

            if path == "/api/py-security-advisories":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if method == "GET":
                    rows = await self.store.list_py_security_advisories(self._parse_limit(q, "limit", default=200, low=1, high=500))
                    for row in rows:
                        row["local"] = row["origin_node"] == self.config.node.node_call
                    await self._write_response(writer, 200, self._json(rows))
                    return
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                payload = self._parse_json_body(body)
                actor = self._authorized_call(headers)
                try:
                    advisory_id = int(payload["id"])
                    row = await self.store.get_py_security_advisory(advisory_id)
                    if not row:
                        raise ValueError("advisory not found")
                    action = str(payload.get("action", ""))
                    if action == "block":
                        if int(row["expires_epoch"]) <= int(time.time()):
                            raise ValueError("advisory has expired")
                        minutes = int(payload.get("minutes", 0))
                        if not 1 <= minutes <= 10080:
                            raise ValueError("block duration must be 1 to 10080 minutes")
                        advisory_network = ipaddress.ip_network(row["address"], strict=False)
                        for block in await self.store.list_address_blocks():
                            block_network = ipaddress.ip_network(block["network"])
                            if advisory_network.version == block_network.version and advisory_network.subnet_of(block_network):
                                raise ValueError(f"address already covered by local block {block['id']}")
                        block_id = await self.store.add_address_block(row["address"], f"PY15 advisory {advisory_id} from {row['origin_node']}", actor, minutes)
                        if not await self.store.set_py_security_disposition(advisory_id, "blocked", actor, block_id):
                            await self.store.remove_address_block(block_id, actor)
                            raise ValueError("advisory expired before block could be recorded")
                        self._audit("sysop", f"{actor} applied address block {block_id} for PY15 advisory {advisory_id} until {int(time.time()) + minutes * 60}")
                    elif action == "unblock":
                        block_id = int(row["block_id"])
                        if not block_id or not await self.store.remove_address_block(block_id, actor):
                            raise ValueError("advisory block is not active")
                        await self.store.set_py_security_disposition(advisory_id, "unblocked", actor)
                        self._audit("sysop", f"{actor} removed address block {block_id} for PY15 advisory {advisory_id}")
                    elif action == "dismiss":
                        await self.store.set_py_security_disposition(advisory_id, "dismissed", actor, int(row["block_id"]))
                        self._audit("sysop", f"{actor} dismissed PY15 advisory {advisory_id}")
                    else:
                        raise ValueError("invalid advisory action")
                except (KeyError, TypeError, ValueError) as exc:
                    await self._write_response(writer, 400, self._json({"error": str(exc)}))
                    return
                await self._write_response(writer, 200, self._json({"ok": True}))
                return

            if path == "/api/security":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                limit = self._parse_limit(q, "limit", default=20, low=1, high=200)
                auth_rows = self._read_recent_auth_failures(limit)
                login_rows = await self._recent_login_rows(limit)
                ban_rows = await asyncio.to_thread(self._fail2ban_ban_rows)
                await self._write_response(writer, 200, self._json({"auth_failures": auth_rows, "logins": login_rows, "bans": ban_rows}))
                return

            if path == "/api/node/presentation":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if method == "GET":
                    await self._write_response(writer, 200, self._json(self._node_presentation_json(await self._node_presentation())))
                    return
                if method == "POST":
                    payload = self._parse_json_body(body)
                    now = int(time.time())
                    fields = {
                        "node_call": "",
                        "node_alias": "",
                        "owner_name": "",
                        "qth": "",
                        "node_locator": "",
                        "telnet_ports": "",
                        "branding_name": "",
                        "welcome_title": "",
                        "welcome_body": "",
                        "login_tip": "",
                        "show_status_after_login": "off",
                        "require_password": "off",
                        "registration_required": "off",
                        "verified_email_required_for_web": "off",
                        "verified_email_required_for_telnet": "off",
                        "initial_grace_logins": "5",
                        "smtp_host": "",
                        "smtp_port": "587",
                        "smtp_username": "",
                        "smtp_password": "",
                        "smtp_from_addr": "",
                        "smtp_from_name": "pyCluster",
                        "smtp_starttls": "on",
                        "smtp_use_ssl": "off",
                        "smtp_timeout_seconds": "10",
                        "qrz_username": "",
                        "qrz_password": "",
                        "qrz_agent": "",
                        "qrz_api_url": "https://xmldata.qrz.com/xml/current/",
                        "satellite_keps_path": "./data/keps.txt",
                        "satellite_prediction_hours": "24",
                        "satellite_pass_step_seconds": "60",
                        "satellite_min_elevation_deg": "0",
                        "rbn_enabled": "off",
                        "rbn_host": "",
                        "rbn_port": "7000",
                        "rbn_ports": "",
                        "rbn_feeds": "",
                        "rbn_callsign": "",
                        "rbn_password": "",
                        "rbn_source_node": "RBN",
                        "rbn_startup_commands": "",
                        "rbn_reconnect_seconds": "60",
                        "mfa_enabled": "off",
                        "mfa_require_for_sysop": "off",
                        "mfa_require_for_users": "off",
                        "mfa_issuer": "pyCluster",
                        "mfa_otp_ttl_seconds": "600",
                        "mfa_otp_length": "6",
                        "mfa_max_attempts": "5",
                        "mfa_resend_cooldown_seconds": "30",
                        "retention_enabled": "on",
                        "retention_spots_days": "30",
                        "retention_messages_days": "90",
                        "retention_bulletins_days": "30",
                        "retention_proto_logs_days": "14",
                        "retention_proto_log_level": "full",
                        "retention_stale_users_enabled": "off",
                        "retention_stale_users_days": "365",
                        "support_contact": "",
                        "website_url": "",
                        "public_ip_address": "",
                        "public_ipv6_address": "",
                        "motd": "",
                        "prompt_template": "",
                    }
                    pref_key_map = {
                        "retention_enabled": "retention.enabled",
                        "retention_spots_days": "retention.spots_days",
                        "retention_messages_days": "retention.messages_days",
                        "retention_bulletins_days": "retention.bulletins_days",
                        "retention_proto_logs_days": "retention.proto_logs_days",
                        "retention_proto_log_level": "retention.proto_log_level",
                        "retention_stale_users_enabled": "retention.stale_users_enabled",
                        "retention_stale_users_days": "retention.stale_users_days",
                    }
                    old_node_call = self.config.node.node_call
                    cfg_updates: dict[str, object] = {}
                    smtp_updates: dict[str, object] = {}
                    qrz_updates: dict[str, object] = {}
                    satellite_updates: dict[str, object] = {}
                    rbn_updates: dict[str, object] = {}
                    mfa_updates: dict[str, object] = {}
                    telnet_ports_value: tuple[int, ...] | None = None
                    for key in fields:
                        if key not in payload:
                            continue
                        if key in {"show_status_after_login", "require_password", "registration_required", "verified_email_required_for_web", "verified_email_required_for_telnet", "retention_enabled", "retention_stale_users_enabled", "smtp_starttls", "smtp_use_ssl", "rbn_enabled", "mfa_enabled", "mfa_require_for_sysop", "mfa_require_for_users"}:
                            flag = bool(payload.get(key, False))
                            val = "on" if flag else "off"
                            if key in _CONFIG_AUTH_NODE_FIELDS:
                                cfg_updates[key] = flag
                            elif key.startswith("smtp_"):
                                smtp_updates[key[5:]] = flag
                            elif key.startswith("qrz_"):
                                qrz_updates[key[4:]] = flag
                            elif key.startswith("rbn_"):
                                rbn_updates[key[4:]] = flag
                            elif key.startswith("mfa_"):
                                mfa_updates[key[4:]] = flag
                        elif key in {"initial_grace_logins", "retention_spots_days", "retention_messages_days", "retention_bulletins_days", "retention_proto_logs_days", "retention_stale_users_days", "smtp_port", "smtp_timeout_seconds", "satellite_prediction_hours", "satellite_pass_step_seconds", "satellite_min_elevation_deg", "rbn_port", "rbn_reconnect_seconds", "mfa_otp_ttl_seconds", "mfa_otp_length", "mfa_max_attempts", "mfa_resend_cooldown_seconds"}:
                            try:
                                number = float(payload.get(key, fields[key])) if key == "satellite_min_elevation_deg" else int(payload.get(key, fields[key]))
                            except Exception:
                                await self._write_response(writer, 400, self._json({"error": f"invalid {key}"}))
                                return
                            if key == "initial_grace_logins":
                                number = max(0, min(100, number))
                                cfg_updates[key] = number
                            elif key == "smtp_port":
                                number = max(1, min(65535, number))
                                smtp_updates["port"] = number
                            elif key == "smtp_timeout_seconds":
                                number = max(1, min(120, number))
                                smtp_updates["timeout_seconds"] = number
                            elif key == "satellite_prediction_hours":
                                number = max(1, min(168, int(number)))
                                satellite_updates["prediction_hours"] = number
                            elif key == "satellite_pass_step_seconds":
                                number = max(15, min(600, int(number)))
                                satellite_updates["pass_step_seconds"] = number
                            elif key == "satellite_min_elevation_deg":
                                number = max(0.0, min(90.0, float(number)))
                                satellite_updates["min_elevation_deg"] = number
                            elif key == "rbn_port":
                                number = max(1, min(65535, int(number)))
                                rbn_updates["port"] = number
                            elif key == "rbn_reconnect_seconds":
                                number = max(5, min(3600, int(number)))
                                rbn_updates["reconnect_seconds"] = number
                            elif key == "mfa_otp_ttl_seconds":
                                number = max(60, min(3600, number))
                                mfa_updates["otp_ttl_seconds"] = number
                            elif key == "mfa_otp_length":
                                number = max(6, min(8, number))
                                mfa_updates["otp_length"] = number
                            elif key == "mfa_max_attempts":
                                number = max(1, min(10, number))
                                mfa_updates["max_attempts"] = number
                            elif key == "mfa_resend_cooldown_seconds":
                                number = max(0, min(600, number))
                                mfa_updates["resend_cooldown_seconds"] = number
                            val = str(number)
                        elif key == "telnet_ports":
                            try:
                                ports = parse_telnet_ports(payload.get(key, ""), fallback=self.config.telnet.port)
                            except Exception:
                                await self._write_response(writer, 400, self._json({"error": "invalid telnet_ports"}))
                                return
                            val = ",".join(str(p) for p in ports)
                            telnet_ports_value = tuple(ports)
                            cfg_updates[key] = tuple(ports)
                        else:
                            val = str(payload.get(key, "")).strip()
                            if key == "retention_proto_log_level" and val not in {"full", "events", "off"}:
                                await self._write_response(writer, 400, self._json({"error": "invalid retention_proto_log_level"}))
                                return
                            if key in {"node_call", "node_alias", "node_locator"}:
                                val = val.upper()
                            if key == "public_ip_address" and val:
                                try:
                                    ip = ipaddress.ip_address(val)
                                except ValueError:
                                    await self._write_response(writer, 400, self._json({"error": "invalid public_ip_address"}))
                                    return
                                if ip.version != 4:
                                    await self._write_response(writer, 400, self._json({"error": "invalid public_ip_address"}))
                                    return
                            if key == "public_ipv6_address" and val:
                                try:
                                    ip = ipaddress.ip_address(val)
                                except ValueError:
                                    await self._write_response(writer, 400, self._json({"error": "invalid public_ipv6_address"}))
                                    return
                                if ip.version != 6:
                                    await self._write_response(writer, 400, self._json({"error": "invalid public_ipv6_address"}))
                                    return
                            if key == "prompt_template" and len(val) > 256:
                                await self._write_response(writer, 400, self._json({"error": "prompt_template too long"}))
                                return
                            if key in _CONFIG_AUTH_NODE_FIELDS:
                                cfg_updates[key] = val
                            elif key.startswith("smtp_"):
                                smtp_updates[key[5:]] = val
                            elif key.startswith("qrz_"):
                                qrz_updates[key[4:]] = val
                            elif key.startswith("satellite_"):
                                satellite_updates[key[10:]] = val
                            elif key.startswith("rbn_"):
                                if key == "rbn_startup_commands":
                                    rbn_updates["startup_commands"] = tuple(cmd.strip() for cmd in str(payload.get(key, "")).splitlines() if cmd.strip())
                                elif key == "rbn_ports":
                                    rbn_updates["ports"] = parse_telnet_ports(val, int(self.config.rbn.port or 7000)) if val else ()
                                elif key == "rbn_feeds":
                                    feeds: list[RBNFeedConfig] = []
                                    for line in str(payload.get(key, "")).splitlines():
                                        parts = [part.strip() for part in line.split(",")]
                                        if len(parts) != 3 or not any(parts):
                                            continue
                                        try:
                                            port = int(parts[2])
                                        except ValueError:
                                            await self._write_response(writer, 400, self._json({"error": "invalid rbn_feeds"}))
                                            return
                                        if not parts[1] or not (0 < port <= 65535):
                                            await self._write_response(writer, 400, self._json({"error": "invalid rbn_feeds"}))
                                            return
                                        feeds.append(RBNFeedConfig(name=parts[0], host=parts[1], port=port))
                                    rbn_updates["feeds"] = tuple(feeds)
                                else:
                                    rbn_updates[key[4:]] = val
                            elif key.startswith("mfa_"):
                                mfa_updates[key[4:]] = val
                        if key not in _CONFIG_AUTH_NODE_FIELDS:
                            if not key.startswith("smtp_") and not key.startswith("qrz_") and not key.startswith("satellite_") and not key.startswith("rbn_") and not key.startswith("mfa_"):
                                await self.store.set_user_pref(
                                    self.config.node.node_call,
                                    pref_key_map.get(key, key),
                                    val,
                                    now,
                                )
                    config_changed = bool(cfg_updates or smtp_updates or qrz_updates or satellite_updates or rbn_updates or mfa_updates)
                    if cfg_updates:
                        if "node_call" in cfg_updates:
                            new_node_call = str(cfg_updates["node_call"]).strip().upper()
                            if not new_node_call:
                                await self._write_response(writer, 400, self._json({"error": "node_call is required"}))
                                return
                            if new_node_call != old_node_call:
                                await self.store.rename_call_namespace(old_node_call, new_node_call)
                                await self.store.rename_user_registry(old_node_call, new_node_call, now)
                                self.config.node.node_call = new_node_call
                        for key, value in cfg_updates.items():
                            if key == "telnet_ports":
                                ports = tuple(int(p) for p in value)
                                self.config.telnet.ports = ports
                                if ports:
                                    self.config.telnet.port = ports[0]
                                continue
                            if hasattr(self.config.node, key):
                                setattr(self.config.node, key, value)
                    for key, value in smtp_updates.items():
                        if hasattr(self.config.smtp, key):
                            setattr(self.config.smtp, key, value)
                    for key, value in qrz_updates.items():
                        if hasattr(self.config.qrz, key):
                            setattr(self.config.qrz, key, value)
                    for key, value in satellite_updates.items():
                        if hasattr(self.config.satellite, key):
                            setattr(self.config.satellite, key, value)
                    for key, value in rbn_updates.items():
                        if hasattr(self.config.rbn, key):
                            setattr(self.config.rbn, key, value)
                    for key, value in mfa_updates.items():
                        if hasattr(self.config.mfa, key):
                            setattr(self.config.mfa, key, value)
                    if config_changed and self.config_updated_fn:
                        try:
                            self.config_updated_fn()
                        except Exception:
                            LOG.exception("runtime config update callback failed")
                    if smtp_updates or mfa_updates:
                        self._smtp = SMTPMailer(self.config.smtp)
                        self._mfa = EmailOtpManager(self.config.mfa, self._smtp.send_code, self.store)
                    if config_changed and self.config_path:
                        try:
                            save_config(self.config_path, self.config)
                        except Exception as exc:
                            await self._write_response(writer, 500, self._json({"error": f"config save failed: {exc}"}))
                            return
                    self._audit("config", f"{self._authorized_call(headers)} updated node presentation settings")
                    if "telnet_ports" in payload and self.telnet_rebind_fn:
                        try:
                            ports = telnet_ports_value or parse_telnet_ports(payload.get("telnet_ports", ""), fallback=self.config.telnet.port)
                            await self.telnet_rebind_fn(tuple(ports))
                        except Exception as exc:
                            await self._write_response(writer, 500, self._json({"error": f"telnet rebind failed: {exc}"}))
                            return
                    if rbn_updates and self.rbn_reconfigure_fn:
                        try:
                            await self.rbn_reconfigure_fn()
                        except Exception as exc:
                            await self._write_response(writer, 500, self._json({"error": f"rbn reconfigure failed: {exc}"}))
                            return
                    await self._write_response(writer, 200, self._json({"ok": True, **self._node_presentation_json(await self._node_presentation())}))
                    return
                await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                return

            if path == "/api/node/taxonomy":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if method == "GET":
                    await self._write_response(writer, 200, self._json(self._taxonomy_json()))
                    return
                if method == "POST":
                    payload = self._parse_json_body(body)
                    mode_order = payload.get("mode_order", [])
                    mode_rules = payload.get("mode_rules", [])
                    activity_rules = payload.get("activity_rules", [])
                    comment_tags = payload.get("comment_tags", [])
                    rare_entities = payload.get("rare_entities", [])
                    if not all(isinstance(v, list) for v in (mode_order, mode_rules, activity_rules, comment_tags, rare_entities)):
                        await self._write_response(writer, 400, self._json({"error": "taxonomy fields must be arrays"}))
                        return
                    clean = {
                        "mode_order": [str(item).strip().upper() for item in mode_order if str(item).strip()],
                        "mode_rules": [
                            {
                                "pattern": str(row.get("pattern", "")).strip(),
                                "value": str(row.get("value", "")).strip().upper(),
                                "button": str(row.get("button", row.get("value", ""))).strip().upper(),
                            }
                            for row in mode_rules
                            if isinstance(row, dict) and str(row.get("pattern", "")).strip() and str(row.get("value", "")).strip()
                        ],
                        "activity_rules": [
                            {
                                "pattern": str(row.get("pattern", "")).strip(),
                                "value": str(row.get("value", "")).strip().upper(),
                                "button": str(row.get("button", row.get("value", ""))).strip().upper(),
                            }
                            for row in activity_rules
                            if isinstance(row, dict) and str(row.get("pattern", "")).strip() and str(row.get("value", "")).strip()
                        ],
                        "comment_tags": [
                            {
                                "pattern": str(row.get("pattern", "")).strip(),
                                "label": str(row.get("label", "")).strip(),
                                "button": str(row.get("button", row.get("label", ""))).strip(),
                                "color": str(row.get("color", "")).strip() or "#58a6ff",
                            }
                            for row in comment_tags
                            if isinstance(row, dict) and str(row.get("pattern", "")).strip() and str(row.get("label", "")).strip()
                        ],
                        "rare_entities": [str(item).strip() for item in rare_entities if str(item).strip()],
                    }
                    try:
                        self._save_taxonomy(clean)
                    except Exception as exc:
                        await self._write_response(writer, 500, self._json({"error": f"taxonomy save failed: {exc}"}))
                        return
                    self._audit("config", f"{self._authorized_call(headers)} updated taxonomy settings")
                    await self._write_response(writer, 200, self._json({"ok": True, **self._taxonomy_json()}))
                    return
                await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                return

            if path == "/api/upgrade/status":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                await self._write_response(writer, 200, self._json(self._upgrade_status_json()))
                return

            if path == "/api/upgrade/request":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                current = read_upgrade_status(self._upgrade_paths.status_path)
                if str(current.get("state", "")).strip() == "running":
                    await self._write_response(writer, 409, self._json({"error": "upgrade already running"}))
                    return
                requested_by = self._web_call_from_headers(headers) or "SYSOP"
                self.upgrade_source_root = source_repo_root(self.repo_root)
                request = queue_upgrade_request(
                    self._upgrade_paths.request_path,
                    requested_by=requested_by,
                    current_version=__version__,
                    source_repo_root=str(self.upgrade_source_root),
                )
                self._audit("control", f"{requested_by} queued a system upgrade")
                await self._write_response(writer, 200, self._json({"ok": True, "queued": True, "request": request}))
                return

            if path == "/api/maintenance/cleanup":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                node_cfg = await self.store.list_user_prefs(self.config.node.node_call)
                now = int(time.time())
                enabled = str(node_cfg.get("retention.enabled", "")).strip().lower() in {"1", "on", "yes", "true"}
                if not enabled:
                    await self._write_response(writer, 400, self._json({"error": "automatic cleanup is disabled"}))
                    return
                def _to_int(v: str | object, default: int) -> int:
                    try:
                        return max(1, min(3650, int(str(v or "").strip())))
                    except Exception:
                        return default
                removed = await self.store.apply_retention(
                    now,
                    spots_days=_to_int(node_cfg.get("retention.spots_days"), 30),
                    messages_days=_to_int(node_cfg.get("retention.messages_days"), 90),
                    bulletins_days=_to_int(node_cfg.get("retention.bulletins_days"), 30),
                )
                stale_users_enabled = str(node_cfg.get("retention.stale_users_enabled", "")).strip().lower() in {"1", "on", "yes", "true"}
                removed["users"] = 0
                if stale_users_enabled:
                    removed["users"] = await self._prune_stale_users(
                        now,
                        stale_days=_to_int(node_cfg.get("retention.stale_users_days"), 365),
                    )
                await self.store.set_user_pref(self.config.node.node_call, "retention.last_run_epoch", str(now), now)
                await self.store.set_user_pref(
                    self.config.node.node_call,
                    "retention.last_result",
                    json.dumps(removed, separators=(",", ":"), ensure_ascii=True),
                    now,
                )
                self._audit(
                    "control",
                    f"{self._authorized_call(headers)} ran retention cleanup spots={removed.get('spots', 0)} messages={removed.get('messages', 0)} bulletins={removed.get('bulletins', 0)} users={removed.get('users', 0)}",
                )
                await self._write_response(writer, 200, self._json({"ok": True, "removed": removed}))
                return

            if path in {"/api/mfa/test-email", "/api/node/smtp-test"}:
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if not self._smtp.enabled():
                    await self._write_response(writer, 503, self._json({"error": "smtp not configured"}))
                    return
                payload = self._parse_json_body(body)
                email = str(payload.get("email", "")).strip()
                call = normalize_call(str(payload.get("call", "")).strip()) or normalize_call(self.config.node.node_call) or "UNKNOWN"
                if "@" not in email or email.startswith("@") or email.endswith("@"):
                    await self._write_response(writer, 400, self._json({"error": "valid email is required"}))
                    return
                issuer = self.config.mfa.issuer.strip() or "pyCluster"
                try:
                    self._smtp.send_code(
                        email,
                        f"{issuer} SMTP test for {call}",
                        (
                            f"This is a test email from {issuer} for {call}.\n\n"
                            "Your SMTP configuration is working.\n"
                        ),
                    )
                except Exception:
                    LOG.exception("sysop smtp test email failed call=%s email=%s", call, email)
                    await self._write_response(writer, 503, self._json({"error": "smtp delivery failed"}))
                    return
                self._audit("config", f"{self._authorized_call(headers)} sent SMTP test email to {call} <{email}>")
                await self._write_response(writer, 200, self._json({"ok": True, "call": call, "email": email}))
                return

            if path == "/api/users":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if method == "GET":
                    limit = self._parse_limit(q, "limit", default=25, low=1, high=200)
                    offset = self._parse_limit(q, "offset", default=0, low=0, high=100000)
                    privilege = str(q.get("privilege", [""])[0]).strip().lower()
                    exclude_privilege = str(q.get("exclude_privilege", [""])[0]).strip().lower()
                    if exclude_privilege == "admin":
                        exclude_privilege = "sysop"
                    exclude_blocked = str(q.get("exclude_blocked", [""])[0]).strip().lower() in {"1", "on", "yes", "true"}
                    clusters_only = str(q.get("clusters", [""])[0]).strip().lower() in {"1", "on", "yes", "true"}
                    exclude_clusters = str(q.get("exclude_clusters", [""])[0]).strip().lower() in {"1", "on", "yes", "true"}
                    search = str(q.get("search", [""])[0]).strip()
                    blocked_only = str(q.get("blocked", [""])[0]).strip().lower() in {"1", "on", "yes", "true"}
                    locked_only = str(q.get("locked", [""])[0]).strip().lower() in {"1", "on", "yes", "true"}
                    cluster_families = {"pycluster", "dxspider", "dxnet", "arcluster", "clx"}
                    if blocked_only or locked_only or exclude_privilege or exclude_blocked or clusters_only or exclude_clusters:
                        rows = await self.store.list_user_registry(limit=1000, offset=0, privilege=privilege, search=search)
                        body_all = [await self._user_registry_json(r) for r in rows]
                        if exclude_privilege:
                            body_all = [r for r in body_all if str(r.get("privilege", "")).strip().lower() != exclude_privilege]
                        if exclude_blocked:
                            body_all = [r for r in body_all if not bool(r.get("blocked_login"))]
                        if blocked_only:
                            body_all = [r for r in body_all if bool(r.get("blocked_login"))]
                        if locked_only:
                            body_all = [r for r in body_all if bool(r.get("registration_locked"))]
                        if clusters_only:
                            body_all = [r for r in body_all if str(r.get("node_family", "")).strip().lower() in cluster_families]
                        if exclude_clusters:
                            body_all = [r for r in body_all if str(r.get("node_family", "")).strip().lower() not in cluster_families]
                        total = len(body_all)
                        body_rows = body_all[offset : offset + limit]
                    else:
                        rows = await self.store.list_user_registry(
                            limit=limit,
                            offset=offset,
                            privilege=privilege,
                            search=search,
                        )
                        total = await self.store.count_user_registry(privilege=privilege, search=search)
                        body_rows = [await self._user_registry_json(r) for r in rows]
                    await self._write_response(
                        writer,
                        200,
                        self._json(
                            {
                                "rows": body_rows,
                                "total": total,
                                "offset": offset,
                                "limit": limit,
                                "privilege": privilege,
                                "exclude_privilege": exclude_privilege,
                                "exclude_blocked": exclude_blocked,
                                "clusters": clusters_only,
                                "exclude_clusters": exclude_clusters,
                                "blocked": blocked_only,
                                "locked": locked_only,
                                "search": search,
                            }
                        ),
                    )
                    return
                if method == "POST":
                    payload = self._parse_json_body(body)
                    original_call = normalize_call(str(payload.get("original_call", "")).strip())
                    call = normalize_call(str(payload.get("call", "")).strip())
                    original_base = original_call.split("-", 1)[0] if original_call else ""
                    base_call = call.split("-", 1)[0]
                    old_row = await self.store.get_user_registry(original_call or call)
                    if not _is_valid_admin_record_call(call):
                        await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                        return
                    privilege = str(payload.get("privilege", "")).strip().lower()
                    if privilege == "admin":
                        privilege = "sysop"
                    blocked_login = privilege == "blocked"
                    if blocked_login:
                        privilege = "user"
                    if privilege and privilege not in {"", "user", "sysop"}:
                        await self._write_response(writer, 400, self._json({"error": "invalid privilege"}))
                        return
                    node_family = str(payload.get("node_family", "")).strip().lower()
                    if node_family and node_family not in CLUSTER_NODE_FAMILIES:
                        await self._write_response(writer, 400, self._json({"error": "invalid node family"}))
                        return
                    if node_family:
                        privilege = ""
                        blocked_login = False
                    now = int(time.time())
                    qth = str(payload.get("qth", "")).strip()
                    qra = str(payload.get("qra", "")).strip().upper()
                    location = str(payload.get("location", "")).strip()[:80]
                    explicit_qra = extract_locator(qra)
                    qra = explicit_qra if qra else ""
                    if original_call and original_call != call:
                        try:
                            renamed = await self.store.rename_user_registry(original_call, call, now)
                        except ValueError as exc:
                            await self._write_response(writer, 400, self._json({"error": str(exc)}))
                            return
                        if not renamed:
                            await self._write_response(writer, 400, self._json({"error": "original callsign not found"}))
                            return
                        moved_password = await self.store.get_user_pref(call, "password")
                        if moved_password is not None and str(moved_password).strip() and not is_password_hash(str(moved_password)):
                            await self.store.set_user_pref(call, "password", hash_password(str(moved_password)), now)
                    access_payload = payload.get("access")
                    await self.store.upsert_user_registry(
                        call,
                        now,
                        display_name=str(payload.get("display_name", "")).strip(),
                        home_node=str(payload.get("home_node", "")).strip().upper(),
                        address=str(payload.get("address", "")).strip(),
                        qth=qth,
                        qra=qra,
                        email=str(payload.get("email", "")).strip(),
                        privilege=privilege,
                    )
                    new_email = str(payload.get("email", "")).strip()
                    old_email = str(old_row["email"] or "").strip() if old_row is not None else ""
                    if new_email != old_email:
                        await mark_email_unverified(
                            self.store,
                            call,
                            now_epoch=now,
                            grace_logins=int(self.config.node.initial_grace_logins),
                        )
                    home_node = str(payload.get("home_node", "")).strip().upper()
                    if home_node:
                        await self.store.set_user_pref(call, "homenode", home_node, now)
                    else:
                        await self.store.delete_user_pref(call, "homenode")
                    if node_family:
                        await self.store.set_user_pref(call, "node_family", node_family, now)
                    else:
                        await self.store.delete_user_pref(call, "node_family")
                    if location:
                        await self.store.set_user_pref(call, "location", location, now)
                        await self.store.set_user_pref(call, "location_source", "user", now)
                    else:
                        await self.store.delete_user_pref(call, "location")
                        await self.store.delete_user_pref(call, "location_source")
                    blocked_reason = str(payload.get("blocked_reason", "")).strip()[:80]
                    mfa_email_otp = str(payload.get("mfa_email_otp", "")).strip().lower()
                    if node_family:
                        mfa_email_otp = "off"
                    if mfa_email_otp not in {"", "default", "required", "off"}:
                        await self._write_response(writer, 400, self._json({"error": "invalid mfa_email_otp"}))
                        return
                    channels = self._access_channels()
                    capabilities = self._access_capabilities()
                    if original_base and original_base != base_call:
                        for channel in channels:
                            for capability in capabilities:
                                await self.store.delete_user_pref(original_base, self._access_pref_key(channel, capability))
                    if isinstance(access_payload, dict):
                        for channel in channels:
                            channel_payload = access_payload.get(channel, {})
                            if not isinstance(channel_payload, dict):
                                continue
                            for capability in capabilities:
                                value = channel_payload.get(capability)
                                if value is None:
                                    continue
                                await self.store.set_user_pref(
                                    base_call,
                                    self._access_pref_key(channel, capability),
                                    "on" if bool(value) else "off",
                                    now,
                                )
                    if node_family:
                        for channel in channels:
                            for capability in capabilities:
                                await self.store.set_user_pref(call, self._access_pref_key(channel, capability), "on", now)
                    block_targets = {base_call}
                    if call:
                        block_targets.add(call)
                    if original_call:
                        block_targets.add(original_call)
                    if original_base:
                        block_targets.add(original_base)
                    for target in sorted({t for t in block_targets if t}):
                        if blocked_reason:
                            await self.store.set_user_pref(target, "note", blocked_reason, now)
                        else:
                            await self.store.delete_user_pref(target, "note")
                        if blocked_login:
                            await self.store.set_user_pref(target, "blocked_login", "on", now)
                            if blocked_reason:
                                await self.store.set_user_pref(target, "blocked_reason", blocked_reason, now)
                            else:
                                await self.store.delete_user_pref(target, "blocked_reason")
                        else:
                            await self.store.delete_user_pref(target, "blocked_login")
                            await self.store.delete_user_pref(target, "blocked_reason")
                    if node_family:
                        await self.store.delete_user_pref(call, "mfa_totp_secret")
                    if mfa_email_otp in {"", "default"}:
                        await self.store.delete_user_pref(call, "mfa_email_otp")
                        if original_call and original_call != call:
                            await self.store.delete_user_pref(original_call, "mfa_email_otp")
                    else:
                        await self.store.set_user_pref(call, "mfa_email_otp", mfa_email_otp, now)
                        if original_call and original_call != call:
                            await self.store.delete_user_pref(original_call, "mfa_email_otp")
                    row = await self.store.get_user_registry(call)
                    self._audit(
                        "sysop",
                        f"{self._authorized_call(headers)} saved user {call} level={('blocked' if blocked_login else (privilege or 'none'))}",
                    )
                    await self._write_response(
                        writer,
                        200,
                        self._json({"ok": True, "user": await self._user_registry_json(row) if row else {"call": call}}),
                    )
                    return
                await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                return

            if path == "/api/registrations":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                limit = self._parse_limit(q, "limit", default=100, low=1, high=200)
                offset = self._parse_limit(q, "offset", default=0, low=0, high=100000)
                status = str(q.get("status", ["pending"])[0]).strip().lower()
                rows = await self.store.list_registration_requests(status=status, limit=limit, offset=offset)
                total = len(await self.store.list_registration_requests(status=status, limit=1000, offset=0))
                now_epoch = int(time.time())
                stale_after_seconds = 86400
                body_rows = [
                    {
                        "call": str(row["call"] or ""),
                        "display_name": str(row["display_name"] or ""),
                        "home_node": str(row["home_node"] or ""),
                        "qth": str(row["qth"] or ""),
                        "qra": str(row["qra"] or ""),
                        "email": str(row["email"] or ""),
                        "note": str(row["note"] or ""),
                        "source": str(row["source"] or ""),
                        "email_verified": bool(int(row["email_verified"] or 0)),
                        "status": str(row["status"] or ""),
                        "requested_epoch": int(row["requested_epoch"] or 0),
                        "age_seconds": max(0, now_epoch - int(row["requested_epoch"] or 0)),
                        "stale": int(row["requested_epoch"] or 0) > 0 and now_epoch - int(row["requested_epoch"] or 0) >= stale_after_seconds,
                        "reviewed_epoch": int(row["reviewed_epoch"] or 0),
                        "reviewer": str(row["reviewer"] or ""),
                        "review_note": str(row["review_note"] or ""),
                    }
                    for row in rows
                ]
                all_pending = await self.store.list_registration_requests(status=status, limit=1000, offset=0)
                pending_ages = [
                    max(0, now_epoch - int(row["requested_epoch"] or 0))
                    for row in all_pending
                    if int(row["requested_epoch"] or 0) > 0
                ]
                stale_count = sum(1 for age in pending_ages if age >= stale_after_seconds)
                oldest_pending_age_hours = int(max(pending_ages, default=0) // 3600)
                await self._write_response(
                    writer,
                    200,
                    self._json(
                        {
                            "rows": body_rows,
                            "total": total,
                            "offset": offset,
                            "limit": limit,
                            "status": status,
                            "stale_count": stale_count,
                            "oldest_pending_age_hours": oldest_pending_age_hours,
                        }
                    ),
                )
                return

            if path == "/api/registrations/approve":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                req = await self.store.get_registration_request(call)
                if req is None:
                    await self._write_response(writer, 404, self._json({"error": "registration request not found"}))
                    return
                now = int(time.time())
                await self.store.upsert_user_registry(
                    call,
                    now,
                    display_name=str(req["display_name"] or ""),
                    home_node=str(req["home_node"] or ""),
                    qth=str(req["qth"] or ""),
                    qra=str(req["qra"] or ""),
                    email=str(req["email"] or ""),
                    privilege="user",
                )
                _reg_state, verified_epoch, _remaining = await registration_state(self.store, call)
                request_email_verified = bool(int(req["email_verified"] or 0)) or verified_epoch > 0
                if request_email_verified:
                    await mark_email_verified(self.store, call, now_epoch=now)
                    verification_sent = False
                    approved_notice_sent = False
                    email = str(req["email"] or "").strip()
                    if self._smtp.enabled() and has_valid_email(email):
                        try:
                            self._smtp.send_code(
                                email,
                                f"pyCluster registration approved for {call}",
                                (
                                    f"Your pyCluster registration request for {call} has been approved.\n\n"
                                    "You can now log in with the password you configured during registration.\n"
                                ),
                            )
                            approved_notice_sent = True
                        except Exception:
                            LOG.exception("registration approval notification failed call=%s", call)
                else:
                    await mark_email_unverified(self.store, call, now_epoch=now, grace_logins=int(self.config.node.initial_grace_logins))
                    verification_sent = False
                    approved_notice_sent = False
                    email = str(req["email"] or "").strip()
                    if self._smtp.enabled() and has_valid_email(email):
                        try:
                            challenge_id, _expires = await self._mfa.issue(
                                call=call,
                                email=email,
                                purpose="registration-approval",
                            )
                            await self.store.set_user_pref(call, "registration_verify_challenge_id", challenge_id, now)
                            verification_sent = True
                        except Exception:
                            LOG.exception("registration approval verification delivery failed call=%s", call)
                await self.store.set_registration_request_status(
                    call,
                    status="approved",
                    epoch=now,
                    reviewer=self._authorized_call(headers),
                    review_note=str(payload.get("note", "")).strip()[:160],
                )
                row = await self.store.get_user_registry(call)
                self._audit("sysop", f"{self._authorized_call(headers)} approved registration request for {call}")
                await self._write_response(
                    writer,
                    200,
                    self._json(
                        {
                            "ok": True,
                            "call": call,
                            "verification_sent": verification_sent,
                            "approved_notice_sent": approved_notice_sent,
                            "user": await self._user_registry_json(row) if row else {"call": call},
                        }
                    ),
                )
                return

            if path == "/api/registrations/deny":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                req = await self.store.get_registration_request(call)
                if req is None:
                    await self._write_response(writer, 404, self._json({"error": "registration request not found"}))
                    return
                now = int(time.time())
                await self.store.set_registration_request_status(
                    call,
                    status="denied",
                    epoch=now,
                    reviewer=self._authorized_call(headers),
                    review_note=str(payload.get("note", "")).strip()[:160],
                )
                cleanup_counts = await self.store.delete_user_account(call, include_registration_request=False)
                self._audit("sysop", f"{self._authorized_call(headers)} denied registration request for {call}")
                await self._write_response(
                    writer,
                    200,
                    self._json({"ok": True, "call": call, "cleanup": cleanup_counts}),
                )
                return

            if path == "/api/users/toggle":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                kind = str(payload.get("kind", "")).strip().lower()
                value = bool(payload.get("value"))
                now = int(time.time())
                base_call = call.split("-", 1)[0]
                state_call = call
                await self.store.upsert_user_registry(call, now)
                node_family = str(await self.store.get_user_pref(call, "node_family") or "").strip().lower()
                if node_family in CLUSTER_NODE_FAMILIES:
                    for channel in self._access_channels():
                        for capability in self._access_capabilities():
                            await self.store.set_user_pref(call, self._access_pref_key(channel, capability), "on", now)
                    await self.store.delete_user_pref(call, "blocked_login")
                    await self.store.delete_user_pref(call, "blocked_reason")
                    await self.store.set_user_pref(call, "mfa_email_otp", "off", now)
                    await self.store.delete_user_pref(call, "mfa_totp_secret")
                    row = await self.store.get_user_registry(call)
                    self._audit("sysop", f"{self._authorized_call(headers)} normalized cluster peer matrix {call}")
                    await self._write_response(writer, 200, self._json({"ok": True, "call": call, "user": await self._user_registry_json(row) if row else {"call": call}}))
                    return
                if kind == "access":
                    capability = str(payload.get("capability", "")).strip().lower()
                    if capability not in self._access_capabilities():
                        await self._write_response(writer, 400, self._json({"error": "invalid capability"}))
                        return
                    for channel in self._access_channels():
                        await self.store.set_user_pref(
                            call,
                            self._access_pref_key(channel, capability),
                            "on" if value else "off",
                            now,
                        )
                    audit_detail = f"access.{capability}={'on' if value else 'off'}"
                elif kind == "verified":
                    if value:
                        await mark_email_verified(self.store, state_call, now_epoch=now)
                    else:
                        await mark_email_unverified(
                            self.store,
                            state_call,
                            now_epoch=now,
                            grace_logins=int(self.config.node.initial_grace_logins),
                        )
                    audit_detail = f"verified={'on' if value else 'off'}"
                elif kind == "locked":
                    if value:
                        await self.store.set_user_pref(state_call, "registration_state", "locked", now)
                        await self.store.set_user_pref(state_call, "failed_password_locked_epoch", str(now), now)
                        audit_detail = "locked=on"
                    else:
                        _state, verified_epoch, _remaining = await registration_state(self.store, state_call)
                        await self.store.set_user_pref(state_call, "registration_state", "verified" if verified_epoch > 0 else "pending", now)
                        if verified_epoch <= 0:
                            await self.store.set_user_pref(state_call, "grace_logins_remaining", str(int(self.config.node.initial_grace_logins)), now)
                        await self.store.delete_user_pref(state_call, "failed_password_count")
                        await self.store.delete_user_pref(state_call, "failed_password_locked_epoch")
                        await self.store.delete_user_pref(state_call, "failed_mfa_count")
                        await self.store.delete_user_pref(state_call, "failed_mfa_locked_epoch")
                        await self.store.delete_mfa_challenges_for_call(state_call, include_ssids=False)
                        audit_detail = "locked=off"
                elif kind == "blocked":
                    targets = {call}
                    if value:
                        reason = str(payload.get("reason", "")).strip()[:80] or "Blocked by local policy"
                        for target in targets:
                            await self.store.set_user_pref(target, "blocked_login", "on", now)
                            await self.store.set_user_pref(target, "blocked_reason", reason, now)
                        audit_detail = "blocked=on"
                    else:
                        for target in targets:
                            await self.store.delete_user_pref(target, "blocked_login")
                            await self.store.delete_user_pref(target, "blocked_reason")
                        audit_detail = "blocked=off"
                elif kind == "rbn":
                    if value:
                        await self.store.set_user_pref(state_call, "rbn", "on", now)
                        audit_detail = "rbn=on"
                    else:
                        await self.store.delete_user_pref(state_call, "rbn")
                        audit_detail = "rbn=off"
                elif kind == "mfa":
                    if value:
                        email = await self._email_for_call(state_call)
                        if not has_valid_email(email):
                            await self._write_response(writer, 400, self._json({"error": "valid email is required before enabling email MFA"}))
                            return
                        await self.store.set_user_pref(state_call, "mfa_email_otp", "required", now)
                        await self.store.delete_user_pref(state_call, "mfa_totp_pending_secret")
                        audit_detail = "mfa=email_required"
                    else:
                        await self.store.set_user_pref(state_call, "mfa_email_otp", "off", now)
                        await self.store.delete_user_pref(state_call, "mfa_totp_secret")
                        await self.store.delete_user_pref(state_call, "mfa_totp_pending_secret")
                        await self.store.delete_user_pref(state_call, "mfa_totp_verified_epoch")
                        cleared = await self.store.delete_mfa_challenges_for_call(state_call, include_ssids=False)
                        audit_detail = f"mfa=off challenges={cleared}"
                else:
                    await self._write_response(writer, 400, self._json({"error": "invalid toggle kind"}))
                    return
                row = await self.store.get_user_registry(call)
                if row is None and call != base_call:
                    row = await self.store.get_user_registry(base_call)
                self._audit("sysop", f"{self._authorized_call(headers)} updated user matrix {call} {audit_detail}")
                await self._write_response(
                    writer,
                    200,
                    self._json({"ok": True, "call": call, "user": await self._user_registry_json(row) if row else {"call": call}}),
                )
                return

            if path == "/api/users/delete":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                counts = await self.store.delete_user_account(call)
                removed = sum(int(v) for v in counts.values())
                self._audit("sysop", f"{self._authorized_call(headers)} removed user {call} removed={removed}")
                await self._write_response(writer, 200, self._json({"ok": removed > 0, "removed": removed, "call": call, "counts": counts}))
                return

            if path == "/api/users/password":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                password = str(payload.get("password", ""))
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                if not password.strip():
                    await self._write_response(writer, 400, self._json({"error": "password is required"}))
                    return
                now = int(time.time())
                await self.store.set_user_pref(call, "password", hash_password(password), now)
                row = await self.store.get_user_registry(call)
                if row is None:
                    await self.store.upsert_user_registry(call, now)
                    row = await self.store.get_user_registry(call)
                self._audit("sysop", f"{self._authorized_call(headers)} set password for {call}")
                await self._write_response(
                    writer,
                    200,
                    self._json({"ok": True, "call": call, "user": await self._user_registry_json(row) if row else {"call": call, "has_password": True}}),
                )
                return

            if path == "/api/users/password/clear":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                removed = await self.store.delete_user_pref(call, "password")
                row = await self.store.get_user_registry(call)
                self._audit("sysop", f"{self._authorized_call(headers)} cleared password for {call} removed={removed}")
                await self._write_response(
                    writer,
                    200,
                    self._json({"ok": True, "removed": removed, "call": call, "user": await self._user_registry_json(row) if row else {"call": call, "has_password": False}}),
                )
                return

            if path == "/api/users/unlock":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                now = int(time.time())
                node_family = str(await self.store.get_user_pref(call, "node_family") or "").strip().lower()
                if node_family in CLUSTER_NODE_FAMILIES:
                    await self.store.upsert_user_registry(call, now)
                    await self.store.set_user_pref(call, "mfa_email_otp", "off", now)
                    await self.store.delete_user_pref(call, "mfa_totp_secret")
                    cleared = await self.store.delete_mfa_challenges_for_call(call, include_ssids=False)
                    row = await self.store.get_user_registry(call)
                    self._audit("sysop", f"{self._authorized_call(headers)} reset cluster peer MFA for {call} challenges={cleared}")
                    await self._write_response(
                        writer,
                        200,
                        self._json({"ok": True, "call": call, "principal": call, "challenges_cleared": cleared, "user": await self._user_registry_json(row) if row else {"call": call, "mfa_email_otp": "off"}}),
                    )
                    return
                state_call = call
                await self.store.upsert_user_registry(state_call, now)
                _state, verified_epoch, _remaining = await registration_state(self.store, state_call)
                await self.store.set_user_pref(state_call, "registration_state", "verified" if verified_epoch > 0 else "pending", now)
                if verified_epoch <= 0:
                    await self.store.set_user_pref(state_call, "grace_logins_remaining", str(int(self.config.node.initial_grace_logins)), now)
                await self.store.delete_user_pref(state_call, "failed_password_count")
                await self.store.delete_user_pref(state_call, "failed_password_locked_epoch")
                await self.store.delete_user_pref(state_call, "failed_mfa_count")
                await self.store.delete_user_pref(state_call, "failed_mfa_locked_epoch")
                cleared = await self.store.delete_mfa_challenges_for_call(state_call, include_ssids=False)
                row = await self.store.get_user_registry(call)
                self._audit("sysop", f"{self._authorized_call(headers)} unlocked account {state_call} challenges={cleared}")
                await self._write_response(
                    writer,
                    200,
                    self._json(
                        {
                            "ok": True,
                            "call": call,
                            "principal": state_call,
                            "challenges_cleared": cleared,
                            "user": await self._user_registry_json(row) if row else {"call": call, "principal_call": state_call},
                        }
                    ),
                )
                return

            if path == "/api/spots":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                limit = self._parse_limit(q, "limit", default=20, low=1, high=200)
                source_filter = str(q.get("source", ["all"])[0] or "all").strip().lower()
                rows = list(await self.store.latest_spots(limit=200 if source_filter in {"rbn", "cluster"} else limit))
                if source_filter != "cluster" and self.recent_rbn_spots_fn:
                    rows.extend(self.recent_rbn_spots_fn())
                    rows.sort(key=lambda row: int(row["epoch"]), reverse=True)
                def _row_is_rbn(r) -> bool:
                    return is_rbn_spot(
                        str(r["dx_call"] or ""),
                        str(r["spotter"] or ""),
                        f"{str(r['info'] or '')} {str(r['raw'] or '')}",
                    ) or str(r["source_node"] or "").strip().upper() == "RBN"
                if source_filter in {"rbn", "cluster"}:
                    rows = [
                        r
                        for r in rows
                        if (_row_is_rbn(r) == (source_filter == "rbn"))
                    ][:limit]
                else:
                    rows = rows[:limit]
                dataset_status = self._dataset_status().get("cty", {})
                body = [
                    {
                        "freq_khz": r["freq_khz"],
                        "dx_call": r["dx_call"],
                        "epoch": r["epoch"],
                        "info": r["info"],
                        "spotter": r["spotter"],
                        "source_node": r["source_node"],
                        "is_rbn": _row_is_rbn(r),
                        "dx_review": _spot_call_review(str(r["dx_call"] or ""), dataset_status),
                        "spotter_review": _spot_call_review(str(r["spotter"] or ""), dataset_status, spotter=True),
                    }
                    for r in rows
                ]
                await self._write_response(writer, 200, self._json(body))
                return

            if path == "/api/py-nodes":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                now_epoch = int(time.time())
                await self.store.prune_expired_py_nodes(now_epoch)
                rows = await self.store.list_py_node_records(now_epoch)
                route_counts = await self.store.py_node_route_counts(now_epoch)
                known_calls = {str(row.get("node_call") or "").upper() for row in rows}
                peer_sets = {
                    str(row.get("node_call") or "").upper(): {
                        str(peer).upper() for peer in (row.get("direct_peers") or [])
                    }
                    for row in rows
                }
                one_sided_edges: set[tuple[str, str]] = set()
                unknown_edges: set[tuple[str, str]] = set()
                for row in rows:
                    call = str(row.get("node_call") or "").upper()
                    neighbors = peer_sets.get(call, set())
                    row["route_count"] = route_counts.get(call, 1)
                    row["unknown_peers"] = sorted(peer for peer in neighbors if peer not in known_calls)
                    row["one_sided_peers"] = sorted(
                        peer for peer in neighbors
                        if peer in known_calls and call not in peer_sets.get(peer, set())
                    )
                    unknown_edges.update((call, peer) for peer in row["unknown_peers"])
                    one_sided_edges.update(tuple(sorted((call, peer))) for peer in row["one_sided_peers"])
                await self._write_response(
                    writer,
                    200,
                    self._json(
                        {
                            "generated_epoch": now_epoch,
                            "count": len(rows),
                            "diagnostics": {
                                "one_sided_links": len(one_sided_edges),
                                "unknown_neighbors": len(unknown_edges),
                            },
                            "nodes": rows,
                        }
                    ),
                )
                return

            if path == "/api/py-nodes/routes":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                call = normalize_call(str(q.get("call", [""])[0]))
                if not is_valid_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid node callsign"}))
                    return
                now_epoch = int(time.time())
                await self.store.prune_expired_py_nodes(now_epoch)
                routes = await self.store.list_py_node_routes(call, now_epoch)
                await self._write_response(writer, 200, self._json({
                    "generated_epoch": now_epoch,
                    "node_call": call,
                    "count": len(routes),
                    "routes": routes,
                }))
                return

            if path == "/api/py-nodes/export":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                now_epoch = int(time.time())
                await self.store.prune_expired_py_nodes(now_epoch)
                nodes = await self.store.list_py_node_records(now_epoch)
                routes: dict[str, list[dict[str, object]]] = {}
                for row in nodes:
                    call = str(row.get("node_call") or "")
                    routes[call] = await self.store.list_py_node_routes(call, now_epoch)
                await self._write_response(writer, 200, self._json({
                    "format": "pycluster-topology-export",
                    "format_version": 1,
                    "generated_epoch": now_epoch,
                    "node_call": self.config.node.node_call,
                    "nodes": nodes,
                    "routes": routes,
                }))
                return

            if path == "/api/py-notice":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                now_epoch = int(time.time())
                if method == "GET":
                    expires_epoch = int(self.config.py_protocol.notice_expires_epoch or 0)
                    await self._write_response(writer, 200, self._json({
                        "share_notices": bool(self.config.py_protocol.share_notices),
                        "severity": self.config.py_protocol.notice_severity,
                        "message": self.config.py_protocol.notice_message,
                        "expires_epoch": expires_epoch,
                        "active": bool(self.config.py_protocol.notice_message and expires_epoch > now_epoch),
                    }))
                    return
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                payload = self._parse_json_body(body)
                share_notices = bool(payload.get("share_notices", False))
                severity = str(payload.get("severity", "normal") or "normal").strip().lower()
                message = " ".join(str(payload.get("message", "") or "").split())
                try:
                    expires_epoch = int(payload.get("expires_epoch", 0) or 0)
                except (TypeError, ValueError):
                    await self._write_response(writer, 400, self._json({"error": "invalid notice expiry"}))
                    return
                if severity not in {"normal", "maintenance", "upgrading", "degraded", "testing"}:
                    await self._write_response(writer, 400, self._json({"error": "invalid notice severity"}))
                    return
                if len(message) > 240:
                    await self._write_response(writer, 400, self._json({"error": "notice message exceeds 240 characters"}))
                    return
                if message and (expires_epoch <= now_epoch or expires_epoch > now_epoch + 30 * 86400):
                    await self._write_response(writer, 400, self._json({"error": "active notice expiry must be within 30 days"}))
                    return
                if not message:
                    severity = "normal"
                    expires_epoch = 0
                self.config.py_protocol.share_notices = share_notices
                self.config.py_protocol.notice_severity = severity
                self.config.py_protocol.notice_message = message
                self.config.py_protocol.notice_expires_epoch = expires_epoch
                if self.config_path:
                    save_config(self.config_path, self.config)
                if self.config_updated_fn:
                    self.config_updated_fn()
                self._audit("config", "PY notice updated" if message else "PY notice cleared")
                await self._write_response(writer, 200, self._json({
                    "ok": True,
                    "share_notices": share_notices,
                    "severity": severity,
                    "message": message,
                    "expires_epoch": expires_epoch,
                    "active": bool(message),
                    "renegotiate_on_reconnect": True,
                }))
                return

            if path == "/api/py-sharing":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                boolean_fields = (
                    "enabled", "share_node_info", "share_public_web_url", "share_locator", "share_qth",
                    "share_sysop_contact", "share_topology", "share_health", "share_datasets",
                    "share_rbn_status", "share_policy", "share_clock", "share_notices",
                    "share_neighbors",
                    "share_security_advisories",
                )
                if method == "POST":
                    payload = self._parse_json_body(body)
                    public_web_url = self.config.py_protocol.public_web_url
                    if "public_web_url" in payload:
                        public_web_url = str(payload.get("public_web_url", "") or "").strip()
                        if len(public_web_url) > 256:
                            await self._write_response(writer, 400, self._json({"error": "public web URL is too long"}))
                            return
                        if public_web_url:
                            parsed_url = urlparse(public_web_url)
                            hostname = (parsed_url.hostname or "").lower()
                            invalid = (
                                parsed_url.scheme not in {"http", "https"}
                                or not parsed_url.netloc
                                or parsed_url.username is not None
                                or parsed_url.password is not None
                                or hostname == "localhost"
                                or hostname.endswith(".local")
                            )
                            try:
                                address = ipaddress.ip_address(hostname)
                            except ValueError:
                                address = None
                            if invalid or (address is not None and not address.is_global):
                                await self._write_response(writer, 400, self._json({"error": "public web URL is not public"}))
                                return
                    for key in boolean_fields:
                        if key in payload:
                            if not isinstance(payload[key], bool):
                                await self._write_response(writer, 400, self._json({"error": f"{key} must be a boolean"}))
                                return
                            setattr(self.config.py_protocol, key, payload[key])
                    self.config.py_protocol.public_web_url = public_web_url
                    if self.config_path:
                        save_config(self.config_path, self.config)
                    if self.config_updated_fn:
                        self.config_updated_fn()
                    self._audit("config", "PY sharing policy updated")
                elif method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                values = {key: bool(getattr(self.config.py_protocol, key)) for key in boolean_fields}
                values.update({
                    "public_web_url": self.config.py_protocol.public_web_url,
                    "preview": {
                        "public_web_url": self.config.py_protocol.public_web_url
                        if self.config.py_protocol.share_public_web_url else "",
                        "locator": self.config.node.node_locator if self.config.py_protocol.share_locator else "",
                        "qth": self.config.node.qth if self.config.py_protocol.share_qth else "",
                        "sysop_contact": self.config.node.support_contact
                        if self.config.py_protocol.share_sysop_contact else "",
                    },
                    "renegotiate_on_reconnect": method == "POST",
                })
                await self._write_response(writer, 200, self._json(values))
                return

            if path == "/api/peers":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if not self.link_stats_fn:
                    stats = {}
                else:
                    stats = await self.link_stats_fn()
                desired_rows = []
                if self.link_desired_peers_fn:
                    desired_rows = await self.link_desired_peers_fn()
                desired_map = {str(row.get("peer", "")): row for row in desired_rows if str(row.get("peer", "")).strip()}
                node_cfg = await self.store.list_user_prefs(self.config.node.node_call)
                node_cfg.update(await self.store.list_user_vars(self.config.node.node_call))
                now_epoch = int(time.time())
                out = []
                for name in sorted(set(stats) | set(desired_map)):
                    st = stats.get(name, {})
                    desired = desired_map.get(name, {})
                    desired_transport, desired_path = describe_transport_dsn(str(desired.get("dsn", "")))
                    profile = normalize_profile(str(desired.get("profile") or st.get("profile") or "pycluster"))
                    inbound = bool(st.get("inbound", False)) or (bool(desired) and not str(desired.get("dsn", "")).strip())
                    proto = self._proto_state_for_peer(node_cfg, name, now_epoch)
                    observed_family = str(proto.get("pc18_family") or "").strip().lower()
                    if observed_family:
                        profile = normalize_profile(observed_family)
                    py_state = proto.get("py")
                    if isinstance(py_state, dict):
                        py_state["conformance"] = self._py_conformance(
                            py_state,
                            connected=name in stats,
                            profile=profile,
                            policy_reasons=dict(st.get("policy_reasons") or {}),
                        )
                    link_activity = self._link_activity_for_peer(st, now_epoch) if name in stats else {}
                    out.append(
                        {
                            "peer": name,
                            "profile": profile,
                            "inbound": inbound,
                            "parsed_frames": int(st.get("parsed_frames", 0)),
                            "sent_frames": int(st.get("sent_frames", 0)),
                            "policy_dropped": int(st.get("policy_dropped", 0)),
                            "last_pc_type": str(st.get("last_pc_type") or ""),
                            "rx_by_type": st.get("rx_by_type", {}),
                            "tx_by_type": st.get("tx_by_type", {}),
                            "rx_bytes": int(st.get("rx_bytes", 0)),
                            "tx_bytes": int(st.get("tx_bytes", 0)),
                            "rx_bytes_by_type": st.get("rx_bytes_by_type", {}),
                            "tx_bytes_by_type": st.get("tx_bytes_by_type", {}),
                            "policy_reasons": st.get("policy_reasons", {}),
                            "connected_epoch": int(st.get("connected_epoch", 0) or 0),
                            "last_rx_epoch": int(st.get("last_rx_epoch", 0) or 0),
                            "last_tx_epoch": int(st.get("last_tx_epoch", 0) or 0),
                            "link": link_activity,
                            "transport": str(st.get("transport", desired.get("transport", desired_transport))),
                            "path_hint": str(st.get("path_hint", desired_path)),
                            "proto": proto,
                            "desired": bool(desired),
                            "connected": name in stats,
                            "reconnect_enabled": bool(desired.get("reconnect_enabled", False)),
                            "retry_count": int(desired.get("retry_count", 0) or 0),
                            "next_retry_epoch": int(desired.get("next_retry_epoch", 0) or 0),
                            "last_connect_epoch": int(desired.get("last_connect_epoch", 0) or 0),
                            "last_error": str(desired.get("last_error", "")),
                            "pending_mail": int(desired.get("pending_mail", 0) or 0),
                            "route_issues": int(desired.get("route_issues", 0) or 0),
                            "dsn": str(desired.get("dsn", "")),
                            "has_password": bool(str(desired.get("password", "")).strip()),
                        }
                    )
                await self._write_response(writer, 200, self._json(out))
                return

            if path == "/api/proto/thresholds":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if method == "GET":
                    node_cfg = await self.store.list_user_prefs(self.config.node.node_call)
                    node_cfg.update(await self.store.list_user_vars(self.config.node.node_call))
                    await self._write_response(writer, 200, self._json(self._proto_thresholds(node_cfg)))
                    return
                if method == "POST":
                    payload = self._parse_json_body(body)
                    node_cfg = await self.store.list_user_prefs(self.config.node.node_call)
                    node_cfg.update(await self.store.list_user_vars(self.config.node.node_call))
                    cur = self._proto_thresholds(node_cfg)
                    now = int(time.time())
                    for fld in ("stale_mins", "flap_score", "flap_window_secs"):
                        if fld in payload:
                            try:
                                cur[fld] = int(payload.get(fld, cur[fld]))
                            except Exception:
                                await self._write_response(writer, 400, self._json({"error": f"invalid {fld}"}))
                                return
                    cur = self._proto_thresholds({f"proto.threshold.{k}": str(v) for k, v in cur.items()})
                    for k, v in cur.items():
                        await self.store.set_user_pref(
                            self.config.node.node_call,
                            f"proto.threshold.{k}",
                            str(v),
                            now,
                        )
                    self._audit("config", f"{self._authorized_call(headers)} updated protocol thresholds")
                    await self._write_response(writer, 200, self._json({"ok": True, **cur}))
                    return
                await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                return

            if path == "/api/datasets":
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                elif method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                else:
                    await self._write_response(writer, 200, self._json(self._dataset_status()))
                return

            if path == "/api/proto/history":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                peer_filter = q.get("peer", [""])[0].strip().lower()
                family = q.get("family", ["all"])[0].strip().lower()
                if family not in {"all", "pc", "py"}:
                    await self._write_response(writer, 400, self._json({"error": "invalid history family"}))
                    return
                limit = self._parse_limit(q, "limit", default=20, low=1, high=200)
                node_cfg = await self.store.list_user_prefs(self.config.node.node_call)
                node_cfg.update(await self.store.list_user_vars(self.config.node.node_call))
                rows: list[dict[str, object]] = []
                for k, raw in sorted(node_cfg.items()):
                    if not (k.startswith("proto.peer.") and k.endswith(".history")):
                        continue
                    ptag = k[len("proto.peer.") : -len(".history")]
                    if peer_filter and peer_filter not in ptag:
                        continue
                    try:
                        arr = json.loads(str(raw))
                    except Exception:
                        arr = []
                    if not isinstance(arr, list):
                        continue
                    for item in arr:
                        if not isinstance(item, dict):
                            continue
                        key = str(item.get("key", "")).lower()
                        item_family = "py" if key.startswith(("py.", "py_")) else "pc" if re.match(r"pc\d+[._]", key) else "other"
                        if family != "all" and item_family != family:
                            continue
                        rows.append(
                            {
                                "peer": ptag,
                                "epoch": int(item.get("epoch", 0) or 0),
                                "key": str(item.get("key", "")),
                                "from": str(item.get("from", "")),
                                "to": str(item.get("to", "")),
                            }
                        )
                rows.sort(key=lambda r: int(r.get("epoch", 0)), reverse=True)
                await self._write_response(writer, 200, self._json(rows[:limit]))
                return

            if path == "/api/proto/events":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                peer_filter = q.get("peer", [""])[0].strip().lower()
                key_filter = q.get("key", [""])[0].strip().lower()
                since_mins = 0
                try:
                    if "since_mins" in q and q["since_mins"]:
                        since_mins = max(0, int(q["since_mins"][0]))
                except ValueError:
                    since_mins = 0
                limit = self._parse_limit(q, "limit", default=50, low=1, high=400)
                node_cfg = await self.store.list_user_prefs(self.config.node.node_call)
                node_cfg.update(await self.store.list_user_vars(self.config.node.node_call))
                rows: list[dict[str, object]] = []
                for k, raw in sorted(node_cfg.items()):
                    if not (k.startswith("proto.peer.") and k.endswith(".history")):
                        continue
                    ptag = k[len("proto.peer.") : -len(".history")]
                    if peer_filter and peer_filter not in ptag:
                        continue
                    try:
                        arr = json.loads(str(raw))
                    except Exception:
                        arr = []
                    if not isinstance(arr, list):
                        continue
                    for item in arr:
                        if not isinstance(item, dict):
                            continue
                        evt = {
                            "peer": ptag,
                            "epoch": int(item.get("epoch", 0) or 0),
                            "key": str(item.get("key", "")),
                            "from": str(item.get("from", "")),
                            "to": str(item.get("to", "")),
                        }
                        rows.append(evt)
                rows.sort(key=lambda r: int(r.get("epoch", 0)), reverse=True)
                if key_filter:
                    rows = [r for r in rows if key_filter in str(r.get("key", "")).lower()]
                if since_mins > 0:
                    cutoff = int(time.time()) - since_mins * 60
                    rows = [r for r in rows if int(r.get("epoch", 0) or 0) >= cutoff]
                await self._write_response(writer, 200, self._json(rows[:limit]))
                return

            if path == "/api/proto/alerts":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if not self.link_stats_fn:
                    await self._write_response(writer, 200, self._json([]))
                    return
                peer_filter = q.get("peer", [""])[0].strip().lower()
                stale_mins_override = 0
                include_acked = q.get("include_acked", [""])[0].strip().lower() in {"1", "on", "yes", "true"}
                try:
                    if "stale_mins" in q and q["stale_mins"]:
                        stale_mins_override = max(1, min(24 * 60, int(q["stale_mins"][0])))
                except ValueError:
                    stale_mins_override = 0
                stats = await self.link_stats_fn()
                node_cfg = await self.store.list_user_prefs(self.config.node.node_call)
                node_cfg.update(await self.store.list_user_vars(self.config.node.node_call))
                now_epoch = int(time.time())
                rows: list[dict[str, object]] = []
                for name in sorted(stats):
                    if peer_filter and peer_filter not in name.lower():
                        continue
                    proto = self._proto_state_for_peer(node_cfg, name, now_epoch)
                    if not bool(proto.get("known")):
                        continue
                    health = str(proto.get("health", "unknown")).lower()
                    raw_age_min = proto.get("age_min", -1)
                    try:
                        age_min = int(raw_age_min)
                    except (TypeError, ValueError):
                        age_min = -1
                    if stale_mins_override > 0 and (age_min < 0 or age_min > stale_mins_override):
                        health = "stale"
                    ack_epoch = 0
                    try:
                        ack_epoch = int(
                            node_cfg.get(
                                f"proto.peer.{re.sub(r'[^a-z0-9_.-]', '_', name.lower())}.alert_ack_epoch",
                                "0",
                            )
                        )
                    except ValueError:
                        ack_epoch = 0
                    last_epoch = int(proto.get("last_epoch", 0) or 0)
                    suppressed = ack_epoch > 0 and last_epoch > 0 and ack_epoch >= last_epoch
                    if suppressed and not include_acked:
                        continue
                    if suppressed:
                        health = "acked"
                    if health not in {"degraded", "flapping", "stale"}:
                        if health != "acked":
                            continue
                    rows.append(
                        {
                            "peer": name,
                            "health": health,
                            "suppressed": bool(suppressed),
                            "ack_epoch": ack_epoch,
                            "age_min": age_min,
                            "profile": str(stats[name].get("profile", "dxspider")),
                            "flap_score": int(proto.get("flap_score", 0) or 0),
                            "change_count": int(proto.get("change_count", 0) or 0),
                            "last_pc_type": str(stats[name].get("last_pc_type") or ""),
                        }
                    )
                await self._write_response(writer, 200, self._json(rows))
                return

            if path == "/api/proto/acks":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                peer_filter = q.get("peer", [""])[0].strip().lower()
                node_cfg = await self.store.list_user_prefs(self.config.node.node_call)
                node_cfg.update(await self.store.list_user_vars(self.config.node.node_call))
                now_epoch = int(time.time())
                rows: list[dict[str, object]] = []
                for key in sorted(node_cfg):
                    if not (key.startswith("proto.peer.") and key.endswith(".alert_ack_epoch")):
                        continue
                    peer = key[len("proto.peer.") : -len(".alert_ack_epoch")]
                    if peer_filter and peer_filter not in peer.lower():
                        continue
                    raw = str(node_cfg.get(key, "0"))
                    try:
                        ack_epoch = int(raw)
                    except ValueError:
                        continue
                    if ack_epoch <= 0:
                        continue
                    last_key = f"proto.peer.{peer}.last_epoch"
                    try:
                        last_epoch = int(str(node_cfg.get(last_key, "0")))
                    except ValueError:
                        last_epoch = 0
                    rows.append(
                        {
                            "peer": peer,
                            "ack_epoch": ack_epoch,
                            "age_min": (now_epoch - ack_epoch) // 60 if ack_epoch > 0 else -1,
                            "last_epoch": last_epoch,
                            "suppressed": bool(last_epoch > 0 and ack_epoch >= last_epoch),
                        }
                    )
                await self._write_response(writer, 200, self._json(rows))
                return

            if path == "/api/proto/alerts/ack":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                peer_filter = q.get("peer", [""])[0].strip().lower()
                all_peers = q.get("all", [""])[0].strip().lower() in {"1", "on", "yes", "true"}
                if not peer_filter and not all_peers:
                    await self._write_response(writer, 400, self._json({"error": "peer or all=1 is required"}))
                    return
                stats = await self.link_stats_fn() if self.link_stats_fn else {}
                node_cfg = await self.store.list_user_prefs(self.config.node.node_call)
                targets: set[str] = set()
                if all_peers:
                    targets.update(re.sub(r"[^a-z0-9_.-]", "_", p.lower()) for p in stats)
                    for k in node_cfg:
                        if k.startswith("proto.peer."):
                            p = k[len("proto.peer.") :].split(".", 1)[0]
                            if p:
                                targets.add(p)
                else:
                    pf = re.sub(r"[^a-z0-9_.-]", "_", peer_filter)
                    for p in (set(stats.keys()) | {k[len("proto.peer.") :].split(".", 1)[0] for k in node_cfg if k.startswith("proto.peer.")}):
                        pt = re.sub(r"[^a-z0-9_.-]", "_", str(p).lower())
                        if peer_filter in str(p).lower() or pf in pt:
                            targets.add(pt)
                now = int(time.time())
                changed = 0
                for p in sorted(targets):
                    await self.store.set_user_pref(self.config.node.node_call, f"proto.peer.{p}.alert_ack_epoch", str(now), now)
                    changed += 1
                self._audit("control", f"{self._authorized_call(headers)} acknowledged protocol alerts peers={changed}")
                await self._write_response(writer, 200, self._json({"ok": True, "acked_peers": changed, "all": all_peers, "peer": peer_filter}))
                return

            if path == "/api/proto/alerts/unack":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                peer_filter = q.get("peer", [""])[0].strip().lower()
                all_peers = q.get("all", [""])[0].strip().lower() in {"1", "on", "yes", "true"}
                if not peer_filter and not all_peers:
                    await self._write_response(writer, 400, self._json({"error": "peer or all=1 is required"}))
                    return
                prefs = await self.store.list_user_prefs(self.config.node.node_call)
                keys: list[str] = []
                for k in prefs:
                    if not (k.startswith("proto.peer.") and k.endswith(".alert_ack_epoch")):
                        continue
                    if all_peers:
                        keys.append(k)
                        continue
                    p = k[len("proto.peer.") : -len(".alert_ack_epoch")]
                    if peer_filter in p:
                        keys.append(k)
                removed = 0
                for k in keys:
                    removed += await self.store.delete_user_pref(self.config.node.node_call, k)
                self._audit("control", f"{self._authorized_call(headers)} unacknowledged protocol alerts removed={removed}")
                await self._write_response(writer, 200, self._json({"ok": True, "removed": removed, "all": all_peers, "peer": peer_filter}))
                return

            if path == "/api/proto/history/reset":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                peer_filter = q.get("peer", [""])[0].strip().lower()
                clear_all = q.get("all", [""])[0].strip().lower() in {"1", "on", "yes", "true"}
                if not peer_filter and not clear_all:
                    await self._write_response(writer, 400, self._json({"error": "peer or all=1 is required"}))
                    return
                prefs = await self.store.list_user_prefs(self.config.node.node_call)
                keys: list[str] = []
                peers_touched: set[str] = set()
                pfilter_s = re.sub(r"[^a-z0-9_.-]", "_", peer_filter)
                for k in prefs:
                    if not (k.startswith("proto.peer.") and (k.endswith(".history") or ".change." in k or k.endswith(".change_count") or k.endswith(".flap_score") or k.endswith(".last_change_epoch"))):
                        continue
                    if not peer_filter:
                        ptag = k[len("proto.peer.") :].split(".", 1)[0]
                        peers_touched.add(ptag)
                        keys.append(k)
                        continue
                    ptag = k[len("proto.peer.") :].split(".", 1)[0]
                    if peer_filter in ptag or pfilter_s in ptag:
                        peers_touched.add(ptag)
                        keys.append(k)
                removed = 0
                for k in keys:
                    removed += await self.store.delete_user_pref(self.config.node.node_call, k)
                self._audit("control", f"{self._authorized_call(headers)} reset protocol history removed={removed} peers={len(peers_touched)}")
                await self._write_response(
                    writer,
                    200,
                    self._json(
                        {
                            "ok": True,
                            "removed": removed,
                            "removed_peers": len(peers_touched),
                            "peer": peer_filter,
                            "all": clear_all,
                        }
                    ),
                )
                return

            if path == "/api/proto/summary":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if not self.link_stats_fn:
                    await self._write_response(
                        writer,
                        200,
                        self._json(
                            {
                                "peers": 0,
                                "known": 0,
                                "ok": 0,
                                "degraded": 0,
                                "flapping": 0,
                                "stale": 0,
                                "unknown": 0,
                                "history_events": 0,
                                "history_peers": 0,
                                "latest_history_epoch": 0,
                            }
                        ),
                    )
                    return
                stats = await self.link_stats_fn()
                node_cfg = await self.store.list_user_prefs(self.config.node.node_call)
                node_cfg.update(await self.store.list_user_vars(self.config.node.node_call))
                now_epoch = int(time.time())
                known = 0
                ok = 0
                degraded = 0
                flapping = 0
                stale = 0
                unknown = 0
                history_events = 0
                history_peers = 0
                latest_history_epoch = 0
                for name in sorted(stats):
                    proto = self._proto_state_for_peer(node_cfg, name, now_epoch)
                    if not bool(proto.get("known")):
                        unknown += 1
                    else:
                        known += 1
                        h = str(proto.get("health", "unknown")).lower()
                        if h == "ok":
                            ok += 1
                        elif h == "degraded":
                            degraded += 1
                        elif h == "flapping":
                            flapping += 1
                        elif h == "stale":
                            stale += 1
                        else:
                            unknown += 1
                    hc = int(proto.get("history_count", 0) or 0)
                    history_events += hc
                    if hc > 0:
                        history_peers += 1
                    last_ev = proto.get("last_event")
                    if isinstance(last_ev, dict):
                        try:
                            ep = int(last_ev.get("epoch", 0) or 0)
                        except Exception:
                            ep = 0
                        if ep > latest_history_epoch:
                            latest_history_epoch = ep
                await self._write_response(
                    writer,
                    200,
                    self._json(
                        {
                            "peers": len(stats),
                            "known": known,
                            "ok": ok,
                            "degraded": degraded,
                            "flapping": flapping,
                            "stale": stale,
                            "unknown": unknown,
                            "history_events": history_events,
                            "history_peers": history_peers,
                            "latest_history_epoch": latest_history_epoch,
                        }
                    ),
                )
                return

            if path == "/api/policydrop":
                if method != "GET":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                peer = q.get("peer", [""])[0].strip()
                rows = await self._policy_drop_rows(peer)
                await self._write_response(writer, 200, self._json(rows))
                return

            if path == "/api/policydrop/reset":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if not self.link_clear_policy_fn:
                    await self._write_response(writer, 500, self._json({"error": "policy reset unavailable"}))
                    return
                peer = q.get("peer", [""])[0].strip() or None
                cleared = int(await self.link_clear_policy_fn(peer))
                self._audit("control", f"{self._authorized_call(headers)} reset policy drops peer={(peer or 'all')} cleared={cleared}")
                await self._write_response(writer, 200, self._json({"ok": True, "cleared_peers": cleared, "peer": peer or ""}))
                return

            if path == "/api/peer/connect":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if not self.link_connect_fn:
                    await self._write_response(writer, 500, self._json({"error": "peer connect unavailable"}))
                    return
                payload = self._parse_json_body(body)
                peer = str(payload.get("peer", "")).strip()
                dsn = str(payload.get("dsn", "")).strip()
                password = str(payload.get("password", "")).strip()
                profile = str(payload.get("profile", "")).strip() or "dxspider"
                if not peer:
                    await self._write_response(writer, 400, self._json({"error": "peer is required"}))
                    return
                if self.link_desired_peers_fn:
                    desired_rows = await self.link_desired_peers_fn()
                    for row in desired_rows:
                        if str(row.get("peer", "")).strip().lower() != peer.lower():
                            continue
                        if not dsn:
                            dsn = str(row.get("dsn", "")).strip()
                        if not password:
                            password = str(row.get("password", "")).strip()
                        if not str(payload.get("profile", "")).strip():
                            profile = str(row.get("profile", "")).strip() or profile
                        break
                if not dsn:
                    await self._write_response(writer, 400, self._json({"error": "peer transport address is required"}))
                    return
                try:
                    await self.link_connect_fn(peer, dsn, profile, True, password)
                except Exception as exc:
                    await self._write_response(writer, 500, self._json({"error": f"connect failed: {exc}"}))
                    return
                self._audit("connect", f"{self._authorized_call(headers)} connected peer {peer} profile={profile}")
                await self._write_response(writer, 200, self._json({"ok": True, "peer": peer, "dsn": dsn, "profile": profile}))
                return

            if path == "/api/peer/save":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if not self.link_save_peer_fn:
                    await self._write_response(writer, 500, self._json({"error": "peer save unavailable"}))
                    return
                payload = self._parse_json_body(body)
                peer = str(payload.get("peer", "")).strip()
                dsn = str(payload.get("dsn", "")).strip()
                password = str(payload.get("password", "")).strip() if "password" in payload else None
                profile = str(payload.get("profile", "")).strip() or "dxspider"
                reconnect = bool(payload.get("reconnect", True))
                if not peer:
                    await self._write_response(writer, 400, self._json({"error": "peer is required"}))
                    return
                try:
                    await self.link_save_peer_fn(peer, dsn, profile, reconnect, password or None)
                except Exception as exc:
                    await self._write_response(writer, 500, self._json({"error": f"save failed: {exc}"}))
                    return
                self._audit("config", f"{self._authorized_call(headers)} saved peer {peer} profile={profile} reconnect={int(reconnect)}")
                await self._write_response(writer, 200, self._json({"ok": True, "peer": peer, "dsn": dsn, "profile": profile, "reconnect": reconnect}))
                return

            if path == "/api/peer/disconnect":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if not self.link_disconnect_fn:
                    await self._write_response(writer, 500, self._json({"error": "peer disconnect unavailable"}))
                    return
                payload = self._parse_json_body(body)
                peer = str(payload.get("peer", "")).strip()
                if not peer:
                    await self._write_response(writer, 400, self._json({"error": "peer is required"}))
                    return
                try:
                    ok = bool(await self.link_disconnect_fn(peer, False))
                except TypeError:
                    ok = bool(await self.link_disconnect_fn(peer))
                self._audit("disconnect", f"{self._authorized_call(headers)} disconnected peer {peer} ok={int(ok)}")
                await self._write_response(writer, 200, self._json({"ok": ok, "peer": peer}))
                return

            if path == "/api/peer/delete":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if not self.link_delete_peer_fn:
                    await self._write_response(writer, 500, self._json({"error": "peer delete unavailable"}))
                    return
                payload = self._parse_json_body(body)
                peer = str(payload.get("peer", "")).strip()
                if not peer:
                    await self._write_response(writer, 400, self._json({"error": "peer is required"}))
                    return
                ok = bool(await self.link_delete_peer_fn(peer))
                self._audit("config", f"{self._authorized_call(headers)} deleted peer {peer} ok={int(ok)}")
                await self._write_response(writer, 200, self._json({"ok": ok, "peer": peer}))
                return

            if path == "/api/peer/profile":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                if not self.link_set_profile_fn:
                    await self._write_response(writer, 500, self._json({"error": "peer profile unavailable"}))
                    return
                payload = self._parse_json_body(body)
                peer = str(payload.get("peer", "")).strip()
                profile = str(payload.get("profile", "")).strip()
                if not peer or not profile:
                    await self._write_response(writer, 400, self._json({"error": "peer and profile are required"}))
                    return
                ok = bool(await self.link_set_profile_fn(peer, profile))
                self._audit("config", f"{self._authorized_call(headers)} changed peer {peer} profile={profile} ok={int(ok)}")
                await self._write_response(writer, 200, self._json({"ok": ok, "peer": peer, "profile": profile}))
                return

            if path == "/api/spot":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                call = self._web_call_from_headers(headers)
                if not call:
                    await self._write_response(writer, 401, self._json({"error": "web login required"}))
                    return
                if not await self._access_allowed(call, "web", "spots"):
                    await self._write_response(writer, 403, self._json({"error": "spot posting not allowed via web"}))
                    return
                payload = self._parse_json_body(body)
                try:
                    freq_khz = float(payload.get("freq_khz", ""))
                except Exception:
                    await self._write_response(writer, 400, self._json({"error": "invalid freq_khz"}))
                    return
                dx_call = normalize_call(str(payload.get("dx_call", "")).strip())
                info = str(payload.get("info", "")).strip()
                if not is_valid_call(dx_call):
                    await self._write_response(writer, 400, self._json({"error": "invalid dx_call"}))
                    return
                epoch = int(datetime.now(timezone.utc).timestamp())
                throttle = await check_spot_throttle(self.store, self.config.node.node_call, call, epoch)
                if throttle.enabled and throttle.recent_count >= throttle.max_per_window:
                    await self._write_response(
                        writer,
                        429,
                        self._json(
                            {
                                "error": "spot rate limit exceeded",
                                "limit": {
                                    "max_per_window": throttle.max_per_window,
                                    "window_seconds": throttle.window_seconds,
                                },
                            }
                        ),
                    )
                    return
                raw = "^".join(
                    [
                        f"{freq_khz:.1f}",
                        dx_call,
                        str(epoch),
                        info,
                        call,
                        "226",
                        "226",
                        self.config.node.node_call,
                    ]
                )
                spot = Spot(
                    freq_khz=freq_khz,
                    dx_call=dx_call,
                    epoch=epoch,
                    info=info,
                    spotter=call,
                    source_node=self.config.node.node_call,
                    raw=raw,
                )
                inserted = await self.store.add_spot(spot, local=True)
                if not inserted:
                    await self._write_response(
                        writer,
                        409,
                        self._json({"ok": False, "error": "spot rejected by duplicate or deny policy"}),
                    )
                    return
                if inserted and self.publish_spot_fn:
                    await self.publish_spot_fn(spot)
                if inserted and self.relay_spot_fn:
                    await self.relay_spot_fn(spot)
                await self._write_response(
                    writer,
                    200,
                    self._json({"ok": True, "posted_by": call, "dx_call": dx_call, "freq_khz": freq_khz}),
                )
                return

            if path == "/api/chat":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                call = self._web_call_from_headers(headers)
                if not call:
                    await self._write_response(writer, 401, self._json({"error": "web login required"}))
                    return
                if not await self._access_allowed(call, "web", "chat"):
                    await self._write_response(writer, 403, self._json({"error": "chat posting not allowed via web"}))
                    return
                payload = self._parse_json_body(body)
                text = str(payload.get("text", "")).strip()
                if not text:
                    await self._write_response(writer, 400, self._json({"error": "text is required"}))
                    return
                now = int(datetime.now(timezone.utc).timestamp())
                await self.store.add_bulletin("chat", call, "LOCAL", now, text)
                if self.publish_chat_fn:
                    await self.publish_chat_fn(call, text)
                if self.relay_chat_fn:
                    await self.relay_chat_fn(call, text)
                await self._write_response(writer, 200, self._json({"ok": True, "posted_by": call, "category": "chat"}))
                return

            if path == "/api/wcy":
                await self._write_response(writer, 403, self._json({"error": "WCY posting is not available from System Tools"}))
                return
            if path in {"/api/announce", "/api/wwv", "/api/wx"}:
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                call = self._web_call_from_headers(headers)
                if not call:
                    await self._write_response(writer, 401, self._json({"error": "web login required"}))
                    return
                payload = self._parse_json_body(body)
                text = str(payload.get("text", "")).strip()
                if not text:
                    await self._write_response(writer, 400, self._json({"error": "text is required"}))
                    return
                category = path.split("/")[-1].lower()
                if not await self._access_allowed(call, "web", category):
                    await self._write_response(
                        writer,
                        403,
                        self._json({"error": f"{category} posting not allowed via web"}),
                    )
                    return
                if category == "wwv":
                    text = canonicalize_wwv_text(text) or text
                scope = str(payload.get("scope", "LOCAL")).strip().upper() or "LOCAL"
                if category != "announce":
                    scope = "LOCAL"
                elif scope not in {"LOCAL", "FULL", "SYSOP"}:
                    scope = "LOCAL"
                now = int(datetime.now(timezone.utc).timestamp())
                await self.store.add_bulletin(category, call, scope, now, text)
                if self.publish_bulletin_fn:
                    await self.publish_bulletin_fn(category, call, scope, text)
                if self.relay_bulletin_fn:
                    await self.relay_bulletin_fn(category, call, scope, text)
                await self._write_response(
                    writer,
                    200,
                    self._json({"ok": True, "posted_by": call, "category": category, "scope": scope}),
                )
                return

            if path == "/api/users/mfa/reset":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                now = int(time.time())
                state_call = call
                node_family = str(await self.store.get_user_pref(call, "node_family") or "").strip().lower()
                if node_family in CLUSTER_NODE_FAMILIES:
                    await self._write_response(writer, 400, self._json({"error": "cluster peer records cannot use MFA"}))
                    return
                await self.store.upsert_user_registry(state_call, now)
                await self.store.set_user_pref(state_call, "mfa_email_otp", "off", now)
                await self.store.delete_user_pref(state_call, "mfa_totp_secret")
                await self.store.delete_user_pref(state_call, "mfa_totp_pending_secret")
                await self.store.delete_user_pref(state_call, "mfa_totp_verified_epoch")
                cleared = await self.store.delete_mfa_challenges_for_call(state_call, include_ssids=False)
                row = await self.store.get_user_registry(call)
                self._audit("sysop", f"{self._authorized_call(headers)} reset MFA for {call} challenges={cleared}")
                await self._write_response(
                    writer,
                    200,
                    self._json(
                        {
                            "ok": True,
                            "call": call,
                            "principal": state_call,
                            "challenges_cleared": cleared,
                            "user": await self._user_registry_json(row) if row else {"call": call, "mfa_email_otp": "off"},
                        }
                    ),
                )
                return

            if path == "/api/users/mfa/totp/enroll":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                now = int(time.time())
                state_call = call
                node_family = str(await self.store.get_user_pref(call, "node_family") or "").strip().lower()
                if node_family in CLUSTER_NODE_FAMILIES:
                    await self._write_response(writer, 400, self._json({"error": "cluster peer records cannot use MFA"}))
                    return
                await self.store.upsert_user_registry(state_call, now)
                secret = generate_totp_secret()
                await self.store.set_user_pref(state_call, "mfa_totp_secret", secret, now)
                await self.store.set_user_pref(state_call, "mfa_email_otp", "required", now)
                await self.store.delete_user_pref(state_call, "mfa_totp_pending_secret")
                await self.store.set_user_pref(state_call, "mfa_totp_verified_epoch", str(now), now)
                cleared = await self.store.delete_mfa_challenges_for_call(state_call, include_ssids=False)
                uri = totp_otpauth_uri(
                    issuer=self.config.mfa.issuer.strip() or self.config.node.node_call,
                    account=state_call,
                    secret=secret,
                )
                row = await self.store.get_user_registry(state_call)
                self._audit("sysop", f"{self._authorized_call(headers)} enrolled TOTP for {state_call} challenges={cleared}")
                await self._write_response(
                    writer,
                    200,
                    self._json(
                        {
                            "ok": True,
                            "call": call,
                            "principal": state_call,
                            "secret": secret,
                            "otpauth_uri": uri,
                            "challenges_cleared": cleared,
                            "user": await self._user_registry_json(row) if row else {"call": state_call, "mfa_totp_enabled": True},
                        }
                    ),
                )
                return

            if path == "/api/users/verification/send":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                state_call = call
                row = await self.store.get_user_registry(call)
                email = str((row["email"] if row is not None else "") or "").strip()
                if not has_valid_email(email):
                    await self._write_response(writer, 400, self._json({"error": "valid email required"}))
                    return
                if not self._smtp.enabled():
                    await self._write_response(writer, 503, self._json({"error": "verification delivery not configured"}))
                    return
                try:
                    challenge_id, expires_epoch = await self._mfa.issue(call=state_call, email=email, purpose="sysop-verify")
                except Exception:
                    LOG.exception("sysop verification delivery failed call=%s", state_call)
                    await self._write_response(writer, 503, self._json({"error": "verification delivery failed"}))
                    return
                row = await self.store.get_user_registry(call)
                self._audit("sysop", f"{self._authorized_call(headers)} sent verification email for {state_call}")
                await self._write_response(
                    writer,
                    200,
                    self._json(
                        {
                            "ok": True,
                            "call": call,
                            "principal": state_call,
                            "challenge_id": challenge_id,
                            "expires_epoch": expires_epoch,
                            "user": await self._user_registry_json(row) if row else {"call": call, "principal_call": state_call},
                        }
                    ),
                )
                return

            if path == "/api/users/verification/verify":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                now = int(time.time())
                state_call = call
                await self.store.upsert_user_registry(state_call, now)
                await mark_email_verified(self.store, state_call, now_epoch=now)
                cleared = await self.store.delete_mfa_challenges_for_call(state_call, include_ssids=False)
                row = await self.store.get_user_registry(call)
                self._audit("sysop", f"{self._authorized_call(headers)} marked verified {state_call} challenges={cleared}")
                await self._write_response(
                    writer,
                    200,
                    self._json(
                        {
                            "ok": True,
                            "call": call,
                            "principal": state_call,
                            "challenges_cleared": cleared,
                            "user": await self._user_registry_json(row) if row else {"call": call, "principal_call": state_call},
                        }
                    ),
                )
                return

            if path == "/api/users/verification/unlock":
                if method != "POST":
                    await self._write_response(writer, 405, self._json({"error": "method not allowed"}))
                    return
                if not self._is_authorized(headers):
                    await self._write_response(writer, 401, self._json({"error": "unauthorized"}))
                    return
                payload = self._parse_json_body(body)
                call = normalize_call(str(payload.get("call", "")).strip())
                if not _is_valid_admin_record_call(call):
                    await self._write_response(writer, 400, self._json({"error": "invalid callsign"}))
                    return
                now = int(time.time())
                state_call = call
                await self.store.upsert_user_registry(state_call, now)
                await self.store.delete_user_pref(state_call, "email_verified_epoch")
                await self.store.set_user_pref(state_call, "registration_state", "pending", now)
                await self.store.set_user_pref(state_call, "grace_logins_remaining", str(int(self.config.node.initial_grace_logins)), now)
                cleared = await self.store.delete_mfa_challenges_for_call(state_call, include_ssids=False)
                row = await self.store.get_user_registry(call)
                self._audit("sysop", f"{self._authorized_call(headers)} unlocked registration for {state_call} challenges={cleared}")
                await self._write_response(
                    writer,
                    200,
                    self._json(
                        {
                            "ok": True,
                            "call": call,
                            "principal": state_call,
                            "challenges_cleared": cleared,
                            "user": await self._user_registry_json(row) if row else {"call": call, "principal_call": state_call},
                        }
                    ),
                )
                return

            if path == "/":
                html = self._render_index_html()
                await self._write_response(writer, 200, html.encode("utf-8"), "text/html; charset=utf-8")
                return

            await self._write_response(writer, 404, self._json({"error": "not found"}))
        except Exception:
            LOG.exception("web request failed")
            try:
                await self._write_response(writer, 500, self._json({"error": "server error"}))
            except Exception:
                pass
        finally:
            writer.close()
            await writer.wait_closed()
