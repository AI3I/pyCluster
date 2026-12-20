from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import fnmatch
import inspect
import json
import logging
import math
import re
import socket
import sqlite3
import time
import textwrap
from pathlib import Path
from typing import Any, Awaitable, Callable
import urllib.request

from . import __version__
from .access_policy import ACCESS_CAPABILITIES, ACCESS_CHANNELS, CLUSTER_NODE_FAMILIES, default_access_allowed
from .auth import hash_password, hash_password_async, is_password_hash, verify_password_async
from .auth_logging import log_auth_failure
from .config import AppConfig, node_presentation_defaults, parse_telnet_ports
from .ctydat import load_cty, lookup
from .wpxloc import load_wpxloc, lookup as wpx_lookup
from .datafiles import describe_cty_file, describe_wpxloc_file
from .geomag import canonicalize_wcy_text, canonicalize_wwv_text, derive_wcy_from_wwv, parse_wcy_text, parse_wwv_text
from .models import Spot, display_call, is_valid_call, is_valid_registration_call, normalize_call
from .pathmeta import describe_session_path, describe_transport_dsn, normalize_recorded_path
from .peer_profiles import format_dx_line_for_profile, format_live_dx_line_for_profile, normalize_profile
from .propagation import (
    effective_muf_for_zenith,
    estimate_muf3000,
    estimate_sunspots_from_sfi,
    minimuf35_muf,
    minimuf_sunspots_from_sfi,
    signal_report_for_muf,
)
from .qrz import QRZClient, QRZLookupError
from .registration import consume_grace_login, has_valid_email, mark_email_unverified, mark_email_verified, registration_state
from .rbn import is_rbn_spot, rbn_db, rbn_mode, rbn_quality, rbn_summary_info, rbn_zones
from .shdx import BAND_RANGES, ShDxQuery, parse_sh_dx_args
from .satellite import find_tle, load_tles, predict_passes
from .spot_throttle import (
    SPOT_THROTTLE_EXEMPT_KEY,
    SPOT_THROTTLE_MAX_KEY,
    SPOT_THROTTLE_WINDOW_KEY,
    check_spot_throttle,
    load_spot_throttle_policy,
)
from .spot_filters import SpotFilterEntry, entity_matches_filter, evaluate_spot_entries, is_legacy_rbn_expr, explain_spot_entries
from .strings import StringCatalog
from .store import SpotStore
from .importer import import_spot_file
from .maidenhead import coords_to_locator, extract_locator, locator_to_coords
from .mfa import EmailOtpManager, SMTPMailer, generate_totp_secret, totp_otpauth_uri, verify_totp_once
from .wm7d import WM7DClient, WM7DLookupError
from .ve7cc import CC11Location, format_cc11


LOG = logging.getLogger(__name__)
_DEFAULT_KEPS_URL = "https://celestrak.org/NORAD/elements/gp.php?GROUP=amateur&FORMAT=tle"


def _download_text_url(url: str, *, timeout: float = 30.0, max_bytes: int = 2_000_000) -> str:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "pyCluster/1.0 (+https://github.com/AI3I/pyCluster)",
            "Accept": "text/plain,*/*;q=0.8",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = resp.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise RuntimeError("downloaded keps file is too large")
    return data.decode("utf-8", errors="replace")
_AUTH_FAILURE_LOCK_THRESHOLD = 5
_TOTP_FAILURE_FALLBACK_THRESHOLD = 3
_FILTER_CACHE_SECONDS = 2.0

_US_STATE_CQ_ZONE = {
    "CT": 5, "MA": 5, "ME": 5, "NH": 5, "RI": 5, "VT": 5,
    "NJ": 5, "NY": 5,
    "DE": 5, "DC": 5, "MD": 5, "PA": 5,
    "AL": 4, "FL": 4, "GA": 4, "KY": 4, "NC": 4, "SC": 4, "TN": 4, "VA": 4,
    "AR": 4, "LA": 4, "MS": 4, "NM": 4, "OK": 4, "TX": 4,
    "CA": 3, "AZ": 3, "NV": 3,
    "AK": 1,
    "HI": 31,
    "IL": 4, "IN": 4, "WI": 4,
    "CO": 4, "IA": 4, "KS": 4, "MN": 4, "MO": 4, "NE": 4, "ND": 4, "SD": 4,
    "ID": 3, "MT": 3, "OR": 3, "UT": 3, "WA": 3, "WY": 3,
    "MI": 4, "OH": 4, "WV": 5,
}

_US_STATE_RE = re.compile(r"\b([A-Z]{2})\s+\d{5}(?:-\d{4})?\b")
_SECRET_ARG_WORDS = ("password", "passphrase", "passwd")


def _redact_command_line(line: str) -> str:
    """Drop everything after a password-like token (or dsn) so credentials never reach the log."""
    words = line.split()
    for i, word in enumerate(words):
        for part in word.lower().split("/"):
            if part == "dsn" or (len(part) >= 2 and any(w.startswith(part) for w in _SECRET_ARG_WORDS)):
                if i + 1 < len(words):
                    return " ".join(words[: i + 1] + ["<redacted>"])
                return line
    return line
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
    "motd",
    "prompt_template",
    "telnet_ports",
}


@dataclass(slots=True)
class Session:
    call: str
    writer: asyncio.StreamWriter
    connected_at: datetime
    echo: bool = True
    here: bool = True
    beep: bool = False
    language: str = "en"
    peer_profile: str = "dxspider"
    catchup: bool = False
    vars: dict[str, str] = field(default_factory=dict)
    async_line_open: bool = False
    prompt_line_open: bool = False
    suppress_async_spots: bool = False
    # Logged in over packet radio: identity is the unverified AX.25 callsign.
    rf: bool = False


@dataclass(slots=True)
class FilterRule:
    slot: int
    expr: str


@dataclass(slots=True)
class EventLogEntry:
    epoch: int
    category: str
    text: str


class TelnetClusterServer:
    _TELNET_IAC = 255
    _TELNET_NOP = 241
    _TELNET_AYT = 246
    _TELNET_WILL = 251
    _TELNET_WONT = 252
    _TELNET_DO = 253
    _TELNET_DONT = 254
    _TELNET_ECHO = 1
    _TELNET_SUPPRESS_GO_AHEAD = 3
    _PRIV_LEVELS: dict[str, int] = {
        "user": 0,
        "op": 1,
        "operator": 1,
        "sysop": 2,
        "admin": 2,
    }
    _SYSOP_ONLY_COMMANDS: set[str] = {
        "agwrestart",
        "create/user",
        "dbcreate",
        "dbdelkey",
        "dbexport",
        "dbimport",
        "dbremove",
        "dbshow",
        "dbupdate",
        "delete/user",
        "delete/usdb",
        "export",
        "export_users",
        "forward/latlong",
        "forward/opername",
        "init",
        "kill",
        "load/aliases",
        "load/badmsg",
        "load/badwords",
        "load/bands",
        "load/cmdcache",
        "load/db",
        "load/dxqsl",
        "load/forward",
        "load/hops",
        "load/keps",
        "load/messages",
        "load/prefixes",
        "load/swop",
        "load/usdb",
        "rinit",
        "send_config",
        "set/control",
        "set/maxconnect",
        "set/protoack",
        "set/protothreshold",
        "set/startup",
        "set/user",
        "set/privilege",
        "show/policydrop",
        "show/protoack",
        "show/protoacks",
        "show/prack",
        "sysop/password",
        "sysop/clearpassword",
        "sysop/user",
        "sysop/deleteuser",
        "sysop/privilege",
        "sysop/homenode",
        "sysop/blocklogin",
        "sysop/clearmfa",
        "sysop/showuser",
        "sysop/users",
        "sysop/sysops",
        "sysop/access",
        "sysop/path",
        "sysop/peer",
        "sysop/ipblock",
        "sysop/peeraccount",
        "sysop/peerprofile",
        "sysop/setaccess",
        "sysop/audit",
        "sysop/services",
        "sysop/restart",
        "sysop/setprompt",
        "show/startup",
        "shutdown",
        "spoof",
        "stat/channel",
        "stat/db",
        "stat/msg",
        "stat/nodeconfig",
        "stat/pc19list",
        "stat/routenode",
        "stat/routeuser",
        "stat/user",
        "stat/userconfig",
        "unset/control",
        "unset/protoack",
        "unset/protothreshold",
        "unset/privilege",
    }

    def __init__(
        self,
        config: AppConfig,
        store: SpotStore,
        started_at: datetime,
        link_stats_fn: Callable[[], Awaitable[dict[str, dict[str, object]]]] | None = None,
        link_set_profile_fn: Callable[[str, str], Awaitable[bool]] | None = None,
        link_connect_fn: Callable[[str, str], Awaitable[None]] | None = None,
        link_disconnect_fn: Callable[[str], Awaitable[bool]] | None = None,
        link_clear_policy_fn: Callable[[str | None], Awaitable[int]] | None = None,
        link_desired_peers_fn: Callable[[], Awaitable[list[dict[str, object]]]] | None = None,
        link_save_peer_fn: Callable[[str, str, str, bool, str | None], Awaitable[None]] | None = None,
        link_delete_peer_fn: Callable[[str], Awaitable[bool]] | None = None,
        component_status_fn: Callable[[], Awaitable[list[dict[str, object]]]] | None = None,
        component_restart_fn: Callable[[str], Awaitable[tuple[bool, str]]] | None = None,
        on_chat_fn: Callable[[str, str], Awaitable[None]] | None = None,
        on_bulletin_fn: Callable[[str, str, str, str], Awaitable[None]] | None = None,
        on_talk_fn: Callable[[str, str, str, str | None], Awaitable[int]] | None = None,
        on_spot_fn: Callable[[Spot], Awaitable[None]] | None = None,
        on_message_fn: Callable[[str, str, str, int, int | None], Awaitable[None]] | None = None,
        on_sessions_changed_fn: Callable[[], Awaitable[None]] | None = None,
        on_node_login_fn: Callable[[str, str, asyncio.StreamReader, asyncio.StreamWriter, list[str] | None], Awaitable[bool]]
        | None = None,
        strings_path: str | None = None,
        security_failure_fn=None,
    ) -> None:
        self.config = config
        self.store = store
        self.started_at = started_at
        self._server: asyncio.AbstractServer | None = None
        self._servers: list[asyncio.AbstractServer] = []
        self._keps_refresh_task: asyncio.Task[None] | None = None
        self._sessions: dict[int, Session] = {}
        self._session_seq = 0
        self._semaphore = asyncio.Semaphore(self.config.telnet.max_clients)
        self._startup_utc = datetime.now(timezone.utc)
        self._link_stats_fn = link_stats_fn
        self._link_set_profile_fn = link_set_profile_fn
        self._link_connect_fn = link_connect_fn
        self._link_disconnect_fn = link_disconnect_fn
        self._link_clear_policy_fn = link_clear_policy_fn
        self._link_desired_peers_fn = link_desired_peers_fn
        self._link_save_peer_fn = link_save_peer_fn
        self._link_delete_peer_fn = link_delete_peer_fn
        self._component_status_fn = component_status_fn
        self._component_restart_fn = component_restart_fn
        self._on_chat_fn = on_chat_fn
        self._on_bulletin_fn = on_bulletin_fn
        self._on_talk_fn = on_talk_fn
        self._on_spot_fn = on_spot_fn
        self._on_message_fn = on_message_fn
        self._on_sessions_changed_fn = on_sessions_changed_fn
        self._on_node_login_fn = on_node_login_fn
        self._security_failure_fn = security_failure_fn
        self._filters: dict[str, dict[str, dict[str, list[FilterRule]]]] = {}
        self._filters_loaded_at: dict[str, float] = {}
        self._events: list[EventLogEntry] = []
        self._users: set[str] = set()
        self._strings = StringCatalog(strings_path)
        self._qrz = QRZClient(self.config.qrz)
        self._wm7d = WM7DClient()
        self._smtp = SMTPMailer(self.config.smtp)
        self._mfa = EmailOtpManager(self.config.mfa, self._smtp.send_code, store)
        self._telnet_option_seen: set[int] = set()
        self._rbn_live_groups: dict[tuple[int, int, str, str], dict[str, object]] = {}
        self._rbn_live_recent: dict[tuple[int, int, str, str], float] = {}
        self._rbn_live_flush_task: asyncio.Task[None] | None = None
        self._rbn_live_dwell_seconds = 10.0
        self._rbn_live_respot_seconds = 180.0
        self._rbn_live_freq_tolerance_tenths = 5
        self._rbn_live_group_limit = 5000
        self._cc11_location_cache: dict[str, tuple[float, CC11Location]] = {}
        self._cty_loaded = False
        self._wpx_loaded = False
        self._cty_mtime_ns = 0
        self._wpx_mtime_ns = 0
        cty_path = self.config.public_web.cty_dat_path.strip()
        if cty_path:
            try:
                load_cty(cty_path)
                self._cty_loaded = True
                self._cty_mtime_ns = Path(cty_path).stat().st_mtime_ns
            except Exception as exc:
                LOG.warning("telnet cty load failed from %s: %s", cty_path, exc)
        wpx_path = self.config.public_web.wpxloc_raw_path.strip()
        if wpx_path:
            try:
                load_wpxloc(wpx_path)
                self._wpx_loaded = True
                self._wpx_mtime_ns = Path(wpx_path).stat().st_mtime_ns
            except Exception as exc:
                LOG.warning("telnet wpxloc load failed from %s: %s", wpx_path, exc)

    _LOGIN_CALL_SANITIZE_RE = re.compile(r"[^A-Z0-9/-]+")

    @staticmethod
    def _strip_telnet_bytes(data: bytes) -> bytes:
        out = bytearray()
        i = 0
        while i < len(data):
            b = data[i]
            if b != 255:
                out.append(b)
                i += 1
                continue
            if i + 1 >= len(data):
                break
            cmd = data[i + 1]
            if cmd == 255:
                out.append(255)
                i += 2
                continue
            if cmd in {251, 252, 253, 254}:
                i += 3
                continue
            if cmd == 250:
                j = i + 2
                while j + 1 < len(data):
                    if data[j] == 255 and data[j + 1] == 240:
                        j += 2
                        break
                    j += 1
                i = j
                continue
            i += 2
        return bytes(out)

    async def _read_telnet_byte(
        self,
        reader: asyncio.StreamReader,
        timeout: float,
        writer: asyncio.StreamWriter | None = None,
    ) -> bytes | None:
        try:
            raw = await (asyncio.wait_for(reader.read(1), timeout=timeout) if timeout > 0 else reader.read(1))
        except asyncio.TimeoutError:
            return None
        if not raw:
            return None
        if raw == b"\xff":
            self._telnet_option_seen.add(id(reader))
            try:
                nxt = await (asyncio.wait_for(reader.read(1), timeout=timeout) if timeout > 0 else reader.read(1))
            except asyncio.TimeoutError:
                return None
            if not nxt:
                return None
            cmd = nxt[0]
            if cmd == 255:
                return b"\xff"
            if cmd == self._TELNET_NOP:
                return b""
            if cmd == self._TELNET_AYT:
                if writer is not None:
                    writer.write(("\r\n" + self._string("telnet.ayt", "[Yes]") + "\r\n").encode("utf-8"))
                    await writer.drain()
                return b""
            if cmd in {251, 252, 253, 254}:
                try:
                    _ = await (asyncio.wait_for(reader.read(1), timeout=timeout) if timeout > 0 else reader.read(1))
                except asyncio.TimeoutError:
                    return None
                return b""
            if cmd == 250:
                while True:
                    try:
                        part = await (asyncio.wait_for(reader.read(1), timeout=timeout) if timeout > 0 else reader.read(1))
                    except asyncio.TimeoutError:
                        return None
                    if not part:
                        return None
                    if part == b"\xff":
                        try:
                            tail = await (asyncio.wait_for(reader.read(1), timeout=timeout) if timeout > 0 else reader.read(1))
                        except asyncio.TimeoutError:
                            return None
                        if not tail:
                            return None
                        if tail == b"\xf0":
                            break
                return b""
            return b""
        return raw

    async def active_ports(self) -> tuple[int, ...]:
        ports: list[int] = []
        for srv in self._servers:
            for sock in srv.sockets or []:
                try:
                    ports.append(int(sock.getsockname()[1]))
                except Exception:
                    continue
        return tuple(sorted(set(ports)))

    def _find_session(self, call: str) -> Session | None:
        sessions = self._sessions_for_call(call)
        return sessions[0] if sessions else None

    def _sessions_for_call(self, call: str) -> list[Session]:
        target = call.upper()
        return [session for session in self._sessions.values() if session.call.upper() == target]

    def _session_vars(self, call: str) -> dict[str, str]:
        s = self._find_session(call)
        if not s:
            return {}
        return s.vars

    async def _persist_pref(self, call: str, key: str, value: str) -> None:
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(call, key, value, now)

    async def _get_pref(self, call: str, key: str) -> str | None:
        return await self.store.get_user_pref(call, key)

    async def _load_prefs_for_call(self, call: str) -> dict[str, str]:
        return await self.store.list_user_prefs(call)

    async def _clear_pref_prefix(self, call: str, prefix: str) -> int:
        prefs = await self._load_prefs_for_call(call)
        keys = [k for k in prefs if k.startswith(prefix)]
        removed = 0
        for k in keys:
            removed += await self.store.delete_user_pref(call, k)
        return removed

    def _access_channels(self) -> tuple[str, ...]:
        return ACCESS_CHANNELS

    def _access_capabilities(self) -> tuple[str, ...]:
        return ACCESS_CAPABILITIES

    def _access_pref_key(self, channel: str, capability: str) -> str:
        return f"access.{channel}.{capability}"

    async def _access_subject(self, call: str) -> tuple[str, bool]:
        target = call.upper()
        base = target.split("-", 1)[0]
        blocked_login = False
        target_row = await self.store.get_user_registry(target)
        target_exists = target_row is not None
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
        privilege = ""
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
        candidates = (target,) if target_exists else (target, base)
        for candidate in candidates:
            node_family = str(await self.store.get_user_pref(candidate, "node_family") or "").strip().lower()
            if node_family in CLUSTER_NODE_FAMILIES:
                return True
        for candidate in candidates:
            raw = await self.store.get_user_pref(candidate, self._access_pref_key(channel, capability))
            if raw is None or str(raw).strip() == "":
                continue
            return self._is_on_value(str(raw))
        privilege, blocked_login = await self._access_subject(call)
        return default_access_allowed(privilege, blocked_login, channel, capability)

    async def _require_access(self, call: str, channel: str, capability: str, action: str) -> str | None:
        if await self._access_allowed(call, channel, capability):
            return None
        return self._render_string("access.denied", "{action}: not allowed via {channel}", action=action, channel=channel) + "\r\n"

    def _active_sessions_for_call(self, call: str) -> int:
        target = call.upper()
        return sum(1 for s in self._sessions.values() if s.call == target)

    async def _maxconnect_for_call(self, call: str) -> int:
        raw = await self._get_pref(call, "maxconnect")
        if not raw:
            return 0
        try:
            n = int(raw)
        except ValueError:
            return 0
        return max(0, min(n, 100))

    async def _privilege_level_for(self, call: str) -> int:
        # An AX.25 callsign is trivially spoofed: while a call has an RF session open it
        # gets plain user rights, whatever its account says.
        target = call.upper()
        if any(s.rf and s.call.upper() == target for s in self._sessions.values()):
            return 0
        row = await self.store.get_user_registry(call)
        p = ""
        if row:
            p = str(row["privilege"] or "").strip().lower()
        if not p:
            p = (await self._get_pref(call, "privilege") or "").strip().lower()
        if not p:
            s = self._find_session(call)
            if s:
                p = str(s.vars.get("privilege", "")).strip().lower()
        return self._PRIV_LEVELS.get(p, 0)

    async def _require_privilege(self, actor_call: str, level: int, action: str) -> str | None:
        actor_level = await self._privilege_level_for(actor_call)
        if actor_level >= level:
            return None
        need = "sysop" if level >= 2 else "op"
        return self._render_string("access.privilege_denied", "{action}: permission denied (requires {need})", action=action, need=need) + "\r\n"

    async def _node_family_for_login(self, call: str) -> str:
        family = str(await self.store.get_user_pref(call.upper(), "node_family") or "").strip().lower()
        if family in {"pycluster", "dxspider", "dxnet", "arcluster", "clx"}:
            return family
        return ""

    async def _command_visible_for(self, call: str, command: str) -> bool:
        if await self._privilege_level_for(call) >= 2:
            return True
        if command.startswith("sysop/"):
            return False
        return command not in self._SYSOP_ONLY_COMMANDS

    async def _apply_prefs_to_session(self, session: Session) -> None:
        prefs = await self._load_prefs_for_call(session.call)
        if not prefs:
            return

        def _is_on(v: str) -> bool:
            return v.strip().lower() in {"1", "on", "yes", "true"}

        if "echo" in prefs:
            session.echo = _is_on(prefs["echo"])
        if "here" in prefs:
            session.here = _is_on(prefs["here"])
        if "beep" in prefs:
            session.beep = _is_on(prefs["beep"])
        if "language" in prefs and prefs["language"].strip():
            session.language = prefs["language"].strip().lower()
        if "profile" in prefs and prefs["profile"].strip():
            session.peer_profile = normalize_profile(prefs["profile"].strip())
        if "catchup" in prefs:
            session.catchup = _is_on(prefs["catchup"])

        for k, v in prefs.items():
            if k in {"echo", "here", "beep", "language", "profile", "catchup"}:
                continue
            session.vars[k] = v

    async def _page_size_for(self, call: str) -> int:
        s = self._find_session(call)
        raw = ""
        if s and s.vars.get("page_size"):
            raw = s.vars.get("page_size", "")
        else:
            raw = await self._get_pref(call, "page_size") or ""
            if not raw:
                raw = await self._get_pref(call, "page") or ""
        if not raw:
            return 0
        try:
            n = int(raw)
        except ValueError:
            return 0
        return max(0, min(n, 500))

    def _peer_host(self, peer) -> str:
        if isinstance(peer, tuple) and peer:
            return str(peer[0] or "-")
        if peer is None:
            return "-"
        return str(peer)

    def _auth_log_call(self, call: str) -> str:
        raw = str(call or "").strip().upper()
        if not raw:
            return "-"
        return re.sub(r"[^A-Z0-9/-]+", "_", raw)

    def _sanitize_login_call(self, raw_call: str | None) -> str:
        if not raw_call:
            return ""
        sanitized = self._LOGIN_CALL_SANITIZE_RE.sub("", raw_call.upper())
        return sanitized.strip()

    def _log_auth_failure(self, channel: str, peer, call: str, reason: str) -> None:
        log_auth_failure(LOG, channel, self._peer_host(peer), self._auth_log_call(call), reason)
        if self._security_failure_fn:
            self._security_failure_fn(channel, self._peer_host(peer), reason)

    async def _telnet_password_recovery_available(self, call: str) -> bool:
        email = await self._email_for_call(call)
        _state, verified_epoch, _remaining = await registration_state(self.store, call)
        return verified_epoch > 0 and self._smtp.enabled() and has_valid_email(email)

    async def _record_telnet_password_failure(self, call: str, peer, *, recoverable: bool = False) -> bool:
        target = call.upper()
        now = int(datetime.now(timezone.utc).timestamp())
        raw_count = await self.store.get_user_pref(target, "failed_password_count")
        try:
            count = int(str(raw_count or "0").strip() or "0") + 1
        except ValueError:
            count = 1
        await self.store.set_user_pref(target, "failed_password_count", str(count), now)
        if count >= _AUTH_FAILURE_LOCK_THRESHOLD:
            await self.store.upsert_user_registry(target, now)
            already_locked = str(await self.store.get_user_pref(target, "registration_state") or "").strip().lower() == "locked"
            await self.store.set_user_pref(target, "registration_state", "locked", now)
            await self.store.set_user_pref(target, "failed_password_locked_epoch", str(now), now)
            reason = "account_locked_recoverable" if recoverable else "account_locked_failed_password"
            self._log_auth_failure("telnet", peer, call, reason)
            if not already_locked:
                return await self._send_telnet_account_locked_notice(target)
        return False

    async def _send_telnet_account_locked_notice(self, call: str) -> bool:
        email = await self._email_for_call(call)
        _state, verified_epoch, _remaining = await registration_state(self.store, call)
        if verified_epoch <= 0 or not self._smtp.enabled() or not has_valid_email(email):
            return False
        issuer = self.config.mfa.issuer.strip() or self.config.node.branding_name.strip() or "pyCluster"
        subject = self._render_string(
            "account.locked_email_subject",
            "{issuer} account locked for {call}",
            issuer=issuer,
            call=call.upper(),
        )
        body = self._render_string(
            "account.locked_email_body",
            (
                "Your {issuer} account {call} has been locked because of repeated failed password attempts.\n\n"
                "Use the password reset option on the public web interface to verify your email address and set a new password.\n\n"
                "If you did not try to log in, contact a system operator.\n"
            ),
            issuer=issuer,
            call=call.upper(),
        )
        try:
            await asyncio.wait_for(
                asyncio.to_thread(self._smtp.send_code, email, subject, body),
                timeout=8.0,
            )
            return True
        except Exception:
            LOG.exception("telnet account lock notice failed call=%s email=%s", call, email)
            return False

    async def _clear_telnet_password_failures(self, call: str) -> None:
        target = call.upper()
        base_call = call.split("-", 1)[0].upper()
        await self.store.delete_user_pref(target, "failed_password_count")
        await self.store.delete_user_pref(target, "failed_password_locked_epoch")
        await self.store.delete_user_pref(base_call, "failed_password_count")
        await self.store.delete_user_pref(base_call, "failed_password_locked_epoch")

    async def _record_totp_failure(self, call: str, *, target: str | None = None) -> bool:
        target = (target or call).upper()
        now = int(datetime.now(timezone.utc).timestamp())
        raw_count = await self.store.get_user_pref(target, "mfa_totp_failed_count")
        try:
            count = int(str(raw_count or "0").strip() or "0") + 1
        except ValueError:
            count = 1
        await self.store.set_user_pref(target, "mfa_totp_failed_count", str(count), now)
        return count >= _TOTP_FAILURE_FALLBACK_THRESHOLD

    async def _clear_totp_failures(self, call: str, *, target: str | None = None) -> None:
        await self.store.delete_user_pref((target or call).upper(), "mfa_totp_failed_count")

    async def _record_mfa_failure(self, call: str) -> bool:
        target = call.upper()
        now = int(datetime.now(timezone.utc).timestamp())
        raw_count = await self.store.get_user_pref(target, "failed_mfa_count")
        try:
            count = int(str(raw_count or "0").strip() or "0") + 1
        except ValueError:
            count = 1
        await self.store.set_user_pref(target, "failed_mfa_count", str(count), now)
        if count < _AUTH_FAILURE_LOCK_THRESHOLD:
            return False
        await self.store.upsert_user_registry(target, now)
        already_locked = str(await self.store.get_user_pref(target, "registration_state") or "").strip().lower() == "locked"
        await self.store.set_user_pref(target, "registration_state", "locked", now)
        await self.store.set_user_pref(target, "failed_mfa_locked_epoch", str(now), now)
        if not already_locked:
            await self._send_telnet_account_locked_notice(target)
        return True

    async def _clear_mfa_failures(self, call: str) -> None:
        target = call.upper()
        await self.store.delete_user_pref(target, "failed_mfa_count")
        await self.store.delete_user_pref(target, "failed_mfa_locked_epoch")

    async def _apply_page_size(self, call: str, lines: list[str], explicit_limit: bool = False) -> list[str]:
        if explicit_limit:
            return lines
        page = await self._page_size_for(call)
        if page <= 0 or len(lines) <= page:
            return lines
        out = list(lines[:page])
        out.append(self._render_string("console.page_more", "... ({count} more, use explicit limit)", count=len(lines) - page))
        return out

    async def _nowrap_for(self, call: str) -> bool:
        s = self._find_session(call)
        if s and "nowrap" in s.vars:
            return self._is_on_value(str(s.vars.get("nowrap", "")), default=False)
        raw = await self._get_pref(call, "nowrap") or ""
        return self._is_on_value(raw, default=False)

    def _wrap_console_line(self, line: str, width: int = 80) -> list[str]:
        if len(line) <= width:
            return [line]
        indent = len(line) - len(line.lstrip(" "))
        subsequent = " " * indent
        wrapped = textwrap.wrap(
            line,
            width=width,
            replace_whitespace=False,
            drop_whitespace=False,
            break_long_words=False,
            break_on_hyphens=False,
            subsequent_indent=subsequent,
        )
        return wrapped or [line]

    async def _format_console_lines(self, call: str, lines: list[str], width: int = 80) -> str:
        if await self._nowrap_for(call):
            return "\r\n".join(lines) + "\r\n"
        out: list[str] = []
        for line in lines:
            out.extend(self._wrap_console_line(line, width=width))
        return "\r\n".join(out) + "\r\n"

    def _ensure_filter_store(self, call: str, family: str, action: str) -> list[FilterRule]:
        c = call.upper()
        fam = family.lower()
        act = action.lower()
        self._filters.setdefault(c, {}).setdefault(fam, {}).setdefault(act, [])
        return self._filters[c][fam][act]

    async def _load_filters_for_call(self, call: str) -> None:
        c = call.upper()
        rows = await self.store.list_filter_rules(c)
        fams: dict[str, dict[str, list[FilterRule]]] = {}
        for r in rows:
            fam = str(r["family"]).lower()
            act = str(r["action"]).lower()
            fams.setdefault(fam, {}).setdefault(act, []).append(
                FilterRule(slot=int(r["slot"]), expr=str(r["expr"]))
            )
        self._filters[c] = fams
        self._filters_loaded_at[c] = time.monotonic()

    async def _refresh_filters_for_call(self, call: str) -> None:
        c = call.upper()
        loaded_at = self._filters_loaded_at.get(c, 0.0)
        if c not in self._filters or time.monotonic() - loaded_at >= _FILTER_CACHE_SECONDS:
            await self._load_filters_for_call(c)

    def _log_event(self, category: str, text: str) -> None:
        self._events.append(EventLogEntry(epoch=int(datetime.now(timezone.utc).timestamp()), category=category, text=text))
        if len(self._events) > 2000:
            self._events = self._events[-2000:]

    def record_event(self, category: str, text: str) -> None:
        self._log_event(category, text)

    def audit_rows(self, limit: int = 50, categories: set[str] | None = None) -> list[dict[str, object]]:
        rows = self._events
        if categories is not None:
            rows = [e for e in rows if e.category in categories]
        rows = rows[-max(1, min(limit, 500)) :]
        rows = list(reversed(rows))
        return [{"epoch": e.epoch, "category": e.category, "text": e.text} for e in rows]

    def _format_event_rows(
        self,
        limit: int,
        categories: set[str] | None = None,
        title: str | None = None,
    ) -> str:
        rows = self._events
        if categories is not None:
            rows = [e for e in rows if e.category in categories]
        if not rows:
            return (title + "\r\n" if title else "") + self._string("events.empty", "No log events") + "\r\n"
        lines: list[str] = []
        if title:
            lines.append(title)
        for e in rows[-limit:]:
            ts = datetime.fromtimestamp(e.epoch, tz=timezone.utc).strftime("%-d-%b-%Y %H%MZ")
            lines.append(self._render_string("event.category_row", "{timestamp} {category}: {text}", timestamp=ts, category=e.category, text=e.text))
        return "\r\n".join(lines) + "\r\n"
        if len(self._events) > 5000:
            del self._events[: len(self._events) - 5000]

    def _is_callsign_token(self, token: str) -> bool:
        return bool(re.match(r"^[A-Za-z0-9]+(?:-[0-9]{1,2})?$", token))

    def _is_all_token(self, token: str) -> bool:
        t = (token or "").strip().lower()
        return t in {"all", "a", "*", "--all"}

    def _parse_filter_target_slot_expr(self, call: str, arg: str | None) -> tuple[str, int, str] | None:
        if not arg:
            return None
        toks = [t for t in arg.split() if t]
        if not toks:
            return None

        target = call.upper()
        slot = 1
        idx = 0

        # sysop-ish syntax: <call> [input] [slot] <expr>
        filter_expr_heads = {
            "input",
            "accept",
            "reject",
            "on",
            "by",
            "dx",
            "call",
            "callsign",
            "call_zone",
            "call_itu",
            "call_dxcc",
            "spotter_cont",
            "by_cont",
            "spotter_zone",
            "by_zone",
            "spotter_itu",
            "by_itu",
            "info",
            "rbn",
        }
        if toks and self._is_callsign_token(toks[0]) and not toks[0].isdigit() and not self._is_all_token(toks[0]) and toks[0].lower() not in filter_expr_heads:
            target = toks[0].upper()
            idx += 1

        if idx < len(toks) and toks[idx].lower() == "input":
            idx += 1

        if idx < len(toks) and toks[idx].isdigit():
            slot = max(0, min(int(toks[idx]), 9))
            idx += 1

        expr = " ".join(toks[idx:]).strip()
        if not expr:
            return None
        return target, slot, expr

    def _parse_filter_target_and_slot(self, call: str, arg: str | None) -> tuple[str, int | str] | None:
        if not arg:
            return call.upper(), "all"
        toks = [t for t in arg.split() if t]
        if not toks:
            return call.upper(), "all"
        target = call.upper()
        idx = 0
        if self._is_callsign_token(toks[0]) and not self._is_all_token(toks[0]) and toks[0].lower() != "input" and not toks[0].isdigit():
            target = toks[0].upper()
            idx += 1
        if idx < len(toks) and toks[idx].lower() == "input":
            idx += 1
        if idx >= len(toks):
            return target, "all"
        tok = toks[idx].lower()
        if self._is_all_token(tok):
            return target, "all"
        if tok.isdigit():
            return target, max(0, min(int(tok), 9))
        return target, "all"

    def _uptime_text(self) -> str:
        uptime = datetime.now(timezone.utc) - self.started_at
        d = uptime.days
        h, rem = divmod(uptime.seconds, 3600)
        m, _ = divmod(rem, 60)
        return f"{d}d {h:02d}:{m:02d}"

    def _fmt_epoch_short(self, epoch: int) -> str:
        if epoch <= 0:
            return "-"
        return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%-d-%b %H%MZ")

    @property
    def session_count(self) -> int:
        return len(self._sessions)

    def active_calls(self) -> list[str]:
        return sorted({s.call.upper() for s in self._sessions.values()})

    def _configured_ports(self) -> tuple[int, ...]:
        return parse_telnet_ports(self.config.telnet.ports or (), fallback=self.config.telnet.port)

    async def _effective_ports(self) -> tuple[int, ...]:
        return self._configured_ports()

    async def _bind_ports(self, ports: tuple[int, ...]) -> None:
        servers: list[asyncio.AbstractServer] = []
        try:
            for port in ports:
                srv = await asyncio.start_server(
                    self._handle_client,
                    host=self.config.telnet.host,
                    port=port,
                    limit=self.config.telnet.max_line_length,
                )
                servers.append(srv)
        except Exception:
            for srv in servers:
                srv.close()
                await srv.wait_closed()
            raise
        self._servers = servers
        self._server = servers[0] if servers else None
        addrs = ", ".join(str(s.getsockname()) for srv in servers for s in (srv.sockets or []))
        LOG.info("Telnet server listening on %s", addrs)

    async def rebind_listeners(self, ports: tuple[int, ...] | None = None) -> tuple[int, ...]:
        next_ports = ports or await self._effective_ports()
        await self.stop()
        self.config.telnet.ports = tuple(next_ports)
        if self.config.telnet.ports:
            self.config.telnet.port = self.config.telnet.ports[0]
        await self._bind_ports(tuple(next_ports))
        return tuple(next_ports)

    async def start(self) -> None:
        await self._bind_ports(await self._effective_ports())
        self._keps_refresh_task = asyncio.create_task(self._keps_refresh_loop(), name="pycluster-keps-refresh")

    async def stop(self) -> None:
        await self._flush_rbn_live_queue()
        if self._rbn_live_flush_task:
            self._rbn_live_flush_task.cancel()
            try:
                await self._rbn_live_flush_task
            except asyncio.CancelledError:
                pass
            self._rbn_live_flush_task = None
        if self._keps_refresh_task:
            self._keps_refresh_task.cancel()
            try:
                await self._keps_refresh_task
            except asyncio.CancelledError:
                pass
            self._keps_refresh_task = None
        for srv in self._servers:
            srv.close()
        for srv in self._servers:
            try:
                await asyncio.wait_for(srv.wait_closed(), timeout=1.0)
            except (asyncio.TimeoutError, ConnectionError, OSError):
                pass
        self._servers = []
        self._server = None
        session_ids = list(self._sessions.keys())
        if session_ids:
            await self._close_sessions(session_ids, "Server shutting down")

    async def _close_sessions(self, ids: list[int], reason: str = "") -> int:
        closed = 0
        for sid in ids:
            sess = self._sessions.get(sid)
            if not sess:
                continue
            try:
                if reason:
                    await self._write(sess.writer, f"\r\n{reason}\r\n")
            except Exception:
                pass
            try:
                sess.writer.close()
                try:
                    await asyncio.wait_for(sess.writer.wait_closed(), timeout=1.0)
                except (asyncio.TimeoutError, ConnectionError, OSError):
                    pass
            except Exception:
                pass
            self._sessions.pop(sid, None)
            self._clear_rbn_live_session(sid)
            closed += 1
        return closed

    async def _write(self, writer: asyncio.StreamWriter, text: str) -> None:
        writer.write(text.encode("utf-8", errors="replace"))
        await writer.drain()

    def _is_on_value(self, value: str | None, default: bool = False) -> bool:
        if value is None:
            return default
        return value.strip().lower() in {"1", "on", "yes", "true"}

    def _spot_matches_expr(self, freq_khz: float, dx_call: str, spotter: str, info: str, expr: str) -> bool:
        text = (expr or "").strip()
        if not text:
            return False
        low = text.lower()
        toks = low.split()
        if not toks:
            return False
        if " and " in low:
            parts = [part.strip() for part in re.split(r"\s+and\s+", text, flags=re.IGNORECASE) if part.strip()]
            return bool(parts) and all(self._spot_matches_expr(freq_khz, dx_call, spotter, info, part) for part in parts)
        first = toks[0]
        rest = " ".join(toks[1:]).strip()

        if first in {"all", "*"}:
            return True

        if first == "on" and rest:
            for band in [tok.strip().lower() for tok in re.split(r"[,\s]+", rest) if tok.strip()]:
                rng = BAND_RANGES.get(band)
                if rng and rng[0] <= freq_khz <= rng[1]:
                    return True
            return False

        if first == "by" and rest:
            pat = rest.upper()
            s = spotter.upper()
            if "*" in pat or "?" in pat:
                return fnmatch.fnmatchcase(s, pat)
            return s.startswith(pat)

        if first in {"dx", "call", "callsign"} and rest:
            pat = rest.upper()
            d = dx_call.upper()
            if "*" in pat or "?" in pat:
                return fnmatch.fnmatchcase(d, pat)
            return d.startswith(pat)

        if first == "call_zone" and rest:
            ent = lookup(dx_call) if self._cty_loaded else None
            if ent is None and self._wpx_loaded:
                ent = wpx_lookup(dx_call)
            if not ent:
                return False
            wanted = self._parse_zone_spec(rest, 1, 40)
            return bool(wanted) and ent.cq_zone in wanted

        if first == "call_itu" and rest:
            ent = lookup(dx_call) if self._cty_loaded else None
            if ent is None and self._wpx_loaded:
                ent = wpx_lookup(dx_call)
            if not ent:
                return False
            wanted = self._parse_zone_spec(rest, 1, 90)
            return bool(wanted) and ent.itu_zone in wanted

        if first == "call_dxcc" and rest:
            ent = lookup(dx_call) if self._cty_loaded else None
            if ent is None and self._wpx_loaded:
                ent = wpx_lookup(dx_call)
            if not ent:
                return False
            return entity_matches_filter(ent, rest)

        if first in {"call_cont", "dx_cont"} and rest:
            ent = lookup(dx_call) if self._cty_loaded else None
            if ent is None and self._wpx_loaded:
                ent = wpx_lookup(dx_call)
            if not ent:
                return False
            wanted = {tok.strip().upper() for tok in re.split(r"[,\s]+", rest) if tok.strip()}
            return bool(wanted) and ent.continent.upper() in wanted

        if first in {"spotter_cont", "by_cont"} and rest:
            ent = lookup(spotter) if self._cty_loaded else None
            if ent is None and self._wpx_loaded:
                ent = wpx_lookup(spotter)
            if not ent:
                return False
            wanted = {tok.strip().upper() for tok in re.split(r"[,\s]+", rest) if tok.strip()}
            return bool(wanted) and ent.continent.upper() in wanted

        if first in {"spotter_zone", "by_zone"} and rest:
            ent = lookup(spotter) if self._cty_loaded else None
            if ent is None and self._wpx_loaded:
                ent = wpx_lookup(spotter)
            if not ent:
                return False
            wanted = self._parse_zone_spec(rest, 1, 40)
            return bool(wanted) and ent.cq_zone in wanted

        if first in {"spotter_itu", "by_itu"} and rest:
            ent = lookup(spotter) if self._cty_loaded else None
            if ent is None and self._wpx_loaded:
                ent = wpx_lookup(spotter)
            if not ent:
                return False
            wanted = self._parse_zone_spec(rest, 1, 90)
            return bool(wanted) and ent.itu_zone in wanted

        if first in {"spotter_dxcc", "by_dxcc"} and rest:
            ent = lookup(spotter) if self._cty_loaded else None
            if ent is None and self._wpx_loaded:
                ent = wpx_lookup(spotter)
            return entity_matches_filter(ent, rest)

        if first == "info" and rest:
            return rest in (info or "").lower()

        if first == "rbn":
            if not self._is_rbn_spot(dx_call, spotter, info):
                return False
            return True if not rest else self._spot_matches_expr(freq_khz, dx_call, spotter, info, rest)

        hay = f"{freq_khz:.1f} {dx_call} {spotter} {info}".lower()
        return low in hay

    def _is_rbn_spot(self, dx_call: str, spotter: str, info: str) -> bool:
        return is_rbn_spot(dx_call, spotter, info)

    @staticmethod
    def _parse_zone_spec(text: str, low: int, high: int) -> set[int]:
        zones: set[int] = set()
        for token in re.split(r"[,\s]+", str(text or "").strip()):
            if not token:
                continue
            m = re.fullmatch(r"(\d+)\s*-\s*(\d+)", token)
            if m:
                a, b = int(m.group(1)), int(m.group(2))
                if a > b:
                    a, b = b, a
                zones.update(z for z in range(a, b + 1) if low <= z <= high)
            elif token.isdigit():
                z = int(token)
                if low <= z <= high:
                    zones.add(z)
        return zones

    async def _spot_passes_rbn_pref(self, call: str, dx_call: str, spotter: str, info: str) -> bool:
        prefs = await self._load_prefs_for_call(call.upper())
        return self._is_on_value(prefs.get("rbn"), default=False) or not self._is_rbn_spot(dx_call, spotter, info)

    async def _spot_passes_filters(self, call: str, freq_khz: float, dx_call: str, spotter: str, info: str) -> bool:
        target = call.upper()
        is_rbn = self._is_rbn_spot(dx_call, spotter, info)
        if not await self._spot_passes_rbn_pref(target, dx_call, spotter, info):
            return False
        await self._refresh_filters_for_call(target)
        entries: list[SpotFilterEntry] = []
        for family, actions in self._filters.get(target, {}).items():
            if family not in {"spots", "rbn"}:
                continue
            for action, rules in actions.items():
                entries.extend(SpotFilterEntry(family, action, rule.slot, rule.expr) for rule in rules)
        return evaluate_spot_entries(
            entries,
            lambda expr: self._spot_matches_expr(freq_khz, dx_call, spotter, info, expr),
            is_rbn=is_rbn,
        )

    async def _has_rbn_history_filters(self, call: str) -> bool:
        target = call.upper()
        await self._refresh_filters_for_call(target)
        fams = self._filters.get(target, {})
        rbn_fam = fams.get("rbn", {})
        if any(rules for rules in rbn_fam.values()):
            return True
        spots_fam = fams.get("spots", {})
        return any(is_legacy_rbn_expr(rule.expr) for rules in spots_fam.values() for rule in rules)

    async def _dx_line_suffix_for_call(self, call: str, dx_call: str) -> str:
        if not self._cty_loaded:
            return ""
        prefs = await self._load_prefs_for_call(call.upper())
        ent = lookup(dx_call)
        if not ent:
            return ""
        parts: list[str] = []
        show_us_state = bool(str(prefs.get("usstate") or "").strip())
        if show_us_state and str(ent.name) == "United States":
            usdb = await self.store.list_usdb_entries(dx_call)
            state = str(usdb.get("state") or usdb.get("us_state") or "").strip().upper()
            if state:
                parts.append(state)
        if self._is_on_value(prefs.get("dxcq"), default=False):
            parts.append(f"CQ{ent.cq_zone}")
        if self._is_on_value(prefs.get("dxitu"), default=False):
            parts.append(f"ITU{ent.itu_zone}")
        return (" " + " ".join(parts)) if parts else ""

    async def _cc11_location(self, callsign: str) -> CC11Location:
        call = normalize_call(str(callsign or "")).removesuffix("-#")
        base_call = call.split("-", 1)[0]
        cache_key = call or base_call
        cached = self._cc11_location_cache.get(cache_key)
        now = time.monotonic()
        if cached and now - cached[0] < 300.0:
            return cached[1]

        wpx = wpx_lookup(call) if self._wpx_loaded else None
        cty = lookup(call) if self._cty_loaded else None
        entity = wpx or cty
        dxcc_id = str(wpx.dxcc) if wpx is not None else ""
        cq_zone = str(entity.cq_zone) if entity is not None else ""
        itu_zone = str(entity.itu_zone) if entity is not None else ""
        entity_name = ""
        if entity is not None:
            name = "-".join(str(entity.name).split())
            prefix = str(entity.prefix or "").lstrip("*")
            entity_name = f"{name}-{prefix}" if prefix and not name.endswith(f"-{prefix}") else name

        registry = await self.store.get_user_registry(call)
        if registry is None and base_call != call:
            registry = await self.store.get_user_registry(base_call)
        grid = str(registry["qra"] or "").strip().upper() if registry is not None else ""
        usdb = await self.store.list_usdb_entries(call)
        if not usdb and base_call != call:
            usdb = await self.store.list_usdb_entries(base_call)
        state = str(usdb.get("state") or usdb.get("us_state") or "").strip().upper()
        location = CC11Location(
            dxcc_id=dxcc_id,
            cq_zone=cq_zone,
            itu_zone=itu_zone,
            state=state,
            entity=entity_name,
            grid=grid,
        )
        if len(self._cc11_location_cache) >= 4096:
            self._cc11_location_cache.clear()
        self._cc11_location_cache[cache_key] = (now, location)
        return location

    async def _format_cc11_spot(
        self,
        *,
        freq_khz: float,
        dx_call: str,
        epoch: int,
        info: str,
        spotter: str,
        source_node: str,
    ) -> str:
        return format_cc11(
            freq_khz=freq_khz,
            dx_call=normalize_call(dx_call),
            epoch=epoch,
            info=info,
            spotter=normalize_call(spotter),
            source_node=normalize_call(source_node),
            spotted=await self._cc11_location(dx_call),
            spotting=await self._cc11_location(spotter),
        )

    def _geo_lookup(self, callsign: str):
        ent = lookup(callsign) if self._cty_loaded else None
        if ent is None and self._wpx_loaded:
            ent = wpx_lookup(callsign)
        return ent

    def _rbn_spotter_zone(self, spotter: str, info: str) -> int | None:
        ent = self._geo_lookup(spotter)
        if ent:
            return int(ent.cq_zone)
        zones = rbn_zones(info)
        return zones[0] if zones else None

    def _rbn_display_spotter(self, spotter: str) -> str:
        text = display_call(str(spotter or "")).upper()
        if text.endswith("-#"):
            return text
        base = text.split("-", 1)[0]
        return f"{base}-#" if base else text

    def _rbn_single_summary_info(self, spotter: str, info: str) -> str:
        zone = self._rbn_spotter_zone(spotter, info)
        zones = [zone] if zone is not None else rbn_zones(info)
        return rbn_summary_info(rbn_mode(info), rbn_db(info), rbn_quality(info) or 1, zones)

    def _matching_rbn_live_key(
        self,
        keys,
        session_id: int,
        spot: Spot,
    ) -> tuple[int, int, str, str] | None:
        freq_tenths = int(round(float(spot.freq_khz) * 10))
        dx_call = normalize_call(spot.dx_call)
        mode = rbn_mode(spot.info)
        matches = [
            key
            for key in keys
            if key[0] == session_id
            and key[2] == dx_call
            and key[3] == mode
            and abs(key[1] - freq_tenths) <= self._rbn_live_freq_tolerance_tenths
        ]
        return min(matches, key=lambda key: abs(key[1] - freq_tenths)) if matches else None

    def _rbn_live_group_key(self, session_id: int, spot: Spot) -> tuple[int, int, str, str]:
        matching = self._matching_rbn_live_key(self._rbn_live_groups, session_id, spot)
        if matching is not None:
            return matching
        return (
            session_id,
            int(round(float(spot.freq_khz) * 10)),
            normalize_call(spot.dx_call),
            rbn_mode(spot.info),
        )

    def _prune_rbn_live_recent(self, now_monotonic: float) -> None:
        cutoff = now_monotonic - self._rbn_live_respot_seconds
        for key in [key for key, emitted_at in self._rbn_live_recent.items() if emitted_at < cutoff]:
            self._rbn_live_recent.pop(key, None)
        overflow = len(self._rbn_live_recent) - self._rbn_live_group_limit
        if overflow > 0:
            for key in sorted(self._rbn_live_recent, key=self._rbn_live_recent.get)[:overflow]:
                self._rbn_live_recent.pop(key, None)

    def _clear_rbn_live_session(self, session_id: int) -> None:
        for groups in (self._rbn_live_groups, self._rbn_live_recent):
            for key in [key for key in groups if key[0] == session_id]:
                groups.pop(key, None)

    def _prune_rbn_live_groups(self) -> None:
        if len(self._rbn_live_groups) < self._rbn_live_group_limit:
            return
        active_ids = set(self._sessions)
        for key in [key for key in self._rbn_live_groups if int(key[0]) not in active_ids]:
            self._rbn_live_groups.pop(key, None)
        overflow = len(self._rbn_live_groups) - self._rbn_live_group_limit + 1
        if overflow <= 0:
            return
        stale_keys = sorted(
            self._rbn_live_groups,
            key=lambda key: (
                float(self._rbn_live_groups[key].get("first_monotonic") or 0.0),
                int(self._rbn_live_groups[key].get("epoch") or 0),
            ),
        )[:overflow]
        for key in stale_keys:
            self._rbn_live_groups.pop(key, None)

    def _queue_rbn_live_spot(self, session_id: int, session: Session, spot: Spot) -> None:
        now_monotonic = time.monotonic()
        self._prune_rbn_live_recent(now_monotonic)
        if self._matching_rbn_live_key(self._rbn_live_recent, session_id, spot) is not None:
            return
        key = self._rbn_live_group_key(session_id, spot)
        if key not in self._rbn_live_groups:
            self._prune_rbn_live_groups()
        group = self._rbn_live_groups.setdefault(
            key,
            {
                "session_id": session_id,
                "epoch": int(spot.epoch),
                "dx_call": normalize_call(spot.dx_call),
                "mode": rbn_mode(spot.info),
                "freq_votes": {},
                "spotters": set(),
                "quality_by_spotter": {},
                "zones": set(),
                "db": None,
                "q_count": 0,
                "display_spotter": self._rbn_display_spotter(spot.spotter),
                "source_node": normalize_call(spot.source_node),
                "peer_profile": session.peer_profile,
                "first_monotonic": now_monotonic,
                "updated_monotonic": now_monotonic,
            },
        )
        group["updated_monotonic"] = now_monotonic
        freq = round(float(spot.freq_khz), 1)
        freq_votes = group["freq_votes"] if isinstance(group.get("freq_votes"), dict) else {}
        freq_votes[freq] = int(freq_votes.get(freq, 0)) + 1
        group["freq_votes"] = freq_votes
        group["epoch"] = min(int(group.get("epoch") or spot.epoch), int(spot.epoch))
        spotters = group["spotters"] if isinstance(group.get("spotters"), set) else set()
        spotters.add(normalize_call(spot.spotter))
        group["spotters"] = spotters
        zones = group["zones"] if isinstance(group.get("zones"), set) else set()
        zone = self._rbn_spotter_zone(spot.spotter, spot.info)
        if zone is not None:
            zones.add(int(zone))
        for item in rbn_zones(spot.info):
            zones.add(int(item))
        group["zones"] = zones
        quality_by_spotter = group["quality_by_spotter"] if isinstance(group.get("quality_by_spotter"), dict) else {}
        normalized_spotter = normalize_call(spot.spotter)
        quality_by_spotter[normalized_spotter] = max(
            int(quality_by_spotter.get(normalized_spotter) or 0),
            max(1, int(rbn_quality(spot.info) or 1)),
        )
        group["quality_by_spotter"] = quality_by_spotter
        group["q_count"] = min(9, sum(int(value) for value in quality_by_spotter.values()))
        db = rbn_db(spot.info)
        current_db = group.get("db")
        if db is not None and (current_db is None or int(db) < int(current_db)):
            group["db"] = int(db)
            group["display_spotter"] = self._rbn_display_spotter(spot.spotter)
        if self._rbn_live_flush_task is None or self._rbn_live_flush_task.done():
            self._rbn_live_flush_task = asyncio.create_task(self._rbn_live_flush_later(), name="pycluster-rbn-live-flush")

    async def _rbn_live_flush_later(self) -> None:
        await asyncio.sleep(self._rbn_live_dwell_seconds)
        self._rbn_live_flush_task = None
        await self._flush_rbn_live_queue(force=False)
        if self._rbn_live_groups and self._rbn_live_flush_task is None:
            self._rbn_live_flush_task = asyncio.create_task(self._rbn_live_flush_later(), name="pycluster-rbn-live-flush")

    async def _flush_rbn_live_queue(self, *, force: bool = True) -> int:
        if not self._rbn_live_groups:
            return 0
        now_monotonic = time.monotonic()
        ready_keys = [
            key for key, group in self._rbn_live_groups.items()
            if force or now_monotonic - float(group.get("first_monotonic") or 0.0) >= self._rbn_live_dwell_seconds
        ]
        if not ready_keys:
            if self._rbn_live_flush_task is None or self._rbn_live_flush_task.done():
                self._rbn_live_flush_task = asyncio.create_task(self._rbn_live_flush_later(), name="pycluster-rbn-live-flush")
            return 0
        groups = sorted((self._rbn_live_groups.pop(key) for key in ready_keys), key=lambda item: (int(item["epoch"]), str(item["dx_call"])))
        delivered = 0
        for group in groups:
            session_id = int(group["session_id"])
            session = self._sessions.get(session_id)
            if session is None:
                continue
            freq_votes = group["freq_votes"] if isinstance(group.get("freq_votes"), dict) else {}
            if freq_votes:
                freq = sorted(freq_votes.items(), key=lambda item: (-int(item[1]), float(item[0])))[0][0]
            else:
                freq = float(group.get("freq") or 0.0)
            zones = sorted(group["zones"]) if isinstance(group.get("zones"), set) else []
            spotters = group["spotters"] if isinstance(group.get("spotters"), set) else set()
            spot_when = datetime.fromtimestamp(int(group["epoch"]), tz=timezone.utc)
            now_utc = datetime.now(timezone.utc)
            when = spot_when.strftime("%H%MZ") if spot_when.date() == now_utc.date() else spot_when.strftime("%-d-%b-%Y %H%MZ")
            info = rbn_summary_info(
                str(group.get("mode") or "RBN"),
                int(group["db"]) if group.get("db") is not None else None,
                max(1, int(group.get("q_count") or len(spotters) or 1)),
                [int(z) for z in zones],
            )
            if self._is_on_value(session.vars.get("ve7cc"), default=False):
                line = await self._format_cc11_spot(
                    freq_khz=float(freq),
                    dx_call=str(group["dx_call"]),
                    epoch=int(group["epoch"]),
                    info=info,
                    spotter=str(group.get("display_spotter") or ""),
                    source_node=str(group.get("source_node") or self.config.node.node_call),
                )
            else:
                line = format_live_dx_line_for_profile(
                    profile=str(group.get("peer_profile") or session.peer_profile),
                    freq_khz=float(freq),
                    dx_call=str(group["dx_call"]),
                    when=when,
                    info=info,
                    spotter=str(group.get("display_spotter") or ""),
                    suffix=await self._dx_line_suffix_for_call(session.call, str(group["dx_call"])),
                )
            prefix = "\r\n" if session.prompt_line_open or not session.async_line_open else ""
            await self._write(session.writer, f"{prefix}{line}\r\n")
            session.async_line_open = True
            session.prompt_line_open = False
            recent_key = (
                session_id,
                int(round(float(freq) * 10)),
                str(group["dx_call"]),
                str(group.get("mode") or "RBN"),
            )
            self._rbn_live_recent[recent_key] = now_monotonic
            self._prune_rbn_live_recent(now_monotonic)
            delivered += 1
        if self._rbn_live_groups and (self._rbn_live_flush_task is None or self._rbn_live_flush_task.done()):
            self._rbn_live_flush_task = asyncio.create_task(self._rbn_live_flush_later(), name="pycluster-rbn-live-flush")
        return delivered

    def _text_matches_expr(self, sender: str, text: str, expr: str) -> bool:
        e = (expr or "").strip()
        if not e:
            return False
        low = e.lower()
        if low.startswith("by "):
            pat = low[3:].strip().upper()
            s = sender.upper()
            if not pat:
                return False
            if "*" in pat or "?" in pat:
                return fnmatch.fnmatchcase(s, pat)
            return s.startswith(pat)
        return low in text.lower()

    def _route_peer_matches_expr(self, peer: str, expr: str) -> bool:
        e = (expr or "").strip().lower()
        if not e:
            return False
        p = peer.lower()
        if e.startswith("by "):
            pat = e[3:].strip()
            if not pat:
                return False
            if "*" in pat or "?" in pat:
                return fnmatch.fnmatchcase(p, pat)
            return p.startswith(pat)
        if e.startswith("peer "):
            pat = e[5:].strip()
            if not pat:
                return False
            if "*" in pat or "?" in pat:
                return fnmatch.fnmatchcase(p, pat)
            return p.startswith(pat)
        if "*" in e or "?" in e:
            return fnmatch.fnmatchcase(p, e)
        return e in p

    async def _text_family_passes_filters(self, call: str, family: str, sender: str, text: str) -> bool:
        target = call.upper()
        fam_name = family.lower()
        await self._refresh_filters_for_call(target)
        fam = self._filters.get(target, {}).get(fam_name, {})
        return self._eval_filter_family(
            fam,
            lambda expr: self._text_matches_expr(sender, text, expr),
        )

    def _eval_filter_family(
        self,
        fam: dict[str, list[FilterRule]],
        matcher: Callable[[str], bool],
    ) -> bool:
        decision, _detail = self._eval_filter_family_detail(fam, matcher)
        return decision

    def _eval_filter_family_detail(
        self,
        fam: dict[str, list[FilterRule]],
        matcher: Callable[[str], bool],
    ) -> tuple[bool, str]:
        accept_rules = fam.get("accept", [])
        reject_rules = fam.get("reject", [])
        matches: list[tuple[int, str, str]] = []
        for r in accept_rules:
            if matcher(r.expr):
                matches.append((r.slot, "accept", r.expr))
        for r in reject_rules:
            if matcher(r.expr):
                matches.append((r.slot, "reject", r.expr))
        if matches:
            matches.sort(key=lambda x: (x[0], 0 if x[1] == "reject" else 1))
            slot, action, expr = matches[0]
            return action == "accept", f"{action.capitalize()} rule matched in slot {slot}: {expr}"
        if accept_rules:
            return False, "No accept rule matched; default action is deny."
        return True, "No accept rule matched; default action is allow."

    async def publish_spot(self, spot: Spot) -> int:
        spot_when = datetime.fromtimestamp(spot.epoch, tz=timezone.utc)
        now_utc = datetime.now(timezone.utc)
        if spot_when.date() == now_utc.date():
            when = spot_when.strftime("%H%MZ")
        else:
            when = spot_when.strftime("%-d-%b-%Y %H%MZ")
        delivered = 0
        is_rbn = self._is_rbn_spot(spot.dx_call, spot.spotter, spot.info)
        for sid, s in self._sessions.items():
            if s.suppress_async_spots:
                continue
            if not self._is_on_value(s.vars.get("dx"), default=True):
                continue
            if not await self._spot_passes_filters(s.call, spot.freq_khz, spot.dx_call, spot.spotter, spot.info):
                continue
            if is_rbn:
                if s.rf:
                    continue      # skimmer floods would swamp a 1200-baud channel; RF users can still query
                self._queue_rbn_live_spot(sid, s, spot)
                delivered += 1
                continue
            if self._is_on_value(s.vars.get("ve7cc"), default=False):
                line = await self._format_cc11_spot(
                    freq_khz=spot.freq_khz,
                    dx_call=spot.dx_call,
                    epoch=spot.epoch,
                    info=spot.info,
                    spotter=spot.spotter,
                    source_node=spot.source_node,
                )
            else:
                line = format_live_dx_line_for_profile(
                    profile=s.peer_profile,
                    freq_khz=spot.freq_khz,
                    dx_call=spot.dx_call,
                    when=when,
                    info=spot.info,
                    spotter=display_call(spot.spotter),
                    suffix=await self._dx_line_suffix_for_call(s.call, spot.dx_call),
                )
            queue_spot = getattr(s.writer, "queue_spot", None)
            if queue_spot is not None:
                queue_spot(f"{line}\r\n")   # RF interface: paced, sent in rationed batches
                delivered += 1
                continue
            prefix = "\r\n" if s.prompt_line_open or not s.async_line_open else ""
            await self._write(s.writer, f"{prefix}{line}\r\n")
            s.async_line_open = True
            s.prompt_line_open = False
            delivered += 1
        return delivered

    async def publish_chat(self, sender: str, text: str) -> int:
        delivered = 0
        for s in self._sessions.values():
            if s.call == sender:
                continue
            prefix = "\r\n" if s.prompt_line_open or not s.async_line_open else ""
            await self._write(s.writer, f"{prefix}CHAT {sender}: {text}\r\n")
            s.async_line_open = True
            s.prompt_line_open = False
            delivered += 1
        return delivered

    async def publish_talk(self, recipient: str, sender: str, text: str) -> int:
        t = self._find_session(recipient)
        if not t:
            return 0
        prefix = "\r\n" if t.prompt_line_open or not t.async_line_open else ""
        await self._write(t.writer, f"{prefix}TALK {sender}: {text}\r\n")
        t.async_line_open = True
        t.prompt_line_open = False
        return 1

    async def publish_bulletin(self, category: str, sender: str, scope: str, text: str) -> int:
        delivered = 0
        tag = category.upper()
        scope_tag = scope.upper()
        prefix = f"{tag}/{scope_tag}" if scope_tag and scope_tag != "LOCAL" else tag
        for s in self._sessions.values():
            if s.call == sender:
                continue
            if category.lower() == "announce":
                if not await self._text_family_passes_filters(s.call, category.lower(), sender, text):
                    continue
            lead = "\r\n" if s.prompt_line_open or not s.async_line_open else ""
            if category.lower() == "wcy":
                reading = parse_wcy_text(text)
                if reading is not None:
                    now = datetime.now(timezone.utc)
                    row = (
                        f"{now.strftime('%-d-%b-%Y'):>11}   {now.strftime('%H'):>2}"
                        f"{reading.sfi:>6}{reading.a_index:>4}{reading.k_index:>4}{reading.expk:>6}"
                        f"{reading.sunspots:>4} {reading.sun_activity[:5]:<5} {reading.geomagnetic_field[:5]:<5}"
                        f"{reading.aurora[:8]:>8} <{sender}>"
                    )
                    await self._write(
                        s.writer,
                        f"{lead}{self._string('show.wcy.header', 'Date        Hour   SFI   A   K Exp.K   R SA    GMF   Aurora   Logger')}\r\n{row}\r\n",
                    )
                    s.async_line_open = True
                    s.prompt_line_open = False
                    delivered += 1
                    continue
            if category.lower() == "wwv":
                reading = parse_wwv_text(text)
                if reading is not None:
                    now = datetime.now(timezone.utc)
                    row = (
                        f"{now.strftime('%-d-%b-%Y'):>11}   {now.strftime('%H'):>2}"
                        f"{reading.sfi:>6}{reading.a_index:>4}{reading.k_index:>4} "
                        f"{reading.forecast[:39]:<39} <{sender}>"
                    )
                    await self._write(
                        s.writer,
                        f"{lead}{self._string('show.wwv.header', 'Date        Hour   SFI   A   K Forecast                               Logger')}\r\n{row}\r\n",
                    )
                    s.async_line_open = True
                    s.prompt_line_open = False
                    delivered += 1
                    continue
            await self._write(s.writer, f"{lead}{prefix} {sender}: {text}\r\n")
            s.async_line_open = True
            s.prompt_line_open = False
            delivered += 1
        return delivered

    async def publish_message(self, recipient: str, sender: str, text: str, msg_id: int, parent_id: int | None = None) -> int:
        t = self._find_session(recipient)
        if not t:
            return 0
        prefix = "\r\n" if t.prompt_line_open or not t.async_line_open else ""
        trailer = f" (reply {parent_id})" if parent_id is not None else ""
        await self._write(t.writer, f"{prefix}MSG#{msg_id} {sender}{trailer}: {text}\r\n")
        t.async_line_open = True
        t.prompt_line_open = False
        return 1

    async def _readline(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter | None = None,
        *,
        idle_keepalive: bool = False,
        idle_keepalive_text: str | Callable[[], Awaitable[str] | str] = "",
    ) -> str | None:
        timeout_value = (
            self.config.telnet.keepalive_interval_seconds
            if idle_keepalive
            else self.config.telnet.idle_timeout_seconds
        )
        timeout = float(timeout_value or 0)
        raw = bytearray()
        while True:
            b = await self._read_telnet_byte(reader, timeout, writer)
            if b is None:
                if reader.at_eof():
                    return None if not raw else raw.decode("utf-8", errors="replace").strip()
                if idle_keepalive and timeout > 0 and not raw:
                    if writer is not None:
                        try:
                            if idle_keepalive_text:
                                text = idle_keepalive_text() if callable(idle_keepalive_text) else idle_keepalive_text
                                if inspect.isawaitable(text):
                                    text = await text
                                await self._write(writer, text)
                                self._mark_prompt_open_for_writer(writer)
                            else:
                                writer.write(bytes((self._TELNET_IAC, self._TELNET_NOP)))
                                await writer.drain()
                        except Exception:
                            return None
                    continue
                return None if not raw else raw.decode("utf-8", errors="replace").strip()
            if b == b"":
                continue
            ch = b[0]
            if ch in (10, 13):
                if ch == 13:
                    try:
                        nxt = await (asyncio.wait_for(reader.read(1), timeout=0.05) if timeout > 0 else reader.read(1))
                    except asyncio.TimeoutError:
                        nxt = b""
                    if nxt not in {b"", b"\n", b"\0"}:
                        reader.feed_data(self._strip_telnet_bytes(nxt))
                return raw.decode("utf-8", errors="replace").strip()
            raw.extend(b)
            if len(raw) > self.config.telnet.max_line_length:
                return ""

    async def _read_password(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> str | None:
        chars: list[str] = []
        timeout = float(self.config.telnet.idle_timeout_seconds or 0)
        while True:
            raw = await self._read_telnet_byte(reader, timeout, writer)
            if raw is None:
                await self._set_telnet_password_echo(reader, writer, suppress=False)
                return None
            if raw == b"":
                continue
            b = raw[0]
            if b in (10, 13):
                if b == 13:
                    for _ in range(8):
                        nxt = await self._read_telnet_byte(reader, 0.05, writer)
                        if nxt == b"":
                            continue
                        if nxt in {b"\n", b"\0"}:
                            break
                        if nxt is not None:
                            reader.feed_data(nxt)
                        break
                await self._set_telnet_password_echo(reader, writer, suppress=False)
                await self._write(writer, "\r\n")
                return "".join(chars).strip()
            if b in (8, 127):
                if chars:
                    chars.pop()
                continue
            if len(chars) >= self.config.telnet.max_line_length:
                continue
            chars.append(bytes((b,)).decode("utf-8", errors="ignore"))

    async def _set_telnet_password_echo(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, suppress: bool) -> None:
        try:
            writer.write(
                bytes(
                    (
                        self._TELNET_IAC,
                        self._TELNET_WILL if suppress else self._TELNET_WONT,
                        self._TELNET_ECHO,
                        self._TELNET_IAC,
                        self._TELNET_WILL if suppress else self._TELNET_WONT,
                        self._TELNET_SUPPRESS_GO_AHEAD,
                        self._TELNET_IAC,
                        self._TELNET_DO if suppress else self._TELNET_DONT,
                        self._TELNET_SUPPRESS_GO_AHEAD,
                    )
                )
            )
            await writer.drain()
        except Exception:
            return

    async def _prompt_password_update(
        self,
        call: str,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        intro_key: str,
        intro_default: str,
        done_key: str,
        done_default: str,
        event: str,
    ) -> bool:
        await self._write(writer, self._string(intro_key, intro_default) + "\r\n")
        max_attempts = 3
        first = ""
        for attempt in range(max_attempts):
            await self._set_telnet_password_echo(reader, writer, suppress=True)
            await self._write(writer, self._string("password_setup.new_prompt", "new password: "))
            first_raw = await self._read_password(reader, writer)
            if first_raw is None:
                return False
            first = first_raw.strip()
            if not first:
                await self._write(writer, self._string("password_setup.failed", "Password setup failed.") + "\r\n")
                return False
            await self._set_telnet_password_echo(reader, writer, suppress=True)
            await self._write(writer, self._string("password_setup.confirm_prompt", "confirm password: "))
            second = await self._read_password(reader, writer)
            if second is None:
                return False
            if first == second.strip():
                break
            if attempt < max_attempts - 1:
                await self._write(writer, self._string("password_setup.mismatch_retry", "Passwords did not match. Try again.") + "\r\n")
        else:
            await self._write(writer, self._string("password_setup.mismatch", "Passwords did not match.") + "\r\n")
            return False
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(call, "password", hash_password(first), now)
        self._log_event("user", f"{call} {event}")
        await self._write(writer, self._render_string(done_key, done_default, call=call) + "\r\n")
        return True

    async def _prompt_new_password(self, call: str, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> bool:
        return await self._prompt_password_update(
            call,
            reader,
            writer,
            intro_key="password_setup.required",
            intro_default="A password is required before continuing.",
            done_key="password_setup.set",
            done_default="Password set for {call}.",
            event="initial_password_set",
        )

    async def _prompt_change_password(self, call: str, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> bool:
        return await self._prompt_password_update(
            call,
            reader,
            writer,
            intro_key="password_change.required",
            intro_default="Enter and confirm a new password.",
            done_key="password_change.set",
            done_default="Password updated for {call}.",
            event="password_changed",
        )

    async def _prompt_optional_value(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        catalog_key: str,
        default: str,
        **values: object,
    ) -> str | None:
        await self._write(writer, self._render_string(catalog_key, default, **values))
        line = await self._readline(reader, writer)
        if line is None:
            return None
        return line.strip()

    @staticmethod
    def _parse_latlon_pair(text: str) -> tuple[float, float] | None:
        parts = [part for part in re.split(r"[\s,]+", text.strip()) if part]
        if len(parts) != 2:
            return None
        try:
            lat = float(parts[0])
            lon = float(parts[1])
        except ValueError:
            return None
        if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            return None
        return lat, lon

    async def _prompt(self, call: str) -> str:
        node = await self._node_text("node_call")
        callsign = str(call or "").strip().upper()
        suffix = "# " if await self._privilege_level_for(call) >= 2 else "> "
        session = self._find_session(call)
        session_template = str(session.vars.get("prompt") or "").strip() if session else ""
        if session_template.lower() in {"", "0", "1", "off", "on", "no", "yes", "false", "true"}:
            session_template = ""
        template = session_template or await self._prompt_template()
        now = datetime.now(timezone.utc)
        timestamp = now.strftime("%Y-%m-%d %H:%M:%S UTC")
        return self._render_prompt(template, node, callsign, suffix, timestamp, now)

    async def _write_prompt_for_session(self, session: Session) -> None:
        prefix = "\r\n" if session.async_line_open else ""
        await self._write(session.writer, f"{prefix}{await self._prompt(session.call)}")
        session.async_line_open = False
        session.prompt_line_open = True

    def _mark_prompt_open_for_writer(self, writer: asyncio.StreamWriter) -> None:
        for session in self._sessions.values():
            if session.writer is writer:
                session.async_line_open = False
                session.prompt_line_open = True
                return

    async def _idle_keepalive_prompt(self, call: str) -> str:
        return await self._prompt(call)

    async def _idle_keepalive_prompt_for_session(self, session_id: int, call: str) -> str:
        session = self._sessions.get(session_id)
        if session is not None:
            session.prompt_line_open = True
            session.async_line_open = False
        return await self._prompt(call)

    async def _prompt_template(self) -> str:
        template = str(getattr(self.config.node, "prompt_template", "") or "").strip()
        if template:
            return template
        return "[{timestamp}] {node}{suffix}"

    def _string(self, key: str, default: str) -> str:
        return self._strings.get(key, default)

    def _render_string(self, catalog_key: str, default: str, **values: object) -> str:
        return self._strings.render(catalog_key, default, **values)

    @staticmethod
    def _command_summary_key(cmd: str) -> str:
        return cmd.lower().replace("/", "_").replace("-", "_")

    def _render_prompt(
        self,
        template: str,
        node: str,
        callsign: str,
        suffix: str,
        timestamp: str,
        now: datetime | None = None,
    ) -> str:
        current = now or datetime.now(timezone.utc)
        tokens = {
            "node": node,
            "callsign": callsign,
            "suffix": suffix,
            "timestamp": timestamp,
        }

        class _PromptTokens(dict[str, str]):
            def __missing__(_self, key: str) -> str:
                return ""

        rendered = template.format_map(_PromptTokens(tokens))
        return (
            rendered.replace("%M", node)
            .replace("%C", callsign)
            .replace("%D", current.strftime("%-d-%b-%Y"))
            .replace("%T", current.strftime("%H%MZ"))
        )

    def _display_label(self, key: str) -> str:
        labels = {
            "agwengine": "AGW Engine",
            "agwmonitor": "AGW Monitor",
            "anntalk": "AnnTalk",
            "bbs": "BBS",
            "dxcq": "DX CQ",
            "dxgrid": "DX Grid",
            "dxitu": "DX ITU",
            "dup_ann": "Duplicate Ann",
            "dup_eph": "Duplicate Eph",
            "dup_spots": "Duplicate Spots",
            "dup_wcy": "Duplicate WCY",
            "dup_wwv": "Duplicate WWV",
            "gtk": "GTK",
            "homebbs": "Home BBS",
            "homenode": "Home Node",
            "local_node": "Local Node",
            "logininfo": "Logininfo",
            "maxconnect": "Max Connect",
            "pinginterval": "Ping Interval",
            "prack": "Protocol Ack",
            "protoack": "Protocol Ack",
            "qra": "QRA",
            "qth": "QTH",
            "rbn": "RBN",
            "routepc19": "Route PC19",
            "send_dbg": "Send Debug",
            "senddbg": "Send Debug",
            "sendpc16": "Send PC16",
            "sys_location": "System Location",
            "sys_qra": "System QRA",
            "usstate": "US State",
            "ve7cc": "VE7CC",
            "wantpc16": "Want PC16",
            "wantpc9x": "Want PC9X",
            "wcy": "WCY",
            "wwv": "WWV",
        }
        return labels.get(key, key.replace("_", " ").title())

    def _dataset_status(self) -> dict[str, dict[str, object]]:
        self._refresh_datafiles_if_changed()
        return {
            "cty": describe_cty_file(self.config.public_web.cty_dat_path, loaded=self._cty_loaded).to_json(),
            "wpxloc": describe_wpxloc_file(self.config.public_web.wpxloc_raw_path, loaded=self._wpx_loaded).to_json(),
        }

    def _refresh_datafiles_if_changed(self) -> None:
        cty_path = self.config.public_web.cty_dat_path.strip()
        if cty_path:
            try:
                mtime = Path(cty_path).stat().st_mtime_ns
                if mtime != self._cty_mtime_ns:
                    load_cty(cty_path)
                    self._cty_loaded = True
                    self._cty_mtime_ns = mtime
            except Exception as exc:
                self._cty_loaded = False
                LOG.warning("telnet cty reload failed from %s: %s", cty_path, exc)
        wpx_path = self.config.public_web.wpxloc_raw_path.strip()
        if wpx_path:
            try:
                mtime = Path(wpx_path).stat().st_mtime_ns
                if mtime != self._wpx_mtime_ns:
                    load_wpxloc(wpx_path)
                    self._wpx_loaded = True
                    self._wpx_mtime_ns = mtime
            except Exception as exc:
                self._wpx_loaded = False
                LOG.warning("telnet wpxloc reload failed from %s: %s", wpx_path, exc)

    async def _node_presentation(self) -> dict[str, str]:
        data = node_presentation_defaults(self.config.node)
        prefs = await self.store.list_user_prefs(self.config.node.node_call)
        for key in {"node_call", "prompt_template", "telnet_ports", "require_password"}:
            prefs.pop(key, None)
        data.update(prefs)
        return data

    async def _node_text(self, key: str) -> str:
        data = await self._node_presentation()
        return str(data.get(key, "")).strip()

    async def _node_flag(self, key: str) -> bool:
        data = await self._node_presentation()
        return self._is_on_value(str(data.get(key, "") or "off"))

    async def _email_for_call(self, call: str) -> str:
        exact = call.upper()
        base = exact.split("-", 1)[0]
        for candidate in (exact, base):
            row = await self.store.get_user_registry(candidate)
            email = str(row["email"] or "").strip() if row else ""
            if email:
                return email
        return ""

    async def _sysop_notification_emails(self) -> list[str]:
        rows = await self.store.list_user_registry(limit=200, privilege="sysop")
        out: list[str] = []
        seen: set[str] = set()
        for row in rows:
            email = str(row["email"] or "").strip()
            low = email.lower()
            if has_valid_email(email) and low not in seen:
                seen.add(low)
                out.append(email)
        return out

    async def _submit_registration_request(
        self,
        *,
        call: str,
        display_name: str,
        home_node: str,
        qth: str,
        qra: str,
        email: str,
        note: str,
        source: str,
        email_verified: bool,
    ) -> None:
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.upsert_registration_request(
            call,
            now,
            display_name=display_name,
            home_node=home_node,
            qth=qth,
            qra=qra,
            email=email,
            note=note,
            source=source,
            email_verified=email_verified,
            status="pending",
        )
        if not self._smtp.enabled():
            return
        subject = f"pyCluster registration request for {call}"
        body = (
            f"A new pyCluster registration request is pending for {call}.\n\n"
            f"Name: {display_name or '-'}\n"
            f"Home node: {home_node or '-'}\n"
            f"QTH: {qth or '-'}\n"
            f"Grid: {qra or '-'}\n"
            f"Email: {email or '-'}\n"
            f"Source: {source}\n"
            f"Email verified: {'yes' if email_verified else 'no'}\n"
            f"Note: {note or '-'}\n"
        )
        for rcpt in await self._sysop_notification_emails():
            try:
                self._smtp.send_code(rcpt, subject, body)
            except Exception:
                LOG.exception("telnet registration notification failed rcpt=%s call=%s", rcpt, call)
        try:
            self._smtp.send_code(
                email,
                f"pyCluster registration request received for {call}",
                (
                    f"Your pyCluster registration request for {call} has been received.\n\n"
                    "A system operator will review it. You may not have posting or login "
                    "privileges until it is approved.\n"
                ),
            )
        except Exception:
            LOG.exception("telnet registration acknowledgement failed call=%s email=%s", call, email)

    async def _mfa_required_for_call(self, call: str, *, is_sysop: bool) -> bool:
        exact = call.upper()
        exact_row = await self.store.get_user_registry(exact)
        if await self._totp_secret_for_call(call):
            return True
        override = ""
        raw = await self.store.get_user_pref(exact, "mfa_email_otp")
        txt = str(raw or "").strip().lower()
        if txt:
            override = txt
        if override == "required":
            return True
        if override == "off":
            return False
        if not self._mfa.required_for(is_sysop=is_sysop):
            return False
        if "-" in exact and exact_row is None:
            return False
        return has_valid_email(await self._email_for_call(exact))

    async def _totp_secret_for_call(self, call: str) -> str:
        _target, secret = await self._totp_secret_record_for_call(call)
        return secret

    async def _totp_secret_record_for_call(self, call: str) -> tuple[str, str]:
        candidate = call.upper()
        raw = await self.store.get_user_pref(candidate, "mfa_totp_secret")
        secret = str(raw or "").strip()
        if secret:
            return candidate, secret
        return "", ""

    async def _require_verified_email_for_login(
        self,
        call: str,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> bool:
        state, verified_epoch, grace_remaining = await registration_state(self.store, call)
        if verified_epoch > 0 and state == "verified":
            return True
        if state == "locked":
            await self._write(writer, self._render_string("registration.locked", "Account {call} is locked pending email verification. Contact a sysop.", call=call) + "\r\n")
            return False
        email = await self._email_for_call(call)
        if not has_valid_email(email):
            await self._write(
                writer,
                self._render_string(
                    "registration.valid_email_required",
                    "A valid email address is required for {call}. Contact a sysop to update your account.",
                    call=call,
                )
                + "\r\n",
            )
            return False
        if not self._smtp.enabled():
            await self._write(writer, self._string("registration.verify_delivery_unconfigured", "Email verification delivery is not configured") + "\r\n")
            return False
        try:
            challenge_id, sent = await self._ensure_login_verification_challenge(call, email)
        except Exception:
            LOG.exception("telnet registration verification delivery failed call=%s", call)
            await self._write(writer, self._string("registration.verify_delivery_failed", "Email verification delivery failed") + "\r\n")
            return False
        message_key = "registration.verify_sent" if sent else "registration.verify_existing"
        fallback = (
            "A verification code has been sent to your registered email address."
            if sent
            else "An active verification code is already pending for your registered email address."
        )
        await self._write(writer, self._string(message_key, fallback) + "\r\n")
        await self._write(writer, self._string("registration.verify_prompt", "verification code: "))
        supplied_otp = await self._read_password(reader, writer)
        if supplied_otp is None:
            remaining = await consume_grace_login(
                self.store,
                call,
                now_epoch=int(datetime.now(timezone.utc).timestamp()),
                default_count=int(self.config.node.initial_grace_logins),
            )
            if remaining > 0:
                await self._write(
                    writer,
                    self._render_string(
                        "registration.verify_remaining",
                        "You have {remaining} login attempt(s) remaining before this account is locked.",
                        remaining=remaining,
                    )
                    + "\r\n",
                )
            return False
        ok, reason = await self._mfa.verify(challenge_id=challenge_id, call=call, purpose="telnet-verify", otp=supplied_otp)
        if not ok:
            if reason in {"challenge expired", "invalid challenge", "too many attempts"}:
                await self.store.delete_user_pref(call, "telnet_verify_challenge_id")
            await self._write(writer, self._registration_verify_failure_text(reason))
            remaining = await consume_grace_login(
                self.store,
                call,
                now_epoch=int(datetime.now(timezone.utc).timestamp()),
                default_count=int(self.config.node.initial_grace_logins),
            )
            if remaining > 0:
                await self._write(
                    writer,
                    self._render_string(
                        "registration.verify_remaining",
                        "You have {remaining} login attempt(s) remaining before this account is locked.",
                        remaining=remaining,
                    )
                    + "\r\n",
                )
            return False
        await mark_email_verified(self.store, call, now_epoch=int(datetime.now(timezone.utc).timestamp()))
        await self.store.delete_user_pref(call, "telnet_verify_challenge_id")
        await self._write(
            writer,
            self._render_string("registration.verify_success", "Email address verified for {call}.", call=call) + "\r\n",
        )
        return True

    async def _ensure_login_verification_challenge(self, call: str, email: str) -> tuple[str, bool]:
        pref_key = "telnet_verify_challenge_id"
        challenge_id = str(await self.store.get_user_pref(call, pref_key) or "").strip()
        if challenge_id:
            row = await self.store.get_mfa_challenge(challenge_id)
            if (
                row is not None
                and str(row["call"] or "").strip().upper() == call.upper()
                and str(row["purpose"] or "").strip() == "telnet-verify"
                and int(row["expires_epoch"] or 0) >= int(time.time())
                and int(row["attempts_left"] or 0) > 0
            ):
                return challenge_id, False
            await self.store.delete_user_pref(call, pref_key)
        challenge_id, _expires = await self._mfa.issue(call=call, email=email, purpose="telnet-verify")
        await self.store.set_user_pref(call, pref_key, challenge_id, int(time.time()))
        return challenge_id, True

    async def _ensure_login_email(
        self,
        call: str,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> bool:
        email = await self._email_for_call(call)
        if has_valid_email(email):
            return True
        await self._write(
            writer,
            self._string(
                "registration.authentication_email_intro",
                "A verified email address is required for login. This does not submit a registration request.",
            )
            + "\r\n",
        )
        entered = await self._prompt_optional_value(
            reader,
            writer,
            "registration.authentication_email_prompt",
            "Email address: ",
            call=call,
        )
        if entered is None:
            return False
        email = entered.strip()
        if not has_valid_email(email):
            await self._write(
                writer,
                self._string("registration.authentication_email_invalid", "A valid email address is required for login.")
                + "\r\n",
            )
            return False
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.upsert_user_registry(call, now, email=email)
        await mark_email_unverified(
            self.store,
            call,
            now_epoch=now,
            grace_logins=int(self.config.node.initial_grace_logins),
        )
        return True

    async def _prompt_registration_request_before_login(
        self,
        call: str,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> bool:
        if not is_valid_registration_call(call):
            await self._write(
                writer,
                self._render_string("registration.invalid_call", "Invalid callsign for self-registration: {call}.", call=call)
                + "\r\n",
            )
            return False
        if not self._smtp.enabled():
            await self._write(
                writer,
                self._render_string(
                    "registration.required",
                    "Registration is required for {call}. Contact a sysop before using this node.",
                    call=call,
                )
                + "\r\n",
            )
            return False
        await self._write(
            writer,
            self._render_string(
                "registration.request_offer",
                "Registration is required for {call}. Submit a registration request now? [Y/n]: ",
                call=call,
            ),
        )
        answer = await self._readline(reader, writer)
        if answer is None:
            return False
        if answer.strip().lower() in {"n", "no"}:
            await self._write(
                writer,
                self._render_string(
                    "registration.required",
                    "Registration is required for {call}. Contact a sysop before using this node.",
                    call=call,
                )
                + "\r\n",
            )
            return False
        name = await self._prompt_optional_value(reader, writer, "registration.interview_name", "Name: ", call=call)
        if name is None:
            return False
        home_node = await self._prompt_optional_value(reader, writer, "registration.interview_home_node", "Home node: ", call=call)
        if home_node is None:
            return False
        qth = await self._prompt_optional_value(reader, writer, "registration.interview_qth", "QTH / location: ", call=call)
        if qth is None:
            return False
        qra = await self._prompt_optional_value(reader, writer, "registration.interview_qra", "Grid square: ", call=call)
        if qra is None:
            return False
        email = await self._prompt_optional_value(reader, writer, "registration.interview_email", "Email address: ", call=call)
        if email is None:
            return False
        email = email.strip()
        if not has_valid_email(email):
            await self._write(
                writer,
                self._render_string(
                    "registration.valid_email_required",
                    "A valid email address is required for {call}. Contact a sysop to update your account.",
                    call=call,
                )
                + "\r\n",
            )
            return False
        note = await self._prompt_optional_value(
            reader,
            writer,
            "registration.request_note",
            "Optional note for the sysop: ",
            call=call,
        )
        if note is None:
            return False
        try:
            challenge_id, _expires = await self._mfa.issue(call=call, email=email, purpose="telnet-register")
        except Exception:
            LOG.exception("telnet registration request verification failed call=%s", call)
            await self._write(writer, self._string("registration.verify_delivery_failed", "Email verification delivery failed") + "\r\n")
            return False
        await self._write(writer, self._string("registration.verify_sent", "A verification code has been sent to your registered email address.") + "\r\n")
        await self._write(writer, self._string("registration.verify_prompt", "verification code: "))
        supplied_otp = await self._read_password(reader, writer)
        if supplied_otp is None:
            return False
        ok, reason = await self._mfa.verify(challenge_id=challenge_id, call=call, purpose="telnet-register", otp=supplied_otp)
        if not ok:
            await self._write(writer, self._registration_verify_failure_text(reason))
            return False
        await self._submit_registration_request(
            call=call,
            display_name=(name or "").strip()[:80],
            home_node=normalize_call(home_node or "")[:16],
            qth=(qth or "").strip()[:80],
            qra=extract_locator((qra or "").strip().upper())[:16],
            email=email,
            note=(note or "").strip()[:160],
            source="telnet",
            email_verified=True,
        )
        await self._write(
            writer,
            self._render_string(
                "registration.request_submitted",
                "Registration request submitted for {call}. A sysop will review it before login is enabled.",
                call=call,
            )
            + "\r\n",
        )
        return False

    async def _prompt_email_otp(self, call: str, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, is_sysop: bool) -> bool:
        if not await self._mfa_required_for_call(call, is_sysop=is_sysop):
            return True
        totp_target, totp_secret = await self._totp_secret_record_for_call(call)
        if totp_secret:
            await self._write(writer, self._string("mfa.authenticator_prompt", "authenticator code: "))
            supplied_totp = await self._read_password(reader, writer)
            if supplied_totp is None:
                return False
            if not await verify_totp_once(self.store, totp_target or call, totp_secret, supplied_totp):
                fallback_due = await self._record_totp_failure(call, target=totp_target)
                await self._write(writer, self._string("mfa.invalid_code", "Login failed (invalid code)") + "\r\n")
                if await self._record_mfa_failure(call):
                    await self._write(writer, self._string("mfa.account_locked", "Account locked after repeated invalid MFA codes.") + "\r\n")
                    return False
                if fallback_due:
                    email = await self._email_for_call(call)
                    if not email or not self._smtp.enabled():
                        await self._write(
                            writer,
                            self._string(
                                "mfa.totp_fallback_unavailable",
                                "Authenticator MFA remains enabled because email fallback is unavailable. Contact a sysop if you need MFA reset.",
                            )
                            + "\r\n",
                        )
                        return False
                    try:
                        challenge_id, _expires = await self._mfa.issue(call=call, email=email, purpose="telnet")
                    except Exception:
                        LOG.exception("telnet mfa fallback delivery failed call=%s", call)
                        await self._write(
                            writer,
                            self._string(
                                "mfa.totp_fallback_delivery_failed",
                                "Authenticator MFA remains enabled because the fallback code could not be delivered.",
                            )
                            + "\r\n",
                        )
                        return False
                    now = int(datetime.now(timezone.utc).timestamp())
                    await self.store.fallback_totp_to_email(
                        totp_target,
                        now,
                        keep_challenge_id=challenge_id,
                    )
                    self._log_event("user", f"{totp_target} totp_disenrolled after failed attempts")
                    await self._write(
                        writer,
                        self._string(
                            "mfa.totp_fallback",
                            "Authenticator MFA has been disabled after repeated failed codes. Delete the old authenticator entry, run set/totp to enroll a new secret, and use email one-time passwords until authenticator MFA is enabled again.",
                        )
                        + "\r\n",
                    )
                    return await self._prompt_email_otp_challenge(
                        call,
                        reader,
                        writer,
                        challenge_id=challenge_id,
                    )
                return False
            await self._clear_totp_failures(call, target=totp_target)
            await self._clear_mfa_failures(call)
            return True

        return await self._prompt_email_otp_challenge(call, reader, writer)

    async def _prompt_email_otp_challenge(
        self,
        call: str,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        challenge_id: str = "",
    ) -> bool:
        if not challenge_id:
            email = await self._email_for_call(call)
            if not email:
                await self._write(writer, self._string("mfa.email_missing", "MFA email not configured") + "\r\n")
                return False
            if not self._smtp.enabled():
                await self._write(writer, self._string("mfa.delivery_unconfigured", "MFA delivery is not configured") + "\r\n")
                return False
            try:
                challenge_id, _expires = await self._mfa.issue(call=call, email=email, purpose="telnet")
            except Exception:
                LOG.exception("telnet mfa delivery failed call=%s", call)
                await self._write(writer, self._string("mfa.delivery_failed", "MFA delivery failed") + "\r\n")
                return False
        await self._write(writer, self._string("mfa.otp_prompt", "otp: "))
        supplied_otp = await self._read_password(reader, writer)
        if supplied_otp is None:
            return False
        ok, reason = await self._mfa.verify(challenge_id=challenge_id, call=call, purpose="telnet", otp=supplied_otp)
        if not ok:
            if reason in {"invalid code", "too many attempts"} and await self._record_mfa_failure(call):
                await self._write(writer, self._string("mfa.account_locked", "Account locked after repeated invalid MFA codes.") + "\r\n")
                return False
            await self._write(writer, self._render_string("login.failed_reason", "Login failed ({reason})", reason=reason) + "\r\n")
            return False
        await self._clear_mfa_failures(call)
        return True

    async def _motd_text(self) -> str:
        motd = await self._node_text("motd")
        return motd or self.config.node.motd

    async def _motd_block(self) -> str:
        divider = self._string("welcome.motd.divider", "================================================================================")
        motd = (await self._motd_text()).replace("\r\n", "\n").replace("\r", "\n").replace("\n", "\r\n")
        return (
            f"{divider}\r\n"
            f"{motd}\r\n"
            f"{divider}\r\n"
        )

    async def _registration_notice_block(self, call: str, *, node_family: str) -> str:
        if node_family:
            return ""
        if (await self._privilege_level_for(call)) >= 2:
            return ""
        req = await self.store.get_registration_request(call)
        status = str(req["status"] or "").strip().lower() if req is not None else ""
        state, verified_epoch, _remaining = await registration_state(self.store, call)
        if status == "approved" or (state == "verified" and verified_epoch > 0):
            return ""
        if status == "pending":
            return self._string(
                "registration.motd_pending",
                "Registration request pending. A system operator still needs to approve your account.",
            )
        return self._string(
            "registration.motd_unregistered",
            "This callsign is not fully registered. Complete your profile and run REGISTER to submit a request.",
        )

    async def _welcome_block(self, call: str) -> str:
        ui = await self._node_presentation()
        branding = str(ui.get("branding_name", "")).strip() or "pyCluster"
        title = str(ui.get("welcome_title", "")).strip()
        body = str(ui.get("welcome_body", "")).strip()
        tip = str(ui.get("login_tip", "")).strip()
        website = str(ui.get("website_url", "")).strip()
        support = str(ui.get("support_contact", "")).strip()
        lines = []
        if title:
            lines.append(self._render_string("welcome.greeting.named", "{title}, {call}.", title=title, call=call))
        else:
            lines.append(self._render_string("welcome.greeting.default", "Welcome, {call}.", call=call))
        node_call = await self._node_text("node_call")
        qth = await self._node_text("qth")
        lines.append(
            self._render_string(
                "welcome.connected",
                "You're connected to {node_call}, a {branding} node in {qth}.",
                node_call=node_call,
                branding=branding,
                qth=qth,
            )
        )
        if body:
            lines.append("")
            lines.extend(body.splitlines())
        if website or support:
            lines.append("")
            if website:
                lines.append(self._render_string("welcome.website", "Web: {website}", website=website))
            if support:
                lines.append(self._render_string("welcome.contact", "Contact: {support}", support=support))
        lines.append("")
        lines.append((await self._motd_block()).rstrip("\r\n"))
        if self._is_on_value(str(ui.get("show_status_after_login", "on") or "on"), default=True):
            linked_nodes = await self._linked_peer_count()
            lines.append(
                self._render_string(
                    "welcome.status",
                    "Cluster status: {linked_nodes} nodes linked, {local_users} local users, uptime {uptime}",
                    linked_nodes=linked_nodes,
                    local_users=self.session_count,
                    uptime=self._uptime_text(),
                )
            )
        if tip:
            lines.append(tip)
        lines.append("")
        return "\r\n".join(lines)

    async def _linked_peer_count(self) -> int:
        if not self._link_stats_fn:
            return 0
        try:
            return len(await self._link_stats_fn())
        except Exception:
            LOG.exception("link stats unavailable while computing linked peer count")
            return 0

    async def _registration_checklist_block(self, call: str, *, password_set: bool, node_family: str) -> str:
        if node_family:
            return ""
        reg = await self.store.get_user_registry(call)
        prefs = await self._load_prefs_for_call(call)
        if reg is None:
            return ""
        missing: list[str] = []
        if not str(reg["display_name"] or "").strip():
            missing.append(self._string("registration.name", "  Name: set/name <your name>"))
        home_node = str(prefs.get("homenode", "") or reg["home_node"] or "").strip()
        if not home_node:
            missing.append(self._string("registration.home_node", "  Home Node: set/homenode <your home node>"))
        if not str(reg["qth"] or "").strip():
            missing.append(self._string("registration.qth", "  QTH: set/qth <city, state or region>"))
        if not str(reg["qra"] or "").strip():
            missing.append(self._string("registration.qra", "  Grid Square: set/qra <maidenhead grid>"))
        if not str(reg["email"] or "").strip():
            missing.append(self._string("registration.email", "  Email: set/email <address>"))
        if not password_set:
            missing.append(self._string("registration.password", "  Password: set/password"))
        if not missing:
            return ""
        lines = [
            self._render_string("registration.title", "Registration checklist for {call}:", call=call),
            self._string("registration.intro", "Complete as much of this profile as you can. Press on with normal use if you need to come back later."),
            *missing,
            "",
        ]
        return "\r\n".join(lines)

    async def _run_registration_profile_interview(
        self,
        call: str,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> bool:
        if not is_valid_registration_call(call):
            await self._write(
                writer,
                self._render_string("registration.invalid_call", "Invalid callsign for self-registration: {call}.", call=call)
                + "\r\n",
            )
            return False
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.upsert_user_registry(call, now)
        row = await self.store.get_user_registry(call)
        if row is None:
            return False
        values = dict(row)
        prefs = await self._load_prefs_for_call(call)
        await self._write(
            writer,
            self._render_string("registration.interview_title", "Let's finish your registration profile for {call}.", call=call) + "\r\n",
        )

        if not str(values.get("display_name") or "").strip():
            entered = await self._prompt_optional_value(reader, writer, "registration.interview_name", "Name: ", call=call)
            if entered is None:
                return False
            if entered:
                await self.store.upsert_user_registry(call, now, display_name=entered[:80])

        home_node = str(prefs.get("homenode") or values.get("home_node") or "").strip().upper()
        if not home_node:
            entered = await self._prompt_optional_value(reader, writer, "registration.interview_home_node", "Home node: ", call=call)
            if entered is None:
                return False
            normalized = normalize_call(entered)
            if normalized and is_valid_call(normalized):
                await self.store.set_user_pref(call, "homenode", normalized, now)
                await self.store.upsert_user_registry(call, now, home_node=normalized)

        if not str(values.get("qth") or "").strip():
            entered = await self._prompt_optional_value(reader, writer, "registration.interview_qth", "QTH / location: ", call=call)
            if entered is None:
                return False
            if entered:
                await self.store.upsert_user_registry(call, now, qth=entered[:80])

        if not str(values.get("qra") or "").strip():
            entered = await self._prompt_optional_value(reader, writer, "registration.interview_qra", "Grid square: ", call=call)
            if entered is None:
                return False
            locator = extract_locator(entered)
            if locator:
                await self.store.upsert_user_registry(call, now, qra=locator)
                await self._sync_locator_defaults(call, locator, overwrite_coords=False)

        if not has_valid_email(str(values.get("email") or "").strip()):
            entered = await self._prompt_optional_value(reader, writer, "registration.interview_email", "Email address: ", call=call)
            if entered is None:
                return False
            if has_valid_email(entered):
                await self.store.upsert_user_registry(call, now, email=entered.strip())
                await mark_email_unverified(
                    self.store,
                    call,
                    now_epoch=now,
                    grace_logins=int(self.config.node.initial_grace_logins),
                )

        password_set = bool(str(await self.store.get_user_pref(call, "password") or "").strip())
        if not password_set and not await self._prompt_new_password(call, reader, writer):
            return False
        return True

    async def _ensure_registration_verification_challenge(self, call: str) -> tuple[str, bool]:
        challenge_id = str(await self.store.get_user_pref(call, "registration_verify_challenge_id") or "").strip()
        if challenge_id:
            row = await self.store.get_mfa_challenge(challenge_id)
            if row is not None and int(row["expires_epoch"] or 0) >= int(time.time()):
                return challenge_id, False
        email = await self._email_for_call(call)
        if not has_valid_email(email):
            raise RuntimeError("valid email required")
        if not self._smtp.enabled():
            raise RuntimeError("email verification delivery is not configured")
        challenge_id, _expires = await self._mfa.issue(call=call, email=email, purpose="registration-approval")
        now = int(time.time())
        await self.store.set_user_pref(call, "registration_verify_challenge_id", challenge_id, now)
        return challenge_id, True

    def _registration_verify_failure_text(self, reason: str) -> str:
        if reason == "challenge expired":
            return self._string(
                "registration.verify_expired",
                "Verification code expired. Run REGISTER again to request a new code.",
            ) + "\r\n"
        return self._render_string("registration.verify_failed", "Verification failed ({reason}).", reason=reason) + "\r\n"

    async def _verify_approved_registration(self, call: str, code: str) -> str:
        challenge_id = str(await self.store.get_user_pref(call, "registration_verify_challenge_id") or "").strip()
        if not challenge_id:
            return self._string("registration.verify_missing", "No active registration verification code exists. Run REGISTER to request another code.") + "\r\n"
        ok, reason = await self._mfa.verify(
            challenge_id=challenge_id,
            call=call,
            purpose="registration-approval",
            otp=code,
        )
        if not ok:
            return self._registration_verify_failure_text(reason)
        now = int(time.time())
        await mark_email_verified(self.store, call, now_epoch=now)
        await self.store.delete_user_pref(call, "registration_verify_challenge_id")
        return self._render_string("registration.verify_success", "Email address verified for {call}.", call=call) + "\r\n"

    async def _run_register_interactive(
        self,
        call: str,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> str:
        req = await self.store.get_registration_request(call)
        status = str(req["status"] or "").strip().lower() if req is not None else ""
        state, verified_epoch, _remaining = await registration_state(self.store, call)
        if status == "approved" and not (state == "verified" and verified_epoch > 0):
            try:
                _challenge_id, sent = await self._ensure_registration_verification_challenge(call)
            except Exception as exc:
                return self._render_string("registration.verify_delivery_error", "Email verification could not start: {error}", error=str(exc)) + "\r\n"
            if sent:
                await self._write(writer, self._string("registration.verify_sent", "A verification code has been sent to your registered email address.") + "\r\n")
            await self._write(writer, self._string("registration.verify_prompt", "verification code: "))
            code = await self._read_password(reader, writer)
            if code is None:
                return ""
            return await self._verify_approved_registration(call, code)

        if status != "approved":
            if not await self._run_registration_profile_interview(call, reader, writer):
                return self._string("registration.interview_incomplete", "Registration interview was not completed.") + "\r\n"
        return await self._cmd_register(call, None)

    async def _cmd_show_version(self) -> str:
        lines = [self._render_string("show.version.banner", "pyCluster version {version}", version=__version__)]
        lines.append("Author: John D. Lewis (AI3I)")
        lines.append("Project: https://github.com/AI3I/pyCluster")
        return "\r\n".join(lines) + "\r\n"

    async def _render_show_dx(self, call: str, arg: str | None, *, apply_user_filters: bool,
                              entity_target: str | None = None) -> str:
        query = parse_sh_dx_args(arg)
        target_wpx = wpx_lookup(entity_target) if entity_target else None
        target_cty = lookup(entity_target) if entity_target and self._cty_loaded else None
        requested_limit = query.limit
        lines: list[str] = []
        has_rbn_history_filters: bool | None = None
        page_size = 500
        scanned = 0
        max_scan = 100_000 if apply_user_filters else 10_000
        while len(lines) < requested_limit and scanned < max_scan:
            query.limit = min(page_size, max_scan - scanned)
            query.offset = scanned
            rows = await self.store.search_spots(query)
            if not rows:
                break
            scanned += len(rows)
            for row in rows:
                if entity_target:
                    if target_wpx:
                        entity = wpx_lookup(str(row["dx_call"]))
                        if entity is None or entity.dxcc != target_wpx.dxcc:
                            continue
                    else:
                        entity = lookup(str(row["dx_call"])) if self._cty_loaded else None
                        if entity is None or target_cty is None or entity.name != target_cty.name:
                            continue
                is_rbn = self._is_rbn_spot(str(row["dx_call"]), str(row["spotter"]), str(row["info"] or ""))
                if is_rbn and not apply_user_filters:
                    continue
                if is_rbn and apply_user_filters:
                    if has_rbn_history_filters is None:
                        has_rbn_history_filters = await self._has_rbn_history_filters(call)
                    if not has_rbn_history_filters:
                        continue
                if is_rbn and not await self._spot_passes_rbn_pref(
                    call,
                    str(row["dx_call"]),
                    str(row["spotter"]),
                    str(row["info"] or ""),
                ):
                    continue
                if apply_user_filters and not await self._spot_passes_filters(
                    call,
                    float(row["freq_khz"]),
                    str(row["dx_call"]),
                    str(row["spotter"]),
                    str(row["info"] or ""),
                ):
                    continue
                spot_when = datetime.fromtimestamp(row["epoch"], tz=timezone.utc)
                when = spot_when.strftime("%-d-%b-%Y %H%MZ")
                sess = self._find_session(call)
                profile = sess.peer_profile if sess else "dxspider"
                if sess and self._is_on_value(sess.vars.get("ve7cc"), default=False):
                    line = await self._format_cc11_spot(
                        freq_khz=float(row["freq_khz"]),
                        dx_call=str(row["dx_call"]),
                        epoch=int(row["epoch"]),
                        info=str(row["info"] or ""),
                        spotter=str(row["spotter"]),
                        source_node=str(row["source_node"]),
                    )
                else:
                    line = format_dx_line_for_profile(
                        profile=profile,
                        freq_khz=float(row["freq_khz"]),
                        dx_call=str(row["dx_call"]),
                        when=when,
                        info=str(row["info"] or ""),
                        spotter=display_call(str(row["spotter"])),
                    )
                    line += await self._dx_line_suffix_for_call(call, str(row["dx_call"]))
                lines.append(line)
                if len(lines) >= requested_limit:
                    break
        if not lines:
            return self._string("show.dx.empty", "No spots available") + "\r\n"
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_show_dx(self, call: str, arg: str | None) -> str:
        return await self._render_show_dx(call, arg, apply_user_filters=False)

    async def _cmd_show_mydx(self, call: str, arg: str | None) -> str:
        return await self._render_show_dx(call, arg, apply_user_filters=True)

    def _parse_show_rbn_query(self, call: str, arg: str | None) -> tuple[str, ShDxQuery, int]:
        target = normalize_call(call).split("-", 1)[0]
        rest: list[str] = []
        target_set = False
        for token in (arg or "").split():
            candidate = normalize_call(token).split("-", 1)[0]
            if not target_set and token.strip().lower() not in BAND_RANGES and is_valid_call(candidate):
                target = candidate
                target_set = True
                continue
            rest.append(token)
        query = parse_sh_dx_args(" ".join(rest))
        requested_limit = query.limit
        query.limit = 200
        query.prefix_pattern = target
        query.prefix_exact = True
        return target, query, requested_limit

    async def _cmd_show_rbn(self, call: str, arg: str | None) -> str:
        target, query, requested_limit = self._parse_show_rbn_query(call, arg)
        prefs = await self._load_prefs_for_call(normalize_call(call))
        enabled = self._is_on_value(prefs.get("rbn"), default=False)
        rows = await self.store.search_spots(query)
        grouped: dict[tuple[int, float, str, str], dict[str, object]] = {}
        for row in rows:
            info = str(row["info"] or "")
            spotter = str(row["spotter"])
            dx_call = str(row["dx_call"])
            if not self._is_rbn_spot(dx_call, spotter, info):
                continue
            epoch = int(row["epoch"])
            minute_epoch = epoch - (epoch % 60)
            freq = round(float(row["freq_khz"]), 1)
            mode = rbn_mode(info)
            key = (minute_epoch, freq, dx_call, mode)
            item = grouped.setdefault(
                key,
                {
                    "epoch": minute_epoch,
                    "freq": freq,
                    "dx_call": dx_call,
                    "mode": mode,
                    "spotters": set(),
                    "zones": set(),
                    "db": None,
                    "display_spotter": self._rbn_display_spotter(spotter),
                },
            )
            item["spotters"].add(normalize_call(spotter))  # type: ignore[index,union-attr]
            zone = self._rbn_spotter_zone(spotter, info)
            if zone is not None:
                item["zones"].add(zone)  # type: ignore[index,union-attr]
            for zone in rbn_zones(info):
                item["zones"].add(zone)  # type: ignore[index,union-attr]
            db = rbn_db(info)
            current_db = item.get("db")
            if db is not None and (current_db is None or db < int(current_db)):
                item["db"] = db
                item["display_spotter"] = self._rbn_display_spotter(spotter)

        ordered = sorted(grouped.values(), key=lambda item: (int(item["epoch"]), float(item["freq"])), reverse=True)
        lines: list[str] = []
        for item in ordered:
            spot_when = datetime.fromtimestamp(int(item["epoch"]), tz=timezone.utc)
            spotters = item["spotters"] if isinstance(item.get("spotters"), set) else set()
            zones = sorted(item["zones"]) if isinstance(item.get("zones"), set) else []
            info = rbn_summary_info(
                str(item["mode"]),
                int(item["db"]) if item.get("db") is not None else None,
                len(spotters),
                [int(z) for z in zones],
            )
            lines.append(
                self._render_string(
                    "show.rbn.line",
                    "  {when} {freq:8.1f}  {spotter:<12} {info}",
                    when=spot_when.strftime("%-d-%b-%Y %H%MZ"),
                    freq=float(item["freq"]),
                    spotter=str(item["display_spotter"]),
                    info=info,
                )
            )
            if len(lines) >= requested_limit:
                break
        status = self._string("show.rbn.status_on", "on") if enabled else self._string("show.rbn.status_off", "off")
        out = [
            self._render_string(
                "show.rbn.title",
                "RBN reports for {call} ({status}):",
                call=target,
                status=status,
            )
        ]
        if lines:
            out.extend(lines)
        else:
            out.append(self._render_string("show.rbn.empty", "No RBN reports for {call}.", call=target))
        return "\r\n".join(out) + "\r\n"

    async def _cmd_show_dxcc(self, call: str, arg: str | None) -> str:
        parts = (arg or "").strip().split(maxsplit=1)
        if not parts:
            return self._string("show.dxcc.usage", "Usage: show/dxcc <prefix|call> [count] [on band] [day days]") + "\r\n"
        target = parts[0].upper()
        if wpx_lookup(target) is None and (not self._cty_loaded or lookup(target) is None):
            return self._render_string("show.dxcc.unknown", "No DXCC entity found for {call}; check the node's prefix datasets.", call=target) + "\r\n"
        return await self._render_show_dx(call, parts[1] if len(parts) > 1 else None,
                                          apply_user_filters=False, entity_target=target)

    async def _cmd_help(self, call: str) -> str:
        lines = [
            "Everyday commands:",
            "  help, bye, ping, connect, links, read, reply, msg, send, talk, announce",
            "Show:",
            "  show/version, show/dx, show/node, show/cluster, show/users",
            "  show/connect, show/filter, show/log, show/links, show/wcy, show/wwv,",
            "  show/wx, show/shortcuts, show/commands",
            "Set / Unset:",
            "  set/echo, set/here, set/beep, set/language, set/nowrap",
            "  unset/echo, unset/here, unset/beep, unset/nowrap",
            "Examples:",
            "  sh/dx          recent DX spots",
            "  apropos route  find route-related commands",
            "  show/links     direct peer link status",
            "  set/nowrap     disable 80-column wrapping",
            "Useful shortcuts:",
            "  SH/PRACK  -> show/protoack",
            "  SE/PRACK  -> set/protoack",
            "  UN/PRACK  -> unset/protoack",
            "  CL/PRHIST -> clear/protohistory",
        ]
        if await self._privilege_level_for(call) >= 2:
            lines.extend(
                [
                    "System Operator:",
                    "  sysop/users, sysop/sysops, sysop/showuser <call>",
                    "  sysop/access <call>, sysop/path <call|peer>, sysop/setaccess ...",
                    "  sysop/peer show, sysop/peeraccount show <peer-call>",
                    "  sysop/password <call> <newpass>, sysop/clearmfa <call>",
                    "  sysop/services, sysop/restart <telnet|sysopweb|all>",
                    "  sysop/audit [category] [limit]",
                ]
            )
        return await self._format_console_lines(call, lines)

    async def _cmd_show_commands(self, call: str, arg: str | None) -> str:
        reg = self._catalog_registry()
        needle = (arg or "").strip().lower()
        top_cmds = sorted(set(self._top_level_canonical_tokens()))
        grouped = self._canonical_grouped_keys(reg)
        visible_top = [c for c in top_cmds if await self._command_visible_for(call, c)]
        visible_grouped = [c for c in sorted(grouped) if await self._command_visible_for(call, c)]

        lines: list[str] = []
        rows: list[tuple[str, str]] = []
        page = await self._page_size_for(call)

        group = self._resolve_group_token(needle) if needle else None
        if not needle:
            section_order = [
                ("Show commands", ["show/"]),
                ("Set commands", ["set/"]),
                ("Unset commands", ["unset/"]),
                (
                    "Operator commands",
                    [
                        "help",
                        "commands",
                        "apropos",
                        "show",
                        "set",
                        "unset",
                        "dx",
                        "announce",
                        "wx",
                        "wwv",
                        "wcy",
                        "chat",
                        "talk",
                        "msg",
                        "mail",
                        "read",
                        "reply",
                        "who",
                        "users",
                        "status",
                        "cluster",
                        "node",
                        "links",
                        "connect",
                        "disconnect",
                        "ping",
                        "motd",
                        "version",
                        "time",
                        "date",
                        "uptime",
                        "bye",
                        "quit",
                        "exit",
                    ],
                ),
                (
                    "Compatibility toggles",
                    [
                        "set/agwengine",
                        "unset/agwengine",
                        "show/agwengine",
                        "set/agwmonitor",
                        "unset/agwmonitor",
                        "show/agwmonitor",
                        "set/believe",
                        "unset/believe",
                        "show/believe",
                        "set/sendpc16",
                        "unset/sendpc16",
                        "show/sendpc16",
                        "set/wantpc16",
                        "unset/wantpc16",
                        "show/wantpc16",
                        "set/wantpc9x",
                        "unset/wantpc9x",
                        "show/wantpc9x",
                    ],
                ),
                ("Filter and policy commands", ["accept/", "reject/", "clear/"]),
                ("Data and maintenance commands", ["load/", "stat/", "create/", "delete/", "forward/", "get/"]),
                ("Sysop commands", ["sysop/"]),
            ]
            row_map = {cmd: self._command_summary(cmd) for cmd in visible_top + visible_grouped}
            lines.append(self._string("commands.show.title", "Available commands:"))
            lines.append(self._string("commands.show.usage", "  Use: show/commands <family>   or   show/commands <keyword>"))
            lines.append(self._string("commands.show.examples", "  Examples: show/commands show, show/commands set, show/commands dx, show/commands route"))
            emitted: set[str] = set()
            shown = 0
            max_rows = page if page > 0 else 10_000
            for heading, selectors in section_order:
                section_rows: list[tuple[str, str]] = []
                for selector in selectors:
                    if selector.endswith("/"):
                        matches = [cmd for cmd in visible_grouped if cmd.startswith(selector) and cmd not in emitted]
                    else:
                        matches = [selector] if selector in row_map and selector not in emitted else []
                    for cmd in matches:
                        if shown >= max_rows:
                            break
                        section_rows.append((cmd, row_map[cmd]))
                        emitted.add(cmd)
                        shown += 1
                    if shown >= max_rows:
                        break
                if section_rows:
                    width = min(24, max(len(cmd) for cmd, _desc in section_rows))
                    section_key = heading.split()[0].lower()
                    lines.append(self._string(f"commands.show.sections.{section_key}", f"{heading}:"))
                    for cmd, desc in section_rows:
                        lines.append(self._render_string("commands.show.row", "  {command:<{width}}  {description}", command=cmd, width=width, description=desc))
                if shown >= max_rows:
                    break
            remaining = [cmd for cmd in (visible_top + visible_grouped) if cmd not in emitted]
            if remaining and shown < max_rows:
                width = min(24, max(len(cmd) for cmd in remaining))
                lines.append(self._string("commands.show.other", "Other commands:"))
                for cmd in remaining:
                    if shown >= max_rows:
                        break
                    lines.append(self._render_string("commands.show.row", "  {command:<{width}}  {description}", command=cmd, width=width, description=row_map[cmd]))
                    emitted.add(cmd)
                    shown += 1
            more = max(0, len(row_map) - len(emitted))
            if more > 0:
                lines.append(self._render_string("commands.show.more", "  ... {count} more commands. Increase page length with set/page or filter with show/commands <family>.", count=more))
            return await self._format_console_lines(call, lines)
        if group:
            rows = [(cmd, self._command_summary(cmd)) for cmd in visible_grouped if cmd.startswith(group + "/")]
            title = f"{group.upper()} commands ({len(rows)}):"
        else:
            all_cmds = visible_top + visible_grouped
            if needle:
                nneedle = self._normalize_cmd_token(needle)
                rows = [
                    (cmd, self._command_summary(cmd))
                    for cmd in all_cmds
                    if needle in cmd or (nneedle and self._normalize_cmd_token(cmd).find(nneedle) >= 0)
                ]
            else:
                rows = [(cmd, self._command_summary(cmd)) for cmd in visible_top]
            title = f"Commands matching {needle} ({len(rows)}):"

        if not rows:
            if needle:
                return self._render_string("commands.show.no_match", "No commands match '{needle}'.", needle=needle) + "\r\n"
            return self._string("commands.show.empty", "No commands are available in this view.") + "\r\n"
        more = 0
        if page > 0 and len(rows) > page:
            more = len(rows) - page
            rows = rows[:page]
        width = min(24, max(len(cmd) for cmd, _desc in rows))
        lines.append(title)
        if not needle:
            lines.append("  Use: show/commands <family>   or   show/commands <keyword>")
            lines.append("  Examples: show/commands show, show/commands set, show/commands dx, show/commands route")
        elif group:
            lines.append(self._render_string("commands.show.group_usage", "  Use: {group}/<name> or show/commands <keyword>", group=group))
        for cmd, desc in rows:
            lines.append(self._render_string("commands.show.row", "  {command:<{width}}  {description}", command=cmd, width=width, description=desc))
        if more > 0:
            lines.append(self._render_string("commands.show.more", "  ... {count} more commands. Increase page length with set/page or filter with show/commands <family>.", count=more))
        return await self._format_console_lines(call, lines)

    def _command_summary(self, cmd: str) -> str:
        key = f"commands.summary.{self._command_summary_key(cmd)}"
        explicit = self._COMMAND_DESCRIPTIONS.get(cmd)
        if explicit:
            return self._string(key, explicit)
        if "/" in cmd:
            group, sub = cmd.split("/", 1)
            subject = self._SETTING_SUBJECTS.get(sub)
            if subject and group == "set":
                return self._string(key, f"Turn on {subject}; an on/off value may be supplied.")
            if subject and group == "unset":
                return self._string(key, f"Turn off {subject}.")
        top_map = {
            "help": "Show the operator help overview.",
            "commands": "List commands or a command family.",
            "apropos": "Search commands by keyword.",
            "agwrestart": "Request an AGW engine restart.",
            "announce": "Post an announcement bulletin.",
            "ap": "Show announcement preference status.",
            "blank": "Emit a blank line.",
            "cluster": "Show local cluster identity information.",
            "connect": "Connect to a linked peer or DSN.",
            "date": "Show the current UTC date.",
            "dbcreate": "Create or verify local database structures.",
            "dbdelkey": "Delete a key from the local database.",
            "dbexport": "Export the local database to a file.",
            "dbimport": "Import a saved database snapshot.",
            "dbremove": "Remove records from the local database.",
            "dbupdate": "Refresh local database content.",
            "debug": "Show or change debug mode.",
            "demonstrate": "Run a safe command demonstration.",
            "disconnect": "Disconnect from a linked peer.",
            "do": "Run a startup-safe command alias.",
            "dx": "Post a DX spot or show recent DX spots.",
            "dxqsl_export": "Export DXQSL data for the current user.",
            "dxqsl_import": "Import DXQSL data for the current user.",
            "echo": "Echo text back to the session.",
            "export": "Export local data to a file.",
            "export_users": "Export registered users to CSV.",
            "status": "Show current operator session status.",
            "uptime": "Show how long the node has been running.",
            "who": "List connected users.",
            "chat": "Send a chat-style message.",
            "join": "Join a chat or bulletin group.",
            "leave": "Leave a chat or bulletin group.",
            "directory": "Show external cluster directory sources.",
            "dbavail": "Show local database availability.",
            "dbshow": "Inspect local database records.",
            "catchup": "Enable recent DX catch-up on login.",
            "init": "Reload preferences and filters into active sessions.",
            "kill": "Disconnect one or more active sessions.",
            "links": "Show connected peer links.",
            "mail": "List unread and recent personal messages.",
            "merge": "Run a startup-safe merge alias.",
            "mfa": "Show or manage your multi-factor authentication status.",
            "motd": "Show the message of the day.",
            "msg": "Send a personal message to a user.",
            "node": "Show node or home-node information for a callsign.",
            "pc": "Show or set PC frame capability preferences.",
            "ping": "Send a simple ping response.",
            "privilege": "Show or refresh your privilege level.",
            "rcmd": "Show or set the remote command string.",
            "read": "Read message headers or a specific message.",
            "reply": "Reply to a personal message.",
            "rinit": "Reload preferences and restart telnet listeners.",
            "run": "Run a startup-safe command alias.",
            "save": "Persist the current session state.",
            "send": "Send a raw or compatibility message command.",
            "send_config": "Show or write a configuration snapshot.",
            "outbox": "Show recent sent and queued personal messages.",
            "shu": "Show the shutdown status summary.",
            "shutdown": "Shut down listeners and disconnect sessions.",
            "spoof": "Inject a test message or DX spot as sysop.",
            "talk": "Send an immediate talk message to a user.",
            "time": "Show the current UTC time.",
            "type": "Run a startup-safe type alias.",
            "users": "Show connected users and their session status.",
            "version": "Show program version information.",
            "uncatchup": "Disable recent DX catch-up on login.",
            "wcy": "Post a WCY propagation bulletin.",
            "wwv": "Post a WWV propagation bulletin.",
            "wx": "Post a weather bulletin.",
            "bye": "Disconnect from the cluster.",
            "quit": "Disconnect from the cluster.",
            "exit": "Disconnect from the cluster.",
        }
        if "/" not in cmd:
            default = top_map.get(cmd, "Top-level command.")
            return self._string(key, default)
        group, sub = cmd.split("/", 1)
        special = {
            "425": "Show local 425-style DX summary output.",
            "address": "Show or update the station mailing address.",
            "agwengine": "Show or control AGW engine integration.",
            "agwmonitor": "Show or control AGW monitor integration.",
            "announce": "Show announcement delivery status.",
            "anntalk": "Show or control announce-to-talk bridging.",
            "apropos": "Search the command catalog by keyword.",
            "bands": "Show the supported band plan summary.",
            "bbs": "Show or control BBS compatibility mode.",
            "beep": "Show or control audible alert mode.",
            "believe": "Show or control trust mode for incoming data.",
            "buddy": "Show or manage the buddy list.",
            "capabilities": "Show command-family capability counts.",
            "chat": "Show recent chat bulletins.",
            "cluster": "Show local cluster identity and status.",
            "cmdcache": "Show command-cache counts and shortcut totals.",
            "configuration": "Show node, telnet, web, and database settings.",
            "connect": "Show current peer connection status.",
            "contest": "Show recent contest-related bulletins.",
            "control": "Show or manage control-command availability.",
            "date": "Show the current UTC date.",
            "db0sdx": "Show DB0SDX gateway configuration status.",
            "debug": "Show the current debug setting.",
            "dupann": "Show duplicate filtering for announcements.",
            "dupeph": "Show duplicate filtering for ephemeris data.",
            "dupspots": "Show duplicate filtering for DX spots.",
            "dupwcy": "Show duplicate filtering for WCY bulletins.",
            "dupwwv": "Show duplicate filtering for WWV bulletins.",
            "dx": "Show recent DX spots.",
            "dxcc": "Show recent DX spots for the DXCC entity of a prefix or callsign.",
            "dxcq": "Show whether CQ zone suffixes are appended to DX spots.",
            "dxgrid": "Show whether grid data is appended to DX spots.",
            "dxitu": "Show whether ITU zone suffixes are appended to DX spots.",
            "dxqsl": "Show DXQSL import and export readiness.",
            "dxstats": "Show overall DX spot statistics.",
            "echo": "Show or control local echo mode.",
            "email": "Show or update the station email address.",
            "files": "Show local file and export paths.",
            "filter": "Show current filter rules or test filter matches.",
            "groups": "Show joined groups and group settings.",
            "gtk": "Show or control GTK compatibility mode.",
            "heading": "Show beam heading to a DXCC entity.",
            "here": "Show or control HERE announcements.",
            "hfstats": "Show HF-only DX spot statistics.",
            "home": "Show the configured home cluster or home node.",
            "homebbs": "Show the configured home BBS.",
            "qra": "Show or set grid square details.",
            "qth": "Show or set location details.",
            "name": "Show or set operator name details.",
            "homenode": "Show or set the local home-node preference.",
            "hops": "Show hop-related route controls.",
            "ik3qar": "Show IK3QAR gateway configuration status.",
            "ingestpeer": "Show per-peer ingest policy settings.",
            "isolate": "Show or control session isolation mode.",
            "language": "Show the current language preference.",
            "links": "Show connected peer links and transport state.",
            "localnode": "Show whether local-node mode is enabled.",
            "location": "Show or set the current location string.",
            "lockout": "Show or control login lockout mode.",
            "log": "Show recent command and event log entries.",
            "logininfo": "Show or control login banner information.",
            "mail": "Show recent message headers.",
            "maxconnect": "Show the maximum connection limit.",
            "motd": "Show the message of the day.",
            "msgstatus": "Show personal inbox and outbox message status.",
            "mydx": "Show DX spots after applying your personal filters.",
            "node": "Show node and home-node information for a callsign.",
            "notimpl": "Show commands that are still not implemented.",
            "obscount": "Show the current obscure-count threshold.",
            "page": "Show the current page length setting.",
            "passphrase": "Show whether a gateway passphrase is configured.",
            "pinginterval": "Show the current network ping interval.",
            "privilege": "Show the current privilege level.",
            "policy": "Show current relay and ingest policy settings.",
            "policydrop": "Show policy drop totals and reasons by peer.",
            "prefix": "Show recent local activity for a callsign prefix.",
            "program": "Show pyCluster program and version information.",
            "proto": "Show protocol health and peer status.",
            "protoack": "Show protocol acknowledgement state by peer.",
            "protoacks": "Show protocol acknowledgement state by peer.",
            "protoalerts": "Show current protocol alerts and stale peers.",
            "protoconfig": "Show protocol thresholds and tuning values.",
            "protoevents": "Show recent protocol event history.",
            "protohistory": "Show recorded protocol state changes.",
            "prompt": "Show the current prompt template.",
            "qrz": "Look up a callsign using the configured QRZ XML service.",
            "rbn": "Show recent RBN/Skimmer reports for a callsign.",
            "rcmd": "Show the configured remote command string.",
            "register": "Show whether automatic registration is enabled.",
            "registered": "Show the stored registry record for a user.",
            "relay": "Show relay policy settings by traffic type.",
            "relaypeer": "Show per-peer relay policy settings.",
            "route": "Show route transport counters and peer statistics.",
            "routepc19": "Show whether PC19 routing is enabled.",
            "satellite": "Show satellite-related bulletins or status.",
            "senddbg": "Show whether debug frame transmission is enabled.",
            "sendpc16": "Show whether PC16 transmission is enabled.",
            "startup": "Show startup-command status and saved commands.",
            "station": "Show station profile, registry, and last-spot details.",
            "stats": "Show runtime counts for users, spots, messages, and peers.",
            "sun": "Show solar status for the current location.",
            "grayline": "Show grayline timing for the current location.",
            "moon": "Show moon phase data for the current location.",
            "muf": "Show the current MUF estimate from WWV data.",
            "talk": "Show whether talk messages are enabled.",
            "time": "Show the current UTC time.",
            "uptime": "Show uptime, start time, and current time.",
            "usdb": "Show or update local USDB entries.",
            "users": "Show the registered user list.",
            "usstate": "Show or set the stored US state value.",
            "var": "Show stored user variables.",
            "ve7cc": "Show or control VE7CC compatibility mode.",
            "version": "Show program version information.",
            "vhfstats": "Show VHF-only DX spot statistics.",
            "wantpc16": "Show whether incoming PC16 frames are accepted.",
            "wantpc9x": "Show whether incoming PC9x frames are accepted.",
            "wm7d": "Look up a callsign using WM7D.",
            "wcy": "Show recent WCY propagation bulletins.",
            "wwv": "Show recent WWV propagation bulletins.",
            "wx": "Show recent weather bulletins.",
            "lastspot": "Show the last local spot summary for a callsign.",
            "commands": "List commands in a family or by keyword.",
            "shortcuts": "Show command shortcuts and abbreviations.",
            "setprompt": "Set the login prompt template.",
        }
        cross_group = {"qra", "qth", "name", "homenode", "usdb", "setprompt"}
        if group == "show" and sub in special:
            return self._string(key, special[sub])
        if sub in cross_group and sub in special:
            return self._string(key, special[sub])
        label = sub.replace("_", " ").replace("-", " ").upper() if sub in {"qra", "qth", "wcy", "wwv", "wx"} else sub.replace("_", " ").replace("-", " ")
        if group == "show":
            if sub.startswith("bad"):
                default = f"Show blocked {sub[3:]} rules."
            else:
                default = f"Show {label}."
            return self._string(key, default)
        if group == "set":
            if sub.startswith("bad"):
                default = f"Add a blocked {sub[3:]} rule."
                return self._string(key, default)
            if sub in {"arcluster", "clx", "dxnet", "dxspider", "nowrap", "syslocation", "sysqra", "user"}:
                default = f"Set {label}."
                return self._string(key, default)
            if sub in {"announce", "talk", "wcy", "wwv", "wx", "dx", "dxcq", "dxgrid", "dxitu", "rbn"}:
                default = f"Enable {label}."
                return self._string(key, default)
            if sub in {"debug", "beep", "echo", "register", "prompt", "localnode", "isolate", "lockout", "logininfo"}:
                default = f"Turn on {label}."
                return self._string(key, default)
            if sub in {"relay", "relaypeer", "ingestpeer"}:
                default = f"Set {label} policy."
                return self._string(key, default)
            if sub == "protothreshold":
                return self._string(key, "Set a protocol threshold value.")
            if sub in {"address", "email", "location", "password", "passphrase", "language", "privilege", "page", "pinginterval", "obscount", "maxconnect", "var", "uservar"}:
                default = f"Update {label}."
            else:
                default = f"Set {label}."
            return self._string(key, default)
        if group == "unset":
            if sub.startswith("bad"):
                default = f"Remove blocked {sub[3:]} rules."
                return self._string(key, default)
            if sub in {"arcluster", "clx", "dxnet", "nowrap"}:
                default = f"Unset {label}."
                return self._string(key, default)
            if sub in {"announce", "talk", "wcy", "wwv", "wx", "dx", "dxcq", "dxgrid", "dxitu", "rbn"}:
                default = f"Disable {label}."
                return self._string(key, default)
            if sub in {"debug", "beep", "echo", "register", "prompt", "localnode", "isolate", "lockout", "logininfo"}:
                default = f"Turn off {label}."
                return self._string(key, default)
            if sub in {"relay", "relaypeer", "ingestpeer"}:
                default = f"Clear {label} policy overrides."
                return self._string(key, default)
            if sub == "protothreshold":
                return self._string(key, "Clear a protocol threshold override.")
            if sub in {"password", "passphrase", "var", "uservar", "privilege"}:
                default = f"Clear {label}."
            else:
                default = f"Unset {label}."
            return self._string(key, default)
        if group == "accept":
            return self._string(key, f"Accept {label} filter entries.")
        if group == "reject":
            return self._string(key, f"Reject {label} filter entries.")
        if group == "clear":
            return self._string(key, f"Clear {label} state.")
        if group == "load":
            return self._string(key, f"Load {label} data.")
        if group == "stat":
            return self._string(key, f"Show {label} statistics.")
        if group == "create":
            return self._string(key, f"Create a {label} record.")
        if group == "delete":
            return self._string(key, f"Delete a {label} record.")
        if group == "forward":
            if sub == "latlong":
                return self._string(key, "Set forwarding latitude and longitude.")
            if sub == "opername":
                return self._string(key, "Set the forwarding operator name.")
            return self._string(key, f"Set forwarding {label} details.")
        if group == "get":
            return self._string(key, f"Request {label} data.")
        if group == "sysop":
            if sub == "setprompt":
                default = "Set the sysop login prompt template."
            else:
                default = f"Run the sysop {label} command."
            return self._string(key, default)
        return self._string(key, "Command.")

    async def _cmd_show_shortcuts(self, call: str, arg: str | None) -> str:
        reg = self._catalog_registry()
        needle = (arg or "").strip().lower()
        rows = list(self._build_shortcut_catalog(reg))
        if needle:
            nneedle = self._normalize_cmd_token(needle)
            rows = [
                r
                for r in rows
                if needle in r[0]
                or needle in r[1]
                or (nneedle and nneedle in self._normalize_cmd_token(r[0]))
                or (nneedle and nneedle in self._normalize_cmd_token(r[1]))
            ]
        if not rows:
            if needle:
                return self._render_string("commands.shortcuts.no_match", "No shortcuts match '{needle}'.", needle=needle) + "\r\n"
            return self._string("commands.shortcuts.empty", "No shortcuts are available in this view.") + "\r\n"
        page = await self._page_size_for(call)
        if page > 0:
            rows = rows[:page]
        lines = [self._render_string("commands.shortcuts.title", "Shortcuts ({count}):", count=len(rows))]
        lines.append(self._string("commands.shortcuts.note", "  Capital letters show the shorthand pyCluster guarantees."))
        for k, v in rows:
            emphasized = self._emphasize_shortcut(k, v)
            display = emphasized or k
            lines.append(self._render_string("commands.shortcuts.row", "  {shortcut:<18} runs {command}", shortcut=display, command=v))
            if display != k:
                lines.append(self._render_string("commands.shortcuts.full", "    Full Command: {command}", command=k))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_capabilities(self, _call: str, _arg: str | None) -> str:
        reg = self._catalog_registry()
        fams = {"show": 0, "set": 0, "unset": 0, "accept": 0, "reject": 0, "clear": 0, "load": 0, "stat": 0}
        for k in reg:
            g = k.split("/", 1)[0]
            if g in fams:
                fams[g] += 1
        pending = sum(1 for _k, v in reg.items() if v == self._cmd_not_implemented)
        lines = [
            self._string("show.capabilities.title", "Command capabilities:"),
            self._render_string("show.capabilities.commands", "  Commands: {count}", count=len(reg)),
            self._render_string("show.capabilities.not_implemented", "  Not Implemented: {count}", count=pending),
            self._render_string("show.capabilities.show_set_unset", "  Show: {show}  Set: {set}  Unset: {unset}", show=fams["show"], set=fams["set"], unset=fams["unset"]),
            self._render_string("show.capabilities.accept_reject_clear", "  Accept: {accept}  Reject: {reject}  Clear: {clear}", accept=fams["accept"], reject=fams["reject"], clear=fams["clear"]),
            self._render_string("show.capabilities.load_stat", "  Load: {load}  Stat: {stat}", load=fams["load"], stat=fams["stat"]),
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_node(self, _call: str, _arg: str | None) -> str:
        if _arg and _arg.strip():
            target = _arg.split()[0].upper()
            if is_valid_call(target):
                prefs = await self._load_prefs_for_call(target)
                reg = await self.store.get_user_registry(target)
                homebbs = prefs.get("homebbs", "")
                homenode = prefs.get("homenode", "") or (str(reg["home_node"]) if reg else "")
                pref_node = prefs.get("node", "")
                node_family = prefs.get("node_family", "")
                return (
                    self._render_string("show.node.user_title", "User node profile: {target}", target=target) + "\r\n"
                    + self._render_string("show.node.user_homebbs", "Home BBS   : {homebbs}", homebbs=homebbs or "not set") + "\r\n"
                    + self._render_string("show.node.user_homenode", "Home Node  : {homenode}", homenode=homenode or "not set") + "\r\n"
                    + self._render_string("show.node.user_node", "Node       : {node}", node=pref_node or "not set") + "\r\n"
                    + self._render_string("show.node.user_family", "Node Family: {family}", family=node_family or "user login") + "\r\n"
                )
        lines = [
            self._render_string("show.node.node", "Node       : {node_call}", node_call=self.config.node.node_call),
            self._render_string("show.node.alias", "Alias      : {node_alias}", node_alias=self.config.node.node_alias),
            self._render_string("show.node.owner", "Owner      : {owner_name}", owner_name=self.config.node.owner_name),
            self._render_string("show.node.qth", "QTH        : {qth}", qth=self.config.node.qth),
            self._render_string("show.node.uptime", "Uptime     : {uptime}", uptime=self._uptime_text()),
        ]
        if self._link_stats_fn:
            raw_stats = await self._link_stats_fn()
            desired_rows = await self._link_desired_peers_fn() if self._link_desired_peers_fn else []
            stats: dict[str, dict[str, Any]] = {}
            desired: dict[str, dict[str, Any]] = {}
            display_names: dict[str, str] = {}
            for raw_name, raw_row in raw_stats.items():
                name = str(raw_name or "").strip()
                if not name:
                    continue
                key = name.lower()
                stats[key] = raw_row
                display_names.setdefault(key, name)
            for raw_row in desired_rows:
                name = str(raw_row.get("peer", "") or "").strip()
                if not name:
                    continue
                key = name.lower()
                desired[key] = raw_row
                display_names[key] = name
            names = sorted(set(stats) | set(desired))
            if names:
                lines.extend(["", self._string("show.node.topology", "Topology"), self._render_string("show.node.topology_root", "{node_call}", node_call=self.config.node.node_call)])
                for idx, key in enumerate(names):
                    name = display_names.get(key, key)
                    branch = "`- " if idx == len(names) - 1 else "|- "
                    state = "up" if key in stats else "down"
                    row = desired.get(key, {})
                    fam = str(row.get("profile") or stats.get(key, {}).get("profile") or "unknown").strip().lower()
                    rendered = self._render_string("show.node.topology_branch", "{branch}{name} [{state} {family}]", branch=branch, name=name, state=state, family=fam)
                    lines.append(rendered[:77])
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_show_cluster(self, _call: str, _arg: str | None) -> str:
        stats = await self._link_stats_fn() if self._link_stats_fn else {}
        local = self.session_count
        node_cfg = await self._node_proto_map()
        remote_users = 0
        for peer in stats:
            raw = node_cfg.get(f"proto.peer.{self._proto_peer_tag(peer)}.pc16.user_count", "0")
            try:
                remote_users += max(0, int(str(raw or "0").strip()))
            except ValueError:
                pass
        total = local + remote_users
        max_users = max(total, local)
        uptime = self._uptime_text()
        lines = [
            self._render_string(
                "show.cluster.line",
                "{nodes} nodes, {local} local / {total} total users",
                nodes=len(stats),
                local=local,
                total=total,
            ),
            self._render_string("show.cluster.remote_users", "Remote users reported: {remote_users}", remote_users=remote_users),
            self._render_string("show.cluster.max_users", "Max users seen: {max_users}", max_users=max_users),
            self._render_string("show.cluster.uptime", "Uptime: {uptime}", uptime=uptime),
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_users(self, _call: str, _arg: str | None) -> str:
        if not self._sessions:
            return self._string("show.users.empty", "No users connected") + "\r\n"
        sess = self._find_session(_call)
        sess_login = (sess.vars.get("logininfo", "off") if sess else "off").lower() in {"1", "on", "yes", "true"}
        pref_login = (await self._get_pref(_call, "logininfo") or "off").lower() in {"1", "on", "yes", "true"}
        show_logininfo = sess_login or pref_login
        lines = [self._string("show.users.title", "Connected users:")]
        for s in sorted(self._sessions.values(), key=lambda x: x.call):
            age = datetime.now(timezone.utc) - s.connected_at
            mins = int(age.total_seconds() // 60)
            row = await self.store.get_user_registry(s.call)
            privilege = str(row["privilege"] or "user") if row else "user"
            base = self._render_string(
                "show.users.line",
                "{call:<12} online {minutes:>4}m  privilege {privilege}  language {language}  echo {echo}",
                call=s.call,
                minutes=mins,
                privilege=privilege,
                language=s.language,
                echo="on" if s.echo else "off",
            )
            mc = await self._maxconnect_for_call(s.call)
            if mc > 0:
                base += self._render_string("show.users.maxconnect", "  max connections {maxconnect}", maxconnect=mc)
            if show_logininfo:
                if row:
                    base += self._render_string("show.users.last", "  last login {last_login}", last_login=self._fmt_epoch_short(int(row["last_login_epoch"] or 0)))
            lines.append(base)
        lines = await self._apply_page_size(_call, lines, explicit_limit=False)
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_connect(self, _call: str, _arg: str | None) -> str:
        if not self._link_stats_fn:
            return self._string("show.connect.unavailable", "Direct node-link session data is unavailable because the node-link subsystem is not attached.") + "\r\n"
        stats = await self._link_stats_fn()
        if not stats:
            return self._string("show.connect.empty", "No outbound node links configured in this runtime.") + "\r\n"
        node_proto = await self._node_proto_map()
        lines = [self._string("show.connect.title", "Direct node-link sessions:")]
        for name in sorted(stats):
            st = stats[name]
            _, proto_txt, _ = self._proto_state_for_peer(node_proto, name)
            direction = "inbound" if bool(st.get("inbound", False)) else "outbound"
            lines.append(self._render_string(
                "show.connect.line",
                "{peer:<12} {direction:<8} profile {profile}  RX {rx}  TX {tx}  dropped {dropped}  policy dropped {policy_drop}{proto}",
                peer=name,
                direction=direction,
                profile=st.get("profile", "dxspider"),
                rx=int(st.get("parsed_frames", 0)),
                tx=int(st.get("sent_frames", 0)),
                dropped=int(st.get("dropped_frames", 0)),
                policy_drop=int(st.get("policy_dropped", 0)),
                proto=proto_txt,
            ))
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_links(self, _call: str, _arg: str | None) -> str:
        if not self._link_stats_fn:
            return self._string("show.links.unavailable", "Peer link data is unavailable because the node-link subsystem is not attached.") + "\r\n"
        raw_stats = await self._link_stats_fn()
        desired_rows = await self._link_desired_peers_fn() if self._link_desired_peers_fn else []
        stats: dict[str, dict[str, Any]] = {}
        desired: dict[str, dict[str, Any]] = {}
        display_names: dict[str, str] = {}
        for raw_name, raw_row in raw_stats.items():
            name = str(raw_name or "").strip()
            if not name:
                continue
            key = name.lower()
            stats[key] = raw_row
            display_names.setdefault(key, name)
        for raw_row in desired_rows:
            name = str(row.get("peer", "")).strip() if (row := raw_row) else ""
            if not name:
                continue
            key = name.lower()
            desired[key] = raw_row
            display_names[key] = name
        names = sorted(set(stats) | set(desired))
        if not names:
            return self._string("show.links.empty", "No direct node links configured.") + "\r\n"
        node_proto = await self._node_proto_map()
        now = int(datetime.now(timezone.utc).timestamp())
        lines = [self._string("show.links.title", "Peer         Family   State Age  RX/TX  Loop Last Version")]
        for key in names:
            st = stats.get(key, {})
            row = desired.get(key, {})
            name = display_names.get(key, key)
            state = "up" if st else "down"
            family = str(node_proto.get(f"proto.peer.{self._proto_peer_tag(name)}.pc18.family", "")).strip().lower()
            if not family:
                family = str(row.get("profile") or st.get("profile") or "unknown").strip().lower()
            last_epoch_raw = st.get("last_rx_epoch") or row.get("last_connect_epoch") or 0
            try:
                last_epoch = int(last_epoch_raw or 0)
            except (TypeError, ValueError):
                last_epoch = 0
            age = "-"
            if last_epoch > 0:
                age_secs = max(0, now - last_epoch)
                age = f"{age_secs // 60}m" if age_secs < 3600 else f"{age_secs // 3600}h"
            rx = int(st.get("parsed_frames", 0)) if st else 0
            tx = int(st.get("sent_frames", 0)) if st else 0
            reasons_raw = st.get("policy_reasons") if isinstance(st, dict) else None
            reasons = reasons_raw if isinstance(reasons_raw, dict) else {}
            loop_total = 0
            for reason, count in reasons.items():
                if "loop" in str(reason).lower():
                    try:
                        loop_total += int(count)
                    except (TypeError, ValueError):
                        continue
            last_pc = str(st.get("last_pc_type", "") or "").strip() or "-"
            ident = str(node_proto.get(f"proto.peer.{self._proto_peer_tag(name)}.pc18.summary", "")).strip() or "-"
            lines.append(self._render_string("show.links.row", "{peer:<12} {family:<8} {state:<5} {age:>4} {traffic:>7} {loop:>5} {last_pc:<4} {ident}", peer=name, family=family, state=state, age=age, traffic=f"{rx}/{tx}", loop=loop_total, last_pc=last_pc, ident=ident[:28]))
            if row:
                reconnect = "on" if bool(row.get("reconnect_enabled", False)) else "off"
                retry_count = int(row.get("retry_count", 0) or 0)
                pending_mail = int(row.get("pending_mail", 0) or 0)
                route_issues = int(row.get("route_issues", 0) or 0)
                next_retry = int(row.get("next_retry_epoch", 0) or 0)
                next_txt = self._fmt_epoch_short(next_retry) if next_retry > 0 else "ready"
                detail = self._render_string("show.links.detail", "  Reconnect: {reconnect}  Retry Count: {retry_count}  Next Retry: {next_retry}  Mail Queue: {pending_mail}", reconnect=reconnect, retry_count=retry_count, next_retry=next_txt, pending_mail=pending_mail)
                if route_issues > 0:
                    detail += self._render_string("show.links.route_issues", "  Route Issues: {count}", count=route_issues)
                last_error = str(row.get("last_error", "") or "").strip()
                if last_error:
                    detail += self._render_string("show.links.last_error", "  Last Error: {error}", error=last_error)
                lines.append(detail[:120])
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_show_filter(self, call: str, _arg: str | None) -> str:
        toks = [t for t in (_arg or "").split() if t]
        target = call.upper()
        rest_toks = toks
        if toks and is_valid_call(toks[0].upper()):
            target = toks[0].upper()
            rest_toks = toks[1:]
        if rest_toks and rest_toks[0].lower() == "test":
            return await self._cmd_show_filter_test(target, rest_toks[1:])
        await self._load_filters_for_call(target)
        s = self._find_session(call)
        echo = int(s.echo) if s else int((await self._get_pref(call, "echo") or "on").lower() in {"1", "on", "yes", "true"})
        here = int(s.here) if s else int((await self._get_pref(call, "here") or "on").lower() in {"1", "on", "yes", "true"})
        beep = int(s.beep) if s else int((await self._get_pref(call, "beep") or "off").lower() in {"1", "on", "yes", "true"})
        language = s.language if s else (await self._get_pref(call, "language") or "en")
        profile = s.peer_profile if s else normalize_profile(await self._get_pref(call, "profile") or "dxspider")
        hdr = self._render_string(
            "filters.header",
            "Echo {echo}  Here {here}  Beep {beep}  Language {language}  Profile {profile}",
            echo="on" if echo else "off",
            here="on" if here else "off",
            beep="on" if beep else "off",
            language=language,
            profile=profile,
        )
        fams = self._filters.get(target, {})
        lines = [
            self._render_string("set.language_set", "Language set to {language} for {call}.", language=language, call=target),
            self._render_string("filters.profile", "Profile for {target} set to {profile}.", target=target, profile=profile),
            hdr,
            self._render_string("filters.title", "Filters for {target}", target=target),
        ]
        if not fams:
            lines.append(self._string("filters.empty", "  No filters are defined."))
            return await self._format_console_lines(call, [ln for ln in lines if ln])
        for fam in sorted(fams):
            lines.append(self._render_string("filters.family", "[{family}]", family=fam))
            merged: list[tuple[int, str, FilterRule]] = []
            for action in ("accept", "reject"):
                for r in fams[fam].get(action, []):
                    merged.append((r.slot, action, r))
            merged.sort(key=lambda x: (x[0], 0 if x[1] == "reject" else 1))
            for _, action, r in merged:
                lines.append(self._render_string("filters.rule", "  {action}/{family} {slot} {expr}", action=action, family=fam, slot=r.slot, expr=r.expr))
        lines.append(self._string("filters.preview", "Preview:"))
        lines.append(self._string("filters.preview_spots", "  show/filter test spots <freq_khz> <dx_call> <spotter> [info]"))
        lines.append(self._string("filters.preview_route", "  show/filter test route <peer>"))
        lines.append(self._string("filters.preview_text", "  show/filter test announce <sender> <text>"))
        lines.append(self._string("filters.preview_verbose", "  add --verbose after family to include winning rule"))
        lines = await self._apply_page_size(call, lines, explicit_limit=bool(rest_toks))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_filter_test(self, target: str, toks: list[str]) -> str:
        if not toks:
            return self._string("filters.test_usage", "Usage: show/filter [<call>] test <spots|rbn [--verbose] <freq_khz> <dx_call> <spotter> [info] | route [--verbose] <peer> | announce [--verbose] <sender> <text>>") + "\r\n"
        fam = toks[0].lower()
        args = toks[1:]
        verbose = False
        if args and args[0].lower() in {"--verbose", "verbose", "-v"}:
            verbose = True
            args = args[1:]
        call = target.upper()
        if fam in {"spots", "rbn"}:
            if len(args) < 3:
                return self._string("filters.test_spots_usage", "Usage: show/filter test <spots|rbn> <freq_khz> <dx_call> <spotter> [info]") + "\r\n"
            try:
                freq = float(args[0])
            except ValueError:
                return self._string("filters.test_spots_usage", "Usage: show/filter test <spots|rbn> <freq_khz> <dx_call> <spotter> [info]") + "\r\n"
            dx_call = args[1].upper()
            spotter = args[2].upper()
            info = " ".join(args[3:]) if len(args) > 3 else ""
            rows = await self.store.list_filter_rules(call)
            entries = [SpotFilterEntry(str(row['family']), str(row['action']), int(row['slot']), str(row['expr'])) for row in rows]
            decision = explain_spot_entries(entries, lambda expr: self._spot_matches_expr(freq, dx_call, spotter, info, expr), is_rbn=fam == 'rbn' or self._is_rbn_spot(dx_call, spotter, info))
            ok = decision.allowed
            rule = decision.rule
            detail = self._render_string('filters.rule_match', '{action} rule matched in slot {slot}: {expr}', action=rule.action.capitalize(), slot=rule.slot, expr=rule.expr) if rule else self._string('filtertest.' + decision.reason, decision.reason)
            lines = [
                self._render_string("filters.test_spots_title", "Filter test for {call} ({family}):", call=call, family=fam),
                self._render_string("filters.decision", "  Decision: {decision}", decision="allow" if ok else "deny"),
                self._render_string("filters.frequency", "  Frequency: {freq:.1f} kHz", freq=freq),
                self._render_string("filters.dx_call", "  DX Call: {dx_call}", dx_call=dx_call),
                self._render_string("filters.spotter", "  Spotter: {spotter}", spotter=spotter),
                self._render_string("filters.info", "  Info: {info}", info=info or "(none)"),
            ]
            if verbose and detail:
                lines.append(self._render_string("filters.winning_rule", "  Winning Rule: {detail}", detail=detail))
            return await self._format_console_lines(target, lines)
        if fam == "route":
            if len(args) != 1:
                return self._string("filters.test_route_usage", "Usage: show/filter test route <peer>") + "\r\n"
            peer = args[0]
            if call not in self._filters:
                await self._load_filters_for_call(call)
            f = self._filters.get(call, {}).get("route", {})
            ok, detail = self._eval_filter_family_detail(f, lambda expr: self._route_peer_matches_expr(peer, expr))
            lines = [
                self._render_string("filters.test_route_title", "Filter test for {call} (route):", call=call),
                self._render_string("filters.decision", "  Decision: {decision}", decision="allow" if ok else "deny"),
                self._render_string("filters.peer", "  Peer: {peer}", peer=peer),
            ]
            if verbose and detail:
                lines.append(self._render_string("filters.winning_rule", "  Winning Rule: {detail}", detail=detail))
            return await self._format_console_lines(target, lines)
        if fam == "announce":
            if len(args) < 2:
                return self._render_string("filters.test_text_usage", "Usage: show/filter test {family} <sender> <text>", family=fam) + "\r\n"
            sender = args[0].upper()
            text = " ".join(args[1:])
            if call not in self._filters:
                await self._load_filters_for_call(call)
            f = self._filters.get(call, {}).get(fam, {})
            ok, detail = self._eval_filter_family_detail(f, lambda expr: self._text_matches_expr(sender, text, expr))
            lines = [
                self._render_string("filters.test_text_title", "Filter test for {call} ({family}):", call=call, family=fam),
                self._render_string("filters.decision", "  Decision: {decision}", decision="allow" if ok else "deny"),
                self._render_string("filters.sender", "  Sender: {sender}", sender=sender),
                self._render_string("filters.text", "  Text: {text}", text=text),
            ]
            if verbose and detail:
                lines.append(self._render_string("filters.winning_rule", "  Winning Rule: {detail}", detail=detail))
            return await self._format_console_lines(target, lines)
        return self._string("filters.test_generic_usage", "Usage: show/filter test <spots|rbn|route|announce> ...") + "\r\n"

    async def _cmd_show_configuration(self, _call: str, _arg: str | None) -> str:
        ports = ",".join(str(p) for p in self._configured_ports())
        datasets = self._dataset_status()
        cty = datasets["cty"]
        wpxloc = datasets["wpxloc"]
        lines = [
            self._string("show.configuration.title", "Node configuration:"),
            self._render_string("show.configuration.node_call", "  Node Call: {value}", value=self.config.node.node_call),
            self._render_string("show.configuration.node_alias", "  Node Alias: {value}", value=self.config.node.node_alias),
            self._render_string("show.configuration.qth", "  Location (QTH): {value}", value=self.config.node.qth),
            self._render_string("show.configuration.telnet_listener", "  Telnet Listener: {value}", value=f"{self.config.telnet.host}:{self.config.telnet.port}"),
            self._render_string("show.configuration.telnet_ports", "  Telnet Ports: {value}", value=ports),
            self._render_string("show.configuration.sysop_web", "  System Operator Web: {value}", value=f"{self.config.web.host}:{self.config.web.port}"),
            self._render_string("show.configuration.database", "  Database: {value}", value=self.config.store.sqlite_path),
            self._render_string("show.configuration.cty", "  CTY.DAT: {status}", status=self._dataset_summary(cty)),
            self._render_string("show.configuration.wpxloc", "  wpxloc.raw: {status}", status=self._dataset_summary(wpxloc)),
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_program(self, _call: str, _arg: str | None) -> str:
        lines = [
            self._string("show.program.title", "Program information:"),
            self._string("show.program.name", "  Name: pyCluster"),
            self._string("show.program.mode", "  Mode: DXSpider compatibility"),
            self._render_string("show.program.version", "  Version: {value}", value=__version__),
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_spout(self, _call: str, _arg: str | None) -> str:
        lines = [
            "The Itsy Bitsy DXSpider:",
            "  The itsy bitsy DXSpider climbed up the telnet spout,",
            "  Down came the spots and washed the callsigns out,",
            "  Out came pyCluster and dried up all the bugs,",
            "  And the itsy bitsy DXSpider sent its spots and shrugs.",
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_n9jr(self, _call: str, _arg: str | None) -> str:
        lines = [
            "In Honor of Mr. Joseph E. (Joe) Reed, N9JR:",
            "  Behind every polished piece of software stands someone",
            "  willing to do the unglamorous work: the late-night bug",
            "  hunts, the 'what if it tried this?' messages, and the",
            "  honest feedback that turns a good idea into a great one.",
            "",
            "  Joe has been that person for pyCluster, chasing edge",
            "  cases, pushing for features that genuinely serve",
            "  operators, and giving his time freely in the best",
            "  tradition of amateur radio.",
            "",
            "  Thank you, Joe.",
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_ai3i(self, _call: str, _arg: str | None) -> str:
        lines = [
            "A Word About the Author - John D. Lewis, AI3I:",
            "  pyCluster was written by John, AI3I, who apparently",
            "  decided amateur radio needed better software and that",
            "  he was the one to build it.",
            "",
            "  That is a bold claim from someone who still relies on",
            "  Joe, N9JR, to find out whether it actually works, and",
            "  on AI that really did help write a fair bit of it.",
            "",
            "  When not pushing commits at suspicious hours, he keeps",
            "  a growing list of known issues that are totally",
            "  features, and can occasionally be heard on the air,",
            "  assuming the cluster is up.",
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_bands(self, _call: str, _arg: str | None) -> str:
        lines = [self._string("show.bands.title", "Band plan:")]
        for b in sorted(BAND_RANGES):
            lo, hi = BAND_RANGES[b]
            lines.append(self._render_string("show.bands.line", "  {band:<6} {low:>8.1f}-{high:<8.1f} kHz", band=b, low=lo, high=hi))
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_dxstats(self, _call: str, _arg: str | None, scope: str = "all") -> str:
        total = await self.store.count_spots()
        hf_lo, hf_hi = BAND_RANGES["hf"]
        vhf_lo, vhf_hi = BAND_RANGES["vhf"]
        hf = await self.store.count_spots_in_range(hf_lo, hf_hi)
        vhf = await self.store.count_spots_in_range(vhf_lo, vhf_hi)
        rows = await self.store.latest_spots(limit=1)
        last = "-"
        if rows:
            r = rows[0]
            ts = datetime.fromtimestamp(int(r["epoch"]), tz=timezone.utc).strftime("%-d-%b-%Y %H%MZ")
            last = f"{r['dx_call']} {r['freq_khz']:.1f} {ts}"
        if scope == "hf":
            lines = [
                self._string("show.dxstats.hf_title", "HF DX summary:"),
                self._render_string("show.dxstats.total", "  Total: {count}", count=hf),
                self._render_string("show.dxstats.last", "  Last: {last}", last=last),
            ]
            return await self._format_console_lines(_call, lines)
        if scope == "vhf":
            lines = [
                self._string("show.dxstats.vhf_title", "VHF DX summary:"),
                self._render_string("show.dxstats.total", "  Total: {count}", count=vhf),
                self._render_string("show.dxstats.last", "  Last: {last}", last=last),
            ]
            return await self._format_console_lines(_call, lines)
        lines = [
            self._string("show.dxstats.title", "DX summary:"),
            self._render_string("show.dxstats.total", "  Total: {count}", count=total),
            self._render_string("show.dxstats.hf", "  HF: {count}", count=hf),
            self._render_string("show.dxstats.vhf", "  VHF: {count}", count=vhf),
            self._render_string("show.dxstats.last", "  Last: {last}", last=last),
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_425(self, call: str, arg: str | None) -> str:
        # Conventional alias in many clusters: compact recent DX view.
        text = (arg or "").strip()
        if not text:
            text = "25"
        return await self._cmd_show_dx(call, text)

    async def _cmd_show_contest(self, call: str, arg: str | None) -> str:
        explicit = bool(arg and arg.split()[0].isdigit())
        limit = 20
        if explicit:
            limit = max(1, min(int(arg.split()[0]), 200))
        rows = await self.store.list_bulletins("announce", limit=200)
        out: list[str] = []
        for r in rows:
            body = str(r["body"] or "")
            if "contest" not in body.lower():
                continue
            ts = datetime.fromtimestamp(int(r["epoch"]), tz=timezone.utc).strftime("%-d-%b-%Y %H%MZ")
            scope = str(r["scope"] or "").strip().upper()
            prefix = f"[{scope}] " if scope and scope != "LOCAL" else ""
            out.append(self._render_string("bulletin.row", "{timestamp} {prefix}{sender}: {body}", timestamp=ts, prefix=prefix, sender=r['sender'], body=body))
            if len(out) >= limit:
                break
        if not out:
            return self._string("show.contest.empty", "No contest announcements.") + "\r\n"
        out = await self._apply_page_size(call, out, explicit_limit=explicit)
        return await self._format_console_lines(call, [self._string("show.contest.title", "Contest announcements:")] + out)

    async def _cmd_show_satellite(self, call: str, arg: str | None) -> str:
        target = (arg or "").strip()
        if target and not target.split()[0].isdigit():
            return await self._cmd_show_satellite_passes(call, target)

        explicit = bool(arg and arg.split()[0].isdigit())
        limit = 20
        if explicit:
            limit = max(1, min(int(arg.split()[0]), 200))
        rows = await self.store.latest_spots(limit=200)
        sat: list[str] = []
        for r in rows:
            dx = str(r["dx_call"] or "").upper()
            info = str(r["info"] or "")
            info_u = info.upper()
            if not (
                "SAT" in info_u
                or "SATELLITE" in info_u
                or "ISS" in info_u
                or dx.startswith(("AO-", "FO-", "SO-", "RS-", "XW-", "IO-"))
            ):
                continue
            when = datetime.fromtimestamp(int(r["epoch"]), tz=timezone.utc).strftime("%-d-%b-%Y %H%MZ")
            sess = self._find_session(call)
            profile = sess.peer_profile if sess else "dxspider"
            line = format_dx_line_for_profile(
                profile=profile,
                freq_khz=float(r["freq_khz"]),
                dx_call=dx,
                when=when,
                info=info,
                spotter=str(r["spotter"]),
            )
            sat.append(line)
            if len(sat) >= limit:
                break
        if not sat:
            return self._string("show.satellite.empty", "No satellite spots.") + "\r\n"
        sat = await self._apply_page_size(call, sat, explicit_limit=explicit)
        return await self._format_console_lines(call, [self._string("show.satellite.title", "Satellite spots:")] + sat)

    async def _cmd_show_satellite_passes(self, call: str, target: str) -> str:
        keps_path = str(getattr(self.config.satellite, "keps_path", "./data/keps.txt") or "").strip()
        if not keps_path:
            return self._string("show.satellite.keps_unconfigured", "Satellite pass prediction is unavailable: no keps_path is configured.") + "\r\n"
        records = load_tles(keps_path)
        if not records:
            return self._render_string(
                "show.satellite.keps_missing",
                "Satellite pass prediction is unavailable: no TLE records were found in {path}. Run get/keps or install a keps file there.",
                path=keps_path,
            ) + "\r\n"
        tle = find_tle(records, target)
        if tle is None:
            return self._render_string(
                "show.satellite.unknown",
                "No TLE entry matching {target} was found in {path}.",
                target=target.upper(),
                path=keps_path,
            ) + "\r\n"
        context = await self._coords_context_for(call)
        if context is None:
            return self._string("show.satellite.location_missing", "Satellite pass prediction needs your QRA or forward latitude/longitude first.") + "\r\n"
        (lat, lon), source = context
        hours = max(1, min(168, int(getattr(self.config.satellite, "prediction_hours", 24) or 24)))
        step = max(15, min(600, int(getattr(self.config.satellite, "pass_step_seconds", 60) or 60)))
        min_el = float(getattr(self.config.satellite, "min_elevation_deg", 0.0) or 0.0)
        passes = predict_passes(tle, lat, lon, hours=hours, step_seconds=step, min_elevation_deg=min_el, limit=3)
        if not passes:
            return self._render_string(
                "show.satellite.no_passes",
                "No {satellite} passes above {min_el:.0f} deg were found for {source} in the next {hours} hour(s).",
                satellite=tle.name,
                min_el=min_el,
                source=source,
                hours=hours,
            ) + "\r\n"
        lines = [
            self._render_string(
                "show.satellite.pass_title",
                "Satellite passes for {satellite} from {source}:",
                satellite=tle.name,
                source=source,
            ),
            "AOS UTC              LOS UTC              Max UTC              MaxEl  Az",
        ]
        for sat_pass in passes:
            lines.append(
                f"{sat_pass.aos.strftime('%d-%b %H:%M'):>12}       "
                f"{sat_pass.los.strftime('%d-%b %H:%M'):>12}       "
                f"{sat_pass.max_time.strftime('%d-%b %H:%M'):>12}       "
                f"{sat_pass.max_elevation_deg:5.1f} {sat_pass.max_azimuth_deg:3.0f}"
            )
        return await self._format_console_lines(call, lines)

    async def _cmd_show_prefix(self, _call: str, arg: str | None) -> str:
        if not arg:
            return self._string("show.prefix.usage", "Usage: show/prefix <prefix>") + "\r\n"
        p = arg.split()[0].upper()
        c = await self.store.count_spots_by_prefix(p)
        noun = "entry" if c == 1 else "entries"
        return self._render_string("show.prefix.result", "Prefix {prefix} has {count} local spot {noun}.", prefix=p, count=c, noun=noun) + "\r\n"

    async def _cmd_show_lastspot(self, _call: str, arg: str | None) -> str:
        if not arg:
            return self._string("show.lastspot.usage", "Usage: show/lastspot <call>") + "\r\n"
        call = arg.split()[0].upper()
        row = await self.store.latest_spot_for_call(call)
        if not row:
            return self._render_string("show.lastspot.empty", "{call}: no local spot data.", call=call) + "\r\n"
        ts = datetime.fromtimestamp(int(row["epoch"]), tz=timezone.utc).strftime("%-d-%b-%Y %H%MZ")
        lines = [
            self._render_string("show.lastspot.title", "{call} was last spotted on {timestamp}.", call=call, timestamp=ts),
            self._render_string("show.lastspot.frequency", "  Frequency: {freq:.1f} kHz", freq=float(row["freq_khz"])),
            self._render_string("show.lastspot.spotter", "  Spotter: {spotter}", spotter=row["spotter"]),
            self._render_string("show.lastspot.via", "  Via: {source}", source=row["source_node"]),
            self._render_string("show.lastspot.comment", "  Comment: {comment}", comment=row["info"] or "(none)"),
        ]
        return await self._format_console_lines(_call, lines)

    def _kv_line(self, label: str, value: str) -> str:
        if not label:
            return self._render_string("table.kv.blank", "  {label:<9}   {value}", label="", value=value)
        return self._render_string("table.kv.line", "  {label:>9} : {value}", label=label, value=value)

    async def _cmd_show_qrz(self, _call: str, arg: str | None) -> str:
        if not arg:
            return self._string("show.qrz.usage", "Usage: show/qrz <call>") + "\r\n"
        call = arg.split()[0].upper()
        try:
            result = await self._qrz.lookup(call)
        except QRZLookupError as exc:
            return f"{exc}\r\n"
        if result is None:
            return self._render_string("show.qrz.empty", "{call}: no QRZ data returned.", call=call) + "\r\n"
        lines = [self._render_string("show.qrz.title", "QRZ lookup for {call}:", call=result.callsign)]
        if result.fname or result.name:
            label = " ".join(part for part in (result.fname, result.name) if part).strip()
            lines.append(self._kv_line("Name", label))
        if result.addr1:
            lines.append(self._kv_line("Address", result.addr1))
        if result.addr2:
            lines.append(self._kv_line("QTH", result.addr2))
        if result.state:
            lines.append(self._kv_line("State", result.state))
        if result.country:
            lines.append(self._kv_line("Country", result.country))
        if result.grid:
            lines.append(self._kv_line("Grid", result.grid))
        if result.county:
            lines.append(self._kv_line("County", result.county))
        if result.dxcc:
            lines.append(self._kv_line("DXCC", result.dxcc))
        if result.cqzone:
            lines.append(self._kv_line("CQ Zone", result.cqzone))
        if result.ituzone:
            lines.append(self._kv_line("ITU Zone", result.ituzone))
        if result.lat and result.lon:
            lines.append(self._kv_line("Lat/Lon", f"{result.lat}, {result.lon}"))
        if result.aliases:
            lines.append(self._kv_line("Aliases", result.aliases))
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_callsign_lookup(self, actor_call: str, arg: str | None, service: str, title: str | None = None) -> str:
        if not arg:
            return self._render_string("show.lookup.usage", "Usage: show/{service} <call>", service=service) + "\r\n"
        target = arg.split()[0].upper()
        heading = title or self._render_string("show.lookup.title", "{service} lookup for {target}:", service=service.upper(), target=target)
        lines = [heading]

        reg = await self.store.get_user_registry(target)
        if reg is not None:
            name = str(reg["display_name"] or "").strip()
            qth = str(reg["qth"] or "").strip()
            qra = str(reg["qra"] or "").strip().upper()
            home_node = str(reg["home_node"] or "").strip().upper()
            email = str(reg["email"] or "").strip()
            address = str(reg["address"] or "").strip()
            privilege = str(reg["privilege"] or "").strip().lower() or "user"
            if name:
                lines.append(self._render_string("show.lookup.name", "  Name: {value}", value=name))
            if qth:
                lines.append(self._render_string("show.lookup.qth", "  QTH: {value}", value=qth))
            if qra:
                lines.append(self._render_string("show.lookup.grid", "  Grid: {value}", value=qra))
            if home_node:
                lines.append(self._render_string("show.lookup.home_node", "  Home Node: {value}", value=home_node))
            if privilege:
                lines.append(self._render_string("show.lookup.privilege", "  Privilege: {value}", value=privilege))
            if email:
                lines.append(self._render_string("show.lookup.email", "  Email: {value}", value=email))
            if address:
                lines.append(self._render_string("show.lookup.address", "  Address: {value}", value=address))

        ent = self._geo_lookup(target)
        if ent is not None:
            lines.append(self._render_string("show.lookup.dxcc", "  DXCC: {value}", value=ent.name))
            lines.append(self._render_string("show.lookup.cq", "  CQ Zone: {value}", value=ent.cq_zone))
            lines.append(self._render_string("show.lookup.itu", "  ITU Zone: {value}", value=ent.itu_zone))

        row = await self.store.latest_spot_for_call(target)
        if row is not None:
            ts = datetime.fromtimestamp(int(row["epoch"]), tz=timezone.utc).strftime("%-d-%b-%Y %H%MZ")
            lines.append(self._render_string("show.lookup.last_spotted", "  Last Spotted: {value}", value=ts))
            lines.append(self._render_string("show.lookup.frequency", "  Frequency: {freq:.1f} kHz", freq=float(row["freq_khz"])))
            lines.append(self._render_string("show.lookup.spotter", "  Spotter: {value}", value=row["spotter"]))
            lines.append(self._render_string("show.lookup.via", "  Via: {value}", value=row["source_node"]))
            lines.append(self._render_string("show.lookup.comment", "  Comment: {value}", value=row["info"] or "(none)"))

        if len(lines) == 1:
            return self._render_string("show.lookup.empty", "{target}: no local {service} data.", target=target, service=service) + "\r\n"
        return await self._format_console_lines(actor_call, lines)

    async def _cmd_show_qra(self, call: str, arg: str | None) -> str:
        target = call.upper()
        if arg and arg.strip():
            tok = arg.split()[0].upper()
            if is_valid_call(tok):
                target = tok
        reg = await self.store.get_user_registry(target)
        if reg and str(reg["qra"] or "").strip():
            return self._render_string("show.qra.value", "QRA for {target}: {value}", target=target, value=reg["qra"]) + "\r\n"
        pref = (await self._get_pref(target, "qra") or "").strip()
        if pref:
            return self._render_string("show.qra.value", "QRA for {target}: {value}", target=target, value=pref) + "\r\n"
        s = self._find_session(target)
        if s:
            qra = str(s.vars.get("qra", "")).strip()
            if qra:
                return self._render_string("show.qra.value", "QRA for {target}: {value}", target=target, value=qra) + "\r\n"
        return self._render_string("show.qra.empty", "QRA is not set for {target}.", target=target) + "\r\n"

    async def _cmd_show_apropos(self, call: str, arg: str | None) -> str:
        term = (arg or "").strip().lower()
        if not term:
            return self._string("show.apropos.usage", "Usage: show/apropos <term>") + "\r\n"
        commands = sorted(self._catalog_registry())
        commands = [c for c in commands if await self._command_visible_for(call, c)]
        matches = [c for c in commands if term in c]
        if not matches:
            return self._render_string("show.apropos.empty", "No commands match {term}.", term=term) + "\r\n"
        page = await self._page_size_for(call)
        if page > 0:
            matches = matches[:page]
        lines = [self._render_string("show.apropos.title", "Commands matching {term} ({count}):", term=term, count=len(matches))]
        lines.extend(f"  {c}" for c in matches)
        return await self._format_console_lines(call, lines)

    async def _cmd_show_notimpl(self, call: str, _arg: str | None) -> str:
        reg = self._build_registry()
        pending = sorted(k for k, v in reg.items() if v == self._cmd_not_implemented)
        if not pending:
            return self._string("show.notimpl.empty", "Not-implemented commands: none.") + "\r\n"
        page = await self._page_size_for(call)
        if page > 0:
            pending = pending[:page]
        lines = [self._render_string("show.notimpl.title", "Not-implemented commands ({count}):", count=len(pending))]
        lines.extend(f"  {k}" for k in pending)
        return await self._format_console_lines(call, lines)

    async def _cmd_show_time(self, _call: str, _arg: str | None) -> str:
        now_txt = datetime.now(timezone.utc).strftime('%H:%M:%SZ')
        return self._render_string("show.time.value", "UTC time: {time}", time=now_txt) + "\r\n"

    async def _cmd_show_date(self, _call: str, _arg: str | None) -> str:
        now_txt = datetime.now(timezone.utc).strftime('%-d-%b-%Y')
        return self._render_string("show.date.value", "UTC date: {date}", date=now_txt) + "\r\n"

    async def _cmd_show_uptime(self, _call: str, _arg: str | None) -> str:
        now = datetime.now(timezone.utc)
        lines = [
            self._string("show.uptime.title", "Uptime:"),
            self._render_string("show.uptime.running", "  Running: {uptime}", uptime=self._uptime_text()),
            self._render_string("show.uptime.started", "  Started: {started}", started=self.started_at.isoformat()),
            self._render_string("show.uptime.now", "  Now: {now}", now=now.isoformat()),
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_motd(self, _call: str, _arg: str | None) -> str:
        return await self._motd_block()

    async def _cmd_show_startup(self, _call: str, _arg: str | None) -> str:
        target = _call.upper()
        if _arg and _arg.strip():
            tok = _arg.split()[0].upper()
            if is_valid_call(tok):
                target = tok
        if target != _call.upper():
            denied = await self._require_privilege(_call, 2, "show/startup")
            if denied:
                return denied
        prefs = await self._load_prefs_for_call(target)
        enabled = (prefs.get("startup", "off")).lower() in {"1", "on", "yes", "true"}
        rows = await self.store.list_startup_commands(target, limit=200)
        lines = [
            self._string("show.startup.title", "Startup status:"),
            self._render_string("show.startup.utc", "  Startup UTC: {startup_utc}", startup_utc=self._startup_utc.isoformat()),
            self._string("show.startup.services", "  Services: telnet, web"),
            self._string("show.startup.node_link", "  Node Link: available (transport adapters)"),
            self._render_string("show.startup.enabled", "  Startup for {target}: {state}", target=target, state="on" if enabled else "off"),
            self._render_string("show.startup.count", "  Startup Commands: {count}", count=len(rows)),
        ]
        for r in rows:
            lines.append(self._render_string("show.startup.row", "  {id:>4} {command}", id=int(r['id']), command=r['command']))
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_heading(self, _call: str, _arg: str | None) -> str:
        lines = [self._render_string("show.heading.origin", "{node_call} {qth}", node_call=self.config.node.node_call, qth=self.config.node.qth)]
        target = (_arg or "").strip().upper()
        if not target:
            return "\r\n".join(lines) + "\r\n"
        info = await self._coords_context_for(_call.upper())
        if not info:
            lines.append(self._string("show.heading.needs_reference", "Set your grid square or forward/latlong first."))
            return "\r\n".join(lines) + "\r\n"
        ent = self._geo_lookup(target)
        if ent is None:
            lines.append(self._render_string("show.heading.missing", "No heading data for {target}.", target=target))
            return "\r\n".join(lines) + "\r\n"
        (lat1, lon1), source = info
        lat1r = math.radians(lat1)
        lon1r = math.radians(lon1)
        lat2r = math.radians(ent.lat)
        lon2r = math.radians(ent.lon)
        dlon = lon2r - lon1r
        y = math.sin(dlon) * math.cos(lat2r)
        x = math.cos(lat1r) * math.sin(lat2r) - math.sin(lat1r) * math.cos(lat2r) * math.cos(dlon)
        bearing = (math.degrees(math.atan2(y, x)) + 360.0) % 360.0
        lines.append(self._render_string("show.heading.result", "Heading to {entity} ({target}): {bearing:.0f} deg", entity=ent.name, target=target, bearing=bearing))
        lines.append(self._render_string("show.heading.reference", "Reference: {source}", source=source))
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_show_stats(self, call: str, _arg: str | None) -> str:
        spots = await self.store.count_spots()
        total_msg, unread_msg = await self.store.message_counts(call)
        peers = 0
        policy_drop = 0
        if self._link_stats_fn:
            stats = await self._link_stats_fn()
            peers = len(stats)
            policy_drop = sum(int(st.get("policy_dropped", 0)) for st in stats.values())
        lines = [
            self._string("show.stats.title", "Runtime summary:"),
            self._render_string("show.stats.users", "  Users: {users}", users=self.session_count),
            self._render_string("show.stats.spots", "  Spots: {spots}", spots=spots),
            self._render_string("show.stats.messages", "  Messages: {total} total, {unread} unread", total=total_msg, unread=unread_msg),
            self._render_string("show.stats.peers", "  Peers: {peers}", peers=peers),
            self._render_string("show.stats.policy_drop", "  Policy Drops: {policy_drop}", policy_drop=policy_drop),
        ]
        return await self._format_console_lines(call, lines)

    async def _cmd_show_named_status(self, call: str, _arg: str | None, name: str) -> str:
        target = call.upper()
        if _arg and _arg.strip():
            tok = _arg.split()[0].upper()
            if is_valid_call(tok):
                target = tok
        if target != call.upper():
            denied = await self._require_privilege(call, 2, f"show/{name}")
            if denied:
                return denied
        vars_map = dict(self._session_vars(target))
        pref_map = await self._load_prefs_for_call(target)
        vars_map.update(pref_map)
        if name == "dxqsl":
            exp = vars_map.get("dxqsl_export_path", "")
            imp = vars_map.get("dxqsl_import_path", "")
            lines = [self._render_string("show.dxqsl.title", "DXQSL status for {target}:", target=target)]
            lines.append(self._render_string("show.dxqsl.export_path", "  Export Path: {path}", path=exp or "not set"))
            lines.append(self._render_string("show.dxqsl.import_path", "  Import Path: {path}", path=imp or "not set"))
            lines.append(self._render_string("show.dxqsl.ready", "  Ready: {state}", state="yes" if exp and imp else "no"))
            return await self._format_console_lines(call, lines)
        if name == "cmd_cache":
            reg = self._catalog_registry()
            show_n = sum(1 for k in reg if k.startswith("show/"))
            set_n = sum(1 for k in reg if k.startswith("set/"))
            unset_n = sum(1 for k in reg if k.startswith("unset/"))
            short_n = len(self._build_shortcut_catalog(reg))
            lines = [
                f"Command cache for {target}:",
                f"  Commands: {len(reg)}",
                f"  Show: {show_n}",
                f"  Set: {set_n}",
                f"  Unset: {unset_n}",
                f"  Shortcuts: {short_n}",
                "  State: warm",
            ]
            return await self._format_console_lines(call, lines)
        if name in {"db0sdx", "ik3qar", "wm7d"}:
            host = vars_map.get(f"{name}.host", "") or vars_map.get(f"{name}_host", "")
            port = vars_map.get(f"{name}.port", "") or vars_map.get(f"{name}_port", "")
            enabled_v = (vars_map.get(name, "") or vars_map.get(f"{name}.enabled", "off")).strip().lower()
            enabled = enabled_v in {"1", "on", "yes", "true"}
            lines = [self._render_string("show.gateway.title", "{name} gateway status:", name=name)]
            lines.append(self._render_string("show.gateway.enabled", "  Enabled: {state}", state="on" if enabled else "off"))
            if host:
                lines.append(self._render_string("show.gateway.host", "  Host: {host}", host=host))
            if port:
                lines.append(self._render_string("show.gateway.port", "  Port: {port}", port=port))
            if not host and not port:
                lines.append(self._string("show.gateway.endpoint_missing", "  Endpoint: This gateway is not configured on this node."))
            return await self._format_console_lines(call, lines)
        if name in {"talk", "announce", "wcy", "wwv", "wx", "dx", "dxcq", "dxitu", "dxgrid"}:
            val = vars_map.get(name, "on")
            shown = "on" if self._is_on_value(str(val), default=True) else "off"
            return self._render_string("show.named.value", "{label} for {target}: {value}", label=self._display_label(name), target=target, value=shown) + "\r\n"
        if name in {"debug", "isolate", "lockout", "register", "prompt", "local_node"}:
            val = vars_map.get(name, "off")
            return self._render_string("show.named.value", "{label} for {target}: {value}", label=self._display_label(name), target=target, value=val) + "\r\n"
        if name in {"dup_ann", "dup_eph", "dup_spots", "dup_wcy", "dup_wwv"}:
            val = vars_map.get(name, "off")
            return self._render_string("show.named.value", "{label} for {target}: {value}", label=self._display_label(name), target=target, value=val) + "\r\n"
        if name in {"qra", "station", "name", "qth", "location"}:
            val = vars_map.get(name, "")
            if val:
                return self._render_string("show.named.value", "{label} for {target}: {value}", label=self._display_label(name), target=target, value=val) + "\r\n"
            return self._render_string("show.named.not_set", "{label} is not set for {target}.", label=self._display_label(name), target=target) + "\r\n"
        if name in {"rcmd", "groups"}:
            if not vars_map:
                title = "Remote command settings" if name == "rcmd" else "Group settings"
                return self._render_string("show.named_map.empty", "{title} for {target}: none.", title=title, target=target) + "\r\n"
            lines = []
            if name in vars_map:
                lines.append(self._render_string("show.named_map.primary_row", "{label}: {value}", label=name, value=vars_map[name]))
            lines.extend(f"{k}: {v}" for k, v in sorted(vars_map.items()) if k.startswith(name + "."))
            if not lines:
                title = "Remote command settings" if name == "rcmd" else "Group settings"
                return self._render_string("show.named_map.empty", "{title} for {target}: none.", title=title, target=target) + "\r\n"
            lines.insert(0, f"Call: {target}")
            return await self._format_console_lines(call, lines)
        if name == "sun":
            return await self._cmd_show_sun(target)
        if name == "moon":
            return await self._cmd_show_moon(target)
        if name == "grayline":
            return await self._cmd_show_grayline(target)
        if name == "muf":
            return await self._cmd_show_muf(target)
        return self._render_string(
            "show.named.local_empty",
            "No local {name} information is available for {target}.",
            name=name.replace("_", " "),
            target=target,
        ) + "\r\n"

    async def _show_named_target(self, call: str, arg: str | None, cmd: str) -> str:
        target = call.upper()
        if arg and arg.strip():
            tok = arg.split()[0].upper()
            if is_valid_call(tok):
                target = tok
        if target != call.upper():
            denied = await self._require_privilege(call, 2, cmd)
            if denied:
                return denied
        return target

    async def _show_geo_target(self, call: str, arg: str | None, cmd: str) -> str:
        target = call.upper()
        if arg and arg.strip():
            tok = arg.split()[0].upper()
            if is_valid_call(tok):
                row = await self.store.get_user_registry(tok)
                prefs = await self._load_prefs_for_call(tok)
                if row is not None or str(prefs.get("qra") or "").strip():
                    target = tok
                elif self._geo_lookup(tok) is not None:
                    target = tok
                else:
                    target = tok
            elif self._geo_lookup(tok) is not None:
                target = tok
        if target != call.upper() and is_valid_call(target):
            row = await self.store.get_user_registry(target)
            prefs = await self._load_prefs_for_call(target)
            if row is None and not str(prefs.get("qra") or "").strip() and self._geo_lookup(target) is not None:
                return target
            denied = await self._require_privilege(call, 2, cmd)
            if denied:
                return denied
        return target

    async def _show_session_pref(self, call: str, arg: str | None, cmd: str, key: str, default: str) -> str:
        target = await self._show_named_target(call, arg, cmd)
        vars_map = dict(self._session_vars(target))
        pref_map = await self._load_prefs_for_call(target)
        vars_map.update(pref_map)
        val = vars_map.get(key, default)
        label = "TALK" if key == "talk" else self._display_label(key)
        return self._render_string("show.session_pref.value", "{label} for {target}: {value}", label=label, target=target, value=val) + "\r\n"

    async def _show_key_value(
        self,
        call: str,
        arg: str | None,
        cmd: str,
        key: str,
        *,
        pref_key: str | None = None,
        registry_field: str | None = None,
        default: str = "",
        readable_label: str | None = None,
    ) -> str:
        target = await self._show_named_target(call, arg, cmd)
        value = ""
        if registry_field:
            row = await self.store.get_user_registry(target)
            if row is not None:
                value = str(row[registry_field] or "")
        if not value:
            vars_map = dict(self._session_vars(target))
            pref_map = await self._load_prefs_for_call(target)
            vars_map.update(pref_map)
            value = str(vars_map.get(pref_key or key, default) or "")
        label = readable_label or key.replace("_", " ").title()
        if value:
            return self._render_string("show.key_value.value", "{label} for {target}: {value}", label=label, target=target, value=value) + "\r\n"
        return self._render_string("show.key_value.empty", "{label} is not set for {target}.", label=label, target=target) + "\r\n"

    async def _show_gateway_status(self, call: str, arg: str | None, cmd: str, name: str) -> str:
        target = await self._show_named_target(call, arg, cmd)
        vars_map = dict(self._session_vars(target))
        pref_map = await self._load_prefs_for_call(target)
        vars_map.update(pref_map)
        host = vars_map.get(f"{name}.host", "") or vars_map.get(f"{name}_host", "")
        port = vars_map.get(f"{name}.port", "") or vars_map.get(f"{name}_port", "")
        enabled_v = (vars_map.get(name, "") or vars_map.get(f"{name}.enabled", "off")).strip().lower()
        enabled = enabled_v in {"1", "on", "yes", "true"}
        lines = [self._render_string("show.gateway.title", "{name} gateway status:", name=name)]
        lines.append(self._render_string("show.gateway.enabled", "  Enabled: {state}", state="on" if enabled else "off"))
        if host:
            lines.append(self._render_string("show.gateway.host", "  Host: {host}", host=host))
        if port:
            lines.append(self._render_string("show.gateway.port", "  Port: {port}", port=port))
        if not host and not port:
            lines.append(self._string("show.gateway.endpoint_missing", "  Endpoint: This gateway is not configured on this node."))
        return await self._format_console_lines(call, lines)

    async def _show_named_map(self, call: str, arg: str | None, cmd: str, name: str) -> str:
        target = await self._show_named_target(call, arg, cmd)
        vars_map = dict(self._session_vars(target))
        pref_map = await self._load_prefs_for_call(target)
        vars_map.update(pref_map)
        title = "Remote command settings" if name == "rcmd" else "Group settings"
        primary_label = "Remote Command" if name == "rcmd" else "Joined Groups"
        if not vars_map:
            return self._render_string("show.named_map.empty", "{title} for {target}: none.", title=title, target=target) + "\r\n"
        lines = []
        if name in vars_map:
            lines.append(self._render_string("show.named_map.primary_row", "{label}: {value}", label=primary_label, value=vars_map[name]))
        for k, v in sorted(vars_map.items()):
            if k.startswith(name + "."):
                pretty = k.replace(".", " ").title()
                lines.append(self._render_string("show.named_map.row", "{label}: {value}", label=pretty, value=v))
        if not lines:
            return self._render_string("show.named_map.empty", "{title} for {target}: none.", title=title, target=target) + "\r\n"
        lines.insert(0, self._render_string("show.named_map.title", "{title} for {target}:", title=title, target=target))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_talk_direct(self, call: str, arg: str | None) -> str:
        return await self._show_session_pref(call, arg, "show/talk", "talk", "on")

    async def _cmd_show_debug_direct(self, call: str, arg: str | None) -> str:
        return await self._show_session_pref(call, arg, "show/debug", "debug", "off")

    async def _cmd_show_isolate_direct(self, call: str, arg: str | None) -> str:
        return await self._show_session_pref(call, arg, "show/isolate", "isolate", "off")

    async def _cmd_show_lockout_direct(self, call: str, arg: str | None) -> str:
        return await self._show_session_pref(call, arg, "show/lockout", "lockout", "off")

    async def _cmd_show_groups_direct(self, call: str, arg: str | None) -> str:
        return await self._show_named_map(call, arg, "show/groups", "groups")

    async def _cmd_show_rcmd_direct(self, call: str, arg: str | None) -> str:
        return await self._show_named_map(call, arg, "show/rcmd", "rcmd")

    async def _cmd_show_sun_direct(self, call: str, arg: str | None) -> str:
        target = await self._show_geo_target(call, arg, "show/sun")
        return await self._cmd_show_sun(call, target)

    async def _cmd_show_moon_direct(self, call: str, arg: str | None) -> str:
        target = await self._show_geo_target(call, arg, "show/moon")
        return await self._cmd_show_moon(call, target)

    async def _cmd_show_grayline_direct(self, call: str, arg: str | None) -> str:
        target = await self._show_geo_target(call, arg, "show/grayline")
        return await self._cmd_show_grayline(call, target)

    async def _cmd_show_muf_direct(self, call: str, arg: str | None) -> str:
        target = await self._show_named_target(call, arg, "show/muf")
        return await self._cmd_show_muf(target, arg)

    async def _cmd_show_cmdcache_direct(self, _call: str, _arg: str | None) -> str:
        reg = self._catalog_registry()
        show_n = sum(1 for k in reg if k.startswith("show/"))
        set_n = sum(1 for k in reg if k.startswith("set/"))
        unset_n = sum(1 for k in reg if k.startswith("unset/"))
        short_n = len(self._build_shortcut_catalog(reg))
        lines = [
            self._string("show.cmdcache.title", "Command cache:"),
            self._render_string("show.cmdcache.commands", "  Commands: {count}", count=len(reg)),
            self._render_string("show.cmdcache.show", "  Show: {count}", count=show_n),
            self._render_string("show.cmdcache.set", "  Set: {count}", count=set_n),
            self._render_string("show.cmdcache.unset", "  Unset: {count}", count=unset_n),
            self._render_string("show.cmdcache.shortcuts", "  Shortcuts: {count}", count=short_n),
            self._string("show.cmdcache.state", "  State: warm"),
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_dxqsl_direct(self, call: str, arg: str | None) -> str:
        target = await self._show_named_target(call, arg, "show/dxqsl")
        vars_map = dict(self._session_vars(target))
        pref_map = await self._load_prefs_for_call(target)
        vars_map.update(pref_map)
        exp = vars_map.get("dxqsl_export_path", "")
        imp = vars_map.get("dxqsl_import_path", "")
        lines = [self._render_string("show.dxqsl.title", "DXQSL status for {target}:", target=target)]
        lines.append(self._render_string("show.dxqsl.export_path", "  Export Path: {path}", path=exp or "not set"))
        lines.append(self._render_string("show.dxqsl.import_path", "  Import Path: {path}", path=imp or "not set"))
        lines.append(self._render_string("show.dxqsl.ready", "  Ready: {state}", state="yes" if exp and imp else "no"))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_db0sdx_direct(self, call: str, arg: str | None) -> str:
        return await self._show_gateway_status(call, arg, "show/db0sdx", "db0sdx")

    async def _cmd_show_ik3qar_direct(self, call: str, arg: str | None) -> str:
        return await self._show_gateway_status(call, arg, "show/ik3qar", "ik3qar")

    def _wm7d_us_state(self, result) -> str | None:
        for line in result.address_lines:
            match = _US_STATE_RE.search(line.upper())
            if not match:
                continue
            state = match.group(1)
            if state in _US_STATE_CQ_ZONE:
                return state
        return None

    async def _cmd_show_wm7d_direct(self, call: str, arg: str | None) -> str:
        if not (arg and arg.strip()):
            return self._string("show.wm7d.usage", "Usage: show/wm7d <call>") + "\r\n"
        target = arg.split()[0].upper()
        try:
            result = await self._wm7d.lookup(target)
        except WM7DLookupError as exc:
            return f"{exc}\r\n"
        if result is None:
            return self._render_string("show.wm7d.empty", "{call}: no WM7D data returned.", call=target) + "\r\n"
        lines = [self._render_string("show.wm7d.title", "WM7D lookup for {call}:", call=result.callsign)]
        if result.license_class:
            lines.append(self._kv_line("Class", result.license_class))
        if result.name:
            lines.append(self._kv_line("Name", result.name))
        for idx, line in enumerate(result.address_lines, start=1):
            label = "Address" if idx == 1 else ""
            lines.append(self._kv_line(label, line))
        ent = lookup(target)
        if ent is not None:
            cq_zone = ent.cq_zone
            us_state = self._wm7d_us_state(result)
            if us_state is not None:
                cq_zone = _US_STATE_CQ_ZONE[us_state]
            lines.append(self._kv_line("DXCC", ent.name))
            lines.append(self._kv_line("CQ Zone", str(cq_zone)))
            lines.append(self._kv_line("ITU Zone", str(ent.itu_zone)))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_dupann_direct(self, call: str, arg: str | None) -> str:
        return await self._show_session_pref(call, arg, "show/dupann", "dup_ann", "off")

    async def _cmd_show_dupeph_direct(self, call: str, arg: str | None) -> str:
        return await self._show_session_pref(call, arg, "show/dupeph", "dup_eph", "off")

    async def _cmd_show_dupspots_direct(self, call: str, arg: str | None) -> str:
        return await self._show_session_pref(call, arg, "show/dupspots", "dup_spots", "off")

    async def _cmd_show_dupwcy_direct(self, call: str, arg: str | None) -> str:
        return await self._show_session_pref(call, arg, "show/dupwcy", "dup_wcy", "off")

    async def _cmd_show_dupwwv_direct(self, call: str, arg: str | None) -> str:
        return await self._show_session_pref(call, arg, "show/dupwwv", "dup_wwv", "off")

    async def _coords_context_for(self, call: str) -> tuple[tuple[float, float], str] | None:
        prefs = await self._load_prefs_for_call(call)
        reg = await self.store.get_user_registry(call)
        locator = str(reg["qra"] or "").strip().upper() if reg else ""
        if self._locator_to_coords(locator) is None:
            locator = (prefs.get("qra") or "").strip().upper()
        locator_coords = self._locator_to_coords(locator) if locator else None
        location_text = str(prefs.get("location") or "").strip()
        location_source = str(prefs.get("location_source") or "").strip().lower()
        lat_s = (prefs.get("forward_lat") or "").strip()
        lon_s = (prefs.get("forward_lon") or "").strip()
        if lat_s and lon_s:
            try:
                lat = float(lat_s)
                lon = float(lon_s)
            except ValueError:
                lat = lon = None  # type: ignore[assignment]
            if lat is not None and lon is not None and -90 <= lat <= 90 and -180 <= lon <= 180:
                if location_text and location_source == "user":
                    return (lat, lon), f"location {location_text}"
                if locator and locator_coords is not None:
                    if abs(lat - locator_coords[0]) < 1e-3 and abs(lon - locator_coords[1]) < 1e-3:
                        return locator_coords, f"QRA {locator}"
                return (lat, lon), "forward latitude/longitude"

        if locator and locator_coords is not None:
            return locator_coords, f"QRA {locator}"

        node_prefs = node_presentation_defaults(self.config.node)
        pref_map = await self.store.list_user_prefs(self.config.node.node_call)
        for key in _CONFIG_AUTH_NODE_FIELDS:
            pref_map.pop(key, None)
        node_prefs.update(pref_map)
        node_locator = str(node_prefs.get("node_locator", self.config.node.node_locator)).strip().upper()
        if node_locator:
            coords = self._locator_to_coords(node_locator)
            if coords is not None:
                return coords, f"node grid square {node_locator}"
        return None

    async def _coords_context_for_target(self, call: str, target: str | None = None) -> tuple[tuple[float, float], str] | None:
        wanted = (target or call).strip().upper()
        if not wanted or wanted == call.upper():
            return await self._coords_context_for(call.upper())
        prefs = await self._load_prefs_for_call(wanted)
        locator = (prefs.get("qra") or "").strip().upper()
        if not locator:
            reg = await self.store.get_user_registry(wanted)
            locator = str(reg["qra"] or "").strip().upper() if reg else ""
        locator_coords = self._locator_to_coords(locator) if locator else None
        if locator and locator_coords is not None:
            return locator_coords, f"QRA {locator}"
        ent = self._geo_lookup(wanted)
        if ent is not None:
            return (float(ent.lat), float(ent.lon)), str(ent.name)
        return await self._coords_context_for(call.upper())

    async def _coords_for(self, call: str) -> tuple[float, float] | None:
        info = await self._coords_context_for(call)
        if info is None:
            return None
        return info[0]

    def _locator_to_coords(self, locator: str) -> tuple[float, float] | None:
        return locator_to_coords(locator)

    def _format_deg_min(self, value: float, positive: str, negative: str) -> str:
        sign = positive if value >= 0 else negative
        abs_value = abs(value)
        degrees = int(abs_value)
        minutes = int(round((abs_value - degrees) * 60.0))
        if minutes >= 60:
            degrees += 1
            minutes = 0
        return f"{degrees:02d} {minutes:02d} {sign}"

    def _bearing_distance(self, lat1: float, lon1: float, lat2: float, lon2: float) -> tuple[float, float, float]:
        lat1r = math.radians(lat1)
        lon1r = math.radians(lon1)
        lat2r = math.radians(lat2)
        lon2r = math.radians(lon2)
        dlon = lon2r - lon1r
        y = math.sin(dlon) * math.cos(lat2r)
        x = math.cos(lat1r) * math.sin(lat2r) - math.sin(lat1r) * math.cos(lat2r) * math.cos(dlon)
        bearing = (math.degrees(math.atan2(y, x)) + 360.0) % 360.0
        y_rev = math.sin(-dlon) * math.cos(lat1r)
        x_rev = math.cos(lat2r) * math.sin(lat1r) - math.sin(lat2r) * math.cos(lat1r) * math.cos(-dlon)
        reverse = (math.degrees(math.atan2(y_rev, x_rev)) + 360.0) % 360.0
        a = (
            math.sin((lat2r - lat1r) / 2.0) ** 2
            + math.cos(lat1r) * math.cos(lat2r) * math.sin((dlon) / 2.0) ** 2
        )
        c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
        distance_km = 6371.0 * c
        return bearing, reverse, distance_km

    def _signal_report_for_muf(self, freq_mhz: float, muf_mhz: float, zen: float, zen_samples: tuple[float, ...] | None = None) -> str:
        return signal_report_for_muf(freq_mhz, muf_mhz, zen, zen_samples)

    def _effective_muf_for_zenith(self, muf_mhz: float, zen: float) -> float:
        return effective_muf_for_zenith(muf_mhz, zen)

    def _format_hours_minutes(self, hours: float) -> str:
        total_minutes = int(round(max(0.0, float(hours)) * 60.0))
        h, m = divmod(total_minutes, 60)
        if h and m:
            return f"{h}h {m:02d}m"
        if h:
            return f"{h}h"
        return f"{m}m"

    def _dataset_summary(self, status: dict[str, object]) -> str:
        state = str(status.get("status", "") or "unknown")
        version = str(status.get("version", "") or "").strip()
        date = str(status.get("version_date", "") or "").strip()
        note = str(status.get("note", "") or "").strip()
        path = str(status.get("path", "") or "").strip()
        parts = [state]
        if version:
            parts.append(version)
        elif date:
            parts.append(date)
        if path:
            parts.append(path)
        elif note:
            parts.append(note)
        return " | ".join(parts)

    async def _sync_locator_defaults(self, call: str, locator: str, *, overwrite_coords: bool = False) -> None:
        loc = extract_locator(locator)
        if not loc:
            return
        coords = locator_to_coords(loc)
        if coords is None:
            return
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.upsert_user_registry(call, now, qra=loc)
        if overwrite_coords:
            await self.store.set_user_pref(call, "forward_lat", f"{coords[0]:.4f}", now)
            await self.store.set_user_pref(call, "forward_lon", f"{coords[1]:.4f}", now)
            return
        cur_lat = await self.store.get_user_pref(call, "forward_lat")
        cur_lon = await self.store.get_user_pref(call, "forward_lon")
        if not str(cur_lat or "").strip() and not str(cur_lon or "").strip():
            await self.store.set_user_pref(call, "forward_lat", f"{coords[0]:.4f}", now)
            await self.store.set_user_pref(call, "forward_lon", f"{coords[1]:.4f}", now)

    def _solar_hour(self, now: datetime, lon: float) -> float:
        return (now.hour + now.minute / 60.0 + now.second / 3600.0 + lon / 15.0) % 24.0

    def _solar_declination(self, now: datetime) -> float:
        day_utc = datetime(now.year, now.month, now.day, 12, 0, 0, tzinfo=timezone.utc)
        julian_day = (day_utc.timestamp() / 86400.0) + 2440587.5
        days = julian_day - 2451545.0
        mean_anomaly = math.radians((357.529 + 0.98560028 * days) % 360.0)
        ecliptic_longitude = math.radians(
            (280.459 + 0.98564736 * days + 1.915 * math.sin(mean_anomaly) + 0.020 * math.sin(2.0 * mean_anomaly)) % 360.0
        )
        return math.asin(math.sin(math.radians(23.439)) * math.sin(ecliptic_longitude))

    def _solar_events_utc(self, now: datetime, lat: float, lon: float) -> tuple[str, str]:
        declination = self._solar_declination(now)
        lat_r = math.radians(lat)
        cos_h = (
            math.cos(math.radians(90.833)) - math.sin(lat_r) * math.sin(declination)
        ) / max(1e-9, (math.cos(lat_r) * math.cos(declination)))
        if cos_h < -1.0:
            return "Midnight Sun", "-"
        if cos_h > 1.0:
            return "Polar Night", "-"
        hour_angle = math.degrees(math.acos(cos_h)) / 15.0
        solar_noon = 12.0 - lon / 15.0

        def _fmt(hours: float) -> str:
            total_minutes = (round(hours * 60.0) % 1440 + 1440) % 1440
            hh = total_minutes // 60
            mm = total_minutes % 60
            return f"{hh:02d}:{mm:02d} UTC"

        return _fmt(solar_noon - hour_angle), _fmt(solar_noon + hour_angle)

    def _solar_zenith_angle(self, now: datetime, lat: float, lon: float) -> float:
        declination = self._solar_declination(now)
        lat_r = math.radians(lat)
        hour_angle = math.radians((self._solar_hour(now, lon) - 12.0) * 15.0)
        altitude = math.asin(
            max(
                -1.0,
                min(
                    1.0,
                    math.sin(lat_r) * math.sin(declination)
                    + math.cos(lat_r) * math.cos(declination) * math.cos(hour_angle),
                ),
            )
        )
        return max(0.0, min(180.0, 90.0 - math.degrees(altitude)))

    def _julian_day(self, when: datetime) -> float:
        return when.astimezone(timezone.utc).timestamp() / 86400.0 + 2440587.5

    def _moon_ra_dec_distance(self, when: datetime) -> tuple[float, float, float]:
        days = self._julian_day(when) - 2451543.5
        node = math.radians((125.1228 - 0.0529538083 * days) % 360.0)
        inclination = math.radians(5.1454)
        perigee = math.radians((318.0634 + 0.1643573223 * days) % 360.0)
        mean_anomaly_deg = (115.3654 + 13.0649929509 * days) % 360.0
        mean_anomaly = math.radians(mean_anomaly_deg)
        eccentricity = 0.0549
        eccentric_anomaly = math.radians(
            mean_anomaly_deg
            + math.degrees(eccentricity * math.sin(mean_anomaly) * (1.0 + eccentricity * math.cos(mean_anomaly)))
        )
        semi_major = 60.2666
        xv = semi_major * (math.cos(eccentric_anomaly) - eccentricity)
        yv = semi_major * math.sqrt(1.0 - eccentricity * eccentricity) * math.sin(eccentric_anomaly)
        true_anomaly = math.atan2(yv, xv)
        radius = math.hypot(xv, yv)

        arg = true_anomaly + perigee
        xh = radius * (math.cos(node) * math.cos(arg) - math.sin(node) * math.sin(arg) * math.cos(inclination))
        yh = radius * (math.sin(node) * math.cos(arg) + math.cos(node) * math.sin(arg) * math.cos(inclination))
        zh = radius * (math.sin(arg) * math.sin(inclination))

        moon_lon = math.degrees(math.atan2(yh, xh)) % 360.0
        moon_lat = math.degrees(math.atan2(zh, math.hypot(xh, yh)))
        sun_perigee = (282.9404 + 4.70935e-5 * days) % 360.0
        sun_anomaly = (356.0470 + 0.9856002585 * days) % 360.0
        sun_longitude = (sun_perigee + sun_anomaly) % 360.0
        moon_longitude = (math.degrees(node + perigee) + mean_anomaly_deg) % 360.0
        elongation = math.radians((moon_longitude - sun_longitude) % 360.0)
        argument_latitude = math.radians((moon_longitude - math.degrees(node)) % 360.0)
        sun_anomaly_r = math.radians(sun_anomaly)

        moon_lon += (
            -1.274 * math.sin(mean_anomaly - 2.0 * elongation)
            + 0.658 * math.sin(2.0 * elongation)
            - 0.186 * math.sin(sun_anomaly_r)
            - 0.059 * math.sin(2.0 * mean_anomaly - 2.0 * elongation)
            - 0.057 * math.sin(mean_anomaly - 2.0 * elongation + sun_anomaly_r)
            + 0.053 * math.sin(mean_anomaly + 2.0 * elongation)
            + 0.046 * math.sin(2.0 * elongation - sun_anomaly_r)
            + 0.041 * math.sin(mean_anomaly - sun_anomaly_r)
            - 0.035 * math.sin(elongation)
            - 0.031 * math.sin(mean_anomaly + sun_anomaly_r)
            - 0.015 * math.sin(2.0 * argument_latitude - 2.0 * elongation)
            + 0.011 * math.sin(mean_anomaly - 4.0 * elongation)
        )
        moon_lat += (
            -0.173 * math.sin(argument_latitude - 2.0 * elongation)
            - 0.055 * math.sin(mean_anomaly - argument_latitude - 2.0 * elongation)
            - 0.046 * math.sin(mean_anomaly + argument_latitude - 2.0 * elongation)
            + 0.033 * math.sin(argument_latitude + 2.0 * elongation)
            + 0.017 * math.sin(2.0 * mean_anomaly + argument_latitude)
        )
        radius += -0.58 * math.cos(mean_anomaly - 2.0 * elongation) - 0.46 * math.cos(2.0 * elongation)

        moon_lon_r = math.radians(moon_lon)
        moon_lat_r = math.radians(moon_lat)
        xh = radius * math.cos(moon_lon_r) * math.cos(moon_lat_r)
        yh = radius * math.sin(moon_lon_r) * math.cos(moon_lat_r)
        zh = radius * math.sin(moon_lat_r)

        obliquity = math.radians(23.4393 - 3.563e-7 * days)
        xe = xh
        ye = yh * math.cos(obliquity) - zh * math.sin(obliquity)
        ze = yh * math.sin(obliquity) + zh * math.cos(obliquity)
        ra = math.degrees(math.atan2(ye, xe)) % 360.0
        dec = math.degrees(math.atan2(ze, math.hypot(xe, ye)))
        return ra, dec, radius * 6378.137

    def _moon_position(self, when: datetime, lat: float, lon: float) -> tuple[float, float, float]:
        ra, dec, distance_km = self._moon_ra_dec_distance(when)
        days = self._julian_day(when) - 2451545.0
        gmst_hours = (18.697374558 + 24.06570982441908 * days) % 24.0
        lst_deg = (gmst_hours * 15.0 + lon) % 360.0
        hour_angle = math.radians(((lst_deg - ra + 540.0) % 360.0) - 180.0)
        lat_r = math.radians(lat)
        dec_r = math.radians(dec)
        altitude = math.asin(
            max(
                -1.0,
                min(
                    1.0,
                    math.sin(lat_r) * math.sin(dec_r)
                    + math.cos(lat_r) * math.cos(dec_r) * math.cos(hour_angle),
                ),
            )
        )
        azimuth = math.degrees(
            math.atan2(
                -math.sin(hour_angle),
                math.tan(dec_r) * math.cos(lat_r) - math.sin(lat_r) * math.cos(hour_angle),
            )
        )
        distance_earth_radii = max(distance_km / 6378.137, 1.01)
        topocentric_altitude = math.atan2(
            math.sin(altitude) - 1.0 / distance_earth_radii,
            math.cos(altitude),
        )
        return math.degrees(topocentric_altitude), (azimuth + 360.0) % 360.0, distance_km

    @staticmethod
    def _moon_horizon_delta(position: tuple[float, float, float]) -> float:
        altitude, _azimuth, distance_km = position
        semidiameter = math.degrees(math.asin(min(1.0, 1737.4 / distance_km)))
        return altitude + 0.5667 + semidiameter

    def _moon_event(self, start: datetime, lat: float, lon: float, *, rising: bool) -> tuple[datetime, float] | None:
        step = timedelta(minutes=10)
        prev_t = start
        prev_alt = self._moon_horizon_delta(self._moon_position(prev_t, lat, lon))
        for idx in range(1, int((48 * 60) / 10) + 1):
            cur_t = start + step * idx
            cur_alt = self._moon_horizon_delta(self._moon_position(cur_t, lat, lon))
            crossed = prev_alt <= 0.0 < cur_alt if rising else prev_alt >= 0.0 > cur_alt
            if crossed:
                lo = prev_t
                hi = cur_t
                for _ in range(12):
                    mid = lo + (hi - lo) / 2
                    mid_alt = self._moon_horizon_delta(self._moon_position(mid, lat, lon))
                    if rising:
                        if mid_alt >= 0.0:
                            hi = mid
                        else:
                            lo = mid
                    else:
                        if mid_alt <= 0.0:
                            hi = mid
                        else:
                            lo = mid
                return hi, self._moon_position(hi, lat, lon)[1]
            prev_t = cur_t
            prev_alt = cur_alt
        return None

    def _path_midpoint(self, lat1: float, lon1: float, lat2: float, lon2: float) -> tuple[float, float]:
        lat1r = math.radians(lat1)
        lon1r = math.radians(lon1)
        lat2r = math.radians(lat2)
        lon2r = math.radians(lon2)
        x = math.cos(lat1r) * math.cos(lon1r) + math.cos(lat2r) * math.cos(lon2r)
        y = math.cos(lat1r) * math.sin(lon1r) + math.cos(lat2r) * math.sin(lon2r)
        z = math.sin(lat1r) + math.sin(lat2r)
        if abs(x) < 1e-9 and abs(y) < 1e-9 and abs(z) < 1e-9:
            return (lat1, lon1)
        lon = math.degrees(math.atan2(y, x))
        hyp = math.hypot(x, y)
        lat = math.degrees(math.atan2(z, hyp))
        return lat, ((lon + 540.0) % 360.0) - 180.0

    def _antipode(self, lat: float, lon: float) -> tuple[float, float]:
        return (-lat, ((lon + 180.0 + 540.0) % 360.0) - 180.0)

    async def _cmd_show_sun(self, call: str, target: str | None = None) -> str:
        info = await self._coords_context_for_target(call, target)
        if not info:
            return self._string("show.sun.unavailable", "Sun: set your grid square or forward/latlong first.") + "\r\n"
        (lat, lon), source = info
        now = datetime.now(timezone.utc)
        sh = self._solar_hour(now, lon)
        phase = "day" if 6.0 <= sh < 18.0 else "night"
        sunrise, sunset = self._solar_events_utc(now, lat, lon)
        to_sunrise = (6.0 - sh) % 24.0
        to_sunset = (18.0 - sh) % 24.0
        next_event = (
            f"sunrise in {self._format_hours_minutes(to_sunrise)}"
            if to_sunrise <= to_sunset
            else f"sunset in {self._format_hours_minutes(to_sunset)}"
        )
        lines = [
            self._string("show.sun.title", "Sun status:"),
            self._render_string("show.sun.reference", "  Reference: {source}", source=source),
            self._render_string("show.sun.latitude", "  Latitude: {lat:.4f}", lat=lat),
            self._render_string("show.sun.longitude", "  Longitude: {lon:.4f}", lon=lon),
            self._render_string("show.sun.solar_hour", "  Solar Hour: {hour:.2f}", hour=sh),
            self._render_string("show.sun.phase", "  Phase: {phase}", phase=phase),
            self._render_string("show.sun.sunrise", "  Sunrise: {value}", value=sunrise),
            self._render_string("show.sun.sunset", "  Sunset: {value}", value=sunset),
            self._render_string("show.sun.next", "  Next Event: {value}", value=next_event),
        ]
        return await self._format_console_lines(call, lines)

    async def _cmd_show_grayline(self, call: str, target: str | None = None) -> str:
        info = await self._coords_context_for_target(call, target)
        if not info:
            return self._string("show.grayline.unavailable", "Grayline: set your grid square or forward/latlong first.") + "\r\n"
        (lat, lon), source = info
        now = datetime.now(timezone.utc)
        sh = self._solar_hour(now, lon)
        # Approximate transitions at 06:00 and 18:00 local solar time.
        to_sunrise = (6.0 - sh) % 24.0
        to_sunset = (18.0 - sh) % 24.0
        if to_sunrise <= to_sunset:
            nxt = f"sunrise in {self._format_hours_minutes(to_sunrise)}"
        else:
            nxt = f"sunset in {self._format_hours_minutes(to_sunset)}"
        lines = [
            self._string("show.grayline.title", "Grayline status:"),
            self._render_string("show.grayline.reference", "  Reference: {source}", source=source),
            self._render_string("show.grayline.latitude", "  Latitude: {lat:.4f}", lat=lat),
            self._render_string("show.grayline.longitude", "  Longitude: {lon:.4f}", lon=lon),
            self._render_string("show.grayline.next", "  Next Event: {event}", event=nxt),
        ]
        return await self._format_console_lines(call, lines)

    async def _cmd_show_moon(self, call: str, target: str | None = None) -> str:
        info = await self._coords_context_for_target(call, target)
        if not info:
            return self._string("show.moon.unavailable", "Moon: set your grid square or forward/latlong first.") + "\r\n"
        (lat, lon), source = info
        now_epoch = datetime.now(timezone.utc).timestamp()
        # Reference new moon near J2000: 2000-01-06 18:14 UTC.
        synodic = 29.53058867
        age = ((now_epoch - 947182440.0) / 86400.0) % synodic
        phase = age / synodic
        illum = 0.5 * (1 - math.cos(2 * math.pi * phase))
        if age < 1.84566:
            phase_name = "new"
        elif age < 5.53699:
            phase_name = "waxing crescent"
        elif age < 9.22831:
            phase_name = "first quarter"
        elif age < 12.91963:
            phase_name = "waxing gibbous"
        elif age < 16.61096:
            phase_name = "full"
        elif age < 20.30228:
            phase_name = "waning gibbous"
        elif age < 23.99361:
            phase_name = "last quarter"
        elif age < 27.68493:
            phase_name = "waning crescent"
        else:
            phase_name = "new"
        now_dt = datetime.now(timezone.utc)
        elevation, azimuth, distance_km = self._moon_position(now_dt, lat, lon)
        moonrise = self._moon_event(now_dt, lat, lon, rising=True)
        moonset = self._moon_event(now_dt, lat, lon, rising=False)
        event_format = self._string("show.moon.event_format", "{time} UTC at {azimuth:.1f} deg")

        def _event_text(event: tuple[datetime, float] | None) -> str:
            if not event:
                return ""
            return event_format.format(
                date=event[0].strftime("%Y-%m-%d"),
                time=event[0].strftime("%H:%M"),
                azimuth=event[1],
            )

        moonrise_text = _event_text(moonrise)
        moonset_text = _event_text(moonset)
        missing_event = self._string("show.moon.event_missing", "not in next 48h")
        lines = [
            self._string("show.moon.title", "Moon status:"),
            self._render_string("show.moon.reference", "  Reference: {source}", source=source),
            self._render_string("show.moon.latitude", "  Latitude: {lat:.4f}", lat=lat),
            self._render_string("show.moon.longitude", "  Longitude: {lon:.4f}", lon=lon),
            self._render_string("show.moon.age", "  Age: {age:.2f} days", age=age),
            self._render_string("show.moon.illumination", "  Illumination: {illumination:.1f}%", illumination=illum * 100),
            self._render_string("show.moon.phase_name", "  Phase: {phase}", phase=phase_name),
            self._render_string("show.moon.elevation", "  Elevation: {elevation:.1f} deg", elevation=elevation),
            self._render_string("show.moon.azimuth", "  Azimuth: {azimuth:.1f} deg", azimuth=azimuth),
            self._render_string(
                "show.moon.distance",
                "  Distance: {distance_km:,.0f} km / {distance_miles:,.0f} mi",
                distance=distance_km,
                distance_km=distance_km,
                distance_miles=distance_km * 0.621371192237334,
            ),
            self._render_string("show.moon.moonrise", "  Moonrise: {value}", value=moonrise_text or missing_event),
            self._render_string("show.moon.moonset", "  Moonset: {value}", value=moonset_text or missing_event),
        ]
        return await self._format_console_lines(call, lines)

    async def _cmd_show_muf(self, call: str, arg: str | None = None) -> str:
        toks = [t for t in (arg or "").split() if t]
        target = ""
        limit = 20
        explicit_limit = False
        long_form = False
        for tok in toks:
            tl = tok.lower()
            if tok.isdigit():
                limit = max(1, min(int(tok), 200))
                explicit_limit = True
                continue
            if tl in {"l", "long"}:
                long_form = True
                continue
            if not target:
                target = tok.upper()
        rows = await self.store.list_bulletins("wwv", limit=max(limit, 24))
        samples: list[tuple[sqlite3.Row, int, int | None, int | None, str]] = []
        for r in rows:
            text = str(r["body"] or "")
            reading = parse_wwv_text(text)
            if reading is None:
                continue
            samples.append((r, reading.sfi, reading.a_index, reading.k_index, reading.body))
        if not samples:
            return self._string("show.muf.empty", "MUF estimate unavailable: no recent WWV SFI data has been received.") + "\r\n"
        latest = samples[0]
        latest_muf = estimate_muf3000(latest[1]) or 0.0
        if not target and toks:
            lines = [
                self._string(
                    "show.muf.long_header" if long_form else "show.muf.header",
                    "Date        Hour   SFI   A   K MUF3000 Forecast                               Logger"
                    if long_form
                    else "Date        Hour   SFI   A   K MUF3000",
                )
            ]
            for r, sfi, a_index, k_index, body in samples[:limit]:
                sender = str(r["sender"] or "")
                if not await self._text_family_passes_filters(call, "wwv", sender, body):
                    continue
                ts = datetime.fromtimestamp(int(r["epoch"]), tz=timezone.utc)
                muf = estimate_muf3000(sfi) or 0.0
                if long_form:
                    reading = parse_wwv_text(body)
                    forecast = (reading.forecast if reading is not None else body)[:39]
                    lines.append(
                        f"{ts.strftime('%-d-%b-%Y'):>11}   {ts.strftime('%H'):>2}"
                        f"{sfi:>6}{(a_index or 0):>4}{(k_index or 0):>4}{muf:>8.1f} "
                        f"{forecast:<39} <{sender}>"
                    )
                else:
                    lines.append(
                        f"{ts.strftime('%-d-%b-%Y'):>11}   {ts.strftime('%H'):>2}"
                        f"{sfi:>6}{(a_index or 0):>4}{(k_index or 0):>4}{muf:>8.1f}"
                    )
            return "\r\n".join(lines) + "\r\n"
        if not target:
            lines = [
                self._string("show.muf.title", "MUF estimate:"),
                self._render_string("show.muf.sfi", "  SFI: {value}", value=latest[1]),
                self._render_string("show.muf.estimate", "  Estimated MUF3000: {value:.1f} MHz", value=latest_muf),
            ]
            return await self._format_console_lines(call, lines)
        ent = self._geo_lookup(target)
        if ent is None:
            return self._render_string("show.muf.target_missing", "No MUF path data is available for {target}.", target=target) + "\r\n"
        info = await self._coords_context_for(call)
        using_node_coords = False
        if not info:
            node_locator = self.config.node.node_locator.strip().upper()
            node_coords = self._locator_to_coords(node_locator) if node_locator else None
            if node_coords is None:
                return self._string("show.muf.unavailable", "MUF estimate unavailable: set your grid square or forward/latlong first.") + "\r\n"
            info = (node_coords, f"node grid square {node_locator}")
            using_node_coords = True
        (lat1, lon1), source = info
        lat2 = float(ent.lat)
        lon2 = float(ent.lon)
        short_bearing, reverse_bearing, distance_km = self._bearing_distance(lat1, lon1, lat2, lon2)
        if long_form:
            distance_km = max(0.0, 40075.0 - distance_km)
            short_bearing = (short_bearing + 180.0) % 360.0
            reverse_bearing = (reverse_bearing + 180.0) % 360.0
        delay_ms = distance_km / 282.6
        from_name = self.config.node.qth if using_node_coords or source.startswith("node grid square ") else source
        sunspots = int(round(minimuf_sunspots_from_sfi(latest[1]) or estimate_sunspots_from_sfi(latest[1]) or 0))
        lines: list[str] = []
        if using_node_coords or source.startswith("node grid square "):
            lines.append(self._render_string("show.muf.using_node", "Using {node_call} Coords, consider doing a set/location or set/qra", node_call=self.config.node.node_call))
        lines.append(self._render_string("show.muf.rxsens", "RxSens: -128 dBM SFI:{sfi:4d}   R:{sunspots:4d}   Month: {month}   Day: {day}", sfi=latest[1], sunspots=sunspots, month=datetime.now(timezone.utc).month, day=datetime.now(timezone.utc).day))
        lines.append(self._render_string("show.muf.power", "Power :   26 dBW    Distance:{distance:6.0f} km    Delay:{delay:5.1f} ms", distance=distance_km, delay=delay_ms))
        lines.append(self._string("show.muf.location_header", "Location                       Lat / Long           Azim"))
        lines.append(
            self._render_string(
                "show.muf.location_row",
                "{name:<30.30} {coords:<18}    {azim:>3.0f}",
                name=from_name,
                coords=f"{self._format_deg_min(lat1, 'N', 'S')} {self._format_deg_min(lon1, 'E', 'W')}",
                azim=short_bearing,
            )
        )
        lines.append(
            self._render_string(
                "show.muf.location_row",
                "{name:<30.30} {coords:<18}    {azim:>3.0f}",
                name=str(ent.name),
                coords=f"{self._format_deg_min(lat2, 'N', 'S')} {self._format_deg_min(lon2, 'E', 'W')}",
                azim=reverse_bearing,
            )
        )
        path_mid_lat, path_mid_lon = self._path_midpoint(lat1, lon1, lat2, lon2)
        if long_form:
            path_mid_lat, path_mid_lon = self._antipode(path_mid_lat, path_mid_lon)
        freq_cols = [1.8, 3.5, 7.0, 10.1, 14.0, 18.1, 21.0, 24.9, 28.0, 50.0]
        header = self._string("show.muf.path_header", "UT LT  MUF Elev 1.8  3.5  7.0 10.1 14.0 18.1 21.0 24.9 28.0 50.0")
        lines.append(header)
        forecast_hours = max(2, min(limit if explicit_limit else 12, 24))
        current_hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        sample_hour = datetime.fromtimestamp(int(latest[0]["epoch"]), tz=timezone.utc).replace(minute=0, second=0, microsecond=0)
        now_hour = sample_hour if abs((current_hour - sample_hour).total_seconds()) > 6 * 3600 else current_hour
        for hour_offset in range(forecast_hours):
            ts = now_hour + timedelta(hours=hour_offset)
            ut = ts.hour
            local = (ut + int(lon2 / 15.0)) % 24
            muf = latest_muf
            zen = self._solar_zenith_angle(ts, path_mid_lat, path_mid_lon)
            path_zen_samples = (
                zen,
                self._solar_zenith_angle(ts, lat1, lon1),
                self._solar_zenith_angle(ts, lat2, lon2),
            )
            path_muf = minimuf35_muf(latest[1], ts, lat1, lon1, lat2, lon2)
            displayed_muf = path_muf if path_muf is not None else self._effective_muf_for_zenith(muf, zen)
            row = f"{ut:2d} {local:2d} {displayed_muf:4.1f} {90.0 - zen:4.0f}"
            if not long_form:
                for freq in freq_cols:
                    sig = self._signal_report_for_muf(freq, displayed_muf, zen, path_zen_samples)
                    row += f" {sig:>4}" if sig else "     "
            lines.append(row.rstrip())
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_show_relay(self, call: str, _arg: str | None) -> str:
        prefs = await self._load_prefs_for_call(call)
        route = prefs.get("routepc19", "off")
        cats = ("spots", "chat", "announce", "wcy", "wwv", "wx")
        lines = [
            self._render_string("show.relay.title", "Relay policy for {call}:", call=call.upper()),
            self._render_string("show.relay.route_pc19", "  Route PC19: {value}", value=route),
        ]
        for c in cats:
            key = f"relay.{c}"
            if key in prefs:
                lines.append(self._render_string("show.relay.user", "  {category}: {value} from your setting.", category=c.upper(), value=prefs[key]))
            else:
                lines.append(self._render_string("show.relay.default", "  {category}: on by default.", category=c.upper()))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_relaypeer(self, call: str, arg: str | None) -> str:
        prefs = await self._load_prefs_for_call(call)
        toks = [t.strip() for t in (arg or "").split() if t.strip()]
        if toks:
            peer = toks[0].lower()
            cats = ("spots", "chat", "announce", "wcy", "wwv", "wx")
            lines = [self._render_string("show.relaypeer.title", "Relay policy for peer {peer}:", peer=peer)]
            key_all = f"relay.peer.{peer}"
            if key_all in prefs:
                lines.append(self._render_string("show.relaypeer.all_user", "  ALL: {value} from your setting.", value=prefs[key_all]))
            else:
                lines.append(self._string("show.relaypeer.all_default", "  ALL: on by default."))
            for c in cats:
                key = f"relay.peer.{peer}.{c}"
                if key in prefs:
                    lines.append(self._render_string("show.relay.user", "  {category}: {value} from your setting.", category=c.upper(), value=prefs[key]))
                else:
                    lines.append(self._render_string("show.relay.default", "  {category}: on by default.", category=c.upper()))
            return await self._format_console_lines(call, lines)
        rows = sorted(k for k in prefs if k.startswith("relay.peer."))
        if not rows:
            return self._string("show.relaypeer.empty", "No per-peer relay overrides.") + "\r\n"
        lines = [self._render_string("show.relaypeer.list", "Per-peer relay overrides ({count}):", count=len(rows))]
        for key in rows:
            lines.append(self._render_string("show.list.key_value_row", "  {key}: {value}", key=key, value=prefs[key]))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_ingestpeer(self, call: str, arg: str | None) -> str:
        prefs = await self._load_prefs_for_call(call)
        toks = [t.strip() for t in (arg or "").split() if t.strip()]
        if toks:
            peer = toks[0].lower()
            cats = ("spots", "rbn", "chat", "announce", "wcy", "wwv", "wx")
            lines = [self._render_string("show.ingestpeer.title", "Ingest policy for peer {peer}:", peer=peer)]
            key_all = f"ingest.peer.{peer}"
            if key_all in prefs:
                lines.append(self._render_string("show.ingestpeer.all_user", "  ALL: {value} from your setting.", value=prefs[key_all]))
            else:
                lines.append(self._string("show.ingestpeer.all_default", "  ALL: on by default."))
            for c in cats:
                key = f"ingest.peer.{peer}.{c}"
                if key in prefs:
                    lines.append(self._render_string("show.relay.user", "  {category}: {value} from your setting.", category=c.upper(), value=prefs[key]))
                else:
                    lines.append(self._render_string("show.relay.default", "  {category}: on by default.", category=c.upper()))
            return await self._format_console_lines(call, lines)
        rows = sorted(k for k in prefs if k.startswith("ingest.peer."))
        if not rows:
            return self._string("show.ingestpeer.empty", "No per-peer ingest overrides.") + "\r\n"
        lines = [self._render_string("show.ingestpeer.list", "Per-peer ingest overrides ({count}):", count=len(rows))]
        for key in rows:
            lines.append(self._render_string("show.list.key_value_row", "  {key}: {value}", key=key, value=prefs[key]))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_policy(self, call: str, _arg: str | None) -> str:
        prefs = await self._load_prefs_for_call(call)
        relay_cats = ("spots", "chat", "announce", "wcy", "wwv", "wx")
        ingest_cats = ("spots", "rbn", "chat", "announce", "wcy", "wwv", "wx")
        lines = [self._render_string("show.policy.title", "Policy for {call}:", call=call.upper())]
        route_pc19 = prefs.get("routepc19", "off")
        lines.append(self._render_string("show.policy.route_pc19", "  Route PC19: {value}", value=route_pc19))
        lines.append(self._string("show.policy.relay", "  Relay:"))
        for c in relay_cats:
            k = f"relay.{c}"
            if k in prefs:
                lines.append(self._render_string("show.policy.user", "    {category}: {value} from your setting.", category=c.upper(), value=prefs[k]))
            else:
                lines.append(self._render_string("show.policy.default", "    {category}: on by default.", category=c.upper()))
        lines.append(self._string("show.policy.ingest", "  Ingest:"))
        for c in ingest_cats:
            lines.append(self._render_string("show.policy.peer_default", "    {category}: on unless a peer override says otherwise.", category=c.upper()))
        rpeers = sorted(k for k in prefs if k.startswith("relay.peer."))
        ipeers = sorted(k for k in prefs if k.startswith("ingest.peer."))
        lines.append(self._render_string("show.policy.relay_peer_overrides", "  Relay Peer Overrides: {count}", count=len(rpeers)))
        lines.append(self._render_string("show.policy.ingest_peer_overrides", "  Ingest Peer Overrides: {count}", count=len(ipeers)))
        for k in rpeers[:20]:
            lines.append(self._render_string("show.policy.nested_override_row", "    {key}: {value}", key=k, value=prefs[k]))
        if len(rpeers) > 20:
            lines.append(self._render_string("show.policy.more", "    ... ({count} more)", count=len(rpeers) - 20))
        for k in ipeers[:20]:
            lines.append(self._render_string("show.policy.nested_override_row", "    {key}: {value}", key=k, value=prefs[k]))
        if len(ipeers) > 20:
            lines.append(self._render_string("show.policy.more", "    ... ({count} more)", count=len(ipeers) - 20))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_route(self, _call: str, _arg: str | None) -> str:
        if not self._link_stats_fn:
            return self._string("show.route.unavailable", "Route table unavailable (node-link not attached).") + "\r\n"
        raw_stats = await self._link_stats_fn()
        desired_rows = await self._link_desired_peers_fn() if self._link_desired_peers_fn else []
        stats: dict[str, dict[str, Any]] = {}
        display_names: dict[str, str] = {}
        for raw_name, raw_row in raw_stats.items():
            name = str(raw_name or "").strip()
            if not name:
                continue
            key = name.lower()
            stats[key] = raw_row
            display_names.setdefault(key, name)
        desired: dict[str, dict[str, Any]] = {}
        for raw_row in desired_rows:
            name = str(raw_row.get("peer", "") or "").strip()
            if not name:
                continue
            key = name.lower()
            desired[key] = raw_row
            display_names[key] = name
        names = sorted(set(stats) | set(desired))
        if not names:
            return self._string("show.route.empty", "No routes.") + "\r\n"
        node_proto = await self._node_proto_map()
        lines = [self._string("show.route.title", "Route/Peer table:")]
        for key in names:
            st = stats.get(key, {})
            row = desired.get(key, {})
            name = display_names.get(key, key)
            last_pc = st.get("last_pc_type") or "-"
            reasons_raw = st.get("policy_reasons") if isinstance(st, dict) else None
            reasons = reasons_raw if isinstance(reasons_raw, dict) else {}
            reason_txt = ""
            if reasons:
                top = sorted(reasons.items(), key=lambda kv: int(kv[1]), reverse=True)[:3]
                reason_txt = "  Reasons: " + ", ".join(f"{k} {int(v)}" for k, v in top)
            _, proto_txt, _ = self._proto_state_for_peer(node_proto, name)
            retry_txt = ""
            if row:
                retry_count = int(row.get("retry_count", 0) or 0)
                next_retry = int(row.get("next_retry_epoch", 0) or 0)
                pending_mail = int(row.get("pending_mail", 0) or 0)
                route_issues = int(row.get("route_issues", 0) or 0)
                next_txt = self._fmt_epoch_short(next_retry) if next_retry > 0 else "ready"
                retry_txt = f"  Reconnect: {'on' if bool(row.get('reconnect_enabled', False)) else 'off'}  Retry Count: {retry_count}  Next Retry: {next_txt}  Pending Mail: {pending_mail}"
                if route_issues > 0:
                    retry_txt += f"  Route Issues: {route_issues}"
                last_error = str(row.get("last_error", "") or "").strip()
                if last_error:
                    retry_txt += f"  Last Error: {last_error}"
            lines.append(self._render_string(
                "show.route.line",
                "{peer:<24} profile {profile:<10} inbound {inbound}  RX {rx:>6}  TX {tx:>6}  Last {last}{reasons}{proto}{retry}",
                peer=name,
                profile=st.get("profile", row.get("profile", "dxspider")),
                inbound=int(bool(st.get("inbound", False))),
                rx=int(st.get("parsed_frames", 0)),
                tx=int(st.get("sent_frames", 0)),
                last=last_pc,
                reasons=reason_txt,
                proto=proto_txt,
                retry=retry_txt,
            ))
        return await self._format_console_lines(_call, lines)

    async def _node_proto_map(self) -> dict[str, str]:
        prefs = await self.store.list_user_prefs(self.config.node.node_call)
        uvars = await self.store.list_user_vars(self.config.node.node_call)
        merged = dict(prefs)
        merged.update(uvars)
        return merged

    def _proto_threshold_spec(self) -> dict[str, tuple[int, int, int]]:
        return {
            "stale_mins": (1, 24 * 60, 30),
            "flap_score": (1, 999, 3),
            "flap_window_secs": (5, 86400, 300),
        }

    def _proto_peer_tag(self, peer_name: str) -> str:
        return re.sub(r"[^a-z0-9_.-]", "_", (peer_name or "").lower())

    def _proto_alert_ack_epoch(self, node_cfg: dict[str, str], peer_name: str) -> int:
        ptag = self._proto_peer_tag(peer_name)
        raw = node_cfg.get(f"proto.peer.{ptag}.alert_ack_epoch", "")
        try:
            return int(raw)
        except ValueError:
            return 0

    def _proto_thresholds(self, node_cfg: dict[str, str]) -> tuple[int, int]:
        spec = self._proto_threshold_spec()
        stale_mins = spec["stale_mins"][2]
        flap_score = spec["flap_score"][2]
        try:
            lo, hi, _d = spec["stale_mins"]
            stale_mins = max(lo, min(hi, int(node_cfg.get("proto.threshold.stale_mins", str(stale_mins)))))
        except ValueError:
            stale_mins = spec["stale_mins"][2]
        try:
            lo, hi, _d = spec["flap_score"]
            flap_score = max(lo, min(hi, int(node_cfg.get("proto.threshold.flap_score", str(flap_score)))))
        except ValueError:
            flap_score = spec["flap_score"][2]
        return stale_mins, flap_score

    async def _cmd_show_protoconfig(self, _call: str, _arg: str | None) -> str:
        cfg = await self._node_proto_map()
        spec = self._proto_threshold_spec()
        lines = [self._render_string("show.protoconfig.title", "Protocol thresholds for {node_call}:", node_call=self.config.node.node_call)]
        for k in ("stale_mins", "flap_score", "flap_window_secs"):
            pref_key = f"proto.threshold.{k}"
            if pref_key in cfg:
                v = cfg[pref_key]
                lines.append(self._render_string("show.protoconfig.node", "  {key}: {value} (node)", key=k, value=v))
            else:
                lines.append(self._render_string("show.protoconfig.default", "  {key}: {value} (default)", key=k, value=spec[k][2]))
        return await self._format_console_lines(_call, lines)

    async def _cmd_set_protothreshold(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "set/protothreshold")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        if not toks:
            return self._string("set.protothreshold_usage", "Usage: set/protothreshold <stale_mins|flap_score|flap_window_secs> <value>") + "\r\n"
        key = ""
        value_txt = ""
        if "=" in toks[0]:
            key, value_txt = toks[0].split("=", 1)
            if len(toks) > 1:
                value_txt = value_txt + " " + " ".join(toks[1:])
        elif len(toks) >= 2:
            key = toks[0]
            value_txt = toks[1]
        else:
            return self._string("set.protothreshold_usage", "Usage: set/protothreshold <stale_mins|flap_score|flap_window_secs> <value>") + "\r\n"
        spec = self._proto_threshold_spec()
        key = key.strip().lower()
        if key.startswith("proto.threshold."):
            key = key[len("proto.threshold.") :]
        key = key.replace("-", "_")
        if key not in spec:
            kn = self._normalize_cmd_token(key)
            km = [k for k in spec if self._normalize_cmd_token(k) == kn]
            if len(km) == 1:
                key = km[0]
        if key not in spec:
            return self._string("set.protothreshold_usage", "Usage: set/protothreshold <stale_mins|flap_score|flap_window_secs> <value>") + "\r\n"
        try:
            n = int(value_txt.strip())
        except ValueError:
            return self._string("set.protothreshold_usage", "Usage: set/protothreshold <stale_mins|flap_score|flap_window_secs> <value>") + "\r\n"
        lo, hi, _d = spec[key]
        n = max(lo, min(hi, n))
        now = int(datetime.now(timezone.utc).timestamp())
        pref_key = f"proto.threshold.{key}"
        await self.store.set_user_pref(self.config.node.node_call, pref_key, str(n), now)
        label = key.replace("_", " ")
        return self._render_string("set.protothreshold_set", "Protocol threshold {label} set to {value}.", label=label, value=n) + "\r\n"

    async def _cmd_unset_protothreshold(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "unset/protothreshold")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        spec = self._proto_threshold_spec()
        if not toks:
            return self._string("unset.protothreshold_usage", "Usage: unset/protothreshold <stale_mins|flap_score|flap_window_secs|all|a|*>") + "\r\n"
        key = toks[0].strip().lower()
        if self._is_all_token(key):
            removed = 0
            for k in spec:
                removed += await self.store.delete_user_pref(self.config.node.node_call, f"proto.threshold.{k}")
            return self._render_string("unset.protothreshold_all", "All protocol threshold overrides cleared ({removed} removed).", removed=removed) + "\r\n"
        if key.startswith("proto.threshold."):
            key = key[len("proto.threshold.") :]
        key = key.replace("-", "_")
        if key not in spec:
            kn = self._normalize_cmd_token(key)
            km = [k for k in spec if self._normalize_cmd_token(k) == kn]
            if len(km) == 1:
                key = km[0]
        if key not in spec:
            return self._string("unset.protothreshold_usage", "Usage: unset/protothreshold <stale_mins|flap_score|flap_window_secs|all|a|*>") + "\r\n"
        removed = await self.store.delete_user_pref(self.config.node.node_call, f"proto.threshold.{key}")
        if removed:
            return self._render_string("unset.protothreshold_one", "Protocol threshold {label} restored to default.", label=key.replace("_", " ")) + "\r\n"
        return self._render_string("unset.protothreshold_already", "Protocol threshold {label} was already using the default.", label=key.replace("_", " ")) + "\r\n"

    async def _cmd_set_protoack(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "set/protoack")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        peer = ""
        all_peers = False
        for t in toks:
            tl = t.lower()
            if self._is_all_token(tl):
                all_peers = True
            elif not peer:
                peer = t
            else:
                return self._string("set.protoack_usage", "Usage: set/protoack <peer> | all|a|*") + "\r\n"
        if not peer and not all_peers:
            return self._string("set.protoack_requires", "set/protoack requires <peer> or all|a|*") + "\r\n"
        node_cfg = await self._node_proto_map()
        known: set[str] = set()
        for k in node_cfg:
            if k.startswith("proto.peer."):
                p = k[len("proto.peer.") :].split(".", 1)[0]
                if p:
                    known.add(p)
        if self._link_stats_fn:
            stats = await self._link_stats_fn()
            known.update(self._proto_peer_tag(p) for p in stats)
        targets = sorted(known) if all_peers else [self._proto_peer_tag(peer)]
        now = int(datetime.now(timezone.utc).timestamp())
        changed = 0
        for p in targets:
            await self.store.set_user_pref(
                self.config.node.node_call, f"proto.peer.{p}.alert_ack_epoch", str(now), now
            )
            changed += 1
        if all_peers:
            return self._render_string("set.protoack_all", "Protocol alerts acknowledged for {count} peer(s).", count=changed) + "\r\n"
        return self._render_string("set.protoack_one", "Protocol alerts acknowledged for {peer}.", peer=peer) + "\r\n"

    async def _cmd_unset_protoack(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "unset/protoack")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        peer = ""
        all_peers = False
        for t in toks:
            tl = t.lower()
            if self._is_all_token(tl):
                all_peers = True
            elif not peer:
                peer = t
            else:
                return self._string("unset.protoack_usage", "Usage: unset/protoack <peer> | all|a|*") + "\r\n"
        if not peer and not all_peers:
            return self._string("unset.protoack_requires", "unset/protoack requires <peer> or all|a|*") + "\r\n"
        node_cfg = await self._node_proto_map()
        targets: set[str] = set()
        if all_peers:
            for k in node_cfg:
                if k.startswith("proto.peer.") and k.endswith(".alert_ack_epoch"):
                    p = k[len("proto.peer.") : -len(".alert_ack_epoch")]
                    if p:
                        targets.add(p)
        else:
            targets.add(self._proto_peer_tag(peer))
        removed = 0
        for p in sorted(targets):
            removed += await self.store.delete_user_pref(
                self.config.node.node_call, f"proto.peer.{p}.alert_ack_epoch"
            )
        if all_peers:
            return self._render_string("unset.protoack_all", "Cleared protocol alert acknowledgements for {count} peer(s).", count=removed) + "\r\n"
        if removed:
            return self._render_string("unset.protoack_one", "Protocol alert acknowledgement cleared for {peer}.", peer=peer) + "\r\n"
        return self._render_string("unset.protoack_missing", "No protocol alert acknowledgement was set for {peer}.", peer=peer) + "\r\n"

    def _proto_state_for_peer(self, node_cfg: dict[str, str], peer_name: str) -> tuple[dict[str, str], str, str]:
        ptag = re.sub(r"[^a-z0-9_.-]", "_", peer_name.lower())
        pfx = f"proto.peer.{ptag}."
        state = {
            "pc18_software": node_cfg.get(pfx + "pc18.software", ""),
            "pc18_proto": node_cfg.get(pfx + "pc18.proto", ""),
            "pc18_family": node_cfg.get(pfx + "pc18.family", ""),
            "pc18_summary": node_cfg.get(pfx + "pc18.summary", ""),
            "pc24_call": node_cfg.get(pfx + "pc24.call", ""),
            "pc24_flag": node_cfg.get(pfx + "pc24.flag", ""),
            "pc50_call": node_cfg.get(pfx + "pc50.call", ""),
            "pc50_count": node_cfg.get(pfx + "pc50.count", ""),
            "pc51_to": node_cfg.get(pfx + "pc51.to", ""),
            "pc51_from": node_cfg.get(pfx + "pc51.from", ""),
            "pc51_value": node_cfg.get(pfx + "pc51.value", ""),
            "last_epoch": node_cfg.get(pfx + "last_epoch", ""),
            "change_count": node_cfg.get(pfx + "change_count", ""),
            "flap_score": node_cfg.get(pfx + "flap_score", ""),
            "last_change_epoch": node_cfg.get(pfx + "last_change_epoch", ""),
            "history": node_cfg.get(pfx + "history", "[]"),
        }
        proto_bits: list[str] = []
        if state["pc18_summary"]:
            proto_bits.append(self._render_string("show.proto.bit_pc18", "PC18 {summary}", summary=state['pc18_summary']))
        if state["pc24_call"] or state["pc24_flag"]:
            proto_bits.append(self._render_string("show.proto.bit_pc24", "PC24 {call} / {flag}", call=state['pc24_call'], flag=state['pc24_flag']))
        if state["pc50_call"] or state["pc50_count"]:
            proto_bits.append(self._render_string("show.proto.bit_pc50", "PC50 {call} / {count}", call=state['pc50_call'], count=state['pc50_count']))
        if state["pc51_to"] or state["pc51_from"] or state["pc51_value"]:
            proto_bits.append(self._render_string("show.proto.bit_pc51", "PC51 {to_call} from {from_call} value {value}", to_call=state['pc51_to'], from_call=state['pc51_from'], value=state['pc51_value']))
        proto_txt = f"  Protocol: {'; '.join(proto_bits)}" if proto_bits else ""
        health = "unknown"
        if proto_bits:
            health = "ok"
            if state["pc51_value"] and state["pc51_value"] in {"0", "off", "down", "fail"}:
                health = "degraded"
            if state["pc50_count"]:
                try:
                    if int(state["pc50_count"]) <= 0:
                        health = "degraded"
                except ValueError:
                    health = "degraded"
            try:
                _stale_mins_unused, flap_threshold = self._proto_thresholds(node_cfg)
                flap_window_secs = 300
                try:
                    flap_window_secs = max(5, int(str(node_cfg.get("proto.threshold.flap_window_secs", "300"))))
                except ValueError:
                    flap_window_secs = 300
                last_change_epoch = int(state["last_change_epoch"] or "0") if str(state["last_change_epoch"]).isdigit() else 0
                flap_active = last_change_epoch > 0 and (int(time.time()) - last_change_epoch) <= flap_window_secs
                if flap_active and int(state["flap_score"] or "0") >= flap_threshold:
                    health = "flapping"
            except ValueError:
                health = "degraded"
        return state, proto_txt, health

    def _parse_proto_history(self, raw: str) -> list[dict[str, object]]:
        try:
            obj = json.loads(raw or "[]")
        except Exception:
            return []
        if not isinstance(obj, list):
            return []
        out: list[dict[str, object]] = []
        for it in obj:
            if not isinstance(it, dict):
                continue
            try:
                epoch = int(it.get("epoch", 0))
            except Exception:
                epoch = 0
            key = str(it.get("key", "")).strip()
            fr = str(it.get("from", ""))
            to = str(it.get("to", ""))
            if not key:
                continue
            out.append({"epoch": epoch, "key": key, "from": fr, "to": to})
        return out

    def _collect_proto_events(
        self, node_cfg: dict[str, str], peer_filter: str = "", limit: int = 50
    ) -> list[dict[str, object]]:
        rows: list[dict[str, object]] = []
        flt = peer_filter.lower().strip()
        for k, raw in node_cfg.items():
            if not (k.startswith("proto.peer.") and k.endswith(".history")):
                continue
            ptag = k[len("proto.peer.") : -len(".history")]
            if flt and flt not in ptag.lower():
                continue
            for ev in self._parse_proto_history(raw):
                rows.append(
                    {
                        "peer": ptag,
                        "epoch": int(ev.get("epoch", 0) or 0),
                        "key": str(ev.get("key", "")),
                        "from": str(ev.get("from", "")),
                        "to": str(ev.get("to", "")),
                    }
                )
        rows.sort(key=lambda r: int(r.get("epoch", 0)), reverse=True)
        return rows[: max(1, min(limit, 200))]

    async def _cmd_show_proto(self, _call: str, arg: str | None) -> str:
        if not self._link_stats_fn:
            return self._string("show.proto.unavailable", "Protocol table unavailable (node-link not attached).") + "\r\n"
        stats = await self._link_stats_fn()
        if not stats:
            return self._string("show.proto.empty", "No protocol peer data.") + "\r\n"
        node_proto = await self._node_proto_map()
        toks = [t for t in (arg or "").split() if t]
        peer_filter = ""
        stale_mins_default, _flap_threshold = self._proto_thresholds(node_proto)
        stale_secs = stale_mins_default * 60
        with_history = False
        history_limit = 5
        i = 0
        while i < len(toks):
            t = toks[i].lower()
            if t in {"--stale-mins", "--stale", "stale"}:
                if i + 1 >= len(toks):
                    return self._string("show.proto.usage", "Usage: show/proto [peer] [--stale-mins <minutes>] [--history] [--history-limit <n>]") + "\r\n"
                try:
                    mins = int(toks[i + 1])
                except ValueError:
                    return self._string("show.proto.usage", "Usage: show/proto [peer] [--stale-mins <minutes>] [--history] [--history-limit <n>]") + "\r\n"
                stale_secs = max(0, mins * 60)
                i += 2
                continue
            if t in {"--history", "history", "-h"}:
                with_history = True
                i += 1
                continue
            if t in {"--history-limit", "--hlimit", "hlimit"}:
                if i + 1 >= len(toks):
                    return self._string("show.proto.usage", "Usage: show/proto [peer] [--stale-mins <minutes>] [--history] [--history-limit <n>]") + "\r\n"
                try:
                    history_limit = max(1, min(50, int(toks[i + 1])))
                except ValueError:
                    return self._string("show.proto.usage", "Usage: show/proto [peer] [--stale-mins <minutes>] [--history] [--history-limit <n>]") + "\r\n"
                i += 2
                continue
            if not peer_filter:
                peer_filter = t
                i += 1
                continue
            return self._string("show.proto.usage", "Usage: show/proto [peer] [--stale-mins <minutes>] [--history] [--history-limit <n>]") + "\r\n"
        lines = [self._string("show.proto.title", "Protocol peer state:")]
        found = 0
        now = int(datetime.now(timezone.utc).timestamp())
        for name in sorted(stats):
            if peer_filter and peer_filter not in name.lower():
                continue
            st = stats[name]
            state, _, health = self._proto_state_for_peer(node_proto, name)
            if not any(state[k] for k in ("pc24_call", "pc24_flag", "pc50_call", "pc50_count", "pc51_to", "pc51_from", "pc51_value")):
                continue
            found += 1
            last_epoch = int(state["last_epoch"]) if state["last_epoch"].isdigit() else 0
            last_seen = self._fmt_epoch_short(last_epoch) if last_epoch > 0 else "-"
            age_mins = ((now - last_epoch) // 60) if last_epoch > 0 else -1
            stale = (last_epoch <= 0) or ((now - last_epoch) > stale_secs)
            health_txt = "stale" if stale else health
            change_count = int(state["change_count"]) if state["change_count"].isdigit() else 0
            flap_score = int(state["flap_score"]) if state["flap_score"].isdigit() else 0
            last_chg = int(state["last_change_epoch"]) if state["last_change_epoch"].isdigit() else 0
            last_chg_txt = self._fmt_epoch_short(last_chg) if last_chg > 0 else "-"
            lines.append(self._render_string(
                "show.proto.peer",
                "{peer:<24} health {health:<8} profile {profile:<10} last {last} age minutes {age} changes {changes} flap score {flap} last change {last_change}",
                peer=name,
                health=health_txt,
                profile=st.get("profile", "dxspider"),
                last=last_seen,
                age=age_mins if age_mins >= 0 else "-",
                changes=change_count,
                flap=flap_score,
                last_change=last_chg_txt,
            ))
            lines.append(self._render_string("show.proto.pc24", "  PC24  Call: {call}  Flag: {flag}", call=state["pc24_call"] or "-", flag=state["pc24_flag"] or "-"))
            lines.append(self._render_string("show.proto.pc50", "  PC50  Call: {call}  Nodes: {count}", call=state["pc50_call"] or "-", count=state["pc50_count"] or "-"))
            lines.append(self._render_string("show.proto.pc51", "  PC51  To: {to}  From: {from_call}  Value: {value}", to=state["pc51_to"] or "-", from_call=state["pc51_from"] or "-", value=state["pc51_value"] or "-"))
            if with_history:
                hist = self._parse_proto_history(state.get("history", "[]"))
                if not hist:
                    lines.append(self._string("show.proto.history_none", "  History: none."))
                else:
                    lines.append(self._string("show.proto.history_title", "  History:"))
                    for ev in hist[-history_limit:]:
                        ep = int(ev.get("epoch", 0) or 0)
                        ttxt = self._fmt_epoch_short(ep) if ep > 0 else "-"
                        lines.append(self._render_string(
                            "show.proto.history_line",
                            "    {when} {field} {from_call} -> {to}",
                            when=ttxt,
                            field=ev.get("key", ""),
                            from_call=ev.get("from", ""),
                            to=ev.get("to", ""),
                        ))
        if found == 0:
            if peer_filter:
                return self._render_string("show.proto.filter_empty", "No protocol peer data for filter '{peer_filter}'", peer_filter=peer_filter) + "\r\n"
            return self._string("show.proto.empty", "No protocol peer data.") + "\r\n"
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_protoevents(self, _call: str, arg: str | None) -> str:
        node_cfg = await self._node_proto_map()
        toks = [t for t in (arg or "").split() if t]
        peer_filter = ""
        key_filter = ""
        since_mins = 0
        limit = 20
        i = 0
        while i < len(toks):
            t = toks[i]
            tl = t.lower()
            if tl in {"--key", "key"}:
                if i + 1 >= len(toks):
                    return self._string("show.protoevents.usage", "Usage: show/protoevents [peer] [limit] [--key <field>] [--since <minutes>]") + "\r\n"
                key_filter = toks[i + 1].strip().lower()
                i += 2
                continue
            if tl in {"--since", "since"}:
                if i + 1 >= len(toks):
                    return self._string("show.protoevents.usage", "Usage: show/protoevents [peer] [limit] [--key <field>] [--since <minutes>]") + "\r\n"
                try:
                    since_mins = max(0, int(toks[i + 1]))
                except ValueError:
                    return self._string("show.protoevents.usage", "Usage: show/protoevents [peer] [limit] [--key <field>] [--since <minutes>]") + "\r\n"
                i += 2
                continue
            if t.isdigit():
                limit = max(1, min(200, int(t)))
                i += 1
                continue
            if not peer_filter:
                peer_filter = t
                i += 1
                continue
            return self._string("show.protoevents.usage", "Usage: show/protoevents [peer] [limit] [--key <field>] [--since <minutes>]") + "\r\n"
        rows = self._collect_proto_events(node_cfg, peer_filter=peer_filter, limit=limit)
        if key_filter:
            rows = [r for r in rows if key_filter in str(r.get("key", "")).lower()]
        if since_mins > 0:
            cutoff = int(datetime.now(timezone.utc).timestamp()) - since_mins * 60
            rows = [r for r in rows if int(r.get("epoch", 0) or 0) >= cutoff]
        if not rows:
            if peer_filter:
                return self._render_string("show.protoevents.filter_empty", "No proto history events for filter '{peer_filter}'", peer_filter=peer_filter) + "\r\n"
            return self._string("show.protoevents.empty", "No protocol history events.") + "\r\n"
        lines = [self._render_string("show.protoevents.title", "Protocol history events ({count}):", count=len(rows))]
        for r in rows:
            ep = int(r.get("epoch", 0) or 0)
            ttxt = self._fmt_epoch_short(ep) if ep > 0 else "-"
            lines.append(self._render_string("show.protoevents.line", "{when} {peer}  {field}  {from_call} -> {to}", when=ttxt, peer=r.get("peer", ""), field=r.get("key", ""), from_call=r.get("from", ""), to=r.get("to", "")))
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_protoalerts(self, _call: str, arg: str | None) -> str:
        if not self._link_stats_fn:
            return self._string("show.protoalerts.unavailable", "No protocol alerts (node-link not attached).") + "\r\n"
        stats = await self._link_stats_fn()
        if not stats:
            return self._string("show.protoalerts.empty", "No protocol alerts.") + "\r\n"
        node_cfg = await self._node_proto_map()
        stale_mins_default, _ = self._proto_thresholds(node_cfg)
        stale_mins = stale_mins_default
        peer_filter = ""
        include_acked = False
        toks = [t for t in (arg or "").split() if t]
        i = 0
        while i < len(toks):
            tl = toks[i].lower()
            if tl in {"--all", "all", "a", "*", "--include-acked", "acked", "+a"}:
                include_acked = True
                i += 1
                continue
            if tl in {"--stale-mins", "--stale", "stale"}:
                if i + 1 >= len(toks):
                    return self._string("show.protoalerts.usage", "Usage: show/protoalerts [peer] [--stale-mins <minutes>]") + "\r\n"
                try:
                    stale_mins = max(1, min(24 * 60, int(toks[i + 1])))
                except ValueError:
                    return self._string("show.protoalerts.usage", "Usage: show/protoalerts [peer] [--stale-mins <minutes>]") + "\r\n"
                i += 2
                continue
            if not peer_filter:
                peer_filter = toks[i]
                i += 1
                continue
            return self._string("show.protoalerts.usage", "Usage: show/protoalerts [peer] [--stale-mins <minutes>]") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        out: list[str] = []
        for peer in sorted(stats):
            if peer_filter and peer_filter.lower() not in peer.lower():
                continue
            st = stats[peer]
            state, _proto_txt, health = self._proto_state_for_peer(node_cfg, peer)
            has_state = any(
                state[k] for k in ("pc24_call", "pc24_flag", "pc50_call", "pc50_count", "pc51_to", "pc51_from", "pc51_value")
            )
            if not has_state:
                continue
            last_epoch = int(state["last_epoch"]) if state["last_epoch"].isdigit() else 0
            if last_epoch <= 0 or now - last_epoch > stale_mins * 60:
                health = "stale"
            ack_epoch = self._proto_alert_ack_epoch(node_cfg, peer)
            suppressed = ack_epoch > 0 and last_epoch > 0 and ack_epoch >= last_epoch
            if suppressed and not include_acked:
                continue
            if suppressed:
                health = "acked"
            if health not in {"degraded", "flapping", "stale", "acked"}:
                continue
            age = ((now - last_epoch) // 60) if last_epoch > 0 else -1
            last_seen = self._fmt_epoch_short(last_epoch) if last_epoch > 0 else "-"
            flap = int(state["flap_score"]) if state["flap_score"].isdigit() else 0
            reasons: list[str] = []
            if health == "degraded":
                if state["pc51_value"] and state["pc51_value"] in {"0", "off", "down", "fail"}:
                    reasons.append("pc51_value")
                if state["pc50_count"]:
                    try:
                        if int(state["pc50_count"]) <= 0:
                            reasons.append("pc50_count")
                    except ValueError:
                        reasons.append("pc50_count")
            if health == "flapping":
                reasons.append(self._render_string("show.protoalerts.reason_flap", "flap score {score}", score=flap))
            if health == "stale":
                reasons.append(self._render_string("show.protoalerts.reason_age", "age {age} minutes", age=age if age >= 0 else '-'))
            if health == "acked":
                reasons.append(self._render_string("show.protoalerts.reason_acked", "acknowledged at {when}", when=self._fmt_epoch_short(ack_epoch)))
            rs = ",".join(reasons) if reasons else "-"
            out.append(
                f"{peer:<24} health {health:<8} profile {st.get('profile','dxspider'):<10} last {last_seen} age minutes {age if age >= 0 else '-'} reasons {rs}"
            )
        if not out:
            if peer_filter:
                return self._render_string("show.protoalerts.filter_empty", "No proto alerts for filter '{peer_filter}'", peer_filter=peer_filter) + "\r\n"
            return self._string("show.protoalerts.empty", "No protocol alerts.") + "\r\n"
        return await self._format_console_lines(_call, [self._string("show.protoalerts.title", "Protocol alerts:")] + out)

    async def _cmd_show_protoacks(self, _call: str, arg: str | None) -> str:
        node_cfg = await self._node_proto_map()
        peer_filter = (arg or "").strip().lower()
        now = int(datetime.now(timezone.utc).timestamp())
        lines: list[str] = []
        for k, v in sorted(node_cfg.items()):
            if not (k.startswith("proto.peer.") and k.endswith(".alert_ack_epoch")):
                continue
            ptag = k[len("proto.peer.") : -len(".alert_ack_epoch")]
            if peer_filter and peer_filter not in ptag.lower():
                continue
            try:
                ack_epoch = int(v)
            except ValueError:
                continue
            if ack_epoch <= 0:
                continue
            last_raw = node_cfg.get(f"proto.peer.{ptag}.last_epoch", "0")
            try:
                last_epoch = int(last_raw)
            except ValueError:
                last_epoch = 0
            suppressed = ack_epoch >= last_epoch and last_epoch > 0
            age_min = (now - ack_epoch) // 60 if ack_epoch > 0 else -1
            lines.append(self._render_string(
                "show.protoacks.line",
                "{peer:<24} acknowledged {ack} age minutes {age_min} last peer update {last} suppressed {suppressed}",
                peer=ptag,
                ack=self._fmt_epoch_short(ack_epoch),
                age_min=age_min if age_min >= 0 else "-",
                last=self._fmt_epoch_short(last_epoch) if last_epoch > 0 else "-",
                suppressed=1 if suppressed else 0,
            ))
        if not lines:
            if peer_filter:
                return self._render_string("show.protoacks.filter_empty", "No protocol alert acknowledgements for filter '{peer_filter}'", peer_filter=peer_filter) + "\r\n"
            return self._string("show.protoacks.empty", "No protocol alert acknowledgements.") + "\r\n"
        return await self._format_console_lines(_call, [self._string("show.protoacks.title", "Protocol alert acknowledgements:")] + lines)

    async def _cmd_clear_protohistory(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "clear/protohistory")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        allow_all = False
        peer = ""
        for t in toks:
            tl = t.lower()
            if self._is_all_token(tl):
                allow_all = True
            elif not peer:
                peer = t
            else:
                return self._string("clear.protohistory_usage", "Usage: clear/protohistory <peer> | all|a|*") + "\r\n"
        if not peer and not allow_all:
            return self._string("clear.protohistory_requires", "clear/protohistory requires <peer> or all|a|*") + "\r\n"
        prefs = await self.store.list_user_prefs(self.config.node.node_call)
        pfilter = peer.lower()
        pfilter_s = re.sub(r"[^a-z0-9_.-]", "_", pfilter)
        if peer:
            keys = []
            for k in prefs:
                if not k.startswith("proto.peer."):
                    continue
                if not (
                    k.endswith(".history")
                    or ".change." in k
                    or k.endswith(".change_count")
                    or k.endswith(".flap_score")
                    or k.endswith(".last_change_epoch")
                ):
                    continue
                ptag = k[len("proto.peer.") :].split(".", 1)[0]
                if pfilter in ptag or pfilter_s in ptag:
                    keys.append(k)
        else:
            keys = [
                k
                for k in prefs
                if k.startswith("proto.peer.")
                and (
                    k.endswith(".history")
                    or ".change." in k
                    or k.endswith(".change_count")
                    or k.endswith(".flap_score")
                    or k.endswith(".last_change_epoch")
                )
            ]
        removed = 0
        for k in keys:
            removed += await self.store.delete_user_pref(self.config.node.node_call, k)
        if peer:
            noun = "entry" if removed == 1 else "entries"
            return self._render_string("clear.protohistory_peer", "Cleared {count} protocol history {noun} for {peer}.", count=removed, noun=noun, peer=peer) + "\r\n"
        noun = "entry" if removed == 1 else "entries"
        return self._render_string("clear.protohistory_all", "Cleared {count} protocol history {noun}.", count=removed, noun=noun) + "\r\n"

    async def _cmd_show_policydrop(self, _call: str, _arg: str | None) -> str:
        if not self._link_stats_fn:
            return self._string("show.policydrop.unavailable", "Policy drop table unavailable (node-link not attached)") + "\r\n"
        toks = [t for t in (_arg or "").split() if t]
        do_reset = False
        allow_all = False
        rest: list[str] = []
        for t in toks:
            tl = t.lower()
            if tl in {"--reset", "reset"}:
                do_reset = True
            elif self._is_all_token(tl):
                allow_all = True
            else:
                rest.append(t)
        peer_filter_raw = rest[0] if rest else ""
        peer_filter = peer_filter_raw.lower()
        if do_reset:
            denied = await self._require_privilege(_call, 2, "show/policydrop --reset")
            if denied:
                return denied
            if not self._link_clear_policy_fn:
                return self._string("show.policydrop.reset_unavailable", "Policy drop reset unavailable (node-link not attached)") + "\r\n"
            if not peer_filter_raw and not allow_all:
                return self._string("show.policydrop.reset_requires", "show/policydrop --reset requires <peer> or all|a|*") + "\r\n"
            cleared = await self._link_clear_policy_fn(peer_filter_raw or None)
            if peer_filter_raw:
                return self._render_string("show.policydrop.reset_filtered", "Policy drop counters reset for {count} peer(s) matching {peer_filter}.", count=cleared, peer_filter=peer_filter_raw) + "\r\n"
            return self._render_string("show.policydrop.reset", "Policy drop counters reset for {count} peer(s).", count=cleared) + "\r\n"
        stats = await self._link_stats_fn()
        if not stats:
            return self._string("show.policydrop.empty", "No policy drop data") + "\r\n"
        lines = [self._string("show.policydrop.title", "Policy drop reasons:")]
        found = 0
        for name in sorted(stats):
            if peer_filter and peer_filter not in name.lower():
                continue
            st = stats[name]
            total = int(st.get("policy_dropped", 0))
            reasons_raw = st.get("policy_reasons") if isinstance(st, dict) else None
            reasons = reasons_raw if isinstance(reasons_raw, dict) else {}
            if total <= 0 and not reasons:
                continue
            found += 1
            lines.append(self._render_string("show.policydrop.peer", "{peer}: total {total}", peer=name, total=total))
            if reasons:
                for k, v in sorted(reasons.items(), key=lambda kv: (-int(kv[1]), kv[0])):
                    lines.append(self._render_string("show.policydrop.reason", "  {name}: {count}", name=k, count=int(v)))
            else:
                lines.append(self._string("show.policydrop.no_breakdown", "  (no reason breakdown)"))
        if found == 0:
            if peer_filter:
                return self._render_string("show.policydrop.filter_empty", "No policy drop data for peer filter '{peer_filter}'", peer_filter=peer_filter) + "\r\n"
            return self._string("show.policydrop.empty", "No policy drop data") + "\r\n"
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_show_hops(self, _call: str, _arg: str | None) -> str:
        if not self._link_stats_fn:
            return self._string("show.hops.empty", "No hop data") + "\r\n"
        stats = await self._link_stats_fn()
        if not stats:
            return self._string("show.hops.empty", "No hop data") + "\r\n"
        lines = [self._render_string("show.hops.title", "Hop metrics ({count}):", count=len(stats))]
        for name in sorted(stats):
            parsed = int(stats[name].get("parsed_frames", 0))
            sent = int(stats[name].get("sent_frames", 0))
            policy = int(stats[name].get("policy_dropped", 0))
            hop = max(1, min(99, parsed // 100 + 1))
            lines.append(self._render_string("show.hops.row", "{name:<24} hop metric {hop:>2}  RX {parsed:>6}  TX {sent:>6}  policy drops {policy:>4}", name=name, hop=hop, parsed=parsed, sent=sent, policy=policy))
        return await self._format_console_lines(_call, lines)

    async def _cmd_show_files(self, _call: str, _arg: str | None) -> str:
        lines = [
            "Storage layout:",
            f"  Database: {self.config.store.sqlite_path}",
            "  Bulletins: sqlite",
            "  User Preferences: sqlite",
            "  Runtime Logs: in-memory",
            "  Filters: sqlite + cache",
        ]
        return await self._format_console_lines(_call, lines)

    async def _event_report(self, call: str, category: str, limit: int) -> str:
        lines = []
        rows = sorted(await self.store.list_bulletins(category, limit=limit), key=lambda r: (int(r["epoch"]), int(r["id"])), reverse=True)
        if category == "wcy":
            table: list[str] = []
            for r in rows:
                sender = str(r["sender"] or "")
                body = str(r["body"] or "")
                reading = parse_wcy_text(body)
                if reading is None:
                    continue
                ts = datetime.fromtimestamp(int(r["epoch"]), tz=timezone.utc)
                table.append(
                    f"{ts.strftime('%-d-%b-%Y'):>11}   {ts.strftime('%H'):>2}"
                    f"{reading.sfi:>6}{reading.a_index:>4}{reading.k_index:>4}{reading.expk:>6}"
                    f"{reading.sunspots:>4} {reading.sun_activity[:5]:<5} {reading.geomagnetic_field[:5]:<5}"
                    f"{reading.aurora[:8]:>8} <{sender}>"
                )
            if table:
                return (
                    self._string("show.wcy.header", "Date        Hour   SFI   A   K Exp.K   R SA    GMF   Aurora   Logger")
                    + "\r\n"
                    + "\r\n".join(table)
                    + "\r\n"
                )
            fallback = sorted(await self.store.list_bulletins("wwv", limit=limit), key=lambda r: (int(r["epoch"]), int(r["id"])), reverse=True)
            derived_rows: list[str] = []
            for r in fallback:
                sender = str(r["sender"] or "")
                body = str(r["body"] or "")
                reading = parse_wwv_text(body)
                if reading is None:
                    continue
                derived = derive_wcy_from_wwv(reading)
                ts = datetime.fromtimestamp(int(r["epoch"]), tz=timezone.utc)
                derived_rows.append(
                    f"{ts.strftime('%-d-%b-%Y'):>11}   {ts.strftime('%H'):>2}"
                    f"{derived.sfi:>6}{derived.a_index:>4}{derived.k_index:>4}{derived.expk:>6}"
                    f"{derived.sunspots:>4} {derived.sun_activity[:5]:<5} {derived.geomagnetic_field[:5]:<5}"
                    f"{derived.aurora[:8]:>8} <{sender}>"
                )
            if derived_rows:
                return (
                    self._string("show.wcy.header", "Date        Hour   SFI   A   K Exp.K   R SA    GMF   Aurora   Logger")
                    + "\r\n"
                    + self._string("show.wcy.derived_note", "Derived from WWV feed: no recent WCY bulletins have been received.")
                    + "\r\n"
                    + "\r\n".join(derived_rows)
                    + "\r\n"
                )
        if category == "wwv":
            table = []
            for r in rows:
                sender = str(r["sender"] or "")
                body = str(r["body"] or "")
                reading = parse_wwv_text(body)
                if reading is None:
                    continue
                ts = datetime.fromtimestamp(int(r["epoch"]), tz=timezone.utc)
                table.append(
                    f"{ts.strftime('%-d-%b-%Y'):>11}   {ts.strftime('%H'):>2}"
                    f"{reading.sfi:>6}{reading.a_index:>4}{reading.k_index:>4} "
                    f"{reading.forecast[:39]:<39} <{sender}>"
                )
            if table:
                return (
                    self._string("show.wwv.header", "Date        Hour   SFI   A   K Forecast                               Logger")
                    + "\r\n"
                    + "\r\n".join(table)
                    + "\r\n"
                )
        for r in rows:
            sender = str(r["sender"] or "")
            body = str(r["body"] or "")
            if category == "announce":
                if not await self._text_family_passes_filters(call, category, sender, body):
                    continue
            ts = datetime.fromtimestamp(int(r["epoch"]), tz=timezone.utc).strftime("%-d-%b-%Y %H%MZ")
            scope = str(r["scope"] or "").strip().upper()
            prefix = f"[{scope}] " if scope and scope != "LOCAL" else ""
            lines.append(self._render_string("bulletin.row", "{timestamp} {prefix}{sender}: {body}", timestamp=ts, prefix=prefix, sender=sender, body=body))

        if not lines:
            mem_rows = [e for e in self._events if e.category == category][-limit:]
            for e in mem_rows:
                ts = datetime.fromtimestamp(e.epoch, tz=timezone.utc).strftime("%-d-%b-%Y %H%MZ")
                lines.append(self._render_string("event.row", "{timestamp} {text}", timestamp=ts, text=e.text))

        if not lines:
            return self._render_string(f"show.{category}.empty", f"No {category.upper()} entries", category=category.upper()) + "\r\n"
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_show_announce(self, _call: str, arg: str | None) -> str:
        explicit = bool(arg and arg.split()[0].isdigit())
        limit = 20
        if explicit:
            limit = max(1, min(int(arg.split()[0]), 200))
        else:
            page = await self._page_size_for(_call)
            if page > 0:
                limit = min(limit, page)
        return await self._event_report(_call, "announce", limit)

    async def _cmd_show_chat(self, _call: str, arg: str | None) -> str:
        explicit = bool(arg and arg.split()[0].isdigit())
        limit = 20
        if explicit:
            limit = max(1, min(int(arg.split()[0]), 200))
        else:
            page = await self._page_size_for(_call)
            if page > 0:
                limit = min(limit, page)
        return await self._event_report(_call, "chat", limit)

    async def _cmd_show_wcy(self, _call: str, arg: str | None) -> str:
        explicit = bool(arg and arg.split()[0].isdigit())
        limit = 20
        if explicit:
            limit = max(1, min(int(arg.split()[0]), 200))
        else:
            page = await self._page_size_for(_call)
            if page > 0:
                limit = min(limit, page)
        return await self._event_report(_call, "wcy", limit)

    async def _cmd_show_wwv(self, _call: str, arg: str | None) -> str:
        explicit = bool(arg and arg.split()[0].isdigit())
        limit = 20
        if explicit:
            limit = max(1, min(int(arg.split()[0]), 200))
        else:
            page = await self._page_size_for(_call)
            if page > 0:
                limit = min(limit, page)
        return "\r\n" + await self._event_report(_call, "wwv", limit)

    async def _cmd_show_wx(self, _call: str, arg: str | None) -> str:
        explicit = bool(arg and arg.split()[0].isdigit())
        limit = 20
        if explicit:
            limit = max(1, min(int(arg.split()[0]), 200))
        else:
            page = await self._page_size_for(_call)
            if page > 0:
                limit = min(limit, page)
        return await self._event_report(_call, "wx", limit)

    async def _cmd_show_log(self, _call: str, arg: str | None) -> str:
        explicit = False
        limit = 20
        category: str | None = None
        if arg:
            toks = [t.strip().lower() for t in arg.split() if t.strip()]
            if toks:
                if toks[0].isdigit():
                    explicit = True
                    limit = max(1, min(int(toks[0]), 200))
                else:
                    category = toks[0]
                    if len(toks) > 1 and toks[1].isdigit():
                        explicit = True
                        limit = max(1, min(int(toks[1]), 200))
        if not explicit:
            page = await self._page_size_for(_call)
            if page > 0:
                # The page limit applies to the total visible lines, including the title.
                limit = min(limit, max(1, page - 1))
        categories = {category} if category else None
        title = "Recent log events"
        if category:
            title += f" ({category})"
        return self._format_event_rows(limit, categories=categories, title=title)

    async def _cmd_sysop_audit(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/audit")
        if denied:
            return denied
        limit = 20
        category: str | None = None
        toks = [t.strip().lower() for t in (arg or "").split() if t.strip()]
        if toks:
            if toks[0].isdigit():
                limit = max(1, min(int(toks[0]), 200))
                if len(toks) > 1:
                    category = toks[1]
            else:
                category = toks[0]
                if len(toks) > 1 and toks[1].isdigit():
                    limit = max(1, min(int(toks[1]), 200))
        allowed = {"sysop", "control", "db", "config", "connect", "disconnect", "forward", "pc", "user"}
        if category and category not in allowed:
            return self._string("sysop.audit_usage", "Usage: sysop/audit [<category>] [<limit>]") + "\r\n"
        categories = {category} if category else allowed
        title = self._string("sysop.audit_title", "System Operator Audit")
        if category:
            title += self._render_string("sysop.audit_title_suffix", " ({category})", category=category)
        return self._format_event_rows(limit, categories=categories, title=title)

    async def _cmd_show_deny_list(self, _call: str, arg: str | None, kind: str) -> str:
        explicit = bool(arg and arg.split()[0].isdigit())
        limit = 200
        if explicit:
            limit = max(1, min(int(arg.split()[0]), 500))
        else:
            page = await self._page_size_for(_call)
            if page > 0:
                limit = min(limit, page)
        rows = await self.store.list_deny_rules(kind)
        if not rows:
            return self._render_string("show.deny.empty", "No {kind} rules are stored.", kind=kind) + "\r\n"
        lines = [self._render_string("show.deny.title", "{kind} rules ({count}):", kind=kind, count=len(rows))]
        for i, p in enumerate(rows[:limit], start=1):
            lines.append(self._render_string("show.list.indexed_row", "{index:>3} {value}", index=i, value=p))
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_show_buddy(self, call: str, arg: str | None) -> str:
        target = call.upper()
        if arg and arg.strip():
            target = arg.split()[0].upper()
        explicit = bool(arg and arg.strip())
        rows = await self.store.list_buddies(target)
        if not rows:
            return self._render_string("show.buddy.empty", "No buddy entries for {target}.", target=target) + "\r\n"
        if not explicit:
            page = await self._page_size_for(call)
            if page > 0:
                rows = rows[:page]
        lines = [self._render_string("show.buddy.title", "Buddy list for {target} ({count}):", target=target, count=len(rows))]
        for i, b in enumerate(rows, start=1):
            lines.append(self._render_string("show.list.indexed_row", "{index:>3} {value}", index=i, value=b))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_usdb(self, call: str, arg: str | None) -> str:
        target = call.upper()
        if arg and arg.strip():
            tok = arg.split()[0].upper()
            if is_valid_call(tok):
                target = tok
        rows = await self.store.list_usdb_entries(target)
        if not rows:
            return self._render_string("show.usdb.empty", "USDB has no entries stored locally for {target}.", target=target) + "\r\n"
        items = list(rows.items())
        if not arg:
            page = await self._page_size_for(call)
            if page > 0:
                items = items[:page]
        lines = [self._render_string("show.usdb.title", "USDB entries for {target} ({count}):", target=target, count=len(items))]
        for k, v in items:
            lines.append(self._render_string("show.list.key_value_row", "  {key}: {value}", key=k, value=v))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_station(self, call: str, arg: str | None) -> str:
        target = call.upper()
        if arg and arg.strip():
            tok = arg.split()[0].upper()
            if is_valid_call(tok):
                target = tok

        vars_map = dict(self._session_vars(target))
        pref_map = await self._load_prefs_for_call(target)
        vars_map.update(pref_map)
        reg = await self.store.get_user_registry(target)
        usdb = await self.store.list_usdb_entries(target)
        uvars = await self.store.list_user_vars(target)

        lines = [self._render_string("show.station.title", "Station profile for {target}:", target=target)]
        field_map = {
            "name": str(reg["display_name"]) if reg else vars_map.get("name", ""),
            "address": str(reg["address"]) if reg else vars_map.get("address", ""),
            "qth": str(reg["qth"]) if reg else vars_map.get("qth", ""),
            "qra": str(reg["qra"]) if reg else vars_map.get("qra", ""),
            "email": str(reg["email"]) if reg else vars_map.get("email", ""),
            "location": vars_map.get("location", ""),
            "usstate": vars_map.get("usstate", ""),
            "homebbs": vars_map.get("homebbs", ""),
            "homenode": vars_map.get("homenode", "") or (str(reg["home_node"]) if reg else ""),
            "node": vars_map.get("node", ""),
            "privilege": str(reg["privilege"]) if reg else vars_map.get("privilege", ""),
        }
        labels = {
            "name": "Name",
            "address": "Address",
            "qth": "Location (QTH)",
            "qra": "Grid Square (QRA)",
            "email": "Email",
            "location": "Location Detail",
            "usstate": "US State",
            "homebbs": "Home BBS",
            "homenode": "Home Node",
            "node": "Node",
            "privilege": "Privilege",
        }
        for key in ("name", "address", "qth", "qra", "email", "location", "usstate", "homebbs", "homenode", "node", "privilege"):
            val = str(field_map.get(key) or "").strip()
            if val:
                lines.append(self._render_string(f"show.station.{key}", f"  {labels[key]}: {{value}}", value=val))
        for k, v in usdb.items():
            lines.append(self._render_string("show.station.usdb", "  USDB {key}: {value}", key=k, value=v))
        for k, v in sorted(uvars.items()):
            if k.startswith("uservar."):
                lines.append(self._render_string("show.station.uservar", "  {key}: {value}", key=k, value=v))
        if len(lines) == 1:
            lines.append(self._string("show.station.empty", "  No station profile details are stored."))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_var(self, call: str, arg: str | None) -> str:
        target = call.upper()
        key: str | None = None
        toks = [t for t in (arg or "").split() if t]
        if toks:
            if len(toks) >= 2 and is_valid_call(toks[0].upper()):
                target = toks[0].upper()
                key = toks[1].lower()
            elif is_valid_call(toks[0].upper()):
                target = toks[0].upper()
            else:
                key = toks[0].lower()

        rows = await self.store.list_user_vars(target)
        if key:
            if key in rows:
                return self._render_string("show.var.item", "Variable {key} for {target}: {value}", key=key, target=target, value=rows[key]) + "\r\n"
            return self._render_string("show.var.item_empty", "Variable {key} is not set for {target}.", key=key, target=target) + "\r\n"
        if not rows:
            return self._render_string("show.var.empty", "No variables stored for {target}.", target=target) + "\r\n"
        items = list(rows.items())
        if not arg:
            page = await self._page_size_for(call)
            if page > 0:
                items = items[:page]
        lines = [self._render_string("show.var.title", "Variables for {target} ({count}):", target=target, count=len(items))]
        for k, v in items:
            lines.append(self._render_string("show.list.key_value_row", "  {key}: {value}", key=k, value=v))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_registered(self, _call: str, arg: str | None) -> str:
        sess = self._find_session(_call)
        sess_login = (sess.vars.get("logininfo", "off") if sess else "off").lower() in {"1", "on", "yes", "true"}
        pref_login = (await self._get_pref(_call, "logininfo") or "off").lower() in {"1", "on", "yes", "true"}
        show_logininfo = sess_login or pref_login
        toks = [t for t in (arg or "").split() if t]
        if toks:
            target = toks[0].upper()
            if not is_valid_call(target):
                return self._string("show.registered.usage", "Usage: show/registered [<call>]") + "\r\n"
            row = await self.store.get_user_registry(target)
            if not row:
                return self._render_string("show.registered.item_empty", "No registered user record was found for {target}.", target=target) + "\r\n"
            prefs = await self._load_prefs_for_call(target)
            uvars = await self.store.list_user_vars(target)
            blocked = False
            for candidate in {target, normalize_call(target)}:
                raw_block = await self.store.get_user_pref(candidate, "blocked_login")
                if raw_block is not None and self._is_on_value(str(raw_block)):
                    blocked = True
                    break
            lines = [
                self._render_string("show.registered.title", "Registered user {call}", call=row["call"]),
                self._render_string("show.registered.name", "  Name: {value}", value=row["display_name"] or "not set"),
                self._render_string("show.registered.address", "  Address: {value}", value=row["address"] or "not set"),
                self._render_string("show.registered.qth", "  Location (QTH): {value}", value=row["qth"] or "not set"),
                self._render_string("show.registered.qra", "  Grid Square (QRA): {value}", value=row["qra"] or "not set"),
                self._render_string("show.registered.email", "  Email: {value}", value=row["email"] or "not set"),
                self._render_string("show.registered.location", "  Location Detail: {value}", value=prefs.get("location", "") or "not set"),
                self._render_string("show.registered.usstate", "  US State: {value}", value=prefs.get("usstate", "") or "not set"),
                self._render_string(
                    "show.registered.privilege",
                    "  Privilege: {value}",
                    value=row["privilege"] or self._string("show.registered.privilege_unset", "non-authenticated"),
                ),
                self._render_string("show.registered.homebbs", "  Home BBS: {value}", value=prefs.get("homebbs", "") or "not set"),
                self._render_string("show.registered.homenode", "  Home Node: {value}", value=prefs.get("homenode", "") or row["home_node"] or "not set"),
                self._render_string("show.registered.node", "  Node: {value}", value=prefs.get("node", "") or "not set"),
                self._render_string("show.registered.family", "  Node Family: {value}", value=prefs.get("node_family", "") or "user login"),
                self._render_string("show.registered.access", "  Login Access: {value}", value="blocked" if blocked else "allowed"),
            ]
            for k, v in sorted(uvars.items()):
                if k.startswith("uservar."):
                    lines.append(self._render_string("show.registered.uservar", "  {key}: {value}", key=k, value=v))
            if show_logininfo:
                last_login = self._fmt_epoch_short(int(row["last_login_epoch"] or 0))
                last_peer = normalize_recorded_path(str(row["last_login_peer"] or "")) or "none recorded"
                lines.append(self._render_string("show.registered.last_login", "  Last Login: {value}", value=last_login))
                lines.append(self._render_string("show.registered.last_peer", "  Last Peer: {value}", value=last_peer))
            return await self._format_console_lines(_call, lines)
        rows = await self.store.list_user_registry(limit=500)
        if not rows:
            return self._string("show.registered.empty", "No registered users were found.") + "\r\n"
        if not arg:
            page = await self._page_size_for(_call)
            if page > 0:
                rows = rows[:page]
        header = "Callsign   Privilege  Home Node   Name"
        if show_logininfo:
            header = f"{header:<61} Last Login"
        lines = [self._render_string("show.registered.title", "Registered users ({count}):", count=len(rows)), header]
        for r in rows:
            name = str(r["display_name"] or "")
            privilege = str(r["privilege"] or "user")
            home_node = str(r["home_node"] or "")[:10]
            line = f"{r['call']:<10} {privilege:<10} {home_node:<10} {name}"
            if show_logininfo:
                line = f"{line[:61]:<61} {self._fmt_epoch_short(int(r['last_login_epoch'] or 0))}"
            lines.append(line[:80])
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_register(self, call: str, arg: str | None) -> str:
        if await self._node_family_for_login(call):
            return self._string("registration.cluster_not_applicable", "Cluster peer accounts do not use user self-registration.") + "\r\n"
        if not is_valid_registration_call(call):
            return self._render_string("registration.invalid_call", "Invalid callsign for self-registration: {call}.", call=call) + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        reg = await self.store.get_user_registry(call)
        if reg is None:
            await self.store.upsert_user_registry(call, now)
            reg = await self.store.get_user_registry(call)
        req = await self.store.get_registration_request(call)
        status = str(req["status"] or "").strip().lower() if req is not None else ""
        if status == "approved":
            state, verified_epoch, _remaining = await registration_state(self.store, call)
            if state == "verified" and verified_epoch > 0:
                return self._render_string("registration.already_approved", "{call} is already registered and approved.", call=call) + "\r\n"
            code_arg = str(arg or "").strip()
            if code_arg.lower().startswith("verify "):
                code_arg = code_arg.split(None, 1)[1].strip()
            if code_arg:
                return await self._verify_approved_registration(call, code_arg)
            return self._render_string(
                "registration.approved_verification_pending",
                "{call} is approved but email verification is still pending. Run REGISTER to enter the code sent to your email.",
                call=call,
            ) + "\r\n"
        code_arg = str(arg or "").strip()
        if code_arg.lower().startswith("verify "):
            code_arg = code_arg.split(None, 1)[1].strip()

        if status == "pending" and code_arg:
            verify_out = await self._verify_approved_registration(call, code_arg)
            if "Email address verified" not in verify_out:
                return verify_out
            req = await self.store.get_registration_request(call)
            if req is not None:
                await self.store.upsert_registration_request(
                    call,
                    now,
                    display_name=str(req["display_name"] or ""),
                    home_node=str(req["home_node"] or ""),
                    qth=str(req["qth"] or ""),
                    qra=str(req["qra"] or ""),
                    email=str(req["email"] or ""),
                    note=str(req["note"] or ""),
                    source=str(req["source"] or "telnet"),
                    email_verified=True,
                    status="pending",
                )
            return verify_out
        if status == "pending" and str(arg or "").strip().lower() not in {"resubmit", "submit", "again"}:
            return self._render_string("registration.already_pending", "Registration request for {call} is already pending sysop review.", call=call) + "\r\n"

        password_set = bool(str(await self.store.get_user_pref(call, "password") or "").strip())
        checklist = await self._registration_checklist_block(call, password_set=password_set, node_family="")
        if checklist:
            return (
                checklist
                + self._string("registration.command_after_checklist", "When those items are complete, run REGISTER again to submit the request.")
                + "\r\n"
            )
        if reg is None:
            return self._render_string("registration.no_profile", "No registration profile exists for {call}.", call=call) + "\r\n"
        email = str(reg["email"] or "").strip()
        _state, verified_epoch, _remaining = await registration_state(self.store, call)
        email_verified = verified_epoch > 0
        if not email_verified and self._smtp.enabled():
            if code_arg:
                verify_out = await self._verify_approved_registration(call, code_arg)
                if "Email address verified" not in verify_out:
                    return verify_out
                email_verified = True
            else:
                try:
                    _challenge_id, sent = await self._ensure_registration_verification_challenge(call)
                except Exception as exc:
                    return self._render_string("registration.verify_delivery_error", "Email verification could not start: {error}", error=str(exc)) + "\r\n"
                sent_line = (
                    self._string("registration.verify_sent", "A verification code has been sent to your registered email address.")
                    if sent
                    else self._string("registration.verify_existing", "An active verification code is already pending for your registered email address.")
                )
                return (
                    sent_line
                    + "\r\n"
                    + self._string("registration.verify_before_submit", "Enter REGISTER <code> to verify your email address and submit the sysop review request.")
                    + "\r\n"
                )
        await self._submit_registration_request(
            call=call,
            display_name=str(reg["display_name"] or "").strip()[:80],
            home_node=str(reg["home_node"] or await self.store.get_user_pref(call, "homenode") or "").strip().upper()[:16],
            qth=str(reg["qth"] or "").strip()[:80],
            qra=str(reg["qra"] or "").strip().upper()[:16],
            email=email,
            note=str(arg or "").strip()[:160],
            source="telnet",
            email_verified=email_verified,
        )
        self._log_event("user", f"{call} register request email_verified={int(email_verified)}")
        submitted = self._render_string("registration.command_submitted", "Registration request submitted for {call}. Watch your email for updates.", call=call)
        if self._smtp.enabled():
            return submitted + "\r\n"
        return submitted + "\r\n" + self._string("registration.command_no_email", "Email delivery is not configured, so a sysop must review it locally.") + "\r\n"

    async def _sysop_access_matrix_lines(self, target: str) -> list[str]:
        channels = self._access_channels()
        caps = self._access_capabilities()
        login_marks = [
            ("T" if await self._access_allowed(target, "telnet", "login") else "-"),
            ("W" if await self._access_allowed(target, "web", "login") else "-"),
        ]
        post_labels: list[str] = []
        for capability, short in (
            ("spots", "DX"),
            ("chat", "CH"),
            ("announce", "AN"),
            ("wx", "WX"),
            ("wcy", "WCY"),
            ("wwv", "WWV"),
        ):
            enabled = False
            for ch in channels:
                if await self._access_allowed(target, ch, capability):
                    enabled = True
                    break
            if enabled:
                post_labels.append(short)
        post_summary = " ".join(post_labels) if post_labels else "-"
        lines = [
            f"Access for {target}",
            f"Login channels: {' '.join(login_marks)}",
            f"Posting: {post_summary}",
            f"{'':<10}{channels[0]:>8}{channels[1]:>6}",
        ]
        for capability in caps:
            states = ["on" if await self._access_allowed(target, ch, capability) else "off" for ch in channels]
            lines.append(self._render_string("sysop.access_row", "{capability:<10}{telnet:>8}{web:>6}", capability=capability, telnet=states[0], web=states[1]))
        return lines

    async def _cmd_set_flag(self, call: str, arg: str | None, flag: str, value: bool) -> str:
        s = self._find_session(call)
        if not s:
            return self._string("set.session_not_found", "Session not found") + "\r\n"
        normalized = "on" if value else "off"
        if hasattr(s, flag):
            setattr(s, flag, value)
        s.vars[flag] = normalized
        await self._persist_pref(call, flag, normalized)
        if flag == "nowrap":
            return (
                self._string("set.nowrap_on", "Line wrapping disabled for this session.") + "\r\n"
                if value
                else self._string("set.nowrap_off", "Line wrapping restored to the default width.") + "\r\n"
            )
        return self._render_string("set.display_set", "{label} set to {value} for {call}.", label=self._display_label(flag), value=normalized, call=call) + "\r\n"

    async def _cmd_set_page(self, call: str, arg: str | None) -> str:
        s = self._find_session(call)
        if not s:
            return self._string("set.session_not_found", "Session not found") + "\r\n"
        val = 20
        if arg and arg.strip():
            tok = arg.split()[0]
            if not tok.isdigit():
                return self._string("set.page_usage", "Usage: set/page [<lines 1..500>]") + "\r\n"
            val = max(1, min(int(tok), 500))
        s.vars["page_size"] = str(val)
        await self._persist_pref(call, "page_size", str(val))
        await self._persist_pref(call, "page", str(val))
        return self._render_string("set.page_set", "Page length set to {value} lines for {call}.", value=val, call=call) + "\r\n"

    async def _cmd_set_maxconnect(self, call: str, arg: str | None) -> str:
        if not arg or not arg.strip():
            return self._string("set.maxconnect_usage", "Usage: set/maxconnect [<call>] <0..100>") + "\r\n"
        toks = [t for t in arg.split() if t]
        target = call.upper()
        idx = 0
        if len(toks) >= 2 and is_valid_call(toks[0].upper()):
            target = toks[0].upper()
            idx = 1
        tok = toks[idx]
        if not tok.isdigit():
            return self._string("set.maxconnect_usage", "Usage: set/maxconnect [<call>] <0..100>") + "\r\n"
        if target != call.upper():
            denied = await self._require_privilege(call, 2, "set/maxconnect")
            if denied:
                return denied
        val = max(0, min(int(tok), 100))
        s = self._find_session(target)
        if s and target == call.upper():
            s.vars["maxconnect"] = str(val)
        await self.store.set_user_pref(target, "maxconnect", str(val), int(datetime.now(timezone.utc).timestamp()))
        return self._render_string("set.maxconnect_set", "Maximum connections for {target} set to {value}.", target=target, value=val) + "\r\n"

    async def _cmd_set_language(self, call: str, arg: str | None) -> str:
        s = self._find_session(call)
        if not s:
            return self._string("set.session_not_found", "Session not found") + "\r\n"
        lang = (arg or "").strip().lower()
        if not lang:
            return self._string("set.language_usage", "Usage: set/language <en|de|fr|es>") + "\r\n"
        s.language = lang
        await self._persist_pref(call, "language", s.language)
        return self._render_string("set.language_set", "Language set to {language} for {call}.", language=s.language, call=call) + "\r\n"

    async def _cmd_set_password(self, call: str, arg: str | None) -> str:
        tokens = [tok for tok in (arg or "").split() if tok]
        if len(tokens) != 2:
            return self._string("set.password_usage", "Usage: set/password <newpass> <confirm-newpass>") + "\r\n"
        first, second = tokens
        if first != second:
            return self._string("set.password_mismatch", "Passwords did not match.") + "\r\n"
        value = hash_password(first)
        s = self._find_session(call)
        if s:
            s.vars["password"] = value
        await self._persist_pref(call, "password", value)
        self._log_event("set", f"{call} password=<redacted>")
        return self._render_string("set.password_updated", "Password updated for {call}.", call=call) + "\r\n"

    async def _cmd_set_named_var(self, call: str, arg: str | None, name: str, default: str = "on") -> str:
        sessions = self._sessions_for_call(call)
        if not sessions:
            return self._string("set.session_not_found", "Session not found") + "\r\n"
        value = default
        if arg and arg.strip():
            value = arg.strip()
        low = value.lower()
        bool_names = {
            "announce",
            "anntalk",
            "dx",
            "dxcq",
            "dxitu",
            "dxgrid",
            "rbn",
            "talk",
            "wcy",
            "wwv",
            "wx",
            "debug",
            "isolate",
            "lockout",
            "prompt",
            "register",
            "local_node",
            "ve7cc",
            "wantpc16",
            "wantpc9x",
            "sendpc16",
            "routepc19",
            "send_dbg",
            "agwengine",
            "agwmonitor",
            "bbs",
            "believe",
            "gtk",
            "hops",
            "logininfo",
            "dup_ann",
            "dup_eph",
            "dup_spots",
            "dup_wcy",
            "dup_wwv",
        }
        if name in bool_names:
            if low in {"1", "on", "yes", "true"}:
                value = "on"
            elif low in {"0", "off", "no", "false"}:
                value = "off"
            elif not (arg and arg.strip()):
                value = "on"
        if name in {"pinginterval", "obscount"}:
            try:
                n = int(value)
            except ValueError:
                return self._render_string("set.integer_usage", "Usage: set/{name} <integer>", name=name) + "\r\n"
            if name == "pinginterval":
                n = max(5, min(3600, n))
            else:
                n = max(0, min(9999, n))
            value = str(n)
        if name in {"qra", "qth", "location", "name", "sys_location", "sys_qra"}:
            value = value[:128]
        if name in {"qra", "sys_qra"}:
            value = value.upper()
        if name == "password":
            value = hash_password(value)
        for session in sessions:
            session.vars[name] = value
        await self._persist_pref(call, name, value)
        if name in {"name", "qth", "qra"}:
            now = int(datetime.now(timezone.utc).timestamp())
            if name == "name":
                await self.store.upsert_user_registry(call, now, display_name=value)
            elif name == "qth":
                await self.store.upsert_user_registry(call, now, qth=value)
            elif name == "qra":
                await self.store.upsert_user_registry(call, now, qra=value)
                await self._sync_locator_defaults(call, value, overwrite_coords=False)
        elif name == "location":
            now = int(datetime.now(timezone.utc).timestamp())
            await self.store.set_user_pref(call, "location_source", "user", now)
            for session in sessions:
                session.vars["location_source"] = "user"
        self._log_event("set", f"{call} {name}={value}")
        if name == "password":
            return self._render_string("set.password_updated", "Password updated for {call}.", call=call) + "\r\n"
        if name == "qra":
            return self._render_string("set.qra_set", "QRA set to {value} for {call}.", value=value, call=call) + "\r\n"
        if name == "sys_qra":
            return self._render_string("set.sys_qra_set", "System QRA set to {value} for {call}.", value=value, call=call) + "\r\n"
        return self._render_string("set.display_set", "{label} set to {value} for {call}.", label=self._display_label(name), value=value, call=call) + "\r\n"

    async def _cmd_set_relay(self, call: str, arg: str | None) -> str:
        toks = [t.strip().lower() for t in (arg or "").split() if t.strip()]
        if not toks:
            return self._string("set.relay_usage", "Usage: set/relay <spots|chat|announce|wcy|wwv|wx|all|a|*> [on|off]") + "\r\n"
        cat = toks[0]
        val = (toks[1] if len(toks) >= 2 else "on").lower()
        if val not in {"on", "off"}:
            return self._string("set.relay_usage", "Usage: set/relay <spots|chat|announce|wcy|wwv|wx|all|a|*> [on|off]") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        cats = ("spots", "chat", "announce", "wcy", "wwv", "wx")
        if self._is_all_token(cat):
            for c in cats:
                await self.store.set_user_pref(call.upper(), f"relay.{c}", val, now)
            return self._render_string("set.relay_all", "Relay policy set to {value} for all traffic.", value=val) + "\r\n"
        if cat not in cats:
            return self._string("set.relay_usage", "Usage: set/relay <spots|chat|announce|wcy|wwv|wx|all|a|*> [on|off]") + "\r\n"
        await self.store.set_user_pref(call.upper(), f"relay.{cat}", val, now)
        return self._render_string("set.relay_one", "Relay policy for {category} set to {value}.", category=cat, value=val) + "\r\n"

    async def _cmd_set_relaypeer(self, call: str, arg: str | None) -> str:
        toks = [t.strip().lower() for t in (arg or "").split() if t.strip()]
        if len(toks) < 2:
            return self._string("set.relaypeer_usage", "Usage: set/relaypeer <peer> [spots|chat|announce|wcy|wwv|wx|all|a|*] <on|off>") + "\r\n"
        peer = toks[0]
        cats = ("spots", "chat", "announce", "wcy", "wwv", "wx")
        if toks[-1] not in {"on", "off"}:
            return self._string("set.relaypeer_usage", "Usage: set/relaypeer <peer> [spots|chat|announce|wcy|wwv|wx|all|a|*] <on|off>") + "\r\n"
        val = toks[-1]
        cat = toks[1] if len(toks) >= 3 else "all"
        all_cat = self._is_all_token(cat)
        if not all_cat and cat not in cats:
            return self._string("set.relaypeer_usage", "Usage: set/relaypeer <peer> [spots|chat|announce|wcy|wwv|wx|all|a|*] <on|off>") + "\r\n"
        key = f"relay.peer.{peer}" if all_cat else f"relay.peer.{peer}.{cat}"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(call.upper(), key, val, now)
        scope = "all traffic" if all_cat else cat
        return self._render_string("set.relaypeer_set", "Relay policy for {peer} {scope} set to {value}.", peer=peer, scope=scope, value=val) + "\r\n"

    async def _cmd_set_ingestpeer(self, call: str, arg: str | None) -> str:
        toks = [t.strip().lower() for t in (arg or "").split() if t.strip()]
        if len(toks) < 2:
            return self._string("set.ingestpeer_usage", "Usage: set/ingestpeer <peer> [spots|rbn|chat|announce|wcy|wwv|wx|all|a|*] <on|off>") + "\r\n"
        peer = toks[0]
        cats = ("spots", "rbn", "chat", "announce", "wcy", "wwv", "wx")
        if toks[-1] not in {"on", "off"}:
            return self._string("set.ingestpeer_usage", "Usage: set/ingestpeer <peer> [spots|rbn|chat|announce|wcy|wwv|wx|all|a|*] <on|off>") + "\r\n"
        val = toks[-1]
        cat = toks[1] if len(toks) >= 3 else "all"
        all_cat = self._is_all_token(cat)
        if not all_cat and cat not in cats:
            return self._string("set.ingestpeer_usage", "Usage: set/ingestpeer <peer> [spots|rbn|chat|announce|wcy|wwv|wx|all|a|*] <on|off>") + "\r\n"
        key = f"ingest.peer.{peer}" if all_cat else f"ingest.peer.{peer}.{cat}"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(call.upper(), key, val, now)
        scope = "all traffic" if all_cat else cat
        return self._render_string("set.ingestpeer_set", "Ingest policy for {peer} {scope} set to {value}.", peer=peer, scope=scope, value=val) + "\r\n"

    async def _cmd_unset_named_var(self, call: str, _arg: str | None, name: str, off: str = "off") -> str:
        sessions = self._sessions_for_call(call)
        if not sessions:
            return self._string("set.session_not_found", "Session not found") + "\r\n"
        for session in sessions:
            session.vars[name] = off
        await self._persist_pref(call, name, off)
        self._log_event("unset", f"{call} {name}={off}")
        return self._render_string("unset.display_set", "{label} set to {value} for {call}.", label=self._display_label(name), value=off, call=call) + "\r\n"

    async def _cmd_unset_relay(self, call: str, arg: str | None) -> str:
        toks = [t.strip().lower() for t in (arg or "").split() if t.strip()]
        cat = toks[0] if toks else "all"
        cats = ("spots", "chat", "announce", "wcy", "wwv", "wx")
        if self._is_all_token(cat):
            removed = 0
            for c in cats:
                removed += await self.store.delete_user_pref(call, f"relay.{c}")
            return self._render_string("unset.relay_all", "Relay policy restored to defaults for all traffic ({removed} removed).", removed=removed) + "\r\n"
        if cat not in cats:
            return self._string("unset.relay_usage", "Usage: unset/relay [spots|chat|announce|wcy|wwv|wx|all|a|*]") + "\r\n"
        removed = await self.store.delete_user_pref(call, f"relay.{cat}")
        return self._render_string("unset.relay_one", "Relay policy for {category} restored to default ({removed} removed).", category=cat, removed=removed) + "\r\n"

    async def _cmd_unset_relaypeer(self, call: str, arg: str | None) -> str:
        toks = [t.strip().lower() for t in (arg or "").split() if t.strip()]
        if not toks:
            return self._string("unset.relaypeer_usage", "Usage: unset/relaypeer <peer> [spots|chat|announce|wcy|wwv|wx|all|a|*]") + "\r\n"
        peer = toks[0]
        cats = ("spots", "chat", "announce", "wcy", "wwv", "wx")
        cat = toks[1] if len(toks) >= 2 else "all"
        if not self._is_all_token(cat) and cat not in cats:
            return self._string("unset.relaypeer_usage", "Usage: unset/relaypeer <peer> [spots|chat|announce|wcy|wwv|wx|all|a|*]") + "\r\n"
        if self._is_all_token(cat):
            removed = await self._clear_pref_prefix(call, f"relay.peer.{peer}")
            return self._render_string("unset.relaypeer_all", "Relay policy for {peer} restored to defaults ({removed} removed).", peer=peer, removed=removed) + "\r\n"
        removed = await self.store.delete_user_pref(call, f"relay.peer.{peer}.{cat}")
        return self._render_string("unset.relaypeer_one", "Relay policy for {peer} {category} restored to default ({removed} removed).", peer=peer, category=cat, removed=removed) + "\r\n"

    async def _cmd_unset_ingestpeer(self, call: str, arg: str | None) -> str:
        toks = [t.strip().lower() for t in (arg or "").split() if t.strip()]
        if not toks:
            return self._string("unset.ingestpeer_usage", "Usage: unset/ingestpeer <peer> [spots|rbn|chat|announce|wcy|wwv|wx|all|a|*]") + "\r\n"
        peer = toks[0]
        cats = ("spots", "rbn", "chat", "announce", "wcy", "wwv", "wx")
        cat = toks[1] if len(toks) >= 2 else "all"
        if not self._is_all_token(cat) and cat not in cats:
            return self._string("unset.ingestpeer_usage", "Usage: unset/ingestpeer <peer> [spots|rbn|chat|announce|wcy|wwv|wx|all|a|*]") + "\r\n"
        if self._is_all_token(cat):
            removed = await self._clear_pref_prefix(call, f"ingest.peer.{peer}")
            return self._render_string("unset.ingestpeer_all", "Ingest policy for {peer} restored to defaults ({removed} removed).", peer=peer, removed=removed) + "\r\n"
        removed = await self.store.delete_user_pref(call, f"ingest.peer.{peer}.{cat}")
        return self._render_string("unset.ingestpeer_one", "Ingest policy for {peer} {category} restored to default ({removed} removed).", peer=peer, category=cat, removed=removed) + "\r\n"

    async def _cmd_set_profile(self, call: str, _arg: str | None, profile: str) -> str:
        p = normalize_profile(profile)
        display = "spider" if p == "dxspider" else p
        # If arg is provided and link callback exists, treat it as peer name.
        if _arg and self._link_set_profile_fn:
            peer = _arg.strip()
            if peer:
                ok = await self._link_set_profile_fn(peer, p)
                if ok:
                    return self._render_string("profile.peer_set", "Profile for peer {peer} set to {profile}.", peer=peer, profile=display) + "\r\n"
                return self._render_string("profile.peer_missing", "Peer {peer} was not found.", peer=peer) + "\r\n"
        s = self._find_session(call)
        if not s:
            return self._string("session.not_found", "Session not found") + "\r\n"
        s.peer_profile = display
        await self._persist_pref(call, "profile", p)
        self._log_event("profile", f"{call} -> {p}")
        return self._render_string("profile.user_set", "Profile for {call} set to {profile}.", call=call, profile=display) + "\r\n"

    async def _cmd_not_implemented(self, _call: str, _arg: str | None) -> str:
        return self._string("compat.not_implemented", "That command is recognized, but it has not been implemented yet.") + "\r\n"

    async def _cmd_compat_ok(self, _call: str, _arg: str | None, name: str) -> str:
        if name == "keplerian elements request":
            return self._string("compat.keps_ok", "Keplerian elements request accepted.") + "\r\n"
        label = name.replace("_", " ").replace("/", " ").strip()
        return self._render_string("compat.ok", "{label} completed successfully.", label=label.capitalize()) + "\r\n"

    async def _cmd_compat_disabled(self, _call: str, _arg: str | None, name: str) -> str:
        label = name.replace("_", " ").replace("/", " ").strip()
        return self._render_string("compat.disabled", "{label} is not available in pyCluster.", label=label.capitalize()) + "\r\n"

    async def _cmd_filter_add(self, call: str, arg: str | None, family: str, action: str) -> str:
        parsed = self._parse_filter_target_slot_expr(call, arg)
        if not parsed:
            return self._render_string("filters.add_usage", "Usage: {action}/{family} [<call>] [input] [0-9] <pattern>", action=action, family=family) + "\r\n"
        target, slot, expr = parsed
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_filter_rule(target, family, action, slot, expr, now)
        rules = self._ensure_filter_store(target, family, action)
        rules[:] = [r for r in rules if r.slot != slot]
        rules.append(FilterRule(slot=slot, expr=expr))
        self._log_event("filter", f"{action}/{family} {target} {slot} {expr}")
        family_label = family.upper() if family in {"wcy", "wwv", "wx"} else family
        return self._render_string("filters.add_done", "{action} filter for {family} saved for {target} in slot {slot}.", action=action.capitalize(), family=family_label, target=target, slot=slot) + "\r\n"

    async def _cmd_rbn_filter_add(self, call: str, arg: str | None, action: str) -> str:
        parsed = self._parse_filter_target_slot_expr(call, arg)
        if not parsed:
            target_slot = self._parse_filter_target_and_slot(call, arg)
            if not target_slot:
                return self._render_string("filters.add_usage", "Usage: {action}/rbn [<call>] [input] [0-9] <pattern>", action=action) + "\r\n"
            target, slot = target_slot
            slot_num = 1 if slot == "all" else int(slot)
            parsed = (target, slot_num, "all")
        target, slot, expr = parsed
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_filter_rule(target, "rbn", action, slot, expr, now)
        rules = self._ensure_filter_store(target, "rbn", action)
        rules[:] = [r for r in rules if r.slot != slot]
        rules.append(FilterRule(slot=slot, expr=expr))
        self._log_event("filter", f"{action}/rbn {target} {slot} {expr}")
        return self._render_string("filters.add_done", "{action} filter for {family} saved for {target} in slot {slot}.", action=action.capitalize(), family="rbn", target=target, slot=slot) + "\r\n"

    async def _cmd_filter_alias_expr(self, call: str, arg: str | None, family: str, action: str, expr: str, label: str) -> str:
        if arg and label == "rbn":
            parsed_expr = self._parse_filter_target_slot_expr(call, arg)
            if parsed_expr:
                target, slot_num, rest_expr = parsed_expr
                parts = rest_expr.split()
                if parts and parts[0].lower() in {"accept", "reject"}:
                    rest_expr = " ".join(parts[1:])
                stored_expr = f"{expr} {rest_expr}".strip()
                now = int(datetime.now(timezone.utc).timestamp())
                await self.store.set_filter_rule(target, family, action, slot_num, stored_expr, now)
                rules = self._ensure_filter_store(target, family, action)
                rules[:] = [r for r in rules if r.slot != slot_num]
                rules.append(FilterRule(slot=slot_num, expr=stored_expr))
                self._log_event("filter", f"{action}/{label} {target} {slot_num} {stored_expr}")
                family_label = family.upper() if family in {"wcy", "wwv", "wx"} else family
                return (
                    self._render_string("filters.alias_done", "{action} filter for {family} saved for {target} in slot {slot} ({label}).", action=action.capitalize(), family=family_label, target=target, slot=slot_num, label=label)
                    + "\r\n"
                    + self._render_string("filters.alias_echo", "{action}/{label} {target} {slot}", action=action, label=label, target=target, slot=slot_num)
                    + "\r\n"
                )
        parsed = self._parse_filter_target_and_slot(call, arg)
        if not parsed:
            return self._render_string("filters.alias_usage", "Usage: {action}/{label} [<call>] [input] [<slot>|all]", action=action, label=label) + "\r\n"
        target, slot = parsed
        slot_num = 1 if slot == "all" else int(slot)
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_filter_rule(target, family, action, slot_num, expr, now)
        rules = self._ensure_filter_store(target, family, action)
        rules[:] = [r for r in rules if r.slot != slot_num]
        rules.append(FilterRule(slot=slot_num, expr=expr))
        self._log_event("filter", f"{action}/{label} {target} {slot_num} {expr}")
        family_label = family.upper() if family in {"wcy", "wwv", "wx"} else family
        return (
            self._render_string("filters.alias_done", "{action} filter for {family} saved for {target} in slot {slot} ({label}).", action=action.capitalize(), family=family_label, target=target, slot=slot_num, label=label)
            + "\r\n"
            + self._render_string("filters.alias_echo", "{action}/{label} {target} {slot}", action=action, label=label, target=target, slot=slot_num)
            + "\r\n"
        )

    async def _cmd_set_bad_rule(self, call: str, arg: str | None, kind: str) -> str:
        if not arg or not arg.strip():
            return self._render_string("deny.set_usage", "Usage: set/{kind} <pattern>", kind=kind) + "\r\n"
        pat = arg.strip()
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.add_deny_rule(kind, pat, now)
        self._log_event("badrule", f"{call} set/{kind} {pat}")
        rule_name = kind.replace("bad", "blocked ")
        return self._render_string("deny.set_done", "{name} rule added: {pattern}", name=rule_name.capitalize(), pattern=pat) + "\r\n"

    async def _cmd_set_buddy(self, call: str, arg: str | None) -> str:
        if not arg or not arg.strip():
            return self._string("set.buddy_usage", "Usage: set/buddy <call> [call ...]") + "\r\n"
        toks = [t.upper() for t in arg.split() if t]
        now = int(datetime.now(timezone.utc).timestamp())
        added = 0
        for b in toks:
            if not is_valid_call(b):
                continue
            await self.store.add_buddy(call, b, now)
            added += 1
        self._log_event("buddy", f"{call} set/buddy {','.join(toks)} added={added}")
        noun = "entry" if added == 1 else "entries"
        return self._render_string("set.buddy_added", "Added {count} buddy {noun} for {call}.", count=added, noun=noun, call=call) + "\r\n"

    async def _cmd_set_usdb(self, call: str, arg: str | None) -> str:
        if not arg or not arg.strip():
            return self._string("set.usdb_usage", "Usage: set/usdb [<call>] <field> <value>") + "\r\n"
        toks = [t for t in arg.split() if t]
        if len(toks) < 2:
            return self._string("set.usdb_usage", "Usage: set/usdb [<call>] <field> <value>") + "\r\n"
        target = call.upper()
        field_idx = 0
        value_idx = 1
        if len(toks) >= 3 and is_valid_call(toks[0].upper()):
            target = toks[0].upper()
            field_idx = 1
            value_idx = 2
        field = toks[field_idx].lower()
        value = " ".join(toks[value_idx:]).strip()
        if not value:
            return self._string("set.usdb_usage", "Usage: set/usdb [<call>] <field> <value>") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_usdb_entry(target, field, value, now)
        self._log_event("usdb", f"{call} set/usdb {target} {field}={value}")
        return self._render_string("set.usdb_updated", "USDB field {field} updated for {target}.", field=field, target=target) + "\r\n"

    async def _cmd_set_var(self, call: str, arg: str | None) -> str:
        if not arg or not arg.strip():
            return self._string("set.var_usage", "Usage: set/var [<call>] <key> <value> | <key>=<value>") + "\r\n"
        toks = [t for t in arg.split() if t]
        target = call.upper()
        rest = toks
        if len(toks) >= 2 and is_valid_call(toks[0].upper()):
            target = toks[0].upper()
            rest = toks[1:]
        if not rest:
            return self._string("set.var_usage", "Usage: set/var [<call>] <key> <value> | <key>=<value>") + "\r\n"

        key = ""
        value = ""
        if "=" in rest[0]:
            key, value = rest[0].split("=", 1)
            if len(rest) > 1:
                value = value + " " + " ".join(rest[1:])
        elif len(rest) >= 2:
            key = rest[0]
            value = " ".join(rest[1:])
        else:
            return self._string("set.var_usage", "Usage: set/var [<call>] <key> <value> | <key>=<value>") + "\r\n"

        key = key.strip().lower()
        value = value.strip()
        if not key or not value:
            return self._string("set.var_usage", "Usage: set/var [<call>] <key> <value> | <key>=<value>") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_var(target, key, value, now)
        self._log_event("var", f"{call} set/var {target} {key}={value}")
        return self._render_string("set.var_updated", "Variable {key} updated for {target}.", key=key, target=target) + "\r\n"

    async def _cmd_set_uservar(self, call: str, arg: str | None) -> str:
        if not arg or not arg.strip():
            return self._string("set.uservar_usage", "Usage: set/uservar [<call>] <key> <value> | <key>=<value>") + "\r\n"
        toks = [t for t in arg.split() if t]
        target = call.upper()
        rest = toks
        if len(toks) >= 2 and is_valid_call(toks[0].upper()):
            target = toks[0].upper()
            rest = toks[1:]
        if not rest:
            return self._string("set.uservar_usage", "Usage: set/uservar [<call>] <key> <value> | <key>=<value>") + "\r\n"
        key = ""
        value = ""
        if "=" in rest[0]:
            key, value = rest[0].split("=", 1)
            if len(rest) > 1:
                value = value + " " + " ".join(rest[1:])
        elif len(rest) >= 2:
            key = rest[0]
            value = " ".join(rest[1:])
        else:
            return self._string("set.uservar_usage", "Usage: set/uservar [<call>] <key> <value> | <key>=<value>") + "\r\n"
        key = key.strip().lower()
        value = value.strip()
        if not key or not value:
            return self._string("set.uservar_usage", "Usage: set/uservar [<call>] <key> <value> | <key>=<value>") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        full_key = f"uservar.{key}"
        await self.store.set_user_var(target, full_key, value, now)
        self._log_event("uservar", f"{call} set/uservar {target} {full_key}={value}")
        return self._render_string("set.uservar_updated", "User variable {key} updated for {target}.", key=key, target=target) + "\r\n"

    async def _cmd_set_home_pref(self, call: str, arg: str | None, key: str) -> str:
        if not arg or not arg.strip():
            return self._render_string("set.home_usage", "Usage: set/{name} <call>", name=key) + "\r\n"
        target = arg.split()[0].upper()
        if not is_valid_call(target):
            return self._render_string("set.home_usage", "Usage: set/{name} <call>", name=key) + "\r\n"
        s = self._find_session(call)
        if s:
            s.vars[key] = target
        await self._persist_pref(call, key, target)
        if key == "homenode":
            now = int(datetime.now(timezone.utc).timestamp())
            await self.store.upsert_user_registry(call, now, home_node=target)
        self._log_event("pref", f"{call} set/{key} {target}")
        return self._render_string(
            "set.display_set",
            "{label} set to {value} for {call}.",
            label=self._display_label(key),
            value=target,
            call=call,
        ) + "\r\n"

    async def _cmd_sysop_password(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/password")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        if len(toks) < 2:
            return self._string("sysop.password_usage", "Usage: sysop/password <call> <newpass>") + "\r\n"
        target = toks[0].upper()
        if not is_valid_call(target):
            return self._string("sysop.password_usage", "Usage: sysop/password <call> <newpass>") + "\r\n"
        password = " ".join(toks[1:]).strip()
        if not password:
            return self._string("sysop.password_usage", "Usage: sysop/password <call> <newpass>") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.upsert_user_registry(target, now)
        await self.store.set_user_pref(target, "password", hash_password(password), now)
        self._log_event("sysop", f"{call} sysop/password {target}")
        return self._render_string("sysop.password_updated", "Password updated for {target}.", target=target) + "\r\n"

    async def _cmd_sysop_clearpassword(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/clearpassword")
        if denied:
            return denied
        target = (arg or "").strip().upper()
        if not target or not is_valid_call(target):
            return self._string("sysop.clearpassword_usage", "Usage: sysop/clearpassword <call>") + "\r\n"
        removed = await self.store.delete_user_pref(target, "password")
        self._log_event("sysop", f"{call} sysop/clearpassword {target} removed={removed}")
        if removed:
            return self._render_string("sysop.password_cleared", "Password cleared for {target}.", target=target) + "\r\n"
        return self._render_string("sysop.password_missing", "No password was set for {target}.", target=target) + "\r\n"

    async def _cmd_sysop_clearmfa(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/clearmfa")
        if denied:
            return denied
        target = (arg or "").strip().upper()
        if not target or not is_valid_call(target):
            return self._string("sysop.clearmfa_usage", "Usage: sysop/clearmfa <call>") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.upsert_user_registry(target, now)
        await self.store.set_user_pref(target, "mfa_email_otp", "off", now)
        for key in (
            "mfa_totp_secret",
            "mfa_totp_pending_secret",
            "mfa_totp_verified_epoch",
            "mfa_totp_failed_count",
        ):
            await self.store.delete_user_pref(target, key)
        cleared = await self.store.delete_mfa_challenges_for_call(target, include_ssids=False)
        self._log_event("sysop", f"{call} sysop/clearmfa {target} challenges={cleared}")
        return self._render_string(
            "sysop.clearmfa_done",
            "MFA reset for {principal}. Outstanding challenges cleared: {cleared}. MFA is now off.",
            principal=target,
            cleared=cleared,
        ) + "\r\n"

    async def _cmd_mfa(self, call: str, _arg: str | None) -> str:
        target = call.upper()
        raw = str(await self.store.get_user_pref(target, "mfa_email_otp") or "").strip().lower()
        email_override = raw if raw in {"required", "off"} else "default"
        totp_enabled = bool(str(await self.store.get_user_pref(target, "mfa_totp_secret") or "").strip())
        is_sysop = await self._privilege_level_for(target) >= 2
        if email_override == "required":
            email_effective = True
        elif email_override == "off":
            email_effective = False
        else:
            email_effective = self._mfa.required_for(is_sysop=is_sysop)
        methods = []
        if totp_enabled:
            methods.append(self._string("mfa.method_authenticator", "Authenticator"))
        if email_effective:
            methods.append(self._string("mfa.method_email", "Email OTP"))
        method_text = ", ".join(methods) if methods else self._string("mfa.method_none", "none")
        if email_override == "required":
            policy = self._string("mfa.policy_required", "required override")
        elif email_override == "off":
            policy = self._string("mfa.policy_off", "off override")
        elif email_effective:
            policy = self._string("mfa.policy_node", "node policy")
        else:
            policy = self._string("mfa.policy_default", "not required by node policy")
        state = self._string("mfa.state_enabled", "enabled") if (totp_enabled or email_effective) else self._string("mfa.state_disabled", "disabled")
        return self._render_string(
            "mfa.status",
            "MFA for {call}: {state}; methods: {methods}; email override: {override}; policy: {policy}.",
            call=target,
            state=state,
            methods=method_text,
            override=email_override,
            policy=policy,
        ) + "\r\n"

    async def _cmd_set_mfa(self, call: str, arg: str | None) -> str:
        mode = str(arg or "email").strip().lower()
        if mode in {"", "on"}:
            mode = "email"
        if mode not in {"email", "totp", "authenticator", "default"}:
            return self._string("mfa.set_usage", "Usage: set/mfa [email|authenticator|default]") + "\r\n"
        target = call.upper()
        now = int(datetime.now(timezone.utc).timestamp())
        if mode == "default":
            await self.store.delete_user_pref(target, "mfa_email_otp")
            self._log_event("user", f"{call} set/mfa default")
            return self._render_string("mfa.default_done", "MFA email override reset to node default for {call}.", call=target) + "\r\n"
        email = await self._email_for_call(target)
        if mode == "email":
            if not has_valid_email(email):
                return self._render_string("mfa.valid_email_required", "A valid email address is required before enabling email MFA for {call}.", call=target) + "\r\n"
            await self.store.set_user_pref(target, "mfa_email_otp", "required", now)
            self._log_event("user", f"{call} set/mfa email")
            return self._render_string("mfa.email_enabled", "Email MFA enabled for {call}.", call=target) + "\r\n"
        secret = generate_totp_secret()
        await self.store.set_user_pref(target, "mfa_totp_secret", secret, now)
        await self.store.delete_user_pref(target, "mfa_totp_failed_count")
        await self.store.set_user_pref(target, "mfa_email_otp", "required", now)
        cleared = await self.store.delete_mfa_challenges_for_call(target, include_ssids=False)
        uri = totp_otpauth_uri(
            issuer=self.config.mfa.issuer.strip() or self.config.node.node_call,
            account=target,
            secret=secret,
        )
        self._log_event("user", f"{call} set/mfa authenticator challenges={cleared}")
        return "\r\n".join(
            [
                self._render_string("mfa.authenticator_enabled", "Authenticator MFA enabled for {call}.", call=target),
                self._render_string("mfa.authenticator_secret", "Setup key: {secret}", secret=secret),
                self._render_string("mfa.authenticator_uri", "Setup URI: {uri}", uri=uri),
                "",
            ]
        )

    async def _cmd_set_totp(self, call: str, _arg: str | None) -> str:
        return await self._cmd_set_mfa(call, "authenticator")

    async def _cmd_unset_mfa(self, call: str, _arg: str | None) -> str:
        target = call.upper()
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(target, "mfa_email_otp", "off", now)
        await self.store.delete_user_pref(target, "mfa_totp_secret")
        await self.store.delete_user_pref(target, "mfa_totp_failed_count")
        cleared = await self.store.delete_mfa_challenges_for_call(target, include_ssids=False)
        self._log_event("user", f"{call} unset/mfa challenges={cleared}")
        return self._render_string(
            "mfa.disabled",
            "MFA disabled for {call}. Outstanding challenges cleared: {cleared}.",
            call=target,
            cleared=cleared,
        ) + "\r\n"

    async def _cmd_unset_totp(self, call: str, _arg: str | None) -> str:
        target = call.upper()
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(target, "mfa_email_otp", "off", now)
        await self.store.delete_user_pref(target, "mfa_totp_secret")
        await self.store.delete_user_pref(target, "mfa_totp_failed_count")
        cleared = await self.store.delete_mfa_challenges_for_call(target, include_ssids=False)
        self._log_event("user", f"{call} unset/totp challenges={cleared}")
        return self._render_string(
            "mfa.authenticator_disabled",
            "Authenticator MFA disabled for {call}. Email MFA fallback is now off.",
            call=target,
        ) + "\r\n"

    async def _cmd_sysop_homenode(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/homenode")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        if len(toks) != 2:
            return self._string("sysop.homenode_usage", "Usage: sysop/homenode <call> <node>") + "\r\n"
        target = toks[0].upper()
        node = toks[1].upper()
        if not is_valid_call(target) or not is_valid_call(node):
            return self._string("sysop.homenode_usage", "Usage: sysop/homenode <call> <node>") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.upsert_user_registry(target, now, home_node=node)
        await self.store.set_user_pref(target, "homenode", node, now)
        self._log_event("sysop", f"{call} sysop/homenode {target} {node}")
        return self._render_string("sysop.homenode_set", "Home node for {target} set to {node}.", target=target, node=node) + "\r\n"

    async def _cmd_sysop_blocklogin(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/blocklogin")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        if len(toks) != 2:
            return self._string("sysop.blocklogin_usage", "Usage: sysop/blocklogin <call> <on|off>") + "\r\n"
        target = toks[0].upper()
        state = toks[1].lower()
        if not is_valid_call(target) or state not in {"on", "off"}:
            return self._string("sysop.blocklogin_usage", "Usage: sysop/blocklogin <call> <on|off>") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        if state == "on":
            await self.store.set_user_pref(target, "blocked_login", "on", now)
            self._log_event("sysop", f"{call} sysop/blocklogin {target} on")
            return self._render_string("sysop.blocklogin_on", "Login blocked for {target} and all SSIDs.", target=target) + "\r\n"
        removed = await self.store.delete_user_pref(target, "blocked_login")
        self._log_event("sysop", f"{call} sysop/blocklogin {target} off removed={removed}")
        return self._render_string("sysop.blocklogin_off", "Login block cleared for {target}.", target=target) + "\r\n"

    async def _cmd_sysop_showuser(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/showuser")
        if denied:
            return denied
        target = (arg or "").strip().upper()
        if not target or not is_valid_call(target):
            return self._string("sysop.showuser_usage", "Usage: sysop/showuser <call>") + "\r\n"
        return await self._cmd_show_registered(call, target)

    async def _cmd_sysop_users(self, call: str, _arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/users")
        if denied:
            return denied
        return await self._cmd_show_registered(call, None)

    async def _cmd_sysop_sysops(self, call: str, _arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/sysops")
        if denied:
            return denied
        rows = await self.store.list_user_registry(limit=500, privilege="sysop")
        if not rows:
            return self._string("sysop.sysops_empty", "No system operators are registered.") + "\r\n"
        lines = [self._string("sysop.sysops_title", "System Operators:"), self._string("sysop.sysops_header", "Callsign   Node Family Home Node   Name")]
        for row in rows:
            name = str(row["display_name"] or "")
            home_node = str(row["home_node"] or "")
            node_family = await self._node_family_for_login(str(row["call"] or ""))
            detail = f"{row['call']:<10} {node_family or '-':<11} {home_node:<10} {name}".rstrip()
            lines.append(detail[:80])
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_sysop_access(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/access")
        if denied:
            return denied
        target = (arg or "").strip().upper()
        if not target or not is_valid_call(target):
            return self._string("sysop.access_usage", "Usage: sysop/access <call>") + "\r\n"
        lines = await self._sysop_access_matrix_lines(target)
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_sysop_path(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/path")
        if denied:
            return denied
        target = (arg or "").strip().upper()
        if not target:
            return self._string("sysop.path_usage", "Usage: sysop/path <call|peer>") + "\r\n"
        if self._link_stats_fn:
            stats = await self._link_stats_fn()
            st = stats.get(target)
            if st:
                direction = "inbound" if bool(st.get("inbound", False)) else "outbound"
                transport = str(st.get("transport", "") or "-")
                path_hint = str(st.get("path_hint", "") or "-")
                lines = [
                    self._render_string("sysop.path.peer_title", "Path for peer {target}:", target=target),
                    self._render_string("sysop.path.direction", "  Direction: {value}", value=direction),
                    self._render_string("sysop.path.transport", "  Transport: {value}", value=transport),
                    self._render_string("sysop.path.path", "  Path: {value}", value=path_hint),
                ]
                return "\r\n".join(lines) + "\r\n"
        if not is_valid_call(target):
            return self._string("sysop.path_usage", "Usage: sysop/path <call|peer>") + "\r\n"
        row = await self.store.get_user_registry(target)
        if not row:
            return self._render_string("sysop.path_empty", "No local path record for {target}.", target=target) + "\r\n"
        last_epoch = int(row["last_login_epoch"] or 0)
        last_peer = normalize_recorded_path(str(row["last_login_peer"] or "").strip()) or "none recorded"
        lines = [
            self._render_string("sysop.path.title", "Path for {target}:", target=target),
            self._render_string("sysop.path.last_login", "  Last Login: {value}", value=self._fmt_epoch_short(last_epoch) if last_epoch else "never"),
            self._render_string("sysop.path.path", "  Path: {value}", value=last_peer),
        ]
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_sysop_peeraccount(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/peeraccount")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        if not toks:
            return self._string("sysop.peeraccount_usage", "Usage: sysop/peeraccount <add|password|show> <peer-call> [pycluster|dxspider|dxnet|arcluster|clx|password]") + "\r\n"
        action = toks[0].lower()
        families = {"pycluster", "dxspider", "dxnet", "arcluster", "clx"}
        now = int(datetime.now(timezone.utc).timestamp())
        if action == "add":
            if len(toks) != 3:
                return self._string("sysop.peeraccount_add_usage", "Usage: sysop/peeraccount add <peer-call> <pycluster|dxspider|dxnet|arcluster|clx>") + "\r\n"
            target = toks[1].upper()
            family = toks[2].lower()
            if not is_valid_call(target) or family not in families:
                return self._string("sysop.peeraccount_add_usage", "Usage: sysop/peeraccount add <peer-call> <pycluster|dxspider|dxnet|arcluster|clx>") + "\r\n"
            await self.store.upsert_user_registry(target, now)
            await self.store.set_user_pref(target, "node_family", family, now)
            self._log_event("sysop", f"{call} sysop/peeraccount add {target} {family}")
            return self._render_string("sysop.peeraccount_added", "Peer account {target} configured as {family}.", target=target, family=family) + "\r\n"
        if action == "password":
            if len(toks) < 3:
                return self._string("sysop.peeraccount_password_usage", "Usage: sysop/peeraccount password <peer-call> <password>") + "\r\n"
            target = toks[1].upper()
            if not is_valid_call(target):
                return self._string("sysop.peeraccount_password_usage", "Usage: sysop/peeraccount password <peer-call> <password>") + "\r\n"
            password = " ".join(toks[2:]).strip()
            if not password:
                return self._string("sysop.peeraccount_password_usage", "Usage: sysop/peeraccount password <peer-call> <password>") + "\r\n"
            await self.store.upsert_user_registry(target, now)
            await self.store.set_user_pref(target, "password", hash_password(password), now)
            self._log_event("sysop", f"{call} sysop/peeraccount password {target}")
            return self._render_string("sysop.peeraccount_password_updated", "Peer account password updated for {target}.", target=target) + "\r\n"
        if action == "show":
            if len(toks) != 2:
                return self._string("sysop.peeraccount_show_usage", "Usage: sysop/peeraccount show <peer-call>") + "\r\n"
            target = toks[1].upper()
            if not is_valid_call(target):
                return self._string("sysop.peeraccount_show_usage", "Usage: sysop/peeraccount show <peer-call>") + "\r\n"
            row = await self.store.get_user_registry(target)
            family = await self._node_family_for_login(target)
            password_set = bool(str(await self.store.get_user_pref(target, "password") or "").strip())
            blocked = str(await self.store.get_user_pref(target, "blocked_login") or "").strip().lower() in {"1", "on", "yes", "true"}
            lines = [
                self._render_string("sysop.peeraccount_show_title", "Peer account {target}:", target=target),
                self._render_string("sysop.peeraccount_show_exists", "  Exists: {value}", value="yes" if row else "no"),
                self._render_string("sysop.peeraccount_show_family", "  Node Family: {value}", value=family or "-"),
                self._render_string("sysop.peeraccount_show_password", "  Password Set: {value}", value="yes" if password_set else "no"),
                self._render_string("sysop.peeraccount_show_blocked", "  Login Blocked: {value}", value="yes" if blocked else "no"),
            ]
            return "\r\n".join(lines) + "\r\n"
        return self._string("sysop.peeraccount_usage", "Usage: sysop/peeraccount <add|password|show> <peer-call> [pycluster|dxspider|dxnet|arcluster|clx|password]") + "\r\n"

    async def _cmd_sysop_peerprofile(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/peerprofile")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        families = {"pycluster", "dxspider", "dxnet", "arcluster", "clx"}
        if len(toks) != 2 or toks[1].lower() not in families:
            return self._string("sysop.peerprofile_usage", "Usage: sysop/peerprofile <peer> <pycluster|dxspider|dxnet|arcluster|clx>") + "\r\n"
        if not self._link_set_profile_fn:
            return self._string("sysop.peerprofile_unavailable", "Peer profile control is unavailable in this runtime.") + "\r\n"
        peer = toks[0]
        profile = toks[1].lower()
        ok = await self._link_set_profile_fn(peer, profile)
        if ok:
            self._log_event("sysop", f"{call} sysop/peerprofile {peer} {profile}")
            return self._render_string("sysop.peerprofile_updated", "Profile for peer {peer} set to {profile}.", peer=peer, profile=profile) + "\r\n"
        return self._render_string("sysop.peer_missing_create", "No saved or live peer named {peer}; use the SysOp web Peers and Links view or create/connect the peer first.", peer=peer) + "\r\n"

    async def _cmd_sysop_ipblock(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/ipblock")
        if denied:
            return denied
        parts = (arg or "show").split(maxsplit=3)
        try:
            if parts[0] == "add" and len(parts) == 4:
                await self.store.add_address_block(parts[1], parts[3], call, int(parts[2]))
            elif parts[0] == "remove" and len(parts) == 2:
                await self.store.remove_address_block(int(parts[1]), call)
            elif parts != ["show"]:
                raise ValueError("usage")
        except ValueError:
            return self._string("sysop.ipblock_usage", "Usage: sysop/ipblock show | add <IP/CIDR> <minutes; 0=permanent> <reason> | remove <id>") + "\r\n"
        rows = await self.store.list_address_blocks(history=True)
        return "\r\n".join(self._render_string("sysop.ipblock_row", "{id} {network} expires={expires} removed={removed} {reason}", id=row['id'], network=row['network'], expires=row['expires_epoch'], removed=row['removed_epoch'], reason=row['reason']) for row in rows) + "\r\n"

    async def _cmd_sysop_peer(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/peer")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        if not toks:
            return self._string("sysop.peer_usage", "Usage: sysop/peer <show|add|set|delete|connect|disconnect> ...") + "\r\n"
        action = toks[0].lower()
        if action == "show":
            desired = await self._link_desired_peers_fn() if self._link_desired_peers_fn else []
            stats = await self._link_stats_fn() if self._link_stats_fn else {}
            flt = toks[1].lower() if len(toks) > 1 else ""
            rows = []
            for row in desired:
                peer = str(row.get("peer", "") or "")
                if flt and flt not in peer.lower():
                    continue
                rows.append(
                    self._render_string(
                        "sysop.peer_saved_row",
                        "  {peer:<16} saved profile {profile} retry {retry} live {live}",
                        peer=peer,
                        profile=row.get("profile", "-") or "-",
                        retry=row.get("reconnect", "-") or "-",
                        live="yes" if peer in stats else "no",
                    )
                )
            for peer, st in stats.items():
                if flt and flt not in peer.lower():
                    continue
                if any(line.strip().startswith(str(peer)) for line in rows):
                    continue
                rows.append(
                    self._render_string(
                        "sysop.peer_live_row",
                        "  {peer:<16} live profile {profile} inbound {inbound}",
                        peer=peer,
                        profile=st.get("profile", "-") or "-",
                        inbound="yes" if st.get("inbound") else "no",
                    )
                )
            if not rows:
                return self._string("sysop.peer_no_match", "No saved or live peers match.") + "\r\n" if flt else self._string("sysop.peer_none", "No saved or live peers.") + "\r\n"
            return self._string("sysop.peer_title", "Peers:") + "\r\n" + "\r\n".join(rows) + "\r\n"
        if action == "add":
            if len(toks) < 3:
                return self._string("sysop.peer_add_usage", "Usage: sysop/peer add <peer> <dsn> [profile]") + "\r\n"
            if not self._link_save_peer_fn:
                return self._string("sysop.peer_save_unavailable", "Peer save is unavailable in this runtime.") + "\r\n"
            peer = toks[1]
            dsn = toks[2]
            profile = toks[3].lower() if len(toks) > 3 else "dxspider"
            if profile not in {"pycluster", "dxspider", "dxnet", "arcluster", "clx"}:
                return self._string("sysop.peer_add_profile_usage", "Usage: sysop/peer add <peer> <dsn> [pycluster|dxspider|dxnet|arcluster|clx]") + "\r\n"
            await self._link_save_peer_fn(peer, dsn, profile, True, "")
            self._log_event("sysop", f"{call} sysop/peer add {peer} {profile}")
            return self._render_string("sysop.peer_saved", "Saved peer {peer} with profile {profile}.", peer=peer, profile=profile) + "\r\n"
        if action == "set":
            if len(toks) < 4:
                return self._string("sysop.peer_set_usage", "Usage: sysop/peer set <peer> <dsn|profile|password|retry> <value>") + "\r\n"
            if not self._link_save_peer_fn:
                return self._string("sysop.peer_save_unavailable", "Peer save is unavailable in this runtime.") + "\r\n"
            peer = toks[1]
            field = toks[2].lower()
            value = " ".join(toks[3:]).strip()
            desired = await self._link_desired_peers_fn() if self._link_desired_peers_fn else []
            row = next((r for r in desired if str(r.get("peer", "")).lower() == peer.lower()), {})
            dsn = str(row.get("dsn", "") or "")
            profile = str(row.get("profile", "") or "dxspider").lower()
            reconnect = str(row.get("reconnect", "on") or "on").lower() in {"1", "on", "yes", "true"}
            password: str | None = None
            if field == "dsn":
                dsn = value
            elif field == "profile":
                if value.lower() not in {"pycluster", "dxspider", "dxnet", "arcluster", "clx"}:
                    return self._string("sysop.peer_set_profile_usage", "Usage: sysop/peer set <peer> profile <pycluster|dxspider|dxnet|arcluster|clx>") + "\r\n"
                profile = value.lower()
            elif field == "password":
                password = value
            elif field == "retry":
                state = value.lower()
                if state not in {"on", "off"}:
                    return self._string("sysop.peer_set_retry_usage", "Usage: sysop/peer set <peer> retry <on|off>") + "\r\n"
                reconnect = state == "on"
            else:
                return self._string("sysop.peer_set_usage", "Usage: sysop/peer set <peer> <dsn|profile|password|retry> <value>") + "\r\n"
            await self._link_save_peer_fn(peer, dsn, profile, reconnect, password)
            self._log_event("sysop", f"{call} sysop/peer set {peer} {field}")
            return self._render_string("sysop.peer_field_updated", "Saved peer {peer}: {field} updated.", peer=peer, field=field) + "\r\n"
        if action == "delete":
            if len(toks) != 2:
                return self._string("sysop.peer_delete_usage", "Usage: sysop/peer delete <peer>") + "\r\n"
            if not self._link_delete_peer_fn:
                return self._string("sysop.peer_delete_unavailable", "Peer delete is unavailable in this runtime.") + "\r\n"
            ok = await self._link_delete_peer_fn(toks[1])
            if ok:
                self._log_event("sysop", f"{call} sysop/peer delete {toks[1]}")
                return self._render_string("sysop.peer_deleted", "Deleted peer {peer}.", peer=toks[1]) + "\r\n"
            return self._render_string("sysop.peer_missing", "No saved or live peer named {peer}.", peer=toks[1]) + "\r\n"
        if action == "connect":
            if len(toks) != 2:
                return self._string("sysop.peer_connect_usage", "Usage: sysop/peer connect <peer>") + "\r\n"
            desired = await self._link_desired_peers_fn() if self._link_desired_peers_fn else []
            row = next((r for r in desired if str(r.get("peer", "")).lower() == toks[1].lower()), None)
            if not row:
                return self._render_string("sysop.peer_saved_missing", "No saved peer named {peer}.", peer=toks[1]) + "\r\n"
            return await self._cmd_connect(call, f"{row.get('peer')} {row.get('dsn')}")
        if action == "disconnect":
            if len(toks) != 2:
                return self._string("sysop.peer_disconnect_usage", "Usage: sysop/peer disconnect <peer>") + "\r\n"
            return await self._cmd_disconnect(call, toks[1])
        return self._string("sysop.peer_usage", "Usage: sysop/peer <show|add|set|delete|connect|disconnect> ...") + "\r\n"

    async def _cmd_sysop_spotlimit(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/spotlimit")
        if denied:
            return denied
        usage = self._string("sysop.spotlimit_usage", "Usage: sysop/spotlimit <default|call> [off|default|<max_per_window> [window_seconds]]")
        toks = [t for t in (arg or "").split() if t]
        if not toks:
            return usage + "\r\n"
        target = toks[0].upper()
        now = int(datetime.now(timezone.utc).timestamp())
        if target == "DEFAULT":
            if len(toks) == 1:
                default_max = await self.store.get_user_pref(self.config.node.node_call, SPOT_THROTTLE_MAX_KEY)
                default_window = await self.store.get_user_pref(self.config.node.node_call, SPOT_THROTTLE_WINDOW_KEY)
                policy = await load_spot_throttle_policy(self.store, self.config.node.node_call, call)
                lines = [
                    self._string("sysop.spotlimit_defaults_title", "Spot throttle defaults:"),
                    self._render_string("sysop.spotlimit_enabled", "  Enabled: {value}", value="on" if policy.enabled else "off"),
                    self._render_string("sysop.spotlimit_default_max", "  Max Per Window: {value}", value=policy.max_per_window),
                    self._render_string("sysop.spotlimit_default_window", "  Window Seconds: {value}", value=policy.window_seconds),
                    self._render_string("sysop.spotlimit_stored_max", "  Stored Max Override: {value}", value=default_max or "(default)"),
                    self._render_string("sysop.spotlimit_stored_window", "  Stored Window Override: {value}", value=default_window or "(default)"),
                ]
                return "\r\n".join(lines) + "\r\n"
            action = toks[1].lower()
            if action == "off":
                await self.store.set_user_pref(self.config.node.node_call, SPOT_THROTTLE_MAX_KEY, "0", now)
                await self.store.set_user_pref(self.config.node.node_call, SPOT_THROTTLE_WINDOW_KEY, "0", now)
                self._log_event("sysop", f"{call} sysop/spotlimit default off")
                return self._string("sysop.spotlimit_defaults_disabled", "Spot throttle defaults disabled.") + "\r\n"
            if action == "default":
                await self.store.delete_user_pref(self.config.node.node_call, SPOT_THROTTLE_MAX_KEY)
                await self.store.delete_user_pref(self.config.node.node_call, SPOT_THROTTLE_WINDOW_KEY)
                self._log_event("sysop", f"{call} sysop/spotlimit default reset")
                return self._string("sysop.spotlimit_defaults_reset", "Spot throttle defaults reset.") + "\r\n"
            try:
                max_per_window = int(toks[1])
                window_seconds = int(toks[2]) if len(toks) > 2 else None
            except ValueError:
                return usage + "\r\n"
            if max_per_window < 0 or (window_seconds is not None and window_seconds < 0):
                return self._string("sysop.spotlimit_nonnegative", "sysop/spotlimit: values must be non-negative") + "\r\n"
            await self.store.set_user_pref(self.config.node.node_call, SPOT_THROTTLE_MAX_KEY, str(max_per_window), now)
            if window_seconds is not None:
                await self.store.set_user_pref(self.config.node.node_call, SPOT_THROTTLE_WINDOW_KEY, str(window_seconds), now)
            self._log_event(
                "sysop",
                f"{call} sysop/spotlimit default max={max_per_window}"
                + (f" window={window_seconds}" if window_seconds is not None else ""),
            )
            return self._render_string(
                "sysop.spotlimit_defaults_updated",
                "Spot throttle defaults updated: max={max_per_window}{window_suffix}",
                max_per_window=max_per_window,
                window_suffix=f" window={window_seconds}s" if window_seconds is not None else "",
            ) + "\r\n"
        if not is_valid_call(target):
            return usage + "\r\n"
        if len(toks) == 1:
            policy = await check_spot_throttle(self.store, self.config.node.node_call, target, now)
            lines = [
                self._render_string("sysop.spotlimit_user_title", "Spot throttle for {target}:", target=target),
                self._render_string("sysop.spotlimit_enabled", "  Enabled: {value}", value="on" if policy.enabled else "off"),
                self._render_string("sysop.spotlimit_user_exempt", "  Exempt: {value}", value="yes" if policy.exempt else "no"),
                self._render_string("sysop.spotlimit_user_privilege", "  Privilege: {value}", value=policy.privilege or "non-authenticated"),
                self._render_string("sysop.spotlimit_default_max", "  Max Per Window: {value}", value=policy.max_per_window),
                self._render_string("sysop.spotlimit_default_window", "  Window Seconds: {value}", value=policy.window_seconds),
                self._render_string("sysop.spotlimit_user_recent", "  Recent Count: {value}", value=policy.recent_count),
                self._render_string("sysop.spotlimit_user_scope", "  Override Scope: {value}", value=policy.override_scope or "default"),
            ]
            return "\r\n".join(lines) + "\r\n"
        action = toks[1].lower()
        if action == "off":
            await self.store.set_user_pref(target, SPOT_THROTTLE_EXEMPT_KEY, "on", now)
            self._log_event("sysop", f"{call} sysop/spotlimit {target} off")
            return self._render_string("sysop.spotlimit_disabled", "Spot throttle disabled for {target}.", target=target) + "\r\n"
        if action == "default":
            await self.store.delete_user_pref(target, SPOT_THROTTLE_EXEMPT_KEY)
            await self.store.delete_user_pref(target, SPOT_THROTTLE_MAX_KEY)
            await self.store.delete_user_pref(target, SPOT_THROTTLE_WINDOW_KEY)
            self._log_event("sysop", f"{call} sysop/spotlimit {target} reset")
            return self._render_string("sysop.spotlimit_default", "Spot throttle override cleared for {target}.", target=target) + "\r\n"
        try:
            max_per_window = int(toks[1])
            window_seconds = int(toks[2]) if len(toks) > 2 else None
        except ValueError:
            return usage + "\r\n"
        if max_per_window < 0 or (window_seconds is not None and window_seconds < 0):
            return self._string("sysop.spotlimit_nonnegative", "sysop/spotlimit: values must be non-negative") + "\r\n"
        await self.store.delete_user_pref(target, SPOT_THROTTLE_EXEMPT_KEY)
        await self.store.set_user_pref(target, SPOT_THROTTLE_MAX_KEY, str(max_per_window), now)
        if window_seconds is not None:
            await self.store.set_user_pref(target, SPOT_THROTTLE_WINDOW_KEY, str(window_seconds), now)
        self._log_event(
            "sysop",
            f"{call} sysop/spotlimit {target} max={max_per_window}"
            + (f" window={window_seconds}" if window_seconds is not None else ""),
        )
        return self._render_string(
            "sysop.spotlimit_user_updated",
            "Spot throttle updated for {target}: max={max_per_window}{window_suffix}",
            target=target,
            max_per_window=max_per_window,
            window_suffix=f" window={window_seconds}s" if window_seconds is not None else "",
        ) + "\r\n"

    async def _cmd_sysop_setaccess(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/setaccess")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        if len(toks) != 4:
            return self._string("sysop.setaccess_usage", "Usage: sysop/setaccess <call> <channel|all> <capability|all> <on|off>") + "\r\n"
        target = toks[0].upper()
        channel = toks[1].lower()
        capability = toks[2].lower()
        state = toks[3].lower()
        channels = self._access_channels()
        caps = self._access_capabilities()
        if not is_valid_call(target) or state not in {"on", "off"}:
            return self._string("sysop.setaccess_usage", "Usage: sysop/setaccess <call> <channel|all> <capability|all> <on|off>") + "\r\n"
        if channel in {"all", "a", "*"}:
            chosen_channels = channels
        elif channel in channels:
            chosen_channels = (channel,)
        else:
            return self._string("sysop.setaccess_usage", "Usage: sysop/setaccess <call> <channel|all> <capability|all> <on|off>") + "\r\n"
        if capability in {"all", "a", "*"}:
            chosen_caps = caps
        elif capability in caps:
            chosen_caps = (capability,)
        else:
            return self._string("sysop.setaccess_usage", "Usage: sysop/setaccess <call> <channel|all> <capability|all> <on|off>") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        for chosen_channel in chosen_channels:
            for chosen_cap in chosen_caps:
                await self.store.set_user_pref(target, self._access_pref_key(chosen_channel, chosen_cap), state, now)
        self._log_event("sysop", f"{call} sysop/setaccess {target} {channel} {capability} {state}")
        scope = "all channels" if channel in {"all", "a", "*"} else channel
        what = "all capabilities" if capability in {"all", "a", "*"} else capability
        state_text = "enabled" if state == "on" else "disabled"
        return self._render_string("sysop.setaccess_result", "{what} {state} for {target} on {scope}.", what=what, state=state_text, target=target, scope=scope) + "\r\n"

    async def _cmd_sysop_setprompt(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/setprompt")
        if denied:
            return denied
        template = (arg or "").strip()
        if not template:
            return self._string("sysop.setprompt_usage", "Usage: sysop/setprompt <prompt template>") + "\r\n"
        if len(template) > 256:
            return self._string("sysop.setprompt_too_long", "Prompt template must be 256 characters or fewer.") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(self.config.node.node_call, "prompt_template", template, now)
        self._log_event("sysop", f"{call} sysop/setprompt template={template}")
        return self._string("sysop.setprompt_updated", "Prompt template updated.") + "\r\n"

    async def _cmd_sysop_services(self, call: str, _arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/services")
        if denied:
            return denied
        if not self._component_status_fn:
            return self._string("sysop.services_unavailable", "Service status is unavailable because service control is not attached in this runtime.") + "\r\n"
        rows = await self._component_status_fn()
        if not rows:
            return self._string("sysop.services_empty", "No service status is available right now.") + "\r\n"
        lines = [self._string("sysop.services_title", "Service Status"), self._string("sysop.services_header", "Component   State   Detail")]
        for row in rows:
            component = str(row.get("component", "")).strip()
            state = str(row.get("state", "unknown")).strip()
            detail = str(row.get("detail", "")).strip()
            lines.append(self._render_string("sysop.services_row", "{component:<10} {state:<7} {detail}", component=component, state=state, detail=detail)[:80])
        return "\r\n".join(lines) + "\r\n"

    async def _cmd_sysop_restart(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop/restart")
        if denied:
            return denied
        target = (arg or "").strip().lower()
        if not target:
            return self._string("sysop.restart_usage", "Usage: sysop/restart <telnet|sysopweb|all>") + "\r\n"
        if not self._component_restart_fn:
            return self._string("sysop.services_unavailable", "Service control is unavailable in this runtime, so services cannot be restarted here.") + "\r\n"
        ok, msg = await self._component_restart_fn(target)
        self._log_event("control", f"{call} sysop/restart {target} ok={int(ok)}")
        return (msg.rstrip() + "\r\n") if ok else (msg.rstrip() + "\r\n")

    def _startup_command_allowed(self, text: str) -> bool:
        low = text.strip().lower()
        if not low:
            return False
        if low.startswith(("announce", "talk", "msg", "send", "reply", "connect", "disconnect", "wcy", "wwv", "wx")):
            return False
        if low.startswith(("set/startup", "unset/startup", "create/", "delete/", "load/")):
            return False
        allowed_prefixes = (
            "show/", "sh/", "set/", "unset/", "help", "?", "version", "users", "node", "cluster",
            "time", "date", "motd", "mail", "stat/",
        )
        return low.startswith(allowed_prefixes)

    async def _run_startup_commands(self, call: str) -> list[str]:
        prefs = await self._load_prefs_for_call(call)
        enabled = (prefs.get("startup", "off")).lower() in {"1", "on", "yes", "true"}
        if not enabled:
            return []
        rows = await self.store.list_startup_commands(call, limit=100)
        outputs: list[str] = []
        for r in rows:
            text = str(r["command"]).strip()
            if not self._startup_command_allowed(text):
                outputs.append(self._render_string("startup.skipped_unsafe", "[startup] skipped unsafe command: {command}", command=text) + "\r\n")
                continue
            keep_going, out = await self._execute_command(call, text)
            if out:
                rendered = out if out.endswith("\r\n") else out + "\r\n"
                if not rendered.startswith("\r\n"):
                    rendered = "\r\n" + rendered
                outputs.append(rendered)
            if not keep_going:
                outputs.append(self._string("startup.halted", "[startup] halted by command request") + "\r\n")
                break
        return outputs

    async def _cmd_set_startup(self, call: str, arg: str | None) -> str:
        target = call.upper()
        text = (arg or "").strip()
        if text:
            toks = [t for t in text.split() if t]
            if len(toks) >= 2 and is_valid_call(toks[0].upper()):
                target = toks[0].upper()
                text = " ".join(toks[1:]).strip()
        if target != call.upper():
            denied = await self._require_privilege(call, 2, "set/startup")
            if denied:
                return denied
        s = self._find_session(target)
        now = int(datetime.now(timezone.utc).timestamp())
        if not text:
            if s:
                s.vars["startup"] = "on"
            await self.store.set_user_pref(target, "startup", "on", now)
            return self._render_string("set.startup_enabled", "Startup commands enabled for {target}.", target=target) + "\r\n"
        low = text.lower()
        if low in {"on", "off"}:
            if s:
                s.vars["startup"] = low
            await self.store.set_user_pref(target, "startup", low, now)
            state = "enabled" if low == "on" else "disabled"
            return self._render_string("set.startup_state", "Startup commands {state} for {target}.", state=state, target=target) + "\r\n"
        if low == "clear":
            n = await self.store.clear_startup_commands(target)
            if s:
                s.vars["startup"] = "on"
            await self.store.set_user_pref(target, "startup", "on", now)
            return self._render_string("set.startup_cleared", "Cleared {count} startup command(s) for {target}.", count=n, target=target) + "\r\n"
        if low.startswith("del "):
            tok = text.split(maxsplit=1)[1].strip()
            if not tok.isdigit():
                return self._string("set.startup_usage", "Usage: set/startup del <id>") + "\r\n"
            removed = await self.store.remove_startup_command(target, int(tok))
            return self._render_string("set.startup_removed", "Removed {count} startup command(s) for {target}.", count=removed, target=target) + "\r\n"
        cmd_id = await self.store.add_startup_command(target, text, now)
        if s:
            s.vars["startup"] = "on"
        await self.store.set_user_pref(target, "startup", "on", now)
        return self._render_string("set.startup_added", "Added startup command #{command_id} for {target}.", command_id=cmd_id, target=target) + "\r\n"

    async def _cmd_set_user(self, call: str, arg: str | None) -> str:
        if not arg or not arg.strip():
            return self._string("user.set_usage", "Usage: set/user <call> [<field> <value>]") + "\r\n"
        toks = [t for t in arg.split() if t]
        target = toks[0].upper()
        if not is_valid_call(target):
            return self._string("user.set_usage", "Usage: set/user <call> [<field> <value>]") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        if len(toks) == 1:
            if target != call.upper():
                denied = await self._require_privilege(call, 2, "set/user")
                if denied:
                    return denied
            await self.store.upsert_user_registry(target, now)
            self._log_event("user", f"{call} set/user {target}")
            return self._render_string("user.set_created_or_updated", "User record created or updated for {target}.", target=target) + "\r\n"
        if len(toks) < 3:
            return self._string("user.set_usage", "Usage: set/user <call> [<field> <value>]") + "\r\n"
        field = toks[1].lower()
        value = " ".join(toks[2:]).strip()
        if not value:
            return self._string("user.set_usage", "Usage: set/user <call> [<field> <value>]") + "\r\n"
        if target != call.upper():
            denied = await self._require_privilege(call, 2, "set/user")
            if denied:
                return denied
        kwargs: dict[str, str] = {}
        if field in {"name", "display_name"}:
            kwargs["display_name"] = value
            fshow = "name"
        elif field == "address":
            kwargs["address"] = value
            fshow = "address"
        elif field == "qth":
            kwargs["qth"] = value
            fshow = "qth"
        elif field == "qra":
            kwargs["qra"] = value
            fshow = "qra"
        elif field == "email":
            kwargs["email"] = value
            fshow = "email"
        elif field == "privilege":
            denied = await self._require_privilege(call, 2, "set/user privilege")
            if denied:
                return denied
            actor_level = await self._privilege_level_for(call)
            req = self._PRIV_LEVELS.get(value.lower(), -1)
            if req > actor_level:
                return self._string("user.set_privilege_denied", "set/user privilege: cannot grant above your own level") + "\r\n"
            kwargs["privilege"] = value
            fshow = "privilege"
        elif field == "node_family":
            denied = await self._require_privilege(call, 2, "set/user node_family")
            if denied:
                return denied
            family = value.lower()
            if family not in {"pycluster", "dxspider", "dxnet", "arcluster", "clx"}:
                return self._string("user.set_node_family_usage", "Usage: set/user <call> node_family <pycluster|dxspider|dxnet|arcluster|clx>") + "\r\n"
            await self.store.upsert_user_registry(target, now)
            await self.store.set_user_pref(target, "node_family", family, now)
            self._log_event("user", f"{call} set/user {target} node_family={family}")
            return self._render_string("user.set_node_family_done", "node_family updated for {target}.", target=target) + "\r\n"
        else:
            return self._string("user.set_field_usage", "Usage: set/user <call> [name|address|qth|qra|email|privilege|node_family] <value>") + "\r\n"
        await self.store.upsert_user_registry(target, now, **kwargs)
        self._log_event("user", f"{call} set/user {target} {fshow}={value}")
        return self._render_string("user.set_field_done", "{field} updated for {target}.", field=fshow, target=target) + "\r\n"

    async def _cmd_set_contact_field(self, call: str, arg: str | None, field: str) -> str:
        if not arg or not arg.strip():
            return self._render_string("user.contact_usage", "Usage: set/{field} [<call>] <value>", field=field) + "\r\n"
        toks = [t for t in arg.split() if t]
        target = call.upper()
        value_toks = toks
        if len(toks) >= 2 and is_valid_call(toks[0].upper()) and any(ch.isalpha() for ch in toks[0]):
            target = toks[0].upper()
            value_toks = toks[1:]
        if target != call.upper():
            denied = await self._require_privilege(call, 2, f"set/{field}")
            if denied:
                return denied
        value = " ".join(value_toks).strip()
        if not value:
            return self._render_string("user.contact_usage", "Usage: set/{field} [<call>] <value>", field=field) + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        if field == "email":
            await self.store.upsert_user_registry(target, now, email=value)
            await mark_email_unverified(
                self.store,
                target,
                now_epoch=now,
                grace_logins=int(self.config.node.initial_grace_logins),
            )
        else:
            await self.store.upsert_user_registry(target, now, address=value)
        if target == call.upper():
            s = self._find_session(call)
            if s:
                s.vars[field] = value
            await self._persist_pref(call, field, value)
        self._log_event("user", f"{call} set/{field} {target} {value}")
        field_label = "Email" if field == "email" else "Address"
        return self._render_string("user.contact_done", "{field} updated for {target}.", field=field_label, target=target) + "\r\n"

    async def _cmd_set_privilege(self, call: str, arg: str | None) -> str:
        if not arg or not arg.strip():
            return self._string("user.privilege_usage", "Usage: set/privilege [<call>] <user|op|sysop>") + "\r\n"
        toks = [t for t in arg.split() if t]
        target = call.upper()
        idx = 0
        if len(toks) >= 2 and is_valid_call(toks[0].upper()):
            target = toks[0].upper()
            idx = 1
        level_name = toks[idx].lower()
        if level_name not in self._PRIV_LEVELS:
            return self._string("user.privilege_usage", "Usage: set/privilege [<call>] <user|op|sysop>") + "\r\n"
        denied = await self._require_privilege(call, 2, "set/privilege")
        if denied:
            return denied
        actor_level = await self._privilege_level_for(call)
        req_level = self._PRIV_LEVELS[level_name]
        if req_level > actor_level:
            return self._string("user.privilege_denied", "set/privilege: cannot grant above your own level") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.upsert_user_registry(target, now, privilege=level_name)
        if target == call.upper():
            s = self._find_session(call)
            if s:
                s.vars["privilege"] = level_name
            await self._persist_pref(call, "privilege", level_name)
        self._log_event("user", f"{call} set/privilege {target} {level_name}")
        return self._render_string("user.privilege_done", "Privilege for {target} set to {level}.", target=target, level=level_name) + "\r\n"

    async def _cmd_unset_privilege(self, call: str, arg: str | None) -> str:
        toks = [t for t in (arg or "").split() if t]
        target = call.upper()
        if toks and is_valid_call(toks[0].upper()):
            target = toks[0].upper()
        if target != call.upper():
            denied = await self._require_privilege(call, 2, "unset/privilege")
            if denied:
                return denied
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.upsert_user_registry(target, now, privilege="user")
        if target == call.upper():
            s = self._find_session(call)
            if s:
                s.vars["privilege"] = "user"
            await self._persist_pref(call, "privilege", "user")
        self._log_event("user", f"{call} unset/privilege {target}")
        return self._render_string("user.privilege_reset", "Privilege for {target} reset to user.", target=target) + "\r\n"

    async def _cmd_unset_bad_rule(self, call: str, arg: str | None, kind: str) -> str:
        target = (arg or "all").strip()
        removed = await self.store.remove_deny_rule(kind, target)
        self._log_event("badrule", f"{call} unset/{kind} {target} removed={removed}")
        return self._render_string("deny.unset_done", "Removed {count} {kind} entr{suffix}.", count=removed, kind=kind, suffix="y" if removed == 1 else "ies") + "\r\n"

    async def _cmd_unset_buddy(self, call: str, arg: str | None) -> str:
        target = (arg or "all").strip()
        removed = await self.store.remove_buddy(call, target)
        self._log_event("buddy", f"{call} unset/buddy {target} removed={removed}")
        return self._render_string("buddy.unset_done", "Removed {count} buddy entr{suffix} for {call}.", count=removed, suffix="y" if removed == 1 else "ies", call=call) + "\r\n"

    async def _cmd_delete_usdb(self, call: str, arg: str | None) -> str:
        target = call.upper()
        field: str | None = None
        toks = [t for t in (arg or "").split() if t]
        if toks:
            if is_valid_call(toks[0].upper()):
                target = toks[0].upper()
                if len(toks) >= 2:
                    field = toks[1].lower()
            else:
                field = toks[0].lower()
        removed = await self.store.delete_usdb_entries(target, field)
        what = field if field else "all"
        self._log_event("usdb", f"{call} delete/usdb {target} {what} removed={removed}")
        if field:
            if removed:
                return self._render_string("usdb.delete_field_done", "Removed USDB field {field} for {target}.", field=field, target=target) + "\r\n"
            return self._render_string("usdb.delete_field_missing", "USDB field {field} was not set for {target}.", field=field, target=target) + "\r\n"
        return self._render_string("usdb.delete_done", "Removed {count} USDB entr{suffix} for {target}.", count=removed, suffix="y" if removed == 1 else "ies", target=target) + "\r\n"

    async def _cmd_unset_var(self, call: str, arg: str | None) -> str:
        target = call.upper()
        key: str | None = None
        toks = [t for t in (arg or "").split() if t]
        if toks:
            if len(toks) >= 2 and is_valid_call(toks[0].upper()):
                target = toks[0].upper()
                key = toks[1].lower()
            elif is_valid_call(toks[0].upper()):
                target = toks[0].upper()
            else:
                key = toks[0].lower()
        removed = await self.store.delete_user_vars(target, key)
        what = key if key else "all"
        self._log_event("var", f"{call} unset/var {target} {what} removed={removed}")
        if key:
            if removed:
                return self._render_string("var.unset_done", "Variable {key} cleared for {target}.", key=key, target=target) + "\r\n"
            return self._render_string("var.unset_missing", "Variable {key} was not set for {target}.", key=key, target=target) + "\r\n"
        return self._render_string("var.unset_all_done", "Cleared {count} variable entr{suffix} for {target}.", count=removed, suffix="y" if removed == 1 else "ies", target=target) + "\r\n"

    async def _cmd_unset_uservar(self, call: str, arg: str | None) -> str:
        target = call.upper()
        key: str | None = None
        toks = [t for t in (arg or "").split() if t]
        if toks:
            if len(toks) >= 2 and is_valid_call(toks[0].upper()):
                target = toks[0].upper()
                key = toks[1].lower()
            elif is_valid_call(toks[0].upper()):
                target = toks[0].upper()
            else:
                key = toks[0].lower()
        if key and key != "all":
            key = f"uservar.{key}"
        removed = await self.store.delete_user_vars(target, key)
        what = key if key else "all"
        self._log_event("uservar", f"{call} unset/uservar {target} {what} removed={removed}")
        if key:
            short_key = key.removeprefix("uservar.")
            if removed:
                return self._render_string("uservar.unset_done", "User variable {key} cleared for {target}.", key=short_key, target=target) + "\r\n"
            return self._render_string("uservar.unset_missing", "User variable {key} was not set for {target}.", key=short_key, target=target) + "\r\n"
        return self._render_string("uservar.unset_all_done", "Cleared {count} user variable entr{suffix} for {target}.", count=removed, suffix="y" if removed == 1 else "ies", target=target) + "\r\n"

    async def _cmd_unset_startup(self, call: str, arg: str | None) -> str:
        target = call.upper()
        text = (arg or "").strip()
        if text:
            toks = [t for t in text.split() if t]
            if len(toks) >= 2 and is_valid_call(toks[0].upper()):
                target = toks[0].upper()
                text = " ".join(toks[1:]).strip()
        if target != call.upper():
            denied = await self._require_privilege(call, 2, "unset/startup")
            if denied:
                return denied
        s = self._find_session(target)
        low = text.lower()
        now = int(datetime.now(timezone.utc).timestamp())
        if not low or low in {"all", "clear"}:
            n = await self.store.clear_startup_commands(target)
            if s:
                s.vars["startup"] = "off"
            await self.store.set_user_pref(target, "startup", "off", now)
            return self._render_string("unset.startup_disabled_cleared", "Startup commands disabled for {target}; cleared {count} command(s).", target=target, count=n) + "\r\n"
        if s:
            s.vars["startup"] = "off"
        await self.store.set_user_pref(target, "startup", "off", now)
        return self._render_string("unset.startup_disabled", "Startup commands disabled for {target}.", target=target) + "\r\n"

    async def _cmd_unset_contact_field(self, call: str, arg: str | None, field: str) -> str:
        target = call.upper()
        toks = [t for t in (arg or "").split() if t]
        if toks and is_valid_call(toks[0].upper()) and any(ch.isalpha() for ch in toks[0]):
            target = toks[0].upper()
        if target != call.upper():
            denied = await self._require_privilege(call, 2, f"unset/{field}")
            if denied:
                return denied
        now = int(datetime.now(timezone.utc).timestamp())
        if field == "email":
            await self.store.upsert_user_registry(target, now, email="")
            await mark_email_unverified(
                self.store,
                target,
                now_epoch=now,
                grace_logins=int(self.config.node.initial_grace_logins),
            )
        else:
            await self.store.upsert_user_registry(target, now, address="")
        if target == call.upper():
            s = self._find_session(call)
            if s:
                s.vars[field] = ""
            await self._persist_pref(call, field, "")
        self._log_event("user", f"{call} unset/{field} {target}")
        field_label = "Email" if field == "email" else "Address"
        return self._render_string("profile.contact_unset", "{field} cleared for {target}.", field=field_label, target=target) + "\r\n"

    async def _cmd_delete_user(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "delete/user")
        if denied:
            return denied
        target = (arg or "").strip().upper()
        has_wildcard = any(ch in target for ch in "*?[")
        if not target or (not has_wildcard and not is_valid_call(target)):
            return self._string("user.delete_usage", "Usage: delete/user <call-or-pattern>") + "\r\n"
        matches = [target] if not has_wildcard else await self.store.match_user_registry_calls(target)
        if not matches:
            return self._render_string("user.delete_missing", "No user record found for {target}.", target=target) + "\r\n"
        removed_calls: list[str] = []
        for matched in matches:
            counts = await self.store.delete_user_account(matched)
            if any(int(v) > 0 for v in counts.values()):
                removed_calls.append(matched)
        self._log_event("user", f"{call} delete/user {target} removed={','.join(removed_calls) or 'none'}")
        if not removed_calls:
            return self._render_string("user.delete_missing", "No user record found for {target}.", target=target) + "\r\n"
        if len(removed_calls) == 1 and not has_wildcard:
            return self._render_string("user.delete_done", "User {target} removed.", target=removed_calls[0]) + "\r\n"
        return self._render_string("user.delete_many_done", "Removed {count} user(s): {calls}.", count=len(removed_calls), calls=", ".join(removed_calls)) + "\r\n"

    async def _cmd_create_user(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "create/user")
        if denied:
            return denied
        target = (arg or "").strip().upper()
        if not target or not is_valid_call(target):
            return self._string("user.create_usage", "Usage: create/user <call>") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.upsert_user_registry(target, now)
        self._log_event("user", f"{call} create/user {target}")
        return self._render_string("user.create_done", "User record created for {target}.", target=target) + "\r\n"

    async def _cmd_filter_clear(self, call: str, arg: str | None, family: str) -> str:
        parsed = self._parse_filter_target_and_slot(call, arg)
        if not parsed:
            return self._render_string("filters.clear_usage", "Usage: clear/{family} [<call>] [input] [<slot>|all]", family=family) + "\r\n"
        target, slot = parsed
        await self.store.clear_filter_rules(target, family, slot)
        fam = self._filters.setdefault(target, {}).setdefault(family, {})
        for act in ("accept", "reject"):
            fam.setdefault(act, [])
            if slot == "all":
                fam[act].clear()
            else:
                fam[act] = [r for r in fam[act] if r.slot != slot]
        self._log_event("filter", f"clear/{family} {target} {slot}")
        scope = "all slots" if slot == "all" else f"slot {slot}"
        return self._render_string("filters.clear_done", "Cleared {family} filters for {target} ({scope}).", family=family, target=target, scope=scope) + "\r\n"

    async def _cmd_filter_clear_action(self, call: str, arg: str | None, action: str) -> str:
        tokens = [token for token in str(arg or "").split() if token]
        if not tokens or tokens[0].lower() not in {"spots", "rbn", "announce", "route"}:
            return self._render_string(
                "filters.clear_action_usage",
                "Usage: clear/{action} <spots|rbn|announce|route> [<call>] [input] [<slot>|all]",
                action=action,
            ) + "\r\n"
        family = tokens.pop(0).lower()
        parsed = self._parse_filter_target_and_slot(call, " ".join(tokens) or None)
        if not parsed:
            return self._render_string(
                "filters.clear_action_usage",
                "Usage: clear/{action} <spots|rbn|announce|route> [<call>] [input] [<slot>|all]",
                action=action,
            ) + "\r\n"
        target, slot = parsed
        await self.store.clear_filter_rules(target, family, slot, action=action)
        rules = self._ensure_filter_store(target, family, action)
        if slot == "all":
            rules.clear()
        else:
            rules[:] = [rule for rule in rules if rule.slot != slot]
        self._log_event("filter", f"clear/{action} {family} {target} {slot}")
        scope = "all slots" if slot == "all" else f"slot {slot}"
        return self._render_string(
            "filters.clear_action_done",
            "Cleared {action} {family} filters for {target} ({scope}).",
            action=action,
            family=family,
            target=target,
            scope=scope,
        ) + "\r\n"

    async def _cmd_filter_clear_expr(self, call: str, arg: str | None, family: str, expr: str, label: str) -> str:
        parsed = self._parse_filter_target_and_slot(call, arg)
        if not parsed:
            return self._render_string("filters.clear_expr_usage", "Usage: clear/{label} [<call>] [input] [<slot>|all]", label=label) + "\r\n"
        target, slot = parsed
        if target not in self._filters:
            await self._load_filters_for_call(target)
        fam = self._filters.setdefault(target, {}).setdefault(family, {})
        kept: dict[str, list[FilterRule]] = {}
        removed = 0
        for act in ("accept", "reject"):
            current = fam.setdefault(act, [])
            next_rules: list[FilterRule] = []
            for r in current:
                rule_expr = r.expr.strip().lower()
                wanted_expr = expr.strip().lower()
                expr_matches = rule_expr == wanted_expr or (label == "rbn" and rule_expr.startswith(wanted_expr + " "))
                if (slot == "all" or r.slot == slot) and expr_matches:
                    removed += 1
                    continue
                next_rules.append(r)
            kept[act] = next_rules
        await self.store.clear_filter_rules(target, family, slot)
        now = int(datetime.now(timezone.utc).timestamp())
        for act in ("accept", "reject"):
            fam[act] = kept[act]
            for r in kept[act]:
                if slot == "all" or r.slot == slot:
                    await self.store.set_filter_rule(target, family, act, r.slot, r.expr, now)
        self._log_event("filter", f"clear/{label} {target} {slot} removed={removed}")
        scope = "all slots" if slot == "all" else f"slot {slot}"
        return self._render_string("filters.clear_expr_done", "Cleared {count} {label} filter entr{suffix} for {target} ({scope}).", count=removed, label=label, suffix="y" if removed == 1 else "ies", target=target, scope=scope) + "\r\n"

    async def _cmd_clear_dupefile(self, call: str, _arg: str | None) -> str:
        s = self._find_session(call)
        now = int(datetime.now(timezone.utc).timestamp())
        keys = ("dup_ann", "dup_eph", "dup_spots", "dup_wcy", "dup_wwv")
        for k in keys:
            if s:
                s.vars[k] = "off"
            await self.store.set_user_pref(call.upper(), k, "off", now)
        removed = await self.store.clear_spot_dupes()
        await self.store.set_spot_dupe_enabled(False)
        self._log_event("maint", f"{call} clear/dupefile reset={','.join(keys)}")
        return self._render_string("filters.dupefile_cleared", "Duplicate spot tracking reset; removed {count} cached duplicate entr{suffix}.", count=removed, suffix="y" if removed == 1 else "ies") + "\r\n"

    async def _cmd_set_dup_spots(self, call: str, arg: str | None) -> str:
        out = await self._cmd_set_named_var(call, arg, "dup_spots", "on")
        await self.store.set_spot_dupe_enabled(True)
        return out

    async def _cmd_unset_dup_spots(self, call: str, arg: str | None) -> str:
        out = await self._cmd_unset_named_var(call, arg, "dup_spots")
        await self.store.set_spot_dupe_enabled(False)
        return out

    def _load_target_call(self, call: str, arg: str | None) -> str:
        target = call.upper()
        text = (arg or "").strip()
        if text:
            tok = text.split()[0].upper()
            if is_valid_call(tok):
                target = tok
        return target

    async def _cmd_load_aliases(self, _call: str, _arg: str | None) -> str:
        reg = self._catalog_registry()
        grouped = sum(1 for k in reg if "/" in k)
        top_level = len(reg) - grouped
        direct_alias = len(self._direct_alias_map())
        return self._render_string("load.aliases", "Alias cache loaded: {commands} commands, {grouped} grouped, {top_level} top-level, {direct_aliases} direct aliases.", commands=len(reg), grouped=grouped, top_level=top_level, direct_aliases=direct_alias) + "\r\n"

    async def _cmd_load_badmsg(self, _call: str, _arg: str | None) -> str:
        words = await self.store.list_deny_rules("badword")
        noun = "entry" if len(words) == 1 else "entries"
        return self._render_string("load.badmsg", "Loaded {count} bad-message rule {noun}.", count=len(words), noun=noun) + "\r\n"

    async def _cmd_load_badwords(self, _call: str, _arg: str | None) -> str:
        words = await self.store.list_deny_rules("badword")
        noun = "entry" if len(words) == 1 else "entries"
        return self._render_string("load.badwords", "Loaded {count} bad-word rule {noun}.", count=len(words), noun=noun) + "\r\n"

    async def _cmd_load_bands(self, _call: str, _arg: str | None) -> str:
        total_spots = await self.store.count_spots()
        return self._render_string("load.bands", "Loaded {bands} band definitions with {spots} observed spot(s).", bands=len(BAND_RANGES), spots=total_spots) + "\r\n"

    async def _cmd_load_cmdcache(self, _call: str, _arg: str | None) -> str:
        reg = self._catalog_registry()
        groups = sorted({k.split("/", 1)[0] for k in reg if "/" in k})
        shortcuts = len(self._build_shortcut_catalog(reg))
        return self._render_string("load.cmdcache", "Command cache loaded: {commands} commands, {groups} groups, {shortcuts} shortcuts.", commands=len(reg), groups=len(groups), shortcuts=shortcuts) + "\r\n"

    async def _cmd_load_db(self, _call: str, _arg: str | None) -> str:
        dbp = Path(self.config.store.sqlite_path)
        size = dbp.stat().st_size if dbp.exists() else 0
        spots = await self.store.count_spots()
        registry = len(await self.store.list_user_registry(limit=2000))
        return self._render_string("load.db", "Database loaded from {path} ({size} bytes) with {spots} spots and {registry} registered user(s).", path=dbp, size=size, spots=spots, registry=registry) + "\r\n"

    async def _cmd_load_dxqsl(self, call: str, arg: str | None) -> str:
        target = self._load_target_call(call, arg)
        prefs = await self.store.list_user_prefs(target)
        exp = prefs.get("dxqsl_export_path", "")
        imp = prefs.get("dxqsl_import_path", "")
        lines = [
            f"DXQSL settings loaded for {target}:",
            f"  Export Enabled: {'yes' if exp else 'no'}",
            f"  Import Enabled: {'yes' if imp else 'no'}",
        ]
        return await self._format_console_lines(call, lines)

    async def _cmd_load_forward(self, call: str, arg: str | None) -> str:
        target = self._load_target_call(call, arg)
        prefs = await self.store.list_user_prefs(target)
        loaded = sum(
            1 for k in ("forward_lat", "forward_lon", "forward_opername") if (prefs.get(k) or "").strip()
        )
        return self._render_string("load.forward", "Forwarding settings loaded for {target} ({count} field(s)).", target=target, count=loaded) + "\r\n"

    async def _cmd_load_hops(self, _call: str, _arg: str | None) -> str:
        peers = 0
        inbound = 0
        if self._link_stats_fn:
            stats = await self._link_stats_fn()
            peers = len(stats)
            inbound = sum(1 for st in stats.values() if bool(st.get("inbound", False)))
        return self._render_string("load.hops", "Hop data loaded: {peers} peer(s), {inbound} inbound, {outbound} outbound.", peers=peers, inbound=inbound, outbound=max(0, peers - inbound)) + "\r\n"

    async def _cmd_load_keps(self, call: str, arg: str | None) -> str:
        target = self._load_target_call(call, arg)
        last = await self.store.get_user_pref(target, "keps_last_request_epoch")
        keps_path = str(getattr(self.config.satellite, "keps_path", "./data/keps.txt") or "").strip()
        count = len(load_tles(keps_path)) if keps_path else 0
        return self._render_string(
            "load.keps",
            "Keplerian request state loaded for {target}; last request epoch is {last}; TLE records: {count} from {path}.",
            target=target,
            last=last or "0",
            count=count,
            path=keps_path or "not configured",
        ) + "\r\n"

    async def _cmd_load_messages(self, call: str, arg: str | None) -> str:
        target = self._load_target_call(call, arg)
        total, unread = await self.store.message_counts(target)
        return self._render_string("load.messages", "Message state loaded for {target}: {total} total, {unread} unread.", target=target, total=total, unread=unread) + "\r\n"

    async def _cmd_load_prefixes(self, _call: str, _arg: str | None) -> str:
        rows = await self.store.latest_spots(limit=500)
        prefixes = sorted(
            {
                str(r["dx_call"]).split("/", 1)[0].strip().upper()[:3]
                for r in rows
                if str(r["dx_call"]).strip()
            }
        )
        sample = ",".join(prefixes[:8]) if prefixes else "-"
        return self._render_string("load.prefixes", "Loaded {count} observed prefix sample(s): {sample}.", count=len(prefixes), sample=sample) + "\r\n"

    async def _cmd_load_swop(self, call: str, arg: str | None) -> str:
        target = self._load_target_call(call, arg)
        rows = await self.store.list_startup_commands(target, limit=200)
        noun = "entry" if len(rows) == 1 else "entries"
        return self._render_string("load.swop", "Startup commands loaded for {target}: {count} {noun}.", target=target, count=len(rows), noun=noun) + "\r\n"

    async def _cmd_load_usdb(self, call: str, arg: str | None) -> str:
        target = self._load_target_call(call, arg)
        entries = await self.store.list_usdb_entries(target)
        noun = "entry" if len(entries) == 1 else "entries"
        return self._render_string("load.usdb", "USDB loaded for {target}: {count} {noun}.", target=target, count=len(entries), noun=noun) + "\r\n"

    async def _cmd_stat_user_direct(self, _call: str, _arg: str | None) -> str:
        noun = "session" if self.session_count == 1 else "sessions"
        return self._render_string("stat.user", "User session summary: {count} active {noun}.", count=self.session_count, noun=noun) + "\r\n"

    async def _cmd_stat_msg_direct(self, call: str, _arg: str | None) -> str:
        total, unread = await self.store.message_counts(call)
        return self._render_string("stat.msg", "Message summary: {total} total, {unread} unread.", total=total, unread=unread) + "\r\n"

    async def _cmd_stat_db_direct(self, _call: str, _arg: str | None) -> str:
        spots = await self.store.count_spots()
        reg = len(await self.store.list_user_registry(limit=1000))
        return self._render_string("stat.db", "The database currently holds {spots} stored spot(s) and {registry} registry record(s).", spots=spots, registry=reg) + "\r\n"

    async def _cmd_stat_channel_direct(self, _call: str, _arg: str | None) -> str:
        if not self._link_stats_fn:
            return self._string("stat.channel_empty", "Channel status: there are 0 peers, 0 inbound, 0 outbound, RX 0, TX 0, dropped 0, and 0 policy drops.") + "\r\n"
        stats = await self._link_stats_fn()
        rx = sum(int(st.get("parsed_frames", 0)) for st in stats.values())
        tx = sum(int(st.get("sent_frames", 0)) for st in stats.values())
        dropped = sum(int(st.get("dropped_frames", 0)) for st in stats.values())
        policy_drop = sum(int(st.get("policy_dropped", 0)) for st in stats.values())
        inbound = sum(1 for st in stats.values() if bool(st.get("inbound", False)))
        outbound = max(0, len(stats) - inbound)
        return self._render_string(
            "stat.channel",
            "Channel status: there {verb} {peers} {peer_word}, with {inbound} accepted, {outbound} dial-out, RX {rx}, TX {tx}, dropped {dropped}, and {policy_drop} policy drops.",
            verb="is" if len(stats) == 1 else "are",
            peers=len(stats),
            peer_word="peer" if len(stats) == 1 else "peers",
            inbound=inbound,
            outbound=outbound,
            rx=rx,
            tx=tx,
            dropped=dropped,
            policy_drop=policy_drop,
        ) + "\r\n"

    async def _cmd_stat_nodeconfig_direct(self, _call: str, _arg: str | None) -> str:
        prefs = await self.store.list_user_prefs(self.config.node.node_call)
        noun = "entry" if len(prefs) == 1 else "entries"
        return self._render_string("stat.nodeconfig", "Node configuration summary: {node} has {count} stored preference {noun}.", node=self.config.node.node_call, count=len(prefs), noun=noun) + "\r\n"

    async def _cmd_stat_pc19list_direct(self, _call: str, _arg: str | None) -> str:
        calls = sorted({s.call.upper() for s in self._sessions.values()})
        on = []
        for c in calls:
            v = (await self._get_pref(c, "routepc19") or "").strip().lower()
            if v in {"1", "on", "yes", "true"}:
                on.append(c)
        if not on:
            return self._string("stat.pc19list_empty", "PC19 routing is not enabled for any local calls.") + "\r\n"
        return self._render_string(
            "stat.pc19list",
            "PC19 routing is enabled for {count} {call_word}: {calls}.",
            count=len(on),
            call_word="call" if len(on) == 1 else "calls",
            calls=", ".join(on[:30]),
        ) + "\r\n"

    async def _cmd_stat_routenode_direct(self, _call: str, _arg: str | None) -> str:
        if not self._link_stats_fn:
            return self._string("stat.routenode_empty", "There are no route nodes right now: 0 inbound and 0 outbound.") + "\r\n"
        stats = await self._link_stats_fn()
        inbound = sum(1 for _n, st in stats.items() if bool(st.get("inbound", False)))
        outbound = max(0, len(stats) - inbound)
        return self._render_string("stat.routenode", "There are {total} route nodes: {inbound} accepted and {outbound} dial-out.", total=len(stats), inbound=inbound, outbound=outbound) + "\r\n"

    async def _cmd_stat_routeuser_direct(self, _call: str, _arg: str | None) -> str:
        users = self.session_count
        peers = len(await self._link_stats_fn()) if self._link_stats_fn else 0
        return self._render_string(
            "stat.routeuser",
            "There {verb} {users} active user {session_word} across {peers} peer {link_word}.",
            verb="is" if users == 1 else "are",
            users=users,
            session_word="session" if users == 1 else "sessions",
            peers=peers,
            link_word="link" if peers == 1 else "links",
        ) + "\r\n"

    async def _cmd_stat_userconfig_direct(self, call: str, _arg: str | None) -> str:
        prefs = await self.store.list_user_prefs(call)
        noun = "entry" if len(prefs) == 1 else "entries"
        return self._render_string("stat.userconfig", "{call} has {count} stored preference {noun}.", call=call.upper(), count=len(prefs), noun=noun) + "\r\n"

    async def _cmd_stat_named(self, _call: str, _arg: str | None, name: str) -> str:
        if name in {"spots", "spot"}:
            c = await self.store.count_spots()
            return self._render_string("stat.spots", "Spot summary: {count} stored spot{suffix}.", count=c, suffix="" if c == 1 else "s") + "\r\n"
        if name in {"users", "user"}:
            return self._render_string("stat.users", "User session summary: {count} active session{suffix}.", count=self.session_count, suffix="" if self.session_count == 1 else "s") + "\r\n"
        if name in {"msg", "messages"}:
            total, unread = await self.store.message_counts(_call)
            return self._render_string("stat.msg", "Message summary: {total} total, {unread} unread.", total=total, unread=unread) + "\r\n"
        if name in {"announce", "chat", "wcy", "wwv", "wx"}:
            c = len(await self.store.list_bulletins(name, limit=200))
            noun = "entry" if c == 1 else "entries"
            return self._render_string("stat.bulletin", "{name} summary: {count} stored {noun}.", name=name.upper(), count=c, noun=noun) + "\r\n"
        if name in {"route", "routes"}:
            if not self._link_stats_fn:
                return self._string("stat.route_empty", "There are no live peer links right now.") + "\r\n"
            stats = await self._link_stats_fn()
            return self._render_string("stat.route", "There {verb} {count} live peer link{suffix} right now.", verb="is" if len(stats) == 1 else "are", count=len(stats), suffix="" if len(stats) == 1 else "s") + "\r\n"
        if name in {"route_node"}:
            if not self._link_stats_fn:
                return self._string("stat.routenode_empty", "There are no route nodes right now: 0 inbound and 0 outbound.") + "\r\n"
            stats = await self._link_stats_fn()
            inbound = sum(1 for _n, st in stats.items() if bool(st.get("inbound", False)))
            outbound = max(0, len(stats) - inbound)
            return self._render_string("stat.routenode", "There are {total} route nodes: {inbound} accepted and {outbound} dial-out.", total=len(stats), inbound=inbound, outbound=outbound) + "\r\n"
        if name in {"route_user"}:
            users = self.session_count
            peers = len(await self._link_stats_fn()) if self._link_stats_fn else 0
            return self._render_string("stat.routeuser", "There {verb} {users} active user {session_word} across {peers} peer {link_word}.", verb="is" if users == 1 else "are", users=users, session_word="session" if users == 1 else "sessions", peers=peers, link_word="link" if peers == 1 else "links") + "\r\n"
        if name in {"pc19list"}:
            calls = sorted({s.call.upper() for s in self._sessions.values()})
            on = []
            for c in calls:
                v = (await self._get_pref(c, "routepc19") or "").strip().lower()
                if v in {"1", "on", "yes", "true"}:
                    on.append(c)
            if not on:
                return self._string("stat.pc19list_empty", "PC19 routing is not enabled for any local calls.") + "\r\n"
            return self._render_string("stat.pc19list", "PC19 routing is enabled for {count} {call_word}: {calls}.", count=len(on), call_word="call" if len(on) == 1 else "calls", calls=", ".join(on[:30])) + "\r\n"
        if name in {"queue", "channel"}:
            if not self._link_stats_fn:
                if name == "queue":
                    return self._string("stat.queue_empty", "Queue status: there are 0 peers, 0 queued items, RX 0, TX 0, dropped 0, and 0 policy drops.") + "\r\n"
                return self._string("stat.channel_empty", "Channel status: there are 0 peers, 0 inbound, 0 outbound, RX 0, TX 0, dropped 0, and 0 policy drops.") + "\r\n"
            stats = await self._link_stats_fn()
            rx = sum(int(st.get("parsed_frames", 0)) for st in stats.values())
            tx = sum(int(st.get("sent_frames", 0)) for st in stats.values())
            dropped = sum(int(st.get("dropped_frames", 0)) for st in stats.values())
            policy_drop = sum(int(st.get("policy_dropped", 0)) for st in stats.values())
            if name == "queue":
                queued = max(0, dropped + policy_drop)
                return self._render_string("stat.queue", "Queue status: there {verb} {peers} peer{peer_suffix}, {queued} queued item{queued_suffix}, RX {rx}, TX {tx}, dropped {dropped}, and {policy_drop} policy drops.", verb="is" if len(stats) == 1 else "are", peers=len(stats), peer_suffix="" if len(stats) == 1 else "s", queued=queued, queued_suffix="" if queued == 1 else "s", rx=rx, tx=tx, dropped=dropped, policy_drop=policy_drop) + "\r\n"
            inbound = sum(1 for st in stats.values() if bool(st.get("inbound", False)))
            outbound = max(0, len(stats) - inbound)
            return self._render_string("stat.channel", "Channel status: there {verb} {peers} {peer_word}, with {inbound} accepted, {outbound} dial-out, RX {rx}, TX {tx}, dropped {dropped}, and {policy_drop} policy drops.", verb="is" if len(stats) == 1 else "are", peers=len(stats), peer_word="peer" if len(stats) == 1 else "peers", inbound=inbound, outbound=outbound, rx=rx, tx=tx, dropped=dropped, policy_drop=policy_drop) + "\r\n"
        if name in {"db"}:
            spots = await self.store.count_spots()
            reg = len(await self.store.list_user_registry(limit=1000))
            return self._render_string("stat.db", "The database currently holds {spots} stored spot(s) and {registry} registry record(s).", spots=spots, registry=reg) + "\r\n"
        if name in {"userconfig"}:
            prefs = await self.store.list_user_prefs(_call)
            return self._render_string("stat.userconfig", "{call} has {count} stored preference {noun}.", call=_call.upper(), count=len(prefs), noun="entry" if len(prefs) == 1 else "entries") + "\r\n"
        if name in {"nodeconfig"}:
            prefs = await self.store.list_user_prefs(self.config.node.node_call)
            return self._render_string("stat.nodeconfig", "Node configuration summary: {node} has {count} stored preference {noun}.", node=self.config.node.node_call, count=len(prefs), noun="entry" if len(prefs) == 1 else "entries") + "\r\n"
        if name in {"proto", "protocol"}:
            if not self._link_stats_fn:
                return self._string("stat.proto_empty", "Protocol status: 0 peers, with 0 known, 0 ok, 0 degraded, 0 flapping, 0 stale, and 0 unknown.") + "\r\n"
            stats = await self._link_stats_fn()
            node_proto = await self._node_proto_map()
            now = int(datetime.now(timezone.utc).timestamp())
            stale_mins_default, _flap_threshold = self._proto_thresholds(node_proto)
            known = 0
            ok = 0
            degraded = 0
            flapping = 0
            stale = 0
            unknown = 0
            for peer in sorted(stats):
                state, _proto_txt, health = self._proto_state_for_peer(node_proto, peer)
                has_state = any(
                    state[k] for k in ("pc24_call", "pc24_flag", "pc50_call", "pc50_count", "pc51_to", "pc51_from", "pc51_value")
                )
                if not has_state:
                    unknown += 1
                    continue
                known += 1
                last_epoch = int(state["last_epoch"]) if state["last_epoch"].isdigit() else 0
                if last_epoch <= 0 or now - last_epoch > stale_mins_default * 60:
                    stale += 1
                elif health == "flapping":
                    flapping += 1
                elif health == "degraded":
                    degraded += 1
                elif health == "ok":
                    ok += 1
                else:
                    unknown += 1
            return self._render_string("stat.proto", "Protocol status: {peers} peers, with {known} known, {ok} ok, {degraded} degraded, {flapping} flapping, {stale} stale, and {unknown} unknown.", peers=len(stats), known=known, ok=ok, degraded=degraded, flapping=flapping, stale=stale, unknown=unknown) + "\r\n"
        if name in {"protohistory", "prothist"}:
            if not self._link_stats_fn:
                return self._string("stat.protohistory_empty", "Protocol history status: 0 peers, 0 with history, 0 events, and no last event.") + "\r\n"
            stats = await self._link_stats_fn()
            node_proto = await self._node_proto_map()
            pfilter = ((_arg or "").strip()).lower()
            total_events = 0
            with_history = 0
            last_epoch = 0
            for peer in sorted(stats):
                if pfilter and pfilter not in peer.lower():
                    continue
                state, _proto_txt, _health = self._proto_state_for_peer(node_proto, peer)
                hist = self._parse_proto_history(state.get("history", "[]"))
                if hist:
                    with_history += 1
                    total_events += len(hist)
                    ep = int(hist[-1].get("epoch", 0) or 0)
                    if ep > last_epoch:
                        last_epoch = ep
            peers_seen = sum(1 for p in stats if not pfilter or pfilter in p.lower())
            return self._render_string("stat.protohistory", "Protocol history status: {peers} peers, {with_history} with history, {events} events, and last epoch {last_epoch}.", peers=peers_seen, with_history=with_history, events=total_events, last_epoch=last_epoch) + "\r\n"
        if name in {"protoevents", "protev"}:
            node_proto = await self._node_proto_map()
            rows = self._collect_proto_events(node_proto, peer_filter=(_arg or "").strip(), limit=200)
            if not rows:
                return self._string("stat.protoevents_empty", "Protocol event status: 0 events across 0 keys.") + "\r\n"
            keys: dict[str, int] = {}
            for r in rows:
                k = str(r.get("key", ""))
                keys[k] = keys.get(k, 0) + 1
            top = sorted(keys.items(), key=lambda kv: (-kv[1], kv[0]))[:5]
            tops = ",".join(f"{k}:{v}" for k, v in top)
            return self._render_string("stat.protoevents", "Protocol event status: {events} events across {keys} keys. Top activity: {tops}.", events=len(rows), keys=len(keys), tops=tops) + "\r\n"
        if name in {"protoalerts", "protalerts"}:
            if not self._link_stats_fn:
                return self._string("stat.protoalerts_empty", "Protocol alert status: 0 total, 0 degraded, 0 flapping, 0 stale, and 0 acknowledged.") + "\r\n"
            stats = await self._link_stats_fn()
            node_cfg = await self._node_proto_map()
            now = int(datetime.now(timezone.utc).timestamp())
            stale_mins, _ = self._proto_thresholds(node_cfg)
            pfilter = ((_arg or "").strip()).lower()
            degraded = 0
            flapping = 0
            stale = 0
            acked = 0
            for peer in sorted(stats):
                if pfilter and pfilter not in peer.lower():
                    continue
                state, _proto_txt, health = self._proto_state_for_peer(node_cfg, peer)
                has_state = any(
                    state[k] for k in ("pc24_call", "pc24_flag", "pc50_call", "pc50_count", "pc51_to", "pc51_from", "pc51_value")
                )
                if not has_state:
                    continue
                last_epoch = int(state["last_epoch"]) if state["last_epoch"].isdigit() else 0
                ack_epoch = self._proto_alert_ack_epoch(node_cfg, peer)
                if ack_epoch > 0 and last_epoch > 0 and ack_epoch >= last_epoch:
                    acked += 1
                    continue
                if last_epoch <= 0 or now - last_epoch > stale_mins * 60:
                    stale += 1
                    continue
                if health == "flapping":
                    flapping += 1
                elif health == "degraded":
                    degraded += 1
            total = degraded + flapping + stale + acked
            return self._render_string("stat.protoalerts", "Protocol alert status: {total} total, {degraded} degraded, {flapping} flapping, {stale} stale, and {acked} acknowledged.", total=total, degraded=degraded, flapping=flapping, stale=stale, acked=acked) + "\r\n"
        if name in {"protoacks", "protacks"}:
            node_cfg = await self._node_proto_map()
            pfilter = ((_arg or "").strip()).lower()
            total = 0
            suppressed = 0
            expired = 0
            for k, v in sorted(node_cfg.items()):
                if not (k.startswith("proto.peer.") and k.endswith(".alert_ack_epoch")):
                    continue
                peer = k[len("proto.peer.") : -len(".alert_ack_epoch")]
                if pfilter and pfilter not in peer.lower():
                    continue
                try:
                    ack_epoch = int(v)
                except ValueError:
                    continue
                if ack_epoch <= 0:
                    continue
                total += 1
                last_raw = node_cfg.get(f"proto.peer.{peer}.last_epoch", "0")
                try:
                    last_epoch = int(last_raw)
                except ValueError:
                    last_epoch = 0
                if last_epoch > 0 and ack_epoch >= last_epoch:
                    suppressed += 1
                else:
                    expired += 1
            return self._render_string("stat.protoacks", "Protocol acknowledgement status: {total} total, {suppressed} suppressed, and {expired} expired.", total=total, suppressed=suppressed, expired=expired) + "\r\n"
        return self._render_string("stat.named_unknown", "There is no summary yet for stat/{name}. Try the related show command for more detail.", name=name) + "\r\n"

    def _keps_target_path(self) -> Path | None:
        keps_path = str(getattr(self.config.satellite, "keps_path", "./data/keps.txt") or "").strip()
        if not keps_path:
            return None
        target = Path(keps_path).expanduser()
        if not target.is_absolute():
            target = Path.cwd() / target
        return target

    def _keps_file_stale(self, target: Path, *, max_age_seconds: int = 7 * 24 * 60 * 60) -> bool:
        try:
            stat = target.stat()
        except OSError:
            return True
        return int(time.time()) - int(stat.st_mtime) >= max_age_seconds

    async def _download_keps_to_path(self, call: str, target: Path) -> tuple[int, Path]:
        try:
            text = _download_text_url(_DEFAULT_KEPS_URL)
            target.parent.mkdir(parents=True, exist_ok=True)
            tmp = target.with_name(f".{target.name}.tmp")
            tmp.write_text(text, encoding="utf-8")
            count = len(load_tles(tmp))
            if count <= 0:
                raise RuntimeError("no TLE records were found in the downloaded keps file")
            tmp.replace(target)
        except Exception:
            raise
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(call.upper(), "keps_last_request_epoch", str(now), now)
        await self.store.set_user_pref(call.upper(), "keps_last_update_epoch", str(now), now)
        await self.store.set_user_pref(call.upper(), "keps_last_status", "ok", now)
        await self.store.delete_user_pref(call.upper(), "keps_last_error")
        return count, target

    async def _refresh_keps_if_stale(self) -> None:
        target = self._keps_target_path()
        if target is None or not self._keps_file_stale(target):
            return
        call = normalize_call(self.config.node.node_call) or "NODE"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(call, "keps_last_auto_epoch", str(now), now)
        try:
            count, path = await self._download_keps_to_path(call, target)
        except Exception as exc:
            await self.store.set_user_pref(call, "keps_last_status", "failed", now)
            await self.store.set_user_pref(call, "keps_last_error", str(exc), now)
            self._log_event("keps", f"automatic keps update failed: {exc}")
            LOG.warning("automatic keps update failed target=%s: %s", target, exc)
            return
        self._log_event("keps", f"automatic keps update loaded {count} TLE record(s) into {path}")
        LOG.info("automatic keps update loaded %s TLE record(s) into %s", count, path)

    async def _keps_refresh_loop(self) -> None:
        while True:
            await self._refresh_keps_if_stale()
            await asyncio.sleep(6 * 60 * 60)

    async def _cmd_get_keps(self, call: str, _arg: str | None) -> str:
        target = self._keps_target_path()
        if target is None:
            return self._string("compat.keps_not_configured", "Keplerian elements update failed: satellite.keps_path is not configured.") + "\r\n"
        try:
            count, target = await self._download_keps_to_path(call, target)
        except Exception as exc:
            self._log_event("keps", f"{call} get/keps failed: {exc}")
            return self._render_string(
                "compat.keps_failed",
                "Keplerian elements update failed: {error}",
                error=str(exc),
            ) + "\r\n"
        self._log_event("keps", f"{call} get/keps")
        return self._render_string(
            "compat.keps_ok",
            "Keplerian elements request accepted. Updated {count} TLE record(s) in {path}.",
            count=count,
            path=str(target),
        ) + "\r\n"

    async def _cmd_debug_top(self, call: str, arg: str | None) -> str:
        text = (arg or "").strip().lower()
        if not text:
            return await self._cmd_show_named_status(call, None, "debug")
        if text in {"1", "on", "yes", "true"}:
            return await self._cmd_set_named_var(call, None, "debug", "on")
        if text in {"0", "off", "no", "false"}:
            return await self._cmd_unset_named_var(call, None, "debug")
        return self._string("debug.usage", "Usage: debug [on|off]") + "\r\n"

    async def _cmd_rcmd_top(self, call: str, arg: str | None) -> str:
        text = (arg or "").strip()
        if not text:
            return await self._cmd_show_rcmd_direct(call, None)
        return await self._cmd_set_named_var(call, text, "rcmd", "")

    async def _cmd_privilege_top(self, call: str, _arg: str | None) -> str:
        row = await self.store.get_user_registry(call)
        p = ""
        if row:
            p = str(row["privilege"] or "").strip().lower()
        if not p:
            p = (await self._get_pref(call, "privilege") or "").strip().lower()
        if not p:
            p = "user"
        return self._render_string("sysop.access_level", "Access level for {call}: {level}", call=call.upper(), level=p) + "\r\n"

    async def _cmd_save(self, call: str, _arg: str | None) -> str:
        now = int(datetime.now(timezone.utc).timestamp())
        writes = 0
        s = self._find_session(call)
        if s:
            desired: dict[str, str] = {
                "echo": "on" if s.echo else "off",
                "here": "on" if s.here else "off",
                "beep": "on" if s.beep else "off",
                "language": s.language,
                "profile": s.peer_profile,
                "catchup": "on" if s.catchup else "off",
            }
            desired.update({k: str(v) for k, v in s.vars.items()})
            for k, v in desired.items():
                cur = await self._get_pref(call, k)
                if cur != v:
                    await self.store.set_user_pref(call.upper(), k, v, now)
                    writes += 1
        await self.store.set_user_pref(call.upper(), "last_save_epoch", str(now), now)
        writes += 1
        self._log_event("save", f"{call} save writes={writes}")
        prefs = await self.store.list_user_prefs(call)
        spots = await self.store.count_spots()
        return self._render_string(
            "save.summary",
            "Saved {writes} item(s) for {call}: {prefs} preference(s) and {spots} stored spot(s).",
            writes=writes,
            call=call,
            prefs=len(prefs),
            spots=spots,
        ) + "\r\n"

    async def _cmd_dbdelkey(self, _call: str, arg: str | None) -> str:
        denied = await self._require_privilege(_call, 2, "dbdelkey")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        if len(toks) != 2:
            return self._string("db.delkey_usage", "Usage: dbdelkey <call> <key>") + "\r\n"
        target = toks[0].upper()
        key = toks[1].lower()
        removed = await self.store.delete_user_pref(target, key)
        self._log_event("db", f"{_call} dbdelkey {target} {key} removed={removed}")
        if removed:
            return self._render_string("db.delkey_removed", "Database key {key} removed for {target}.", key=key, target=target) + "\r\n"
        return self._render_string("db.delkey_missing", "Database key {key} was not present for {target}.", key=key, target=target) + "\r\n"

    async def _cmd_dbimport(self, _call: str, arg: str | None) -> str:
        denied = await self._require_privilege(_call, 2, "dbimport")
        if denied:
            return denied
        file_path = (arg or "").strip()
        if not file_path:
            return self._string("db.import_usage", "Usage: dbimport <file>") + "\r\n"
        path = Path(file_path)
        if not path.exists():
            return self._render_string("db.import_missing", "dbimport: file not found {path}", path=file_path) + "\r\n"
        try:
            imported, skipped = await import_spot_file(self.store, file_path)
        except Exception as exc:
            return self._render_string("db.import_error", "dbimport: {error}", error=exc) + "\r\n"
        self._log_event("db", f"{_call} dbimport {file_path} imported={imported} skipped={skipped}")
        return self._render_string("db.import_done", "Database import complete. Imported {imported} record(s); skipped {skipped}.", imported=imported, skipped=skipped) + "\r\n"

    async def _cmd_dbremove(self, _call: str, arg: str | None) -> str:
        denied = await self._require_privilege(_call, 2, "dbremove")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        if len(toks) != 2:
            return self._string("db.remove_usage", "Usage: dbremove <table> <call>") + "\r\n"
        table = toks[0].lower()
        target = toks[1].upper()
        if table not in {"user", "registry", "prefs", "vars", "usdb", "buddy", "startup", "filters"}:
            return self._string("db.remove_table_usage", "Usage: dbremove <table=user|registry|prefs|vars|usdb|buddy|startup|filters> <call>") + "\r\n"
        if table == "user":
            counts = await self.store.delete_user_account(target)
            removed = sum(counts.values())
            self._log_event(
                "db",
                f"{_call} dbremove user {target} removed={removed} "
                f"registry={counts.get('registry', 0)} prefs={counts.get('prefs', 0)} "
                f"vars={counts.get('vars', 0)} usdb={counts.get('usdb', 0)} "
                f"buddy={counts.get('buddy', 0)} startup={counts.get('startup', 0)} "
                f"filters={counts.get('filters', 0)}",
            )
            return self._render_string(
                "db.remove_user",
                "Removed {removed} stored item(s) for {target}: registry {registry}, preferences {prefs}, variables {vars}, USDB entries {usdb}, buddy entries {buddy}, startup commands {startup}, filters {filters}",
                removed=removed,
                target=target,
                registry=counts.get("registry", 0),
                prefs=counts.get("prefs", 0),
                vars=counts.get("vars", 0),
                usdb=counts.get("usdb", 0),
                buddy=counts.get("buddy", 0),
                startup=counts.get("startup", 0),
                filters=counts.get("filters", 0),
            ) + "\r\n"
        if table == "registry":
            removed = await self.store.delete_user_registry(target)
            self._log_event("db", f"{_call} dbremove registry {target} removed={removed}")
            return self._render_string("db.remove_registry", "Removed {removed} registry entr{suffix} for {target}.", removed=removed, suffix="y" if removed == 1 else "ies", target=target) + "\r\n"
        if table in {"prefs", "vars", "usdb", "buddy", "startup", "filters"}:
            counts = await self.store.delete_user_data(target, scopes={table})
            key_map = {
                "prefs": "prefs",
                "vars": "vars",
                "usdb": "usdb",
                "buddy": "buddy",
                "startup": "startup",
                "filters": "filters",
            }
            key = key_map[table]
            removed = int(counts.get(key, 0))
            self._log_event("db", f"{_call} dbremove {table} {target} removed={removed}")
            return self._render_string("db.remove_table", "Removed {removed} {table} entr{suffix} for {target}.", removed=removed, table=table, suffix="y" if removed == 1 else "ies", target=target) + "\r\n"

    async def _cmd_dxqsl_export(self, call: str, arg: str | None) -> str:
        path = (arg or "").strip() or f"/tmp/pycluster-dxqsl-export-{int(datetime.now(timezone.utc).timestamp())}.dat"
        p = Path(path)
        try:
            p.parent.mkdir(parents=True, exist_ok=True)
        except Exception as exc:
            return self._render_string("dxqsl.export_error", "dxqsl_export: {error}", error=exc) + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(call.upper(), "dxqsl_export_path", path, now)
        await self.store.set_user_pref(call.upper(), "dxqsl_export_epoch", str(now), now)
        return self._render_string("dxqsl.export_done", "DXQSL export written to {path}.", path=path) + "\r\n"

    async def _cmd_dxqsl_import(self, call: str, arg: str | None) -> str:
        path = (arg or "").strip()
        if not path:
            return self._string("dxqsl.import_usage", "Usage: dxqsl_import <file>") + "\r\n"
        if not Path(path).exists():
            return self._render_string("dxqsl.import_missing", "dxqsl_import: file not found {path}", path=path) + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(call.upper(), "dxqsl_import_path", path, now)
        await self.store.set_user_pref(call.upper(), "dxqsl_import_epoch", str(now), now)
        return self._render_string("dxqsl.import_done", "DXQSL import loaded from {path}.", path=path) + "\r\n"

    async def _cmd_init(self, call: str, _arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "init")
        if denied:
            return denied
        ctrl_denied = await self._require_control_enabled("init")
        if ctrl_denied:
            return ctrl_denied
        for sid, s in list(self._sessions.items()):
            try:
                await self._apply_prefs_to_session(s)
                await self._load_filters_for_call(s.call)
            except Exception:
                LOG.exception("init reload failed sid=%s call=%s", sid, s.call)
        self._log_event("control", f"{call} init")
        return self._render_string("control.init_done", "Reloaded preferences and filters for {count} session(s).", count=len(self._sessions)) + "\r\n"

    async def _cmd_rinit(self, call: str, _arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "rinit")
        if denied:
            return denied
        ctrl_denied = await self._require_control_enabled("rinit")
        if ctrl_denied:
            return ctrl_denied
        out = await self._cmd_init(call, None)
        if not self._servers:
            self._log_event("control", f"{call} rinit no-listener")
            return out.strip() + " " + self._string("control.rinit_skipped", "Listener restart skipped because telnet is not running.") + "\r\n"
        await self.rebind_listeners()
        self._log_event("control", f"{call} rinit listener-restarted")
        return out.strip() + " " + self._string("control.rinit_done", "Telnet listeners restarted.") + "\r\n"

    async def _cmd_shutdown(self, call: str, _arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "shutdown")
        if denied:
            return denied
        ctrl_denied = await self._require_control_enabled("shutdown")
        if ctrl_denied:
            return ctrl_denied
        self._log_event("control", f"{call} shutdown")
        if self._servers:
            await self.stop()
        ids = list(self._sessions.keys())
        await self._close_sessions(ids, "Server shutdown requested")
        return self._render_string("control.shutdown_done", "Shutdown requested: listener stopped, {count} session(s) closed.", count=len(ids)) + "\r\n"

    async def _cmd_kill(self, call: str, arg: str | None) -> tuple[bool, str]:
        denied = await self._require_privilege(call, 2, "kill")
        if denied:
            return True, denied
        ctrl_denied = await self._require_control_enabled("kill")
        if ctrl_denied:
            return True, ctrl_denied
        toks = [t for t in (arg or "").split() if t]
        if not toks:
            return True, self._string("control.kill_usage", "Usage: kill <call|all>") + "\r\n"
        target = toks[0].upper()
        ids: list[int] = []
        if self._is_all_token(target):
            ids = [sid for sid, s in self._sessions.items() if s.call != call.upper()]
        else:
            ids = [sid for sid, s in self._sessions.items() if s.call == target]
        closed = await self._close_sessions(ids, f"Disconnected by {call} using kill")
        self._log_event("control", f"{call} kill {target} closed={closed}")
        return True, self._render_string("control.kill_done", "Disconnected {count} session(s) for {target}.", count=closed, target=target) + "\r\n"

    async def _cmd_spoof(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "spoof")
        if denied:
            return denied
        ctrl_denied = await self._require_control_enabled("spoof")
        if ctrl_denied:
            return ctrl_denied
        text = (arg or "").strip()
        if not text:
            return self._string("control.spoof_usage", "Usage: spoof <call> <text> | spoof dx <spotter> <freq_khz> <dx_call> [info]") + "\r\n"
        toks = [t for t in text.split() if t]
        now = int(datetime.now(timezone.utc).timestamp())
        # Spot injection: spoof dx <spotter> <freq> <dxcall> [info...]
        if len(toks) >= 5 and toks[0].lower() == "dx":
            spotter = toks[1].upper()
            try:
                freq_khz = float(toks[2])
            except ValueError:
                return self._string("control.spoof_dx_usage", "Usage: spoof dx <spotter> <freq_khz> <dx_call> [info]") + "\r\n"
            dx_call = toks[3].upper()
            if not is_valid_call(spotter) or not is_valid_call(dx_call):
                return self._string("control.spoof_dx_usage", "Usage: spoof dx <spotter> <freq_khz> <dx_call> [info]") + "\r\n"
            info = " ".join(toks[4:])
            raw = "^".join(
                [
                    f"{freq_khz:.1f}",
                    dx_call,
                    str(now),
                    info,
                    spotter,
                    "226",
                    "226",
                    self.config.node.node_call,
                ]
            )
            spot = Spot(
                freq_khz=freq_khz,
                dx_call=dx_call,
                epoch=now,
                info=info,
                spotter=spotter,
                source_node=self.config.node.node_call,
                raw=raw,
            )
            inserted = await self.store.add_spot(spot, local=True)
            if inserted:
                await self.publish_spot(spot)
            if self._on_spot_fn and inserted:
                await self._on_spot_fn(spot)
            self._log_event("control", f"{call} spoof dx {spotter} {freq_khz:.1f} {dx_call}")
            return self._render_string("control.spoof_dx_done", "Injected DX spot {freq_khz:.1f} {dx_call} from {spotter}.", freq_khz=freq_khz, dx_call=dx_call, spotter=spotter) + "\r\n"
        # Message injection: spoof <from_call> <text...> (as chat bulletin)
        spoof_call = toks[0].upper()
        if not is_valid_call(spoof_call):
            return self._string("control.spoof_usage", "Usage: spoof <call> <text> | spoof dx <spotter> <freq_khz> <dx_call> [info]") + "\r\n"
        body = " ".join(toks[1:]).strip()
        if not body:
            return self._string("control.spoof_usage", "Usage: spoof <call> <text> | spoof dx <spotter> <freq_khz> <dx_call> [info]") + "\r\n"
        await self.store.add_bulletin("chat", spoof_call, "LOCAL", now, body)
        for s in self._sessions.values():
            if s.call != spoof_call:
                await self._write(s.writer, f"\r\nCHAT {spoof_call}: {body}\r\n")
        self._log_event("control", f"{call} spoof chat {spoof_call}: {body}")
        return self._render_string("control.spoof_chat_done", "Injected chat as {call}.", call=spoof_call) + "\r\n"

    def _control_pref_call(self) -> str:
        return self.config.node.node_call.upper()

    async def _control_enabled(self) -> bool:
        raw = await self._get_pref(self._control_pref_call(), "control.enabled")
        if raw is None or not raw.strip():
            return True
        return raw.strip().lower() in {"1", "on", "yes", "true", "enable", "enabled"}

    async def _require_control_enabled(self, action: str) -> str | None:
        if await self._control_enabled():
            return None
        return self._render_string("control.disabled", "{action} is currently disabled by system control policy. Use set/control on to enable it.", action=action) + "\r\n"

    async def _cmd_show_control(self, call: str, arg: str | None) -> str:
        explicit = False
        limit = 20
        reset = False
        toks = [t for t in (arg or "").split() if t]
        i = 0
        while i < len(toks):
            tok = toks[i].strip().lower()
            if tok in {"--reset", "reset"}:
                reset = True
                i += 1
                continue
            if tok.isdigit():
                explicit = True
                limit = max(1, min(int(tok), 200))
                i += 1
                continue
            return self._string("control.show_usage", "Usage: show/control [limit] [--reset]") + "\r\n"
        if reset:
            denied = await self._require_privilege(call, 2, "show/control --reset")
            if denied:
                return denied
            removed = sum(1 for e in self._events if e.category == "control")
            self._events = [e for e in self._events if e.category != "control"]
            self._log_event("control", f"{call} show/control --reset removed {removed}")
        if not explicit:
            page = await self._page_size_for(call)
            if page > 0:
                limit = min(limit, page)
        enabled = await self._control_enabled()
        state = "on" if enabled else "off"
        lines = [self._render_string("control.show_state", "System control is {state}.", state=state)]
        rows = [e for e in self._events if e.category == "control"][-limit:]
        if not rows:
            lines.append(self._string("control.show_empty", "Recent control events: none"))
            return await self._format_console_lines(call, lines)
        lines.append(self._render_string("control.show_count", "Recent control events: {count}", count=len(rows)))
        for e in rows:
            ts = datetime.fromtimestamp(e.epoch, tz=timezone.utc).strftime("%-d-%b-%Y %H%MZ")
            lines.append(self._render_string("control.event_row", "{timestamp} {text}", timestamp=ts, text=e.text))
        return await self._format_console_lines(call, lines)

    async def _cmd_set_control(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "set/control")
        if denied:
            return denied
        toks = [t for t in (arg or "").split() if t]
        if len(toks) != 1 or toks[0].lower() not in {"on", "off"}:
            return self._string("control.set_usage", "Usage: set/control <on|off>") + "\r\n"
        state = toks[0].lower()
        await self._persist_pref(self._control_pref_call(), "control.enabled", state)
        self._log_event("control", f"{call} set/control {state}")
        return self._render_string("control.set_done", "System control commands {state}.", state="enabled" if state == "on" else "disabled") + "\r\n"

    async def _cmd_unset_control(self, call: str, _arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "unset/control")
        if denied:
            return denied
        removed = await self.store.delete_user_pref(self._control_pref_call(), "control.enabled")
        self._log_event("control", f"{call} unset/control removed={removed}")
        return self._render_string("control.unset_done", "System control policy restored to its default enabled state. Overrides removed: {removed}.", removed=removed) + "\r\n"

    async def _cmd_nested_dispatch(self, call: str, arg: str | None, name: str) -> str:
        text = (arg or "").strip()
        if not text:
            return self._render_string("control.dispatch_usage", "Usage: {name} <command>", name=name) + "\r\n"
        low = text.lower()
        if low.startswith(("run ", "do ", "type ", "merge ", "kill", "shutdown", "rinit", "init")):
            return self._render_string("control.dispatch_nested", "{name}: nested control commands are not allowed.", name=name) + "\r\n"
        if not self._startup_command_allowed(text):
            return self._render_string("control.dispatch_denied", "{name}: that command is not allowed from this dispatcher.", name=name) + "\r\n"
        keep_going, out = await self._execute_command(call, text)
        if not keep_going:
            return self._render_string("control.dispatch_disconnect", "{name}: that command would disconnect the session and cannot be run here.", name=name) + "\r\n"
        return out or "\r\n"

    async def _cmd_dbcreate(self, call: str, _arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "dbcreate")
        if denied:
            return denied
        counts = await self.store.optimize()
        self._log_event(
            "db",
            f"{call} dbcreate spots={counts.get('spots', 0)} bulletins={counts.get('bulletins', 0)}",
        )
        return self._render_string(
            "db.create_done",
            "Database structures verified: {spots} spots, {messages} messages, {bulletins} bulletins, {prefs} preferences.",
            spots=counts.get("spots", 0),
            messages=counts.get("messages", 0),
            bulletins=counts.get("bulletins", 0),
            prefs=counts.get("user_prefs", 0),
        ) + "\r\n"

    async def _cmd_dbupdate(self, call: str, _arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "dbupdate")
        if denied:
            return denied
        counts = await self.store.optimize()
        self._log_event(
            "db",
            f"{call} dbupdate spots={counts.get('spots', 0)} messages={counts.get('messages', 0)}",
        )
        return self._render_string(
            "db.update_done",
            "Database refresh complete: {spots} spots, {messages} messages, {bulletins} bulletins, {prefs} preferences.",
            spots=counts.get("spots", 0),
            messages=counts.get("messages", 0),
            bulletins=counts.get("bulletins", 0),
            prefs=counts.get("user_prefs", 0),
        ) + "\r\n"

    async def _cmd_dbexport(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "dbexport")
        if denied:
            return denied
        now = int(datetime.now(timezone.utc).timestamp())
        path = (arg or "").strip() or f"/tmp/pycluster-export-{now}.sql"
        lines = await self.store.export_sql_dump(path)
        self._log_event("db", f"{call} dbexport {path} lines={lines}")
        return self._render_string("db.export_done", "Database export written to {path}. Export size: {lines} line(s).", path=path, lines=lines) + "\r\n"

    async def _cmd_export_users(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "export_users")
        if denied:
            return denied
        now = int(datetime.now(timezone.utc).timestamp())
        path = (arg or "").strip() or f"/tmp/pycluster-users-{now}.csv"
        rows = await self.store.export_users_csv(path)
        self._log_event("db", f"{call} export_users {path} rows={rows}")
        return self._render_string("db.export_users_done", "User export written to {path}. Exported {rows} row(s).", path=path, rows=rows) + "\r\n"

    async def _cmd_send_config(self, call: str, arg: str | None) -> str:
        text = (arg or "").strip()
        cfg = await self._cmd_show_configuration(call, None)
        if not text:
            return cfg
        denied = await self._require_privilege(call, 2, "send_config")
        if denied:
            return denied
        path = Path(text)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(cfg, encoding="utf-8")
        except Exception as exc:
            return self._render_string("config.send_error", "send_config: {error}", error=exc) + "\r\n"
        self._log_event("config", f"{call} send_config {path}")
        return self._render_string("config.send_done", "Configuration snapshot written to {path}.", path=path) + "\r\n"

    async def _cmd_pc(self, _call: str, _arg: str | None) -> str:
        supported = ("11", "24", "50", "61", "92", "93")
        text = (_arg or "").strip()
        if not text:
            prefs = await self._load_prefs_for_call(_call)
            route = prefs.get("routepc19", "off")
            lines = [
                self._string("pc.summary_title", "PC capability summary:"),
                self._render_string("pc.supported", "  Supported: {value}", value=",".join(f"PC{x}" for x in supported)),
                self._render_string("pc.route_pc19", "  Route PC19: {value}", value=route),
            ]
            return await self._format_console_lines(_call, lines)
        toks = [t for t in text.split() if t]
        tok = toks[0].upper().removeprefix("PC")
        if tok not in supported:
            return self._string("pc.usage", "Usage: pc [11|24|50|61|92|93]") + "\r\n"
        mapping = {
            "11": ("announce", "relay.announce"),
            "24": ("dx", "relay.spots"),
            "50": ("talk", "relay.chat"),
            "61": ("route", "routepc19"),
            "92": ("wcy", "relay.wcy"),
            "93": ("wwv", "relay.wwv"),
        }
        feature, pref_key = mapping[tok]
        if len(toks) >= 2:
            val = toks[1].strip().lower()
            if val not in {"on", "off"}:
                return self._string("pc.set_usage", "Usage: pc [11|24|50|61|92|93] [on|off]") + "\r\n"
            await self._persist_pref(_call.upper(), pref_key, val)
            self._log_event("pc", f"{_call} pc{tok} {val}")
        prefs = await self._load_prefs_for_call(_call)
        state = prefs.get(pref_key, "on" if pref_key.startswith("relay.") else "off")
        source = "user" if pref_key in prefs else "default"
        return self._render_string("pc.status", "PC{pc} support is available for {feature}; current state is {state} ({source}).", pc=tok, feature=feature, state=state, source=source) + "\r\n"

    async def _cmd_agwrestart(self, call: str, _arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "agwrestart")
        if denied:
            return denied
        now = int(datetime.now(timezone.utc).timestamp())
        node_call = self._control_pref_call()
        seq_raw = await self.store.get_user_pref(node_call, "agwrestart_count")
        try:
            seq = int(seq_raw or "0")
        except ValueError:
            seq = 0
        seq += 1
        await self.store.set_user_pref(node_call, "agwrestart_epoch", str(now), now)
        await self.store.set_user_pref(node_call, "agwrestart_count", str(seq), now)
        self._log_event("control", f"{call} agwrestart count={seq}")
        when = self._fmt_epoch_short(now)
        return self._render_string("control.agwrestart_done", "AGW restart requested at {when}. Restart request count: {seq}.", when=when, seq=seq) + "\r\n"

    async def _cmd_demonstrate(self, call: str, arg: str | None) -> str:
        text = (arg or "").strip()
        if not text:
            return self._string("control.demonstrate_usage", "Usage: demonstrate <command>") + "\r\n"
        low = text.lower()
        if low.startswith(("demonstrate", "run ", "do ", "type ", "merge ")):
            return self._string("control.demonstrate_nested", "demonstrate: nested dispatch is not allowed.") + "\r\n"
        if not self._startup_command_allowed(text):
            return self._string("control.demonstrate_denied", "demonstrate: that command is not allowed here.") + "\r\n"
        keep_going, out = await self._execute_command(call, text)
        if not keep_going:
            return self._string("control.demonstrate_disconnect", "demonstrate: that command would disconnect the session and cannot be run here.") + "\r\n"
        body = out if out else "\r\n"
        return self._render_string("control.demonstrate_echo", "demonstrate: {text}", text=text) + "\r\n" + body

    async def _cmd_sysop(self, call: str, arg: str | None) -> str:
        denied = await self._require_privilege(call, 2, "sysop")
        if denied:
            return denied
        text = (arg or "").strip()
        if not text:
            return await self._cmd_show_registered(call, call)
        first, _, rest = text.partition(" ")
        key = f"sysop/{first.lower()}"
        handler = self._build_registry().get(key)
        if not handler:
            return self._string("commands.unknown", "?") + "\r\n"
        return await handler(call, rest or None)

    async def _cmd_forward_latlong(self, call: str, arg: str | None) -> str:
        if not arg:
            return self._string("forward.latlong_usage", "Usage: forward/latlong <lat> <lon>") + "\r\n"
        toks = [t for t in arg.split() if t]
        if len(toks) != 2:
            return self._string("forward.latlong_usage", "Usage: forward/latlong <lat> <lon>") + "\r\n"
        try:
            lat = float(toks[0])
            lon = float(toks[1])
        except ValueError:
            return self._string("forward.latlong_usage", "Usage: forward/latlong <lat> <lon>") + "\r\n"
        if lat < -90 or lat > 90 or lon < -180 or lon > 180:
            return self._string("forward.latlong_range", "forward/latlong: range error (-90..90, -180..180)") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(call.upper(), "forward_lat", f"{lat:.4f}", now)
        await self.store.set_user_pref(call.upper(), "forward_lon", f"{lon:.4f}", now)
        await self.store.upsert_user_registry(call.upper(), now, qra=coords_to_locator(lat, lon))
        self._log_event("forward", f"{call} latlong {lat:.4f},{lon:.4f}")
        return self._render_string("forward.latlong_done", "Forward latitude/longitude set to {lat:.4f}, {lon:.4f}.", lat=lat, lon=lon) + "\r\n"

    async def _cmd_forward_opername(self, call: str, arg: str | None) -> str:
        text = (arg or "").strip()
        if not text:
            return self._string("forward.opername_usage", "Usage: forward/opername <text>") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.set_user_pref(call.upper(), "forward_opername", text, now)
        self._log_event("forward", f"{call} opername {text}")
        return self._render_string("forward.opername_done", "Forward operator name set to {text}.", text=text) + "\r\n"

    async def _cmd_ping(self, _call: str, arg: str | None) -> str:
        tgt = (arg or "").strip() or self.config.node.node_call
        return self._render_string("ping.reply", "PONG {target}", target=tgt) + "\r\n"

    async def _cmd_blank(self, _call: str, _arg: str | None) -> str:
        return "\r\n"

    async def _cmd_echo(self, _call: str, arg: str | None) -> str:
        return ((arg or "") + "\r\n") if arg else "\r\n"

    async def _cmd_who(self, call: str, arg: str | None) -> str:
        lines: list[str] = []
        if self._sessions:
            lines.append(self._string("who.users_title", "Connected users:"))
            for s in sorted(self._sessions.values(), key=lambda x: x.call):
                age = datetime.now(timezone.utc) - s.connected_at
                mins = int(age.total_seconds() // 60)
                lines.append(self._render_string("who.user_row", "  {call:<12} online {minutes:>4}m", call=s.call, minutes=mins))
        if self._link_stats_fn:
            stats = await self._link_stats_fn()
            if stats:
                lines.append(self._string("who.peers_title", "Connected peers:"))
                for name in sorted(stats):
                    st = stats[name]
                    direction = "inbound" if bool(st.get("inbound", False)) else "outbound"
                    profile = str(st.get("profile", "dxspider"))
                    lines.append(self._render_string("who.peer_row", "  {peer:<12} {direction:<8} profile {profile}", peer=name, direction=direction, profile=profile))
        if not lines:
            return self._string("who.empty", "No users or peers connected") + "\r\n"
        return await self._format_console_lines(call, lines)

    async def _cmd_apropos(self, _call: str, arg: str | None) -> str:
        needle = (arg or "").strip().lower()
        if not needle:
            return self._string("apropos.usage", "Usage: apropos <pattern>") + "\r\n"
        reg = self._catalog_registry()
        matches = sorted(k for k in reg if needle in k)
        visible: list[str] = []
        for cmd in matches:
            if await self._command_visible_for(_call, cmd):
                visible.append(cmd)
        if not matches:
            return self._render_string("apropos.no_match", "No commands match {needle}.", needle=needle) + "\r\n"
        if not visible:
            return self._render_string("apropos.no_visible", "No visible commands match {needle}.", needle=needle) + "\r\n"
        lines = [self._render_string("apropos.title", "Commands matching {needle} ({count}):", needle=needle, count=min(len(visible), 120))]
        lines.extend(f"  {cmd}" for cmd in visible[:120])
        return await self._format_console_lines(_call, lines)

    async def _cmd_directory(self, _call: str, _arg: str | None) -> str:
        lines = [
            self._string("directory.title", "Directories:"),
            self._render_string("directory.database", "  Database: {path}", path=self.config.store.sqlite_path),
            self._string("directory.log", "  Log: in-memory"),
            self._string("directory.filters", "  Filters: in-memory"),
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_dbshow(self, _call: str, _arg: str | None) -> str:
        dbp = Path(self.config.store.sqlite_path)
        table = ((_arg or "").strip().split() or ["summary"])[0].lower()
        spots = await self.store.count_spots()
        total_msg, unread_msg = await self.store.message_counts(_call)
        bulletins = {
            "announce": len(await self.store.list_bulletins("announce", limit=200)),
            "chat": len(await self.store.list_bulletins("chat", limit=200)),
            "wcy": len(await self.store.list_bulletins("wcy", limit=200)),
            "wwv": len(await self.store.list_bulletins("wwv", limit=200)),
            "wx": len(await self.store.list_bulletins("wx", limit=200)),
        }
        registry = len(await self.store.list_user_registry(limit=2000))
        prefs = len(await self.store.list_user_prefs(_call))
        filters = len(await self.store.list_filter_rules(_call))
        buddies = len(await self.store.list_buddies(_call))
        usdb = len(await self.store.list_usdb_entries(_call))
        size = dbp.stat().st_size if dbp.exists() else 0
        if table in {"spots", "spot"}:
            return self._render_string("dbshow.spots", "Spot database entries: {count}", count=spots) + "\r\n"
        if table in {"messages", "msg"}:
            return self._render_string("dbshow.messages", "Messages: {total} total, {unread} unread.", total=total_msg, unread=unread_msg) + "\r\n"
        if table in {"bulletins", "bulletin", "announce", "chat", "wcy", "wwv", "wx"}:
            if table in {"announce", "chat", "wcy", "wwv", "wx"}:
                return self._render_string("dbshow.bulletin_one", "{name} bulletins: {count}", name=table.upper(), count=bulletins[table]) + "\r\n"
            return self._render_string("dbshow.bulletins", "Bulletins: announce {announce}, chat {chat}, wcy {wcy}, wwv {wwv}, wx {wx}", announce=bulletins["announce"], chat=bulletins["chat"], wcy=bulletins["wcy"], wwv=bulletins["wwv"], wx=bulletins["wx"]) + "\r\n"
        if table in {"users", "registry", "user_registry"}:
            return self._render_string("dbshow.users", "Registered users: {count}", count=registry) + "\r\n"
        if table in {"prefs", "user_prefs"}:
            return self._render_string("dbshow.prefs", "Preferences for {call}: {count}", call=_call.upper(), count=prefs) + "\r\n"
        if table in {"filter", "filters"}:
            return self._render_string("dbshow.filters", "Filters for {call}: {count}", call=_call.upper(), count=filters) + "\r\n"
        if table in {"buddy", "buddies"}:
            return self._render_string("dbshow.buddies", "Buddies for {call}: {count}", call=_call.upper(), count=buddies) + "\r\n"
        if table in {"usdb"}:
            return self._render_string("dbshow.usdb", "USDB entries for {call}: {count}", call=_call.upper(), count=usdb) + "\r\n"
        lines = [
            self._render_string("dbshow.summary_title", "Database summary for {path}:", path=dbp),
            self._render_string("dbshow.size", "  Size: {size} bytes", size=size),
            self._render_string("dbshow.summary_spots", "  Spots: {count}", count=spots),
            self._render_string("dbshow.summary_messages", "  Messages: {total} total, {unread} unread", total=total_msg, unread=unread_msg),
            self._render_string("dbshow.summary_users", "  Registered Users: {count}", count=registry),
            self._render_string("dbshow.summary_announce", "  Announce Bulletins: {count}", count=bulletins["announce"]),
            self._render_string("dbshow.summary_chat", "  Chat Bulletins: {count}", count=bulletins["chat"]),
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_dbavail(self, _call: str, _arg: str | None) -> str:
        dbp = Path(self.config.store.sqlite_path)
        exists = dbp.exists()
        size = dbp.stat().st_size if exists else 0
        writable = dbp.parent.exists() and dbp.parent.is_dir()
        mode = "rw" if writable else "ro"
        lines = [
            f"SQLite database at {dbp}:",
            f"  Status: {'available' if exists else 'missing'}",
            f"  Mode: {mode}",
            f"  Size: {size} bytes",
        ]
        return await self._format_console_lines(_call, lines)

    async def _cmd_catchup(self, call: str, _arg: str | None, enable: bool) -> str:
        s = self._find_session(call)
        if not s:
            return self._string("session.not_found", "Session not found") + "\r\n"
        s.catchup = enable
        await self._persist_pref(call, "catchup", "on" if enable else "off")
        state = "enabled" if enable else "disabled"
        return self._render_string("catchup.state", "Catch-up on login {state} for {call}.", state=state, call=call) + "\r\n"

    async def _cmd_chat(self, call: str, arg: str | None) -> str:
        denied = await self._require_access(call, "telnet", "chat", "chat")
        if denied:
            return denied
        if not arg:
            return self._string("chat.usage", "Usage: chat <text>") + "\r\n"
        text = arg.strip()
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.add_bulletin("chat", call, "LOCAL", now, text)
        self._log_event("chat", f"{call}: {text}")
        delivered = 0
        for s in self._sessions.values():
            if s.call != call:
                await self._write(s.writer, f"\r\nCHAT {call}: {text}\r\n")
                delivered += 1
        if self._on_chat_fn:
            await self._on_chat_fn(call, text)
        return self._render_string("chat.delivered", "Chat delivered to {count} session(s).", count=delivered) + "\r\n"

    async def _cmd_join(self, call: str, arg: str | None) -> str:
        if not arg:
            return self._string("groups.join_usage", "Usage: join <group>") + "\r\n"
        grp = arg.split()[0].lower()
        s = self._find_session(call)
        if not s:
            return self._string("session.not_found", "Session not found") + "\r\n"
        cur = s.vars.get("groups.joined", "")
        vals = {x for x in cur.split(",") if x}
        vals.add(grp)
        joined = ",".join(sorted(vals))
        s.vars["groups.joined"] = joined
        await self._persist_pref(call, "groups.joined", joined)
        return self._render_string("groups.joined", "Joined group {group}.", group=grp) + "\r\n"

    async def _cmd_leave(self, call: str, arg: str | None) -> str:
        if not arg:
            return self._string("groups.leave_usage", "Usage: leave <group>") + "\r\n"
        grp = arg.split()[0].lower()
        s = self._find_session(call)
        if not s:
            return self._string("session.not_found", "Session not found") + "\r\n"
        cur = s.vars.get("groups.joined", "")
        vals = {x for x in cur.split(",") if x}
        vals.discard(grp)
        joined = ",".join(sorted(vals))
        s.vars["groups.joined"] = joined
        await self._persist_pref(call, "groups.joined", joined)
        return self._render_string("groups.left", "Left group {group}.", group=grp) + "\r\n"

    async def _cmd_post_bulletin(self, call: str, arg: str | None, name: str) -> str:
        denied = await self._require_access(call, "telnet", name, name)
        if denied:
            return denied
        if not arg:
            return self._render_string("bulletin.usage", "Usage: {name} <text>", name=name) + "\r\n"
        text = arg.strip()
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.add_bulletin(name, call, "LOCAL", now, text)
        self._log_event(name, f"{call}: {text}")
        await self.publish_bulletin(name, call, "LOCAL", text)
        if self._on_bulletin_fn:
            await self._on_bulletin_fn(name, call, "LOCAL", text)
        return self._render_string("bulletin.accepted", "{name}: accepted (local-safe)", name=name) + "\r\n"

    async def _cmd_post_wcy(self, call: str, arg: str | None) -> str:
        denied = await self._require_access(call, "telnet", "wcy", "wcy")
        if denied:
            return denied
        if not arg:
            return self._string(
                "bulletin.wcy_usage",
                "Usage: wcy k=<0-9>,expk=<0-9>,a=<0-400>,r=<0-500>,sf=<65-300>,sa=<state>,gmf=<state>,au=<state>",
            ) + "\r\n"
        text = arg.strip()
        canonical = canonicalize_wcy_text(text)
        body = canonical or text
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.add_bulletin("wcy", call, "LOCAL", now, body)
        self._log_event("wcy", f"{call}: {body}")
        await self.publish_bulletin("wcy", call, "LOCAL", body)
        if self._on_bulletin_fn:
            await self._on_bulletin_fn("wcy", call, "LOCAL", body)
        return self._string("bulletin.wcy_accepted", "WCY accepted (local-safe).") + "\r\n"

    async def _cmd_post_wwv(self, call: str, arg: str | None) -> str:
        denied = await self._require_access(call, "telnet", "wwv", "wwv")
        if denied:
            return denied
        if not arg:
            return self._string(
                "bulletin.wwv_usage",
                "Usage: wwv sf=<65-300>,a=<0-400>,k=<0-9>,<forecast text>",
            ) + "\r\n"
        text = arg.strip()
        canonical = canonicalize_wwv_text(text)
        body = canonical or text
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.add_bulletin("wwv", call, "LOCAL", now, body)
        self._log_event("wwv", f"{call}: {body}")
        await self.publish_bulletin("wwv", call, "LOCAL", body)
        if self._on_bulletin_fn:
            await self._on_bulletin_fn("wwv", call, "LOCAL", body)
        return self._string("bulletin.wwv_accepted", "WWV accepted (local-safe).") + "\r\n"

    async def _cmd_connect(self, _call: str, arg: str | None) -> str:
        if not self._link_connect_fn:
            return self._string("links.connect_unavailable", "Node-link connect unavailable") + "\r\n"
        if not arg:
            return self._string("links.connect_usage", "Usage: connect <peer> <dsn|host port>") + "\r\n"
        toks = [t for t in arg.split() if t]
        if len(toks) < 2:
            return self._string("links.connect_usage", "Usage: connect <peer> <dsn|host port>") + "\r\n"
        peer = toks[0]
        if len(toks) >= 3 and "://" not in toks[1]:
            host = toks[1]
            port = toks[2]
            if not port.isdigit():
                return self._string("links.connect_host_usage", "Usage: connect <peer> <host> <port>") + "\r\n"
            dsn = f"tcp://{host}:{int(port)}"
        else:
            dsn = " ".join(toks[1:])
        try:
            await self._link_connect_fn(peer, dsn)
            transport, path_hint = describe_transport_dsn(dsn)
            safe_dsn = " ".join(part for part in (transport, path_hint) if part and part != dsn).strip()
            safe_dsn = safe_dsn or transport or "configured endpoint"
            self._log_event("connect", f"{peer} {safe_dsn}")
            return self._render_string("links.connect_started", "Connection attempt started for {peer} ({dsn}).", peer=peer, dsn=safe_dsn) + "\r\n"
        except Exception as exc:
            return self._render_string("links.connect_failed", "Connection to {peer} failed: {error}", peer=peer, error=exc) + "\r\n"

    async def _cmd_disconnect(self, _call: str, arg: str | None) -> str:
        if not self._link_disconnect_fn:
            return self._string("links.disconnect_unavailable", "Node-link disconnect unavailable") + "\r\n"
        peer = (arg or "").strip()
        if not peer:
            return self._string("links.disconnect_usage", "Usage: disconnect <peer>") + "\r\n"
        ok = await self._link_disconnect_fn(peer)
        if ok:
            self._log_event("disconnect", peer)
            return self._render_string("links.disconnect_done", "Disconnected {peer}.", peer=peer) + "\r\n"
        return self._render_string("links.disconnect_missing", "Peer {peer} was not found.", peer=peer) + "\r\n"

    async def _cmd_links(self, call: str, arg: str | None) -> str:
        return await self._cmd_show_links(call, arg)

    async def _cmd_announce(self, call: str, arg: str | None, scope: str = "LOCAL") -> str:
        denied = await self._require_access(call, "telnet", "announce", "announce")
        if denied:
            return denied
        text = (arg or "").strip()
        if not text:
            return self._string("announce.usage", "Usage: announce [full|sysop] <text>") + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        await self.store.add_bulletin("announce", call, scope, now, text)
        self._log_event("announce", f"{scope} {call}: {text}")
        await self.publish_bulletin("announce", call, scope, text)
        if self._on_bulletin_fn:
            await self._on_bulletin_fn("announce", call, scope, text)
        return self._render_string("announce.accepted", "Announcement accepted ({scope}): {text}", scope=scope.lower(), text=text) + "\r\n" + self._render_string("announce.accepted_alias", "announce/{scope} accepted: {text}", scope=scope.lower(), text=text) + "\r\n"

    async def _cmd_post_dx_spot(self, call: str, arg: str | None) -> str:
        denied = await self._require_access(call, "telnet", "spots", "dx")
        if denied:
            return denied
        if not arg:
            return self._string("dx.usage", "Usage: dx <freq_khz> <dx_call> [info]") + "\r\n"
        toks = [t for t in arg.split() if t]
        if len(toks) < 2:
            return self._string("dx.usage", "Usage: dx <freq_khz> <dx_call> [info]") + "\r\n"
        try:
            freq_khz = float(toks[0])
        except ValueError:
            return self._string("dx.usage", "Usage: dx <freq_khz> <dx_call> [info]") + "\r\n"
        dx_call = toks[1].upper()
        if not is_valid_call(dx_call):
            return self._string("dx.usage", "Usage: dx <freq_khz> <dx_call> [info]") + "\r\n"
        info = " ".join(toks[2:]) if len(toks) > 2 else ""
        now = int(datetime.now(timezone.utc).timestamp())
        throttle = await check_spot_throttle(self.store, self.config.node.node_call, call, now)
        if throttle.enabled and throttle.recent_count >= throttle.max_per_window:
            self._log_event(
                "spot",
                f"{call} dx throttled count={throttle.recent_count} max={throttle.max_per_window} window={throttle.window_seconds}",
            )
            return self._render_string("dx.rate_limited", "dx: rate limited ({max_per_window} spots per {window_seconds}s)", max_per_window=throttle.max_per_window, window_seconds=throttle.window_seconds) + "\r\n"
        source_node = self.config.node.node_call
        raw = "^".join(
            [
                f"{freq_khz:.1f}",
                dx_call,
                str(now),
                info,
                call.upper(),
                "226",
                "226",
                source_node,
            ]
        )
        spot = Spot(
            freq_khz=freq_khz,
            dx_call=dx_call,
            epoch=now,
            info=info,
            spotter=call.upper(),
            source_node=source_node,
            raw=raw,
        )
        inserted = await self.store.add_spot(spot, local=True)
        if not inserted:
            self._log_event("spot", f"{call} dx rejected {freq_khz:.1f} {dx_call} {info}")
            return self._render_string(
                "dx.rejected",
                "Spot was not accepted because it matched duplicate or deny policy: {freq_khz:.1f} kHz {dx_call}.",
                freq_khz=freq_khz,
                dx_call=dx_call,
            ) + "\r\n"
        await self.publish_spot(spot)
        if self._on_spot_fn:
            await self._on_spot_fn(spot)
        self._log_event("spot", f"{call} dx {freq_khz:.1f} {dx_call} {info}")
        return self._render_string("dx.posted", "Spot posted on {freq_khz:.1f} kHz for {dx_call}.", freq_khz=freq_khz, dx_call=dx_call) + "\r\n"

    async def _cmd_talk(self, call: str, arg: str | None) -> str:
        denied = await self._require_access(call, "telnet", "chat", "talk")
        if denied:
            return denied
        if not arg:
            return self._string("talk.usage", "Usage: talk <call|all> <text>") + "\r\n"
        toks = arg.split()
        if len(toks) < 2:
            return self._string("talk.usage", "Usage: talk <call|all> <text>") + "\r\n"
        target = toks[0].upper()
        route_node: str | None = None
        text_tokens = toks[1:]
        if len(toks) >= 3 and is_valid_call(toks[1].upper()):
            route_node = toks[1].upper()
            text_tokens = toks[2:]
        text = " ".join(text_tokens)
        if not text:
            return self._string("talk.usage", "Usage: talk <call|all> [node] <text>") + "\r\n"
        delivered = 0
        if target == "ALL":
            for s in self._sessions.values():
                if s.call != call:
                    await self._write(s.writer, f"\r\nTALK {call}: {text}\r\n")
                    delivered += 1
        else:
            t = self._find_session(target)
            if t:
                await self._write(t.writer, f"\r\nTALK {call}: {text}\r\n")
                delivered = 1
        relayed = 0
        if target != "ALL" and self._on_talk_fn:
            relayed = await self._on_talk_fn(call, target, text, route_node)
        self._log_event("talk", f"{call}->{target}: {text}")
        if relayed > 0 and delivered <= 0:
            return self._render_string("talk.routed", "Talk routed to {count} node link(s).", count=relayed) + "\r\n"
        if relayed > 0:
            return self._render_string("talk.delivered_routed", "Talk delivered to {count} session(s), routed to {links} node link(s).", count=delivered, links=relayed) + "\r\n"
        return self._render_string("talk.delivered", "Talk delivered to {count} session(s).", count=delivered) + "\r\n"

    async def _cmd_msg(self, call: str, arg: str | None) -> str:
        denied = await self._require_access(call, "telnet", "chat", "msg")
        if denied:
            return denied
        if not arg:
            return self._string("messages.msg_usage", "Usage: msg <call|all> <text>") + "\r\n"
        toks = arg.split()
        if len(toks) < 2:
            return self._string("messages.msg_usage", "Usage: msg <call|all> <text>") + "\r\n"
        target = toks[0].upper()
        text = " ".join(toks[1:])
        now = int(datetime.now(timezone.utc).timestamp())
        route_node = ""
        state = "local"
        if target != "ALL":
            reg = await self.store.get_user_registry(target)
            home_node = str(reg["home_node"] or "").strip().upper() if reg else ""
            if home_node and home_node != normalize_call(self.config.node.node_call):
                route_node = home_node
                state = "pending"
        msg_id = await self.store.add_message(
            sender=call,
            recipient=target,
            epoch=now,
            body=text,
            parent_id=None,
            origin_node=normalize_call(self.config.node.node_call),
            route_node=route_node,
            delivery_state=state,
        )
        delivered = 0
        if target == "ALL":
            for s in self._sessions.values():
                if s.call != call:
                    await self._write(s.writer, f"\r\nMSG#{msg_id} {call}: {text}\r\n")
                    delivered += 1
        else:
            delivered = await self.publish_message(target, call, text, msg_id)
            if delivered:
                await self.store.set_message_delivery(msg_id, "delivered", delivered_epoch=now)
            elif route_node and self._on_message_fn:
                await self._on_message_fn(call, target, text, msg_id, None)
        self._log_event("msg", f"{call}->{target}: {text}")
        row = await self.store.get_message(msg_id)
        final_state = str(row["delivery_state"] or state) if row else state
        return self._render_string(
            "messages.msg_delivered",
            "Message #{message_id} delivered to {delivered} session(s). Delivery state: {state}",
            message_id=msg_id,
            delivered=delivered,
            state=final_state,
        ) + "\r\n"

    async def _cmd_send(self, call: str, arg: str | None) -> str:
        return await self._cmd_msg(call, arg)

    async def _cmd_read(self, call: str, arg: str | None) -> str:
        if not arg:
            rows = await self.store.list_messages(call, limit=20)
            if not rows:
                return self._string("messages.read_empty", "No messages.") + "\r\n"
            lines: list[str] = []
            for r in rows:
                ts = datetime.fromtimestamp(int(r["epoch"]), tz=timezone.utc).strftime("%-d-%b %H%MZ")
                flag = "N" if r["read_epoch"] is None else "R"
                status = str(r["delivery_state"] or "local")[:10]
                lines.append(self._render_string("messages.read_header_row", "{id:>5} {flag} {timestamp} {status:<10} {sender:<10} {body}", id=int(r['id']), flag=flag, timestamp=ts, status=status, sender=str(r['sender']), body=str(r['body'])[:38]))
            return await self._format_console_lines(call, lines)

        tok = arg.split()[0]
        if not tok.isdigit():
            return self._string("messages.read_usage", "Usage: read [<msg_id>]") + "\r\n"
        msg_id = int(tok)
        row = await self.store.get_message_for_recipient(call, msg_id)
        if not row:
            return self._render_string("messages.read_missing", "No such message: {message_id}", message_id=msg_id) + "\r\n"
        now = int(datetime.now(timezone.utc).timestamp())
        if row["read_epoch"] is None:
            await self.store.mark_message_read(msg_id, now)
        ts = datetime.fromtimestamp(int(row["epoch"]), tz=timezone.utc).strftime("%-d-%b-%Y %H%MZ")
        lines = [
            self._render_string("messages.read_title", "Message #{message_id}", message_id=int(row["id"])),
            self._render_string("messages.read_from", "  From: {sender}", sender=row["sender"]),
            self._render_string("messages.read_to", "  To: {recipient}", recipient=row["recipient"]),
            self._render_string("messages.read_at", "  At: {timestamp}", timestamp=ts),
            self._render_string("messages.read_state", "  State: {state}", state=row["delivery_state"] or "local"),
            self._render_string("messages.read_body", "  Body: {body}", body=row["body"]),
        ]
        return await self._format_console_lines(call, lines)

    async def _cmd_reply(self, call: str, arg: str | None) -> str:
        if not arg:
            return self._string("messages.reply_usage", "Usage: reply <msg_id> <text>") + "\r\n"
        toks = arg.split()
        if len(toks) < 2 or not toks[0].isdigit():
            return self._string("messages.reply_usage", "Usage: reply <msg_id> <text>") + "\r\n"
        parent_id = int(toks[0])
        body = " ".join(toks[1:])
        parent = await self.store.get_message_for_recipient(call, parent_id)
        if not parent:
            return self._render_string("messages.read_missing", "No such message: {message_id}", message_id=parent_id) + "\r\n"
        target = str(parent["sender"]).upper()
        now = int(datetime.now(timezone.utc).timestamp())
        route_node = ""
        state = "local"
        reg = await self.store.get_user_registry(target)
        home_node = str(reg["home_node"] or "").strip().upper() if reg else ""
        if home_node and home_node != normalize_call(self.config.node.node_call):
            route_node = home_node
            state = "pending"
        new_id = await self.store.add_message(
            sender=call,
            recipient=target,
            epoch=now,
            body=body,
            parent_id=parent_id,
            origin_node=normalize_call(self.config.node.node_call),
            route_node=route_node,
            delivery_state=state,
        )
        delivered = await self.publish_message(target, call, body, new_id, parent_id=parent_id)
        if delivered:
            await self.store.set_message_delivery(new_id, "delivered", delivered_epoch=now)
        elif route_node and self._on_message_fn:
            await self._on_message_fn(call, target, body, new_id, parent_id)
        self._log_event("reply", f"{call}->{target} parent={parent_id}: {body}")
        row = await self.store.get_message(new_id)
        final_state = str(row["delivery_state"] or state) if row else state
        return self._render_string(
            "messages.reply_delivered",
            "Reply #{message_id} delivered to {delivered} session(s). Delivery state: {state}",
            message_id=new_id,
            delivered=delivered,
            state=final_state,
        ) + "\r\n"

    async def _cmd_show_msg_status(self, call: str, _arg: str | None) -> str:
        total, unread = await self.store.message_counts(call)
        inbox = await self.store.message_state_counts(call)
        outbox = await self.store.sent_message_state_counts(call)
        inbox_txt = ", ".join(f"{k} {inbox[k]}" for k in sorted(inbox)) or "none"
        outbox_txt = ", ".join(f"{k} {outbox[k]}" for k in sorted(outbox)) or "none"
        sent_rows = await self.store.list_sent_messages(call, limit=50)
        pending_routes: dict[str, int] = {}
        latest_error = ""
        for row in sent_rows:
            state = str(row["delivery_state"] or "").strip().lower()
            route = str(row["route_node"] or "").strip().upper() or "-"
            if state == "pending":
                pending_routes[route] = pending_routes.get(route, 0) + 1
            if not latest_error:
                err = str(row["error_text"] or "").strip()
                if err:
                    latest_error = f"{row['recipient']} via {route}: {err}"
        lines = [
            self._render_string(
                "messages.msg_status",
                "Messages for {call}: {total} total, {unread} unread.",
                call=call.upper(),
                total=total,
                unread=unread,
            ),
            self._render_string("messages.inbox_states", "  Inbox states: {states}", states=inbox_txt),
            self._render_string("messages.outbox_states", "  Outbox states: {states}", states=outbox_txt),
        ]
        if pending_routes:
            pending_txt = ", ".join(f"{route}: {pending_routes[route]}" for route in sorted(pending_routes))
            lines.append(self._render_string("messages.pending_routes", "  Pending routes: {routes}", routes=pending_txt))
        if latest_error:
            lines.append(self._render_string("messages.latest_outbox_error", "  Latest outbox error: {error}", error=latest_error))
        return await self._format_console_lines(call, lines)

    async def _cmd_show_messages(self, call: str, arg: str | None) -> str:
        limit = 20
        explicit = False
        if arg and arg.split()[0].isdigit():
            explicit = True
            limit = max(1, min(int(arg.split()[0]), 200))
        rows = await self.store.list_messages(call, limit=limit)
        if not rows:
            return self._string("messages.read_empty", "No messages.") + "\r\n"
        lines = [self._string("messages.list_title", "Message list:")]
        for r in rows:
            mid = int(r["id"])
            sender = str(r["sender"])
            ts = datetime.fromtimestamp(int(r["epoch"]), tz=timezone.utc).strftime("%-d-%b %H%MZ")
            unread = "UNREAD" if r["read_epoch"] is None else "READ"
            status = str(r["delivery_state"] or "local")[:10]
            body = str(r["body"] or "")
            route = str(r["route_node"] or "").strip() or "-"
            origin = str(r["origin_node"] or "").strip() or "-"
            lines.append(self._render_string("messages.list_row", "{id:>6} {sender:<10} {timestamp} {unread:<6} {status:<10} via {route:<10} from {origin:<10} {body}", id=mid, sender=sender, timestamp=ts, unread=unread, status=status, route=route, origin=origin, body=body))
        lines = await self._apply_page_size(call, lines, explicit_limit=explicit)
        return await self._format_console_lines(call, lines)

    async def _cmd_show_outbox(self, call: str, arg: str | None) -> str:
        limit = 20
        explicit = False
        if arg and arg.split()[0].isdigit():
            explicit = True
            limit = max(1, min(int(arg.split()[0]), 200))
        rows = await self.store.list_sent_messages(call, limit=limit)
        if not rows:
            return self._string("messages.outbox_empty", "No sent messages.") + "\r\n"
        lines = [self._string("messages.outbox_title", "Outbox:")]
        for r in rows:
            mid = int(r["id"])
            recipient = str(r["recipient"])
            ts = datetime.fromtimestamp(int(r["epoch"]), tz=timezone.utc).strftime("%-d-%b %H%MZ")
            status = str(r["delivery_state"] or "local")[:10]
            route = str(r["route_node"] or "").strip() or "-"
            err = str(r["error_text"] or "").strip()
            delivered_epoch = int(r["delivered_epoch"] or 0)
            body = str(r["body"] or "")
            extra = ""
            if delivered_epoch > 0:
                extra += f" delivered {self._fmt_epoch_short(delivered_epoch)}"
            if err:
                extra += f" error {err}"
            lines.append(self._render_string("messages.outbox_row", "{id:>6} {recipient:<10} {timestamp} {status:<13} via {route:<10} {body}{extra}", id=mid, recipient=recipient, timestamp=ts, status=status, route=route, body=body, extra=extra))
        lines = await self._apply_page_size(call, lines, explicit_limit=explicit)
        return await self._format_console_lines(call, lines)

    def _normalize_cmd_token(self, text: str) -> str:
        return re.sub(r"[^a-z0-9]", "", (text or "").lower())

    def _preferred_group_short(self, group: str) -> str:
        pref = {
            "show": "sh",
            "set": "se",
            "unset": "un",
            "accept": "ac",
            "reject": "re",
            "clear": "cl",
            "load": "lo",
            "stat": "st",
            "create": "cr",
            "delete": "de",
            "forward": "fo",
            "get": "ge",
        }
        return pref.get(group, group)

    def _build_shortcut_catalog(
        self, registry: dict[str, Callable[[str, str | None], Awaitable[str]]]
    ) -> list[tuple[str, str]]:
        rows: list[tuple[str, str]] = []
        canonical = self._canonical_grouped_keys(registry)
        by_group: dict[str, list[str]] = {}
        for key in canonical:
            g, _s = key.split("/", 1)
            by_group.setdefault(g, []).append(key)

        for group in sorted(by_group):
            keys = sorted(by_group[group])
            norm_by_key = {k: (self._normalize_cmd_token(k.split("/", 1)[1]) or k.split("/", 1)[1].lower()) for k in keys}
            gshort = self._preferred_group_short(group)
            used: set[str] = set()
            for key in keys:
                snorm = norm_by_key[key]
                sshort = snorm
                for i in range(1, len(snorm) + 1):
                    cand = snorm[:i]
                    if cand in used:
                        continue
                    got = self._resolve_subcommand(group, cand, registry)
                    if got and self._resolver_pick_equivalent({got, key}, registry):
                        sshort = cand
                        break
                used.add(sshort)
                rows.append((key, f"{gshort}/{sshort}"))
        # Top-level shortcut map for unique command-prefix dispatch.
        top = sorted(set(self._top_level_canonical_tokens()))
        preferred_top = {
            "bye": "b",
            "send": "s",
            "read": "r",
            "reply": "rep",
        }
        for cmd in top:
            pref = preferred_top.get(cmd)
            if pref and self._resolve_top_token(pref) == cmd:
                rows.append((cmd, pref))
                continue
            short = cmd
            for i in range(2, len(cmd) + 1):
                cand = cmd[:i]
                got = self._resolve_top_token(cand)
                if got == cmd:
                    short = cand
                    break
            rows.append((cmd, short))
        return rows

    def _emphasize_shortcut(self, full_key: str, short: str) -> str:
        if "/" not in full_key:
            need = len(self._normalize_cmd_token(short))
            out: list[str] = []
            seen = 0
            for ch in full_key:
                if ch.isalnum():
                    if seen < need:
                        out.append(ch.upper())
                        seen += 1
                    else:
                        out.append(ch.lower())
                else:
                    out.append(ch)
            return "".join(out)
        group, sub = full_key.split("/", 1)
        gshort, sshort = short.split("/", 1)
        gdisp = group[: len(gshort)].upper() + group[len(gshort) :].lower()
        need = len(self._normalize_cmd_token(sshort))
        out: list[str] = []
        seen = 0
        for ch in sub:
            if ch.isalnum():
                if seen < need:
                    out.append(ch.upper())
                    seen += 1
                else:
                    out.append(ch.lower())
            else:
                out.append(ch)
        return f"{gdisp}/" + "".join(out)

    def _canonical_grouped_keys(
        self, registry: dict[str, Callable[[str, str | None], Awaitable[str]]]
    ) -> list[str]:
        preferred = {
            "show/protoack": 0,
            "set/protoack": 0,
            "unset/protoack": 0,
            "clear/protohistory": 0,
        }
        picks: dict[tuple[object, object], str] = {}
        for key, h in registry.items():
            if "/" not in key or key in self._EASTER_EGG_COMMANDS:
                continue
            sig = (getattr(h, "__func__", h), getattr(h, "__self__", None))
            prev = picks.get(sig)
            prev_rank = preferred.get(prev, 1) if prev is not None else 99
            key_rank = preferred.get(key, 1)
            if (
                prev is None
                or key_rank < prev_rank
                or (key_rank == prev_rank and len(key) < len(prev))
                or (key_rank == prev_rank and len(key) == len(prev) and key < prev)
            ):
                picks[sig] = key
        out = sorted(picks.values())
        return out

    def _resolver_pick_equivalent(
        self,
        keys: set[str],
        registry: dict[str, Callable[[str, str | None], Awaitable[str]]],
    ) -> str | None:
        if not keys:
            return None
        if len(keys) == 1:
            return next(iter(keys))
        sigs: set[tuple[object, object]] = set()
        for k in keys:
            h = registry[k]
            sigs.add((getattr(h, "__func__", h), getattr(h, "__self__", None)))
        if len(sigs) == 1:
            return sorted(keys)[0]
        groups = {k.split("/", 1)[0] for k in keys if "/" in k}
        if len(groups) == 1:
            norm_subs = {
                self._normalize_cmd_token(k.split("/", 1)[1]) or k.split("/", 1)[1].lower()
                for k in keys
                if "/" in k
            }
            if len(norm_subs) == 1:
                return sorted(keys, key=lambda k: (len(k), k))[0]
        return None

    def _resolve_subcommand(self, group: str, prefix: str, registry: dict[str, Callable[[str, str | None], Awaitable[str]]]) -> str | None:
        cands = [k for k in registry if k.startswith(group + "/")]
        sub_to_key = {k.split("/", 1)[1]: k for k in cands}
        prefix = prefix.lower()
        matches = [s for s in sub_to_key if s.startswith(prefix)]
        if len(matches) == 1:
            return sub_to_key[matches[0]]
        if prefix in sub_to_key:
            return sub_to_key[prefix]
        # Separator-insensitive compatibility for variants like proto-acks/proto_acks/protoacks.
        npre = self._normalize_cmd_token(prefix)
        if not npre:
            return None
        norm_to_keys: dict[str, set[str]] = {}
        for sub, key in sub_to_key.items():
            ns = self._normalize_cmd_token(sub)
            if not ns:
                continue
            norm_to_keys.setdefault(ns, set()).add(key)
        exact = norm_to_keys.get(npre, set())
        pick = self._resolver_pick_equivalent(exact, registry)
        if pick:
            return pick
        nmatches: set[str] = set()
        for ns, keys in norm_to_keys.items():
            if ns.startswith(npre):
                nmatches.update(keys)
        pick = self._resolver_pick_equivalent(nmatches, registry)
        if pick:
            return pick
        return None

    def _resolve_group_token(self, token: str) -> str | None:
        t = token.lower()
        if t in {"sh", "show"}:
            return "show"
        groups = (
            "show",
            "set",
            "unset",
            "accept",
            "reject",
            "clear",
            "load",
            "stat",
            "create",
            "delete",
            "forward",
            "get",
            "sysop",
        )
        if t in groups:
            return t
        matches = [g for g in groups if g.startswith(t)]
        if len(matches) == 1:
            return matches[0]
        return None

    def _direct_alias_map(self) -> dict[str, str]:
        return {
            "version": "show/version",
            "dx": "show/dx",
            "users": "show/users",
            "node": "show/node",
            "cluster": "show/cluster",
            "motd": "show/motd",
            "date": "show/date",
            "time": "show/time",
            "ap": "show/apropos",
            "apropos": "show/apropos",
            "mail": "show/messages",
            "outbox": "show/outbox",
            "register": "register",
        }

    def _top_level_canonical_tokens(self) -> list[str]:
        return [
            "bye",
            "quit",
            "exit",
            "help",
            "commands",
            "status",
            "uptime",
            "blank",
            "echo",
            "who",
            "shu",
            "apropos",
            "directory",
            "dbshow",
            "dbavail",
            "catchup",
            "uncatchup",
            "chat",
            "join",
            "leave",
            "wcy",
            "wwv",
            "wx",
            "connect",
            "disconnect",
            "links",
            "run",
            "do",
            "type",
            "merge",
            "kill",
            "shutdown",
            "rinit",
            "init",
            "agwrestart",
            "dbcreate",
            "dbupdate",
            "dbexport",
            "export",
            "export_users",
            "send_config",
            "pc",
            "demonstrate",
            "debug",
            "rcmd",
            "privilege",
            "save",
            "dbdelkey",
            "dbimport",
            "dbremove",
            "dxqsl_export",
            "dxqsl_import",
            "spoof",
            "announce",
            "dx",
            "talk",
            "msg",
            "send",
            "read",
            "reply",
            "ping",
            "register",
            "version",
            "users",
            "node",
            "cluster",
            "motd",
            "date",
            "time",
            "ap",
            "mail",
        ]

    def _resolve_top_token(self, token: str) -> str | None:
        t = (token or "").lower().strip()
        if not t or "/" in t:
            return None
        if t == "b":
            return "bye"
        if t in {"s", "sp"}:
            return "send"
        if t == "r":
            return "read"
        if t == "rep":
            return "reply"
        # Keep grouped families (sh/show, set, unset, ...) out of top-level resolution.
        if self._resolve_group_token(t):
            return None
        canon = self._top_level_canonical_tokens()
        if t in canon:
            return t
        if len(t) < 2:
            return None
        matches = [c for c in canon if c.startswith(t)]
        if len(matches) == 1:
            match = matches[0]
            if "_" not in match and "-" not in match:
                return match
        # Separator-insensitive compatibility for underscore/hyphen-less tokens.
        nt = self._normalize_cmd_token(t)
        if len(nt) < 2:
            return None
        norm_to_cmds: dict[str, set[str]] = {}
        for c in canon:
            nc = self._normalize_cmd_token(c)
            if not nc:
                continue
            norm_to_cmds.setdefault(nc, set()).add(c)
        exact = norm_to_cmds.get(nt, set())
        if len(exact) == 1:
            return next(iter(exact))
        return None

    async def _execute_command(self, call: str, line: str) -> tuple[bool, str]:
        started = time.monotonic()
        self._refresh_datafiles_if_changed()
        cmdline = line.strip()
        if not cmdline:
            return True, ""

        toks = cmdline.split()
        first = toks[0].lower()
        rest = " ".join(toks[1:]) if len(toks) > 1 else None
        if "/" in first:
            head, slash_arg = first.split("/", 1)
            resolved_head = self._resolve_top_token(head)
            if resolved_head == "announce" and slash_arg:
                first = resolved_head
                rest = f"{slash_arg} {rest}".strip() if rest else slash_arg
        else:
            resolved_top = self._resolve_top_token(first)
            if resolved_top:
                first = resolved_top

        # top-level immediate
        try:
            if first in {"bye", "quit", "exit"}:
                return False, ""
            if first in {"help", "?"}:
                return True, await self._cmd_help(call)
            if first == "commands":
                return True, await self._cmd_show_commands(call, rest)
            if first == "status":
                return True, await self._cmd_show_cluster(call, rest)
            if first == "uptime":
                return True, await self._cmd_show_uptime(call, rest)
            if first == "blank":
                return True, await self._cmd_blank(call, rest)
            if first == "echo":
                return True, await self._cmd_echo(call, rest)
            if first in {"who", "shu"}:
                return True, await self._cmd_who(call, rest)
            if first == "apropos":
                return True, await self._cmd_apropos(call, rest)
            if first == "directory":
                return True, await self._cmd_directory(call, rest)
            if first == "dbshow":
                return True, await self._cmd_dbshow(call, rest)
            if first == "dbavail":
                return True, await self._cmd_dbavail(call, rest)
            if first == "catchup":
                return True, await self._cmd_catchup(call, rest, True)
            if first == "uncatchup":
                return True, await self._cmd_catchup(call, rest, False)
            if first == "chat":
                return True, await self._cmd_chat(call, rest)
            if first == "join":
                return True, await self._cmd_join(call, rest)
            if first == "leave":
                return True, await self._cmd_leave(call, rest)
            if first == "wcy":
                return True, await self._cmd_post_wcy(call, rest)
            if first == "wwv":
                return True, await self._cmd_post_wwv(call, rest)
            if first == "wx":
                return True, await self._cmd_post_bulletin(call, rest, "wx")
            if first == "connect":
                return True, await self._cmd_connect(call, rest)
            if first == "disconnect":
                return True, await self._cmd_disconnect(call, rest)
            if first == "links":
                return True, await self._cmd_links(call, rest)
            if first in {"run", "do", "type", "merge"}:
                return True, await self._cmd_nested_dispatch(call, rest, first)
            if first == "kill":
                return await self._cmd_kill(call, rest)
            if first == "shutdown":
                return False, await self._cmd_shutdown(call, rest)
            if first == "rinit":
                return True, await self._cmd_rinit(call, rest)
            if first == "init":
                return True, await self._cmd_init(call, rest)
            if first == "agwrestart":
                return True, await self._cmd_agwrestart(call, rest)
            if first == "dbcreate":
                return True, await self._cmd_dbcreate(call, rest)
            if first == "dbupdate":
                return True, await self._cmd_dbupdate(call, rest)
            if first in {"dbexport", "export"}:
                return True, await self._cmd_dbexport(call, rest)
            if first == "export_users":
                return True, await self._cmd_export_users(call, rest)
            if first == "send_config":
                return True, await self._cmd_send_config(call, rest)
            if first == "pc":
                return True, await self._cmd_pc(call, rest)
            if first == "demonstrate":
                return True, await self._cmd_demonstrate(call, rest)
            if first == "sysop":
                return True, await self._cmd_sysop(call, rest)
            if first == "debug":
                return True, await self._cmd_debug_top(call, rest)
            if first == "rcmd":
                return True, await self._cmd_rcmd_top(call, rest)
            if first == "mfa":
                return True, await self._cmd_mfa(call, rest)
            if first == "privilege":
                return True, await self._cmd_privilege_top(call, rest)
            if first == "save":
                return True, await self._cmd_save(call, rest)
            if first == "dbdelkey":
                return True, await self._cmd_dbdelkey(call, rest)
            if first == "dbimport":
                return True, await self._cmd_dbimport(call, rest)
            if first == "dbremove":
                return True, await self._cmd_dbremove(call, rest)
            if first == "dxqsl_export":
                return True, await self._cmd_dxqsl_export(call, rest)
            if first == "dxqsl_import":
                return True, await self._cmd_dxqsl_import(call, rest)
            if first == "spoof":
                return True, await self._cmd_spoof(call, rest)
            if first == "announce":
                scope = "LOCAL"
                text = rest or ""
                low = text.lower()
                if low.startswith("full "):
                    scope = "FULL"
                    text = text[5:]
                elif low.startswith("sysop "):
                    scope = "SYSOP"
                    text = text[6:]
                return True, await self._cmd_announce(call, text, scope)
            if first == "dx":
                rt = (rest or "").strip()
                rtoks = [t for t in rt.split() if t]
                if len(rtoks) >= 2:
                    try:
                        float(rtoks[0])
                    except ValueError:
                        pass
                    else:
                        if is_valid_call(rtoks[1].upper()):
                            return True, await self._cmd_post_dx_spot(call, rt)
                return True, await self._cmd_show_dx(call, rest)
            if first == "talk":
                return True, await self._cmd_talk(call, rest)
            if first == "msg":
                return True, await self._cmd_msg(call, rest)
            if first == "send":
                return True, await self._cmd_send(call, rest)
            if first == "read":
                return True, await self._cmd_read(call, rest)
            if first == "reply":
                return True, await self._cmd_reply(call, rest)
            if first == "register":
                return True, await self._cmd_register(call, rest)

            # normalize grouped command forms:
            # show/dx ..., sh/dx ...
            # show dx ..., sh dx ...
            group = None
            sub = None
            arg = None
            if "/" in first:
                g, s = first.split("/", 1)
                group = self._resolve_group_token(g)
                sub = s.lower()
                arg = rest
            else:
                group = self._resolve_group_token(first)
                if group:
                    sub = toks[1].lower() if len(toks) > 1 else ""
                    arg = " ".join(toks[2:]) if len(toks) > 2 else None
            if not group:
                direct_alias = self._direct_alias_map()
                key = direct_alias.get(first)
                if key:
                    handler = self._build_registry().get(key)
                    if handler:
                        return True, await handler(call, rest)
                if first == "ping":
                    return True, await self._cmd_ping(call, rest)
                return True, "?\r\n"

            registry = self._build_registry()
            if sub is None:
                return True, "?\r\n"
            if not sub:
                return True, await self._cmd_show_commands(call, group)
            if "/" in sub:
                sub_parts = [p for p in sub.split("/") if p]
                if sub_parts:
                    sub = sub_parts[0]
                    slash_arg = " ".join(sub_parts[1:])
                    if slash_arg:
                        arg = f"{slash_arg} {arg}".strip() if arg else slash_arg

            key = self._resolve_subcommand(group, sub, registry)
            if not key:
                return True, "?\r\n"

            handler = registry[key]
            return True, await handler(call, arg)
        finally:
            elapsed_ms = (time.monotonic() - started) * 1000.0
            if elapsed_ms >= 1000.0:
                LOG.warning("slow telnet command call=%s line=%r elapsed_ms=%.1f", call, _redact_command_line(line), elapsed_ms)
            else:
                LOG.debug("telnet command call=%s line=%r elapsed_ms=%.1f", call, _redact_command_line(line), elapsed_ms)

    _EASTER_EGG_COMMANDS = frozenset({"show/ai3i", "show/n9jr", "show/dxspider", "show/spout"})

    _SETTING_SUBJECTS = {
        "agwengine": "AGW packet engine integration",
        "agwmonitor": "AGW packet monitoring",
        "announce": "announcement delivery",
        "anntalk": "announcement-to-talk forwarding",
        "bbs": "BBS compatibility mode",
        "beep": "audible alerts in your session",
        "believe": "trust of incoming cluster data",
        "debug": "debug output for your session",
        "dupann": "duplicate announcement filtering",
        "dupeph": "duplicate ephemeris filtering",
        "dupspots": "duplicate DX spot filtering",
        "dupwcy": "duplicate WCY bulletin filtering",
        "dupwwv": "duplicate WWV bulletin filtering",
        "dx": "DX spot delivery",
        "dxcq": "CQ zone suffixes on DX spots",
        "dxgrid": "grid square suffixes on DX spots",
        "dxitu": "ITU zone suffixes on DX spots",
        "echo": "local command echo",
        "here": "HERE presence announcements",
        "hops": "hop-related routing controls",
        "isolate": "session isolation",
        "localnode": "local-node mode",
        "lockout": "login lockout mode",
        "logininfo": "login banner details",
        "nowrap": "output without 80-column wrapping",
        "prompt": "the custom prompt setting",
        "rbn": "RBN/Skimmer report delivery",
        "register": "automatic user registration",
        "routepc19": "PC19 route distribution",
        "senddbg": "debug frame transmission",
        "send_dbg": "debug frame transmission",
        "sendpc16": "outgoing PC16 frames",
        "talk": "talk message delivery",
        "ve7cc": "VE7CC compatibility mode",
        "wantpc16": "acceptance of incoming PC16 frames",
        "wantpc9x": "acceptance of incoming PC9x frames",
        "wcy": "WCY propagation bulletin delivery",
        "wwv": "WWV propagation bulletin delivery",
        "wx": "weather bulletin delivery",
    }

    _COMMAND_DESCRIPTIONS = {
        "register": "Register your callsign with the local cluster.",
        "show/agwengine": "Show whether AGW packet engine integration is enabled.",
        "show/agwmonitor": "Show whether AGW packet monitoring is enabled.",
        "show/ann": "Show recent announcement bulletins.",
        "show/bbs": "Show whether BBS compatibility mode is enabled.",
        "show/beep": "Show whether audible session alerts are enabled.",
        "show/believe": "Show whether incoming cluster data is trusted.",
        "show/buddy": "List callsigns in your buddy list.",
        "show/control": "Show system control state and recent control events.",
        "show/echo": "Show whether local command echo is enabled.",
        "show/groups": "Show your joined groups and group settings.",
        "show/here": "Show whether HERE presence announcements are enabled.",
        "show/isolate": "Show whether session isolation is enabled.",
        "show/lockout": "Show whether login lockout mode is enabled.",
        "show/logininfo": "Show whether login banner details are enabled.",
        "show/ve7cc": "Show whether VE7CC compatibility mode is enabled.",
        "show/outbox": "Show recently sent and queued personal messages.",
        "show/address": "Show your stored mailing address.",
        "show/email": "Show your stored email address.",
        "show/homenode": "Show your configured home node.",
        "show/name": "Show your stored operator name.",
        "show/qra": "Show your stored grid square locator.",
        "show/qth": "Show your stored location description.",
        "show/location": "Show your stored location string.",
        "show/usdb": "Show locally stored US callsign database fields for a callsign.",
        "show/users": "Show connected users and their session status.",
        "show/usstate": "Show your stored US state value.",
        "show/qrz": "Look up a callsign using the configured QRZ XML service.",
        "set/address": "Update your stored mailing address.",
        "set/arcluster": "Select the AR-Cluster compatibility profile for your session or a peer.",
        "set/baddx": "Block DX spots that match a callsign or pattern.",
        "set/badnode": "Block cluster nodes that match a callsign or pattern.",
        "set/badspotter": "Block spots from a spotter callsign or pattern.",
        "set/badword": "Block messages containing a word or pattern.",
        "set/buddy": "Add a callsign to your buddy list.",
        "set/clx": "Select the CLX compatibility profile for your session or a peer.",
        "set/control": "Turn system control commands on or off (sysop only).",
        "set/beep": "Enable audible alerts in your session.",
        "set/dupspots": "Enable global DX spot duplicate filtering.",
        "set/dxnet": "Select the DXNet compatibility profile for your session or a peer.",
        "set/dxspider": "Select the DXSpider compatibility profile for your session or a peer.",
        "set/email": "Update your stored email address.",
        "set/echo": "Enable local command echo in your session.",
        "set/here": "Enable HERE presence announcements.",
        "set/home": "Set your preferred home cluster node.",
        "set/homebbs": "Set your preferred home BBS callsign.",
        "set/homenode": "Set your preferred home cluster node.",
        "set/ingestpeer": "Set which traffic types are accepted from a specific peer.",
        "set/language": "Set the language used for your session messages.",
        "set/location": "Set your stored location string.",
        "set/maxconnect": "Set the maximum allowed connections for a callsign (0–100).",
        "set/mfa": "Enable email MFA, enroll an authenticator, or restore the node default.",
        "set/name": "Set your operator name in the local registry.",
        "set/node": "Set your preferred cluster node.",
        "set/nowrap": "Disable 80-column wrapping for your session output.",
        "set/obscount": "Set the obscure-count threshold (0–9999).",
        "set/page": "Set the number of output lines per page.",
        "set/passphrase": "Store a gateway passphrase for your account.",
        "set/password": "Change your password using a repeated confirmation value.",
        "set/pinginterval": "Set the network ping interval in seconds (5–3600).",
        "set/privilege": "Set a privilege override for a user (sysop only).",
        "set/prompt": "Set your prompt text or turn the custom prompt setting on or off.",
        "set/protoack": "Acknowledge protocol alerts for one peer or all peers.",
        "set/protothreshold": "Set a protocol alert threshold by name and value.",
        "set/qra": "Set your grid square locator.",
        "set/qth": "Set your stored location description.",
        "set/relay": "Set relay policy for a traffic type.",
        "set/relaypeer": "Set relay policy for a traffic type from a specific peer.",
        "set/startup": "Add a command to run automatically after login.",
        "set/sys_location": "Set the system location string for your account.",
        "set/sys_qra": "Set the system grid square locator for your account.",
        "set/syslocation": "Set the system location string for your account.",
        "set/sysqra": "Set the system grid square locator for your account.",
        "set/totp": "Enroll an authenticator app for login MFA, show its setup key, and enable email fallback.",
        "set/usdb": "Add or update a callsign in the local US callsign database.",
        "set/user": "Update fields in a local user record (sysop only).",
        "set/uservar": "Set a named variable for a user account.",
        "set/usstate": "Set your stored US state value.",
        "set/var": "Store a named variable for a local user account.",
        "unset/arcluster": "Restore the DXSpider compatibility profile from AR-Cluster.",
        "unset/baddx": "Remove a blocked DX spot callsign or pattern.",
        "unset/badnode": "Remove a blocked cluster node callsign or pattern.",
        "unset/badspotter": "Remove a blocked spotter callsign or pattern.",
        "unset/badword": "Remove a blocked message word or pattern.",
        "unset/buddy": "Remove a callsign from your buddy list.",
        "unset/clx": "Restore the DXSpider compatibility profile from CLX.",
        "unset/control": "Restore the default enabled system control policy (sysop only).",
        "unset/dxnet": "Restore the DXSpider compatibility profile from DXNet.",
        "unset/dupspots": "Disable global DX spot duplicate filtering.",
        "unset/email": "Clear your stored email address.",
        "unset/ingestpeer": "Restore the default ingest policy for a specific peer.",
        "unset/mfa": "Disable email and authenticator MFA and clear pending challenges.",
        "unset/passphrase": "Clear your stored gateway passphrase.",
        "unset/password": "Clear your stored password value.",
        "unset/privilege": "Reset a user's privilege to ordinary user level.",
        "unset/protoack": "Clear protocol alert acknowledgements for one peer or all peers.",
        "unset/protothreshold": "Restore a protocol alert threshold to its default.",
        "unset/relay": "Restore default relay policy for a traffic type.",
        "unset/relaypeer": "Restore default relay policy for a specific peer and traffic type.",
        "unset/startup": "Remove a command from your automatic login list.",
        "unset/totp": "Remove authenticator MFA and turn off email MFA fallback.",
        "unset/uservar": "Clear a named variable from a user account.",
        "unset/usstate": "Clear your stored US state value.",
        "unset/var": "Clear a stored variable from a local user account.",
        "accept/announce": "Allow announcement traffic matching a filter rule.",
        "accept/rbn": "Allow RBN reports matching a filter rule.",
        "accept/route": "Allow route updates matching a filter rule.",
        "accept/spots": "Allow DX spots matching a filter rule.",
        "reject/announce": "Block announcement traffic matching a filter rule.",
        "reject/rbn": "Block RBN reports matching a filter rule.",
        "reject/route": "Block route updates matching a filter rule.",
        "reject/spots": "Block DX spots matching a filter rule.",
        "clear/acc": "Remove all allow rules from your traffic filters.",
        "clear/accept": "Remove all allow rules from your traffic filters.",
        "clear/announce": "Clear announcement traffic filter rules.",
        "clear/dupefile": "Clear the tracked duplicate-file entries.",
        "clear/protohistory": "Clear recorded protocol event history.",
        "clear/rbn": "Clear RBN report filter rules.",
        "clear/rej": "Remove all block rules from your traffic filters.",
        "clear/reject": "Remove all block rules from your traffic filters.",
        "clear/route": "Clear route update filter rules.",
        "clear/spots": "Clear DX spot filter rules.",
        "create/user": "Create a local user record for a callsign.",
        "delete/user": "Delete a local user record for a callsign.",
        "delete/usdb": "Delete a callsign or field from the local US callsign database.",
        "get/keps": "Download current satellite orbital elements.",
        "load/aliases": "Show the loaded command and alias counts.",
        "load/badmsg": "Count the stored blocked-message rules.",
        "load/badwords": "Count the stored blocked-word rules.",
        "load/bands": "Show band-plan count and observed DX spot count.",
        "load/cmdcache": "Show command, family, and shortcut counts.",
        "load/db": "Show database size, spot count, and registered-user count.",
        "load/dxqsl": "Show DXQSL import and export settings for a callsign.",
        "load/forward": "Count stored forwarding fields for a callsign.",
        "load/hops": "Show inbound and outbound peer counts.",
        "load/keps": "Show local satellite element count and last request time.",
        "load/messages": "Show total and unread message counts for a callsign.",
        "load/prefixes": "List prefixes observed in recent DX spots.",
        "load/swop": "Count saved startup commands for a callsign.",
        "load/usdb": "Count local US callsign database entries for a callsign.",
        "stat/channel": "Show inbound and outbound peers and frame traffic counts.",
        "stat/db": "Show stored DX spot and user registry counts.",
        "stat/msg": "Show total and unread message counts for your callsign.",
        "stat/nodeconfig": "Count stored node configuration preferences.",
        "stat/pc19list": "List local callsigns with PC19 routing enabled.",
        "stat/prack": "Show peer protocol acknowledgement statistics.",
        "stat/proto": "Show overall peer protocol health statistics.",
        "stat/protoack": "Show peer protocol acknowledgement statistics.",
        "stat/protoacks": "Show peer protocol acknowledgement statistics.",
        "stat/protoalerts": "Show current protocol alert counts by peer.",
        "stat/protoevents": "Show recorded protocol event counts.",
        "stat/protohistory": "Show recorded protocol state change counts.",
        "stat/queue": "Show queued traffic and forwarding counts.",
        "stat/route": "Show peer route and transport traffic counts.",
        "stat/routenode": "Show inbound and outbound route node counts.",
        "stat/routeuser": "Show active user sessions and peer link counts.",
        "stat/spot": "Show stored DX spot counts and activity.",
        "stat/spots": "Show stored DX spot counts and activity.",
        "stat/user": "Show the number of active user sessions.",
        "stat/userconfig": "Count stored user preferences.",
        "stat/users": "Show registered and connected user counts.",
        "stat/wcy": "Show stored WCY bulletin counts.",
        "stat/wwv": "Show stored WWV bulletin counts.",
        "sysop/access": "Show channel and capability access for a user.",
        "sysop/audit": "Show recent sysop and security audit events.",
        "sysop/blocklogin": "Block or unblock login for a callsign.",
        "sysop/clearmfa": "Clear a user's MFA enrollment and pending challenges.",
        "sysop/clearpassword": "Clear a local user's stored password.",
        "sysop/homenode": "Set a user's home cluster node.",
        "sysop/ipblock": "Add, remove, or list blocked IP addresses.",
        "sysop/password": "Set or replace a local user's password.",
        "sysop/path": "Show a callsign or peer route path.",
        "sysop/peer": "Add, change, remove, or list peer connections.",
        "sysop/peeraccount": "Manage peer login accounts and passwords.",
        "sysop/peerprofile": "Set a peer's cluster compatibility profile.",
        "sysop/restart": "Restart telnet, sysop web, or both services.",
        "sysop/services": "Show service health and runtime status.",
        "sysop/setaccess": "Change channel and capability access for a user.",
        "sysop/setprompt": "Set the sysop login prompt template.",
        "sysop/showuser": "Show a detailed local user record.",
        "sysop/spotlimit": "Show or set per-user DX spot posting limits.",
        "sysop/sysops": "List local sysop accounts and activity.",
        "sysop/users": "List local user accounts and activity.",
    }

    def _catalog_registry(self) -> dict[str, Callable[[str, str | None], Awaitable[str]]]:
        return {key: handler for key, handler in self._build_registry().items() if key not in self._EASTER_EGG_COMMANDS}

    def _build_registry(self) -> dict[str, Callable[[str, str | None], Awaitable[str]]]:
        return {
            # show/*
            "show/version": lambda c, a: self._cmd_show_version(),
            "show/dx": self._cmd_show_dx,
            "show/node": self._cmd_show_node,
            "show/cluster": self._cmd_show_cluster,
            "show/users": self._cmd_show_users,
            "show/connect": self._cmd_show_connect,
            "show/commands": self._cmd_show_commands,
            "show/shortcuts": self._cmd_show_shortcuts,
            "show/capabilities": self._cmd_show_capabilities,
            "show/newconfiguration": self._cmd_show_configuration,
            "show/mydx": self._cmd_show_mydx,
            "show/dxcc": self._cmd_show_dxcc,
            "show/filter": self._cmd_show_filter,
            "show/configuration": self._cmd_show_configuration,
            "show/program": self._cmd_show_program,
            "show/ai3i": self._cmd_show_ai3i,
            "show/n9jr": self._cmd_show_n9jr,
            "show/dxspider": self._cmd_show_spout,
            "show/spout": self._cmd_show_spout,
            "show/time": self._cmd_show_time,
            "show/date": self._cmd_show_date,
            "show/uptime": self._cmd_show_uptime,
            "show/motd": self._cmd_show_motd,
            "show/startup": self._cmd_show_startup,
            "show/heading": self._cmd_show_heading,
            "show/stats": self._cmd_show_stats,
            "show/links": self._cmd_show_links,
            "show/apropos": self._cmd_show_apropos,
            "show/notimpl": self._cmd_show_notimpl,
            # set/*
            "set/echo": lambda c, a: self._cmd_set_flag(c, a, "echo", True),
            "set/here": lambda c, a: self._cmd_set_flag(c, a, "here", True),
            "set/beep": lambda c, a: self._cmd_set_flag(c, a, "beep", True),
            "set/nowrap": lambda c, a: self._cmd_set_flag(c, a, "nowrap", True),
            "set/language": self._cmd_set_language,
            "set/dxspider": lambda c, a: self._cmd_set_profile(c, a, "dxspider"),
            "set/dxnet": lambda c, a: self._cmd_set_profile(c, a, "dxnet"),
            "set/arcluster": lambda c, a: self._cmd_set_profile(c, a, "arcluster"),
            "set/clx": lambda c, a: self._cmd_set_profile(c, a, "clx"),
            "set/announce": lambda c, a: self._cmd_set_named_var(c, a, "announce", "on"),
            "set/anntalk": lambda c, a: self._cmd_set_named_var(c, a, "anntalk", "on"),
            "set/dx": lambda c, a: self._cmd_set_named_var(c, a, "dx", "on"),
            "set/dxcq": lambda c, a: self._cmd_set_named_var(c, a, "dxcq", "on"),
            "set/dxitu": lambda c, a: self._cmd_set_named_var(c, a, "dxitu", "on"),
            "set/dxgrid": lambda c, a: self._cmd_set_named_var(c, a, "dxgrid", "on"),
            "set/rbn": lambda c, a: self._cmd_set_named_var(c, a, "rbn", "on"),
            "set/ve7cc": lambda c, a: self._cmd_set_named_var(c, a, "ve7cc", "on"),
            "set/talk": lambda c, a: self._cmd_set_named_var(c, a, "talk", "on"),
            "set/wcy": lambda c, a: self._cmd_set_named_var(c, a, "wcy", "on"),
            "set/wwv": lambda c, a: self._cmd_set_named_var(c, a, "wwv", "on"),
            "set/wx": lambda c, a: self._cmd_set_named_var(c, a, "wx", "on"),
            "set/debug": lambda c, a: self._cmd_set_named_var(c, a, "debug", "on"),
            "set/isolate": lambda c, a: self._cmd_set_named_var(c, a, "isolate", "on"),
            "set/lockout": lambda c, a: self._cmd_set_named_var(c, a, "lockout", "on"),
            "set/prompt": lambda c, a: self._cmd_set_named_var(c, a, "prompt", "on"),
            "set/register": lambda c, a: self._cmd_set_named_var(c, a, "register", "on"),
            "set/localnode": lambda c, a: self._cmd_set_named_var(c, a, "local_node", "on"),
            "set/qra": lambda c, a: self._cmd_set_named_var(c, a, "qra", ""),
            "set/qth": lambda c, a: self._cmd_set_named_var(c, a, "qth", ""),
            "set/location": lambda c, a: self._cmd_set_named_var(c, a, "location", ""),
            "set/mfa": self._cmd_set_mfa,
            "set/totp": self._cmd_set_totp,
            "set/name": lambda c, a: self._cmd_set_named_var(c, a, "name", ""),
            "set/startup": self._cmd_set_startup,
            "set/usdb": self._cmd_set_usdb,
            "set/wantpc16": lambda c, a: self._cmd_set_named_var(c, a, "wantpc16", "on"),
            "set/wantpc9x": lambda c, a: self._cmd_set_named_var(c, a, "wantpc9x", "on"),
            "set/sendpc16": lambda c, a: self._cmd_set_named_var(c, a, "sendpc16", "on"),
            "set/routepc19": lambda c, a: self._cmd_set_named_var(c, a, "routepc19", "on"),
            "set/senddbg": lambda c, a: self._cmd_set_named_var(c, a, "send_dbg", "on"),
            "set/send_dbg": lambda c, a: self._cmd_set_named_var(c, a, "send_dbg", "on"),
            "set/address": lambda c, a: self._cmd_set_contact_field(c, a, "address"),
            "set/email": lambda c, a: self._cmd_set_contact_field(c, a, "email"),
            "set/password": self._cmd_set_password,
            "set/passphrase": lambda c, a: self._cmd_set_named_var(c, a, "passphrase", ""),
            "set/pinginterval": lambda c, a: self._cmd_set_named_var(c, a, "pinginterval", ""),
            "set/privilege": self._cmd_set_privilege,
            "set/var": self._cmd_set_var,
            "set/agwengine": lambda c, a: self._cmd_set_named_var(c, a, "agwengine", "on"),
            "set/agwmonitor": lambda c, a: self._cmd_set_named_var(c, a, "agwmonitor", "on"),
            "set/baddx": lambda c, a: self._cmd_set_bad_rule(c, a, "baddx"),
            "set/badnode": lambda c, a: self._cmd_set_bad_rule(c, a, "badnode"),
            "set/badspotter": lambda c, a: self._cmd_set_bad_rule(c, a, "badspotter"),
            "set/badword": lambda c, a: self._cmd_set_bad_rule(c, a, "badword"),
            "set/bbs": lambda c, a: self._cmd_set_named_var(c, a, "bbs", "on"),
            "set/believe": lambda c, a: self._cmd_set_named_var(c, a, "believe", "on"),
            "set/buddy": self._cmd_set_buddy,
            "set/home": lambda c, a: self._cmd_set_home_pref(c, a, "homenode"),
            "set/homebbs": lambda c, a: self._cmd_set_home_pref(c, a, "homebbs"),
            "set/homenode": lambda c, a: self._cmd_set_home_pref(c, a, "homenode"),
            "set/hops": lambda c, a: self._cmd_set_named_var(c, a, "hops", "on"),
            "set/logininfo": lambda c, a: self._cmd_set_named_var(c, a, "logininfo", "on"),
            "set/maxconnect": self._cmd_set_maxconnect,
            "set/node": lambda c, a: self._cmd_set_home_pref(c, a, "node"),
            "set/obscount": lambda c, a: self._cmd_set_named_var(c, a, "obscount", ""),
            "set/page": self._cmd_set_page,
            "set/dupann": lambda c, a: self._cmd_set_named_var(c, a, "dup_ann", "on"),
            "set/dupeph": lambda c, a: self._cmd_set_named_var(c, a, "dup_eph", "on"),
            "set/dupspots": self._cmd_set_dup_spots,
            "set/dupwcy": lambda c, a: self._cmd_set_named_var(c, a, "dup_wcy", "on"),
            "set/dupwwv": lambda c, a: self._cmd_set_named_var(c, a, "dup_wwv", "on"),
            "set/syslocation": lambda c, a: self._cmd_set_named_var(c, a, "sys_location", ""),
            "set/sys_location": lambda c, a: self._cmd_set_named_var(c, a, "sys_location", ""),
            "set/sysqra": lambda c, a: self._cmd_set_named_var(c, a, "sys_qra", ""),
            "set/sys_qra": lambda c, a: self._cmd_set_named_var(c, a, "sys_qra", ""),
            "set/user": self._cmd_set_user,
            "set/uservar": self._cmd_set_uservar,
            "set/relay": self._cmd_set_relay,
            "set/relaypeer": self._cmd_set_relaypeer,
            "set/ingestpeer": self._cmd_set_ingestpeer,
            "set/usstate": lambda c, a: self._cmd_set_named_var(c, a, "usstate", ""),
            "set/protothreshold": self._cmd_set_protothreshold,
            "set/protothresholds": self._cmd_set_protothreshold,
            "set/protoack": self._cmd_set_protoack,
            "set/prack": self._cmd_set_protoack,
            "set/control": self._cmd_set_control,
            # sysop/*
            "sysop/password": self._cmd_sysop_password,
            "sysop/clearpassword": self._cmd_sysop_clearpassword,
            "sysop/clearmfa": self._cmd_sysop_clearmfa,
            "sysop/user": self._cmd_set_user,
            "sysop/deleteuser": self._cmd_delete_user,
            "sysop/privilege": self._cmd_set_privilege,
            "sysop/homenode": self._cmd_sysop_homenode,
            "sysop/blocklogin": self._cmd_sysop_blocklogin,
            "sysop/showuser": self._cmd_sysop_showuser,
            "sysop/users": self._cmd_sysop_users,
            "sysop/sysops": self._cmd_sysop_sysops,
            "sysop/access": self._cmd_sysop_access,
            "sysop/path": self._cmd_sysop_path,
            "sysop/peer": self._cmd_sysop_peer,
            "sysop/ipblock": self._cmd_sysop_ipblock,
            "sysop/peeraccount": self._cmd_sysop_peeraccount,
            "sysop/peerprofile": self._cmd_sysop_peerprofile,
            "sysop/spotlimit": self._cmd_sysop_spotlimit,
            "sysop/setaccess": self._cmd_sysop_setaccess,
            "sysop/setprompt": self._cmd_sysop_setprompt,
            "sysop/audit": self._cmd_sysop_audit,
            "sysop/services": self._cmd_sysop_services,
            "sysop/restart": self._cmd_sysop_restart,
            # unset/*
            "unset/echo": lambda c, a: self._cmd_set_flag(c, a, "echo", False),
            "unset/here": lambda c, a: self._cmd_set_flag(c, a, "here", False),
            "unset/beep": lambda c, a: self._cmd_set_flag(c, a, "beep", False),
            "unset/nowrap": lambda c, a: self._cmd_set_flag(c, a, "nowrap", False),
            "unset/dxnet": lambda c, a: self._cmd_set_profile(c, a, "dxspider"),
            "unset/arcluster": lambda c, a: self._cmd_set_profile(c, a, "dxspider"),
            "unset/clx": lambda c, a: self._cmd_set_profile(c, a, "dxspider"),
            "unset/dx": lambda c, a: self._cmd_unset_named_var(c, a, "dx"),
            "unset/announce": lambda c, a: self._cmd_unset_named_var(c, a, "announce"),
            "unset/dxcq": lambda c, a: self._cmd_unset_named_var(c, a, "dxcq"),
            "unset/dxitu": lambda c, a: self._cmd_unset_named_var(c, a, "dxitu"),
            "unset/dxgrid": lambda c, a: self._cmd_unset_named_var(c, a, "dxgrid"),
            "unset/rbn": lambda c, a: self._cmd_unset_named_var(c, a, "rbn"),
            "unset/ve7cc": lambda c, a: self._cmd_unset_named_var(c, a, "ve7cc"),
            "unset/talk": lambda c, a: self._cmd_unset_named_var(c, a, "talk"),
            "unset/wcy": lambda c, a: self._cmd_unset_named_var(c, a, "wcy"),
            "unset/wwv": lambda c, a: self._cmd_unset_named_var(c, a, "wwv"),
            "unset/wx": lambda c, a: self._cmd_unset_named_var(c, a, "wx"),
            "unset/debug": lambda c, a: self._cmd_unset_named_var(c, a, "debug"),
            "unset/isolate": lambda c, a: self._cmd_unset_named_var(c, a, "isolate"),
            "unset/lockout": lambda c, a: self._cmd_unset_named_var(c, a, "lockout"),
            "unset/prompt": lambda c, a: self._cmd_unset_named_var(c, a, "prompt"),
            "unset/register": lambda c, a: self._cmd_unset_named_var(c, a, "register"),
            "unset/localnode": lambda c, a: self._cmd_unset_named_var(c, a, "local_node"),
            "unset/startup": self._cmd_unset_startup,
            "unset/wantpc16": lambda c, a: self._cmd_unset_named_var(c, a, "wantpc16"),
            "unset/wantpc9x": lambda c, a: self._cmd_unset_named_var(c, a, "wantpc9x"),
            "unset/sendpc16": lambda c, a: self._cmd_unset_named_var(c, a, "sendpc16"),
            "unset/routepc19": lambda c, a: self._cmd_unset_named_var(c, a, "routepc19"),
            "unset/senddbg": lambda c, a: self._cmd_unset_named_var(c, a, "send_dbg"),
            "unset/send_dbg": lambda c, a: self._cmd_unset_named_var(c, a, "send_dbg"),
            "unset/agwengine": lambda c, a: self._cmd_unset_named_var(c, a, "agwengine"),
            "unset/agwmonitor": lambda c, a: self._cmd_unset_named_var(c, a, "agwmonitor"),
            "unset/anntalk": lambda c, a: self._cmd_unset_named_var(c, a, "anntalk"),
            "unset/baddx": lambda c, a: self._cmd_unset_bad_rule(c, a, "baddx"),
            "unset/badnode": lambda c, a: self._cmd_unset_bad_rule(c, a, "badnode"),
            "unset/badspotter": lambda c, a: self._cmd_unset_bad_rule(c, a, "badspotter"),
            "unset/badword": lambda c, a: self._cmd_unset_bad_rule(c, a, "badword"),
            "unset/believe": lambda c, a: self._cmd_unset_named_var(c, a, "believe"),
            "unset/buddy": self._cmd_unset_buddy,
            "unset/email": lambda c, a: self._cmd_unset_contact_field(c, a, "email"),
            "unset/hops": lambda c, a: self._cmd_unset_named_var(c, a, "hops"),
            "unset/logininfo": lambda c, a: self._cmd_unset_named_var(c, a, "logininfo"),
            "unset/mfa": self._cmd_unset_mfa,
            "unset/totp": self._cmd_unset_totp,
            "unset/passphrase": lambda c, a: self._cmd_unset_named_var(c, a, "passphrase"),
            "unset/password": lambda c, a: self._cmd_unset_named_var(c, a, "password"),
            "unset/privilege": self._cmd_unset_privilege,
            "unset/dupann": lambda c, a: self._cmd_unset_named_var(c, a, "dup_ann"),
            "unset/dupeph": lambda c, a: self._cmd_unset_named_var(c, a, "dup_eph"),
            "unset/dupspots": self._cmd_unset_dup_spots,
            "unset/dupwcy": lambda c, a: self._cmd_unset_named_var(c, a, "dup_wcy"),
            "unset/dupwwv": lambda c, a: self._cmd_unset_named_var(c, a, "dup_wwv"),
            "unset/usstate": lambda c, a: self._cmd_unset_named_var(c, a, "usstate"),
            "unset/var": self._cmd_unset_var,
            "unset/uservar": self._cmd_unset_uservar,
            "unset/relay": self._cmd_unset_relay,
            "unset/relaypeer": self._cmd_unset_relaypeer,
            "unset/ingestpeer": self._cmd_unset_ingestpeer,
            "unset/protothreshold": self._cmd_unset_protothreshold,
            "unset/protothresholds": self._cmd_unset_protothreshold,
            "unset/protoack": self._cmd_unset_protoack,
            "unset/prack": self._cmd_unset_protoack,
            "unset/control": self._cmd_unset_control,
            # accept/* and reject/*
            "accept/spots": lambda c, a: self._cmd_filter_add(c, a, "spots", "accept"),
            "accept/rbn": lambda c, a: self._cmd_rbn_filter_add(c, a, "accept"),
            "accept/announce": lambda c, a: self._cmd_filter_add(c, a, "announce", "accept"),
            "accept/route": lambda c, a: self._cmd_filter_add(c, a, "route", "accept"),
            "reject/spots": lambda c, a: self._cmd_filter_add(c, a, "spots", "reject"),
            "reject/rbn": lambda c, a: self._cmd_rbn_filter_add(c, a, "reject"),
            "reject/announce": lambda c, a: self._cmd_filter_add(c, a, "announce", "reject"),
            "reject/route": lambda c, a: self._cmd_filter_add(c, a, "route", "reject"),
            # clear/*
            "clear/spots": lambda c, a: self._cmd_filter_clear(c, a, "spots"),
            "clear/rbn": lambda c, a: self._cmd_filter_clear(c, a, "rbn"),
            "clear/announce": lambda c, a: self._cmd_filter_clear(c, a, "announce"),
            "clear/route": lambda c, a: self._cmd_filter_clear(c, a, "route"),
            "clear/accept": lambda c, a: self._cmd_filter_clear_action(c, a, "accept"),
            "clear/acc": lambda c, a: self._cmd_filter_clear_action(c, a, "accept"),
            "clear/reject": lambda c, a: self._cmd_filter_clear_action(c, a, "reject"),
            "clear/rej": lambda c, a: self._cmd_filter_clear_action(c, a, "reject"),
            "clear/dupefile": self._cmd_clear_dupefile,
            "clear/protohistory": self._cmd_clear_protohistory,
            "clear/prhist": self._cmd_clear_protohistory,
            "clear/prothist": self._cmd_clear_protohistory,
            # load/*
            "load/aliases": self._cmd_load_aliases,
            "load/badmsg": self._cmd_load_badmsg,
            "load/badwords": self._cmd_load_badwords,
            "load/bands": self._cmd_load_bands,
            "load/cmdcache": self._cmd_load_cmdcache,
            "load/db": self._cmd_load_db,
            "load/dxqsl": self._cmd_load_dxqsl,
            "load/forward": self._cmd_load_forward,
            "load/hops": self._cmd_load_hops,
            "load/keps": self._cmd_load_keps,
            "load/messages": self._cmd_load_messages,
            "load/prefixes": self._cmd_load_prefixes,
            "load/swop": self._cmd_load_swop,
            "load/usdb": self._cmd_load_usdb,
            # stat/*
            "stat/spot": lambda c, a: self._cmd_stat_named(c, a, "spots"),
            "stat/spots": lambda c, a: self._cmd_stat_named(c, a, "spots"),
            "stat/user": self._cmd_stat_user_direct,
            "stat/users": lambda c, a: self._cmd_stat_named(c, a, "users"),
            "stat/db": self._cmd_stat_db_direct,
            "stat/msg": self._cmd_stat_msg_direct,
            "stat/route": lambda c, a: self._cmd_stat_named(c, a, "route"),
            "stat/proto": lambda c, a: self._cmd_stat_named(c, a, "proto"),
            "stat/protohistory": lambda c, a: self._cmd_stat_named(c, a, "protohistory"),
            "stat/protoevents": lambda c, a: self._cmd_stat_named(c, a, "protoevents"),
            "stat/protoalerts": lambda c, a: self._cmd_stat_named(c, a, "protoalerts"),
            "stat/protoacks": lambda c, a: self._cmd_stat_named(c, a, "protoacks"),
            "stat/protoack": lambda c, a: self._cmd_stat_named(c, a, "protoacks"),
            "stat/prack": lambda c, a: self._cmd_stat_named(c, a, "protoacks"),
            "stat/wwv": lambda c, a: self._cmd_stat_named(c, a, "wwv"),
            "stat/wcy": lambda c, a: self._cmd_stat_named(c, a, "wcy"),
            "stat/queue": lambda c, a: self._cmd_stat_named(c, a, "queue"),
            "stat/channel": self._cmd_stat_channel_direct,
            "stat/nodeconfig": self._cmd_stat_nodeconfig_direct,
            "stat/pc19list": self._cmd_stat_pc19list_direct,
            "stat/routenode": self._cmd_stat_routenode_direct,
            "stat/routeuser": self._cmd_stat_routeuser_direct,
            "stat/userconfig": self._cmd_stat_userconfig_direct,
            # accept/reject/clear/load/stat (large command families - stubbed safely)
            "show/wcy": self._cmd_show_wcy,
            "show/wwv": self._cmd_show_wwv,
            "show/wx": self._cmd_show_wx,
            "show/announce": self._cmd_show_announce,
            "show/ann": self._cmd_show_announce,
            "show/chat": self._cmd_show_chat,
            # extra recognized commands
            "show/qrz": self._cmd_show_qrz,
            "show/lastspot": self._cmd_show_lastspot,
            "show/qra": self._cmd_show_qra,
            "show/location": lambda c, a: self._show_key_value(c, a, "show/location", "location", default="", readable_label="Location"),
            "show/localnode": lambda c, a: self._show_key_value(c, a, "show/localnode", "local_node", pref_key="local_node", default="off", readable_label="Local Node"),
            "show/name": lambda c, a: self._show_key_value(c, a, "show/name", "name", registry_field="display_name", readable_label="Name"),
            "show/privilege": lambda c, a: self._show_key_value(c, a, "show/privilege", "privilege", registry_field="privilege", default="user", readable_label="Privilege"),
            "show/prompt": lambda c, a: self._show_key_value(c, a, "show/prompt", "prompt", default="off", readable_label="Prompt"),
            "show/qth": lambda c, a: self._show_key_value(c, a, "show/qth", "qth", registry_field="qth", readable_label="QTH"),
            "show/address": lambda c, a: self._show_key_value(c, a, "show/address", "address", registry_field="address", readable_label="Address"),
            "show/email": lambda c, a: self._show_key_value(c, a, "show/email", "email", registry_field="email", readable_label="Email"),
            "show/home": lambda c, a: self._show_key_value(c, a, "show/home", "homenode", pref_key="homenode", registry_field="home_node", readable_label="Home"),
            "show/homebbs": lambda c, a: self._show_key_value(c, a, "show/homebbs", "homebbs", default="", readable_label="Home BBS"),
            "show/homenode": lambda c, a: self._show_key_value(c, a, "show/homenode", "homenode", pref_key="homenode", registry_field="home_node", readable_label="Home Node"),
            "show/language": lambda c, a: self._show_key_value(c, a, "show/language", "language", default="en", readable_label="Language"),
            "show/passphrase": lambda c, a: self._show_key_value(c, a, "show/passphrase", "passphrase", default="", readable_label="Passphrase"),
            "show/page": lambda c, a: self._show_key_value(c, a, "show/page", "page", pref_key="page", default="20", readable_label="Page"),
            "show/maxconnect": lambda c, a: self._show_key_value(c, a, "show/maxconnect", "maxconnect", default="0", readable_label="MaxConnect"),
            "show/pinginterval": lambda c, a: self._show_key_value(c, a, "show/pinginterval", "pinginterval", default="", readable_label="Ping Interval"),
            "show/obscount": lambda c, a: self._show_key_value(c, a, "show/obscount", "obscount", default="", readable_label="Obscount"),
            "show/echo": lambda c, a: self._show_key_value(c, a, "show/echo", "echo", default="on", readable_label="Echo"),
            "show/here": lambda c, a: self._show_key_value(c, a, "show/here", "here", default="on", readable_label="Here"),
            "show/beep": lambda c, a: self._show_key_value(c, a, "show/beep", "beep", default="off", readable_label="Beep"),
            "show/rbn": self._cmd_show_rbn,
            "show/ve7cc": lambda c, a: self._show_key_value(c, a, "show/ve7cc", "ve7cc", default="off", readable_label="VE7CC"),
            "show/dxcq": lambda c, a: self._show_key_value(c, a, "show/dxcq", "dxcq", default="on", readable_label="DX CQ"),
            "show/dxitu": lambda c, a: self._show_key_value(c, a, "show/dxitu", "dxitu", default="on", readable_label="DX ITU"),
            "show/dxgrid": lambda c, a: self._show_key_value(c, a, "show/dxgrid", "dxgrid", default="on", readable_label="DX Grid"),
            "show/register": lambda c, a: self._show_key_value(c, a, "show/register", "register", default="off", readable_label="Register"),
            "show/logininfo": lambda c, a: self._show_key_value(c, a, "show/logininfo", "logininfo", default="off", readable_label="Login Info"),
            "show/routepc19": lambda c, a: self._show_key_value(c, a, "show/routepc19", "routepc19", default="off", readable_label="Route PC19"),
            "show/senddbg": lambda c, a: self._show_key_value(c, a, "show/senddbg", "send_dbg", pref_key="send_dbg", default="off", readable_label="Send Debug"),
            "show/sendpc16": lambda c, a: self._show_key_value(c, a, "show/sendpc16", "sendpc16", default="off", readable_label="Send PC16"),
            "show/wantpc16": lambda c, a: self._show_key_value(c, a, "show/wantpc16", "wantpc16", default="off", readable_label="Want PC16"),
            "show/wantpc9x": lambda c, a: self._show_key_value(c, a, "show/wantpc9x", "wantpc9x", default="off", readable_label="Want PC9X"),
            "show/usstate": lambda c, a: self._show_key_value(c, a, "show/usstate", "usstate", default="", readable_label="US State"),
            "show/bbs": lambda c, a: self._show_key_value(c, a, "show/bbs", "bbs", default="off", readable_label="BBS"),
            "show/believe": lambda c, a: self._show_key_value(c, a, "show/believe", "believe", default="off", readable_label="Believe"),
            "show/anntalk": lambda c, a: self._show_key_value(c, a, "show/anntalk", "anntalk", default="off", readable_label="AnnTalk"),
            "show/agwengine": lambda c, a: self._show_key_value(c, a, "show/agwengine", "agwengine", default="off", readable_label="AGW Engine"),
            "show/agwmonitor": lambda c, a: self._show_key_value(c, a, "show/agwmonitor", "agwmonitor", default="off", readable_label="AGW Monitor"),
            "show/prefix": self._cmd_show_prefix,
            "show/files": self._cmd_show_files,
            "show/log": self._cmd_show_log,
            "show/control": self._cmd_show_control,
            "show/relay": self._cmd_show_relay,
            "show/relaypeer": self._cmd_show_relaypeer,
            "show/ingestpeer": self._cmd_show_ingestpeer,
            "show/policy": self._cmd_show_policy,
            "show/policydrop": self._cmd_show_policydrop,
            "show/route": self._cmd_show_route,
            "show/hops": self._cmd_show_hops,
            "show/proto": self._cmd_show_proto,
            "show/protohistory": lambda c, a: self._cmd_show_proto(c, ((a or "").strip() + " --history").strip()),
            "show/protoevents": self._cmd_show_protoevents,
            "show/protoalerts": self._cmd_show_protoalerts,
            "show/protoacks": self._cmd_show_protoacks,
            "show/protoack": self._cmd_show_protoacks,
            "show/prack": self._cmd_show_protoacks,
            "show/protoconfig": self._cmd_show_protoconfig,
            "show/protothresholds": self._cmd_show_protoconfig,
            "show/msgstatus": self._cmd_show_msg_status,
            "show/messages": self._cmd_show_messages,
            "show/mail": self._cmd_show_messages,
            "show/outbox": self._cmd_show_outbox,
            "show/bands": self._cmd_show_bands,
            "show/dxstats": lambda c, a: self._cmd_show_dxstats(c, a, "all"),
            "show/hfstats": lambda c, a: self._cmd_show_dxstats(c, a, "hf"),
            "show/vhfstats": lambda c, a: self._cmd_show_dxstats(c, a, "vhf"),
            "show/hftable": self._cmd_show_bands,
            "show/vhftable": self._cmd_show_bands,
            "show/talk": self._cmd_show_talk_direct,
            "show/debug": self._cmd_show_debug_direct,
            "show/isolate": self._cmd_show_isolate_direct,
            "show/lockout": self._cmd_show_lockout_direct,
            "show/registered": self._cmd_show_registered,
            "show/usdb": self._cmd_show_usdb,
            "show/var": self._cmd_show_var,
            "show/station": self._cmd_show_station,
            "show/groups": self._cmd_show_groups_direct,
            "show/buddy": self._cmd_show_buddy,
            "show/rcmd": self._cmd_show_rcmd_direct,
            "show/sun": self._cmd_show_sun_direct,
            "show/moon": self._cmd_show_moon_direct,
            "show/muf": self._cmd_show_muf_direct,
            "show/grayline": self._cmd_show_grayline_direct,
            "show/contest": self._cmd_show_contest,
            "show/425": self._cmd_show_425,
            "show/baddx": lambda c, a: self._cmd_show_deny_list(c, a, "baddx"),
            "show/badnode": lambda c, a: self._cmd_show_deny_list(c, a, "badnode"),
            "show/badspotter": lambda c, a: self._cmd_show_deny_list(c, a, "badspotter"),
            "show/badword": lambda c, a: self._cmd_show_deny_list(c, a, "badword"),
            "show/cmdcache": self._cmd_show_cmdcache_direct,
            "show/db0sdx": self._cmd_show_db0sdx_direct,
            "show/dupann": self._cmd_show_dupann_direct,
            "show/dup_ann": self._cmd_show_dupann_direct,
            "show/dupeph": self._cmd_show_dupeph_direct,
            "show/dup_eph": self._cmd_show_dupeph_direct,
            "show/dupspots": self._cmd_show_dupspots_direct,
            "show/dup_spots": self._cmd_show_dupspots_direct,
            "show/dupwcy": self._cmd_show_dupwcy_direct,
            "show/dup_wcy": self._cmd_show_dupwcy_direct,
            "show/dupwwv": self._cmd_show_dupwwv_direct,
            "show/dup_wwv": self._cmd_show_dupwwv_direct,
            "show/dxqsl": self._cmd_show_dxqsl_direct,
            "show/ik3qar": self._cmd_show_ik3qar_direct,
            "show/satellite": self._cmd_show_satellite,
            "show/wm7d": self._cmd_show_wm7d_direct,
            # create/delete/forward/get
            "create/user": self._cmd_create_user,
            "delete/user": self._cmd_delete_user,
            "delete/usdb": self._cmd_delete_usdb,
            "forward/latlong": self._cmd_forward_latlong,
            "forward/opername": self._cmd_forward_opername,
            "get/keps": self._cmd_get_keps,
        }

    async def handle_rf_client(self, call: str, reader: asyncio.StreamReader, writer: Any) -> None:
        """A user session over packet radio (RF interface). The AX.25 source call is the
        login: no password, email or one-time-code prompts go over the air."""
        await self._handle_client(reader, writer, rf_call=call)

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        rf_call: str | None = None,
    ) -> None:
        rf = rf_call is not None
        channel = "rf" if rf else "telnet"
        peer = writer.get_extra_info("peername")
        if isinstance(peer, tuple) and peer and await self.store.address_blocked(str(peer[0])):
            self._log_auth_failure("telnet", peer, "", "blocked_ip")
            writer.close()
            await writer.wait_closed()
            return
        async with self._semaphore:
            peer = writer.get_extra_info("peername")
            sock = writer.get_extra_info("socket")
            if sock is not None:
                try:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                    if hasattr(socket, "TCP_KEEPIDLE"):
                        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 120)
                    if hasattr(socket, "TCP_KEEPINTVL"):
                        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 30)
                    if hasattr(socket, "TCP_KEEPCNT"):
                        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3)
                except OSError:
                    LOG.debug("unable to configure TCP keepalive peer=%s", peer)
            self._session_seq += 1
            session_id = self._session_seq
            handoff = False

            try:
                if rf:
                    raw_call = rf_call
                else:
                    await self._write(writer, self._string("login.prompt", "login: "))
                    raw_call = await self._readline(reader, writer)
                if raw_call is None:
                    writer.close()
                    await writer.wait_closed()
                    return

                call = self._sanitize_login_call(raw_call)
                if not call or not is_valid_call(call):
                    self._log_auth_failure("telnet", peer, call or raw_call, "invalid_callsign")
                    await self._write(writer, self._string("login.invalid_callsign", "Invalid callsign") + "\r\n")
                    writer.close()
                    await writer.wait_closed()
                    return
                base_call = call.split("-", 1)[0]
                blocked = False
                call_exists = await self.store.get_user_registry(call) is not None
                for candidate in ((call,) if call_exists else (call, base_call)):
                    raw_block = await self.store.get_user_pref(candidate, "blocked_login")
                    if str(raw_block or "").strip().lower() in {"1", "on", "yes", "true"}:
                        blocked = True
                        break
                if blocked:
                    self._log_auth_failure("telnet", peer, call, "blocked_login")
                    await self._write(writer, self._string("login.blocked", "Login blocked") + "\r\n")
                    writer.close()
                    await writer.wait_closed()
                    return
                locked_call = ""
                for candidate in (call, base_call):
                    lock_state, _lock_verified_epoch, _lock_remaining = await registration_state(self.store, candidate)
                    if lock_state == "locked":
                        locked_call = candidate
                        break
                if locked_call:
                    recoverable = await self._telnet_password_recovery_available(locked_call)
                    reason = "account_locked_recoverable" if recoverable else "account_locked"
                    self._log_auth_failure("telnet", peer, call, reason)
                    await self._write(
                        writer,
                        self._render_string(
                            "account.locked",
                            "Account {call} is locked. Contact a sysop.",
                            call=locked_call,
                        )
                        + "\r\n",
                    )
                    writer.close()
                    await writer.wait_closed()
                    return
                if not await self._access_allowed(call, "telnet", "login"):
                    self._log_auth_failure("telnet", peer, call, "telnet_login_not_allowed")
                    await self._write(writer, self._string("login.not_allowed_telnet", "Login not allowed via telnet") + "\r\n")
                    writer.close()
                    await writer.wait_closed()
                    return
                node_family = await self._node_family_for_login(call)
                if rf and node_family:
                    self._log_auth_failure(channel, peer, call, "rf_node_link_not_supported")
                    await self._write(writer, self._string(
                        "login.rf_node_not_supported",
                        "Cluster node links are not supported over RF. Link by Internet instead.") + "\r\n")
                    writer.close()
                    await writer.wait_closed()
                    return
                expected_password = await self.store.get_user_pref(call, "password")
                password_set = expected_password is not None and str(expected_password).strip() != ""
                password_just_set = False
                reg = await self.store.get_user_registry(call)
                if not node_family and self.config.node.registration_required:
                    if reg is None and rf:
                        self._log_auth_failure(channel, peer, call, "registration_request_required")
                        await self._write(writer, self._render_string(
                            "login.rf_registration_required",
                            "{call} is not registered on this cluster. Register by Telnet or on the web, then connect again.",
                            call=call) + "\r\n")
                        writer.close()
                        await writer.wait_closed()
                        return
                    if reg is None:
                        self._log_auth_failure("telnet", peer, call, "registration_request_required")
                        await self._prompt_registration_request_before_login(call, reader, writer)
                        writer.close()
                        await writer.wait_closed()
                        return
                    if not has_valid_email(str(reg["email"] or "")):
                        self._log_auth_failure("telnet", peer, call, "valid_email_required")
                        await self._write(
                            writer,
                            self._render_string(
                                "registration.valid_email_required",
                                "A valid email address is required for {call}. Contact a sysop to update your account.",
                                call=call,
                            )
                            + "\r\n",
                        )
                        writer.close()
                        await writer.wait_closed()
                        return
                    state, _verified_epoch, _remaining = await registration_state(self.store, call)
                    if state == "locked":
                        self._log_auth_failure("telnet", peer, call, "email_verification_locked")
                        await self._write(
                            writer,
                            self._render_string(
                                "registration.locked",
                                "Account {call} is locked pending email verification. Contact a sysop.",
                                call=call,
                            )
                            + "\r\n",
                        )
                        writer.close()
                        await writer.wait_closed()
                        return
                require_password = (
                    self.config.node.registration_required
                    or await self._node_flag("require_password")
                    or password_set
                ) and not node_family and not rf
                if require_password and not password_set and not node_family:
                    ok = await self._prompt_new_password(call, reader, writer)
                    if not ok:
                        writer.close()
                        await writer.wait_closed()
                        return
                    expected_password = await self.store.get_user_pref(call, "password")
                    password_set = expected_password is not None and str(expected_password).strip() != ""
                    password_just_set = True
                if require_password and not password_just_set:
                    await self._set_telnet_password_echo(reader, writer, suppress=True)
                    await self._write(writer, self._string("login.password_prompt", "password: "))
                    supplied_password = await self._read_password(reader, writer)
                    if supplied_password is None:
                        writer.close()
                        await writer.wait_closed()
                        return
                    if expected_password is not None and str(expected_password).strip():
                        if not await verify_password_async(supplied_password, str(expected_password)):
                            recoverable = await self._telnet_password_recovery_available(call)
                            reason = "bad_password_recoverable" if recoverable else "bad_password"
                            self._log_auth_failure("telnet", peer, call, reason)
                            reset_sent = await self._record_telnet_password_failure(call, peer, recoverable=recoverable)
                            await self._write(writer, self._string("login.failed", "Login failed") + "\r\n")
                            if reset_sent:
                                await self._write(
                                    writer,
                                    self._string(
                                        "account.locked_reset_sent",
                                        "Account locked. Password reset instructions were sent to your verified email address.",
                                    )
                                    + "\r\n",
                                )
                            writer.close()
                            await writer.wait_closed()
                            return
                        if not is_password_hash(str(expected_password)):
                            await self.store.set_user_pref(call, "password", await hash_password_async(supplied_password), int(datetime.now(timezone.utc).timestamp()))
                        await self._clear_telnet_password_failures(call)
                if self.config.node.verified_email_required_for_telnet and not node_family and not rf:
                    if not self.config.node.registration_required and not await self._ensure_login_email(call, reader, writer):
                        self._log_auth_failure("telnet", peer, call, "valid_email_required")
                        writer.close()
                        await writer.wait_closed()
                        return
                    if not await self._require_verified_email_for_login(call, reader, writer):
                        self._log_auth_failure("telnet", peer, call, "email_verification_required")
                        writer.close()
                        await writer.wait_closed()
                        return
                if not rf and not await self._prompt_email_otp(
                    call,
                    reader,
                    writer,
                    is_sysop=(await self._privilege_level_for(call)) >= 2,
                ):
                    writer.close()
                    await writer.wait_closed()
                    return
                maxconnect = await self._maxconnect_for_call(call)
                active_for_call = self._active_sessions_for_call(call)
                if maxconnect > 0 and active_for_call >= maxconnect:
                    await self._write(
                        writer,
                        self._render_string(
                            "login.too_many_connections",
                            "Too many connections for {call}. Maximum allowed: {maxconnect}",
                            call=call,
                            maxconnect=maxconnect,
                        )
                        + "\r\n",
                    )
                    writer.close()
                    await writer.wait_closed()
                    return
                login_epoch = int(datetime.now(timezone.utc).timestamp())
                await self.store.record_login(
                    call,
                    login_epoch,
                    (f"rf {writer.get_extra_info('path_hint') or ''}".strip() if rf else describe_session_path(
                        "telnet",
                        peer,
                        writer.get_extra_info("sockname") if hasattr(writer, "get_extra_info") else None,
                    )),
                )
                if node_family:
                    bridged = await self._bridge_node_login(call, reader, writer)
                    if bridged:
                        handoff = True
                        return

                self._sessions[session_id] = Session(call=call, writer=writer, connected_at=datetime.now(timezone.utc), rf=rf)
                await self._apply_prefs_to_session(self._sessions[session_id])
                await self._load_filters_for_call(call)
                self._users.add(call)
                if self._on_sessions_changed_fn:
                    await self._on_sessions_changed_fn()
                LOG.info("login call=%s peer=%s", call, peer)
                await self._write(writer, await self._welcome_block(call))
                startup_outputs = await self._run_startup_commands(call)
                for out in startup_outputs:
                    await self._write(writer, out)
                registration_notice = await self._registration_notice_block(call, node_family=node_family)
                if registration_notice:
                    await self._write(writer, registration_notice + "\r\n")

                sess = self._sessions.get(session_id)
                if sess:
                    await self._write_prompt_for_session(sess)
                else:
                    await self._write(writer, await self._prompt(call))

                while True:
                    line = await self._readline(
                        reader,
                        writer,
                        idle_keepalive=True,
                        idle_keepalive_text=lambda: self._idle_keepalive_prompt_for_session(session_id, call),
                    )
                    if line is None:
                        break
                    sess = self._sessions.get(session_id)
                    if sess:
                        sess.prompt_line_open = False
                    if line.strip().lower() == "register":
                        await self._flush_rbn_live_queue(force=False)
                        sess = self._sessions.get(session_id)
                        if sess:
                            sess.suppress_async_spots = True
                        try:
                            keep_going, output = True, await self._run_register_interactive(call, reader, writer)
                        finally:
                            sess = self._sessions.get(session_id)
                            if sess:
                                sess.suppress_async_spots = False
                    elif line.strip().lower() == "set/password":
                        await self._flush_rbn_live_queue(force=False)
                        sess = self._sessions.get(session_id)
                        if sess:
                            sess.suppress_async_spots = True
                        try:
                            keep_going = await self._prompt_change_password(call, reader, writer)
                            output = ""
                        finally:
                            sess = self._sessions.get(session_id)
                            if sess:
                                sess.suppress_async_spots = False
                    else:
                        await self._flush_rbn_live_queue(force=False)
                        keep_going, output = await self._execute_command(call, line)
                    await self._flush_rbn_live_queue(force=False)
                    if output:
                        await self._write(writer, output)
                    if not keep_going:
                        break
                    if line.strip():
                        sess = self._sessions.get(session_id)
                        if sess:
                            await self._write_prompt_for_session(sess)
                        else:
                            await self._write(writer, await self._prompt(call))

            except (ConnectionResetError, BrokenPipeError):
                LOG.debug("telnet client disconnected abruptly peer=%s", peer)
            except Exception:
                LOG.exception("session error peer=%s", peer)
            finally:
                self._telnet_option_seen.discard(id(reader))
                self._sessions.pop(session_id, None)
                self._clear_rbn_live_session(session_id)
                if self._on_sessions_changed_fn:
                    await self._on_sessions_changed_fn()
                if not handoff:
                    try:
                        writer.close()
                        await writer.wait_closed()
                    except Exception:
                        pass

    async def _bridge_node_login(
        self,
        call: str,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> bool:
        await self._write(writer, self._render_string("login.hello", "Hello {call}", call=call) + "\r\n")
        await self._write(writer, await self._prompt(call))
        first = await self._readline(reader)
        if first is None:
            return True
        line = first.strip()
        client_match = re.fullmatch(r"client\s+(\S+)\s+telnet", line, re.IGNORECASE)
        if line.startswith("PC"):
            if self._on_node_login_fn:
                return await self._on_node_login_fn(call, call, reader, writer, [line])
            return False
        if client_match:
            peer_name = client_match.group(1).upper()
            if self._on_node_login_fn:
                return await self._on_node_login_fn(call, peer_name, reader, writer, None)
            return False
        await self._write(writer, self._string("login.node_handshake_required", "Node login requires a cluster client handshake.") + "\r\n")
        return False
