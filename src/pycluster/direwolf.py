"""Dire Wolf helpers shared by the pyCluster, pyPBBS and pyAPRS System Operator consoles.

* KISS timing parameters (TXDELAY, PERSIST, SLOTTIME, TXTAIL): sent to Dire Wolf as KISS
  command frames each time the app connects, and on demand from the console. Dire Wolf
  applies them to the radio channel at once and keeps them until it restarts; the app's
  reconnect after a restart sends them again, so they behave like saved settings.
* A read-only view of direwolf.conf (when the app can read it), and warnings for settings
  that conflict with the app's own (KISS port, MYCALL, duplicate beacons, digipeating or iGate).

Values in the app config are milliseconds (PERSIST is 0-255); 0 means "leave Dire Wolf's
own setting". On the wire, TXDELAY/SLOTTIME/TXTAIL are in 10 ms units (KISS spec).
"""

from __future__ import annotations

import asyncio
import shlex
from pathlib import Path
from typing import Any

from .ax25.kiss import CMD_PERSIST, CMD_SLOTTIME, CMD_TXDELAY, CMD_TXTAIL, encode_cmd

# (config field, KISS command, unit in ms, conf keyword)
KISS_PARAMS = (
    ("txdelay_ms", CMD_TXDELAY, 10, "TXDELAY"),
    ("persist", CMD_PERSIST, None, "PERSIST"),
    ("slottime_ms", CMD_SLOTTIME, 10, "SLOTTIME"),
    ("txtail_ms", CMD_TXTAIL, 10, "TXTAIL"),
)

# Dire Wolf's built-in defaults (doc: "Radio Channel - Transmit timing").
DW_DEFAULTS = {"TXDELAY": 30, "TXTAIL": 10, "PERSIST": 63, "SLOTTIME": 10}


def kiss_param_values(kiss_cfg: Any) -> dict[str, int]:
    """The KISS parameters the app should send: {field: wire byte}, skipping 0 (unset)."""
    out: dict[str, int] = {}
    for field, _cmd, unit, _kw in KISS_PARAMS:
        value = int(getattr(kiss_cfg, field, 0) or 0)
        if value <= 0:
            continue
        wire = value if unit is None else round(value / unit)
        out[field] = max(1, min(255, wire))
    return out


def kiss_param_frames(kiss_cfg: Any, port: int = 0) -> bytes:
    """KISS command frames for every parameter that is set (empty when none are)."""
    values = kiss_param_values(kiss_cfg)
    cmds = {field: cmd for field, cmd, _unit, _kw in KISS_PARAMS}
    return b"".join(encode_cmd(cmds[field], wire, port=port) for field, wire in values.items())


def describe_params(kiss_cfg: Any) -> str:
    """Plain text of what is sent, e.g. 'TXDELAY 1200 ms, TXTAIL 100 ms'."""
    values = kiss_param_values(kiss_cfg)
    parts = []
    for field, _cmd, unit, kw in KISS_PARAMS:
        if field in values:
            parts.append(f"{kw} {values[field]}" if unit is None else f"{kw} {values[field] * unit} ms")
    return ", ".join(parts)


async def apply_kiss_params(host: str, port: int, kiss_cfg: Any, channel: int = 0,
                            timeout: float = 5.0) -> dict[str, Any]:
    """Open a short KISS TCP connection and send the parameters now."""
    frames = kiss_param_frames(kiss_cfg, channel)
    if not frames:
        return {"ok": False, "error": "No KISS timing values are set; Dire Wolf keeps its own."}
    try:
        _reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout)
        writer.write(frames)
        await writer.drain()
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass
    except Exception as exc:  # noqa: BLE001 - reported to the console
        return {"ok": False, "error": f"Could not reach the TNC at {host}:{port}: {exc}"}
    return {"ok": True, "sent": describe_params(kiss_cfg)}


async def probe_kiss(host: str, port: int, timeout: float = 3.0) -> dict[str, Any]:
    try:
        _reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout)
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass
        return {"ok": True}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": str(exc) or exc.__class__.__name__}


# --------------------------------------------------------------------------- direwolf.conf
def parse_direwolf_conf(text: str) -> dict[str, Any]:
    """Pull the settings the console cares about out of a direwolf.conf.

    Timing values are reported in Dire Wolf's own units (10 ms for TXDELAY/TXTAIL/SLOTTIME).
    Repeated keywords (DIGIPEAT, PBEACON...) are counted.
    """
    out: dict[str, Any] = {"counts": {}}
    single = {"MYCALL", "MODEM", "ADEVICE", "PTT", "KISSPORT", "AGWPORT", "TXDELAY", "TXTAIL",
              "PERSIST", "SLOTTIME", "DWAIT", "FULLDUP", "IGSERVER", "IGLOGIN", "IGTXVIA", "CHANNEL"}
    counted = {"DIGIPEAT", "PBEACON", "OBEACON", "TBEACON", "CBEACON", "IBEACON", "FILTER", "IGFILTER"}
    for raw in text.splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        try:
            words = shlex.split(line, posix=True)
        except ValueError:
            words = line.split()
        if not words:
            continue
        key = words[0].upper()
        rest = " ".join(words[1:])
        if key in single and key not in out:
            out[key] = rest
        elif key in counted:
            out["counts"][key] = out["counts"].get(key, 0) + 1
    return out


def read_direwolf_conf(path: str) -> tuple[dict[str, Any] | None, str]:
    if not path:
        return None, "No direwolf.conf path is set."
    try:
        return parse_direwolf_conf(Path(path).read_text(encoding="utf-8", errors="replace")), ""
    except FileNotFoundError:
        return None, f"{path} does not exist. Dire Wolf will not start again until it is restored."
    except PermissionError:
        return None, f"{path} is not readable by this service."
    except OSError as exc:
        return None, f"{path}: {exc}"


def _int(value: Any) -> int | None:
    try:
        return int(str(value).split()[0])
    except (TypeError, ValueError, IndexError):
        return None


def _base_call(call: str) -> str:
    return (call or "").upper().split("-", 1)[0]


def direwolf_report(
    *,
    kiss_cfg: Any,
    host: str,
    port: int,
    conf_path: str,
    node_call: str,
    reachable: dict[str, Any],
    app_beacons: bool = False,
    app_digipeats: bool = False,
    app_igate: bool = False,
    app_name: str = "pyAPRS",
) -> dict[str, Any]:
    """Everything the console's Dire Wolf panel shows, with plain-language warnings."""
    conf, conf_error = read_direwolf_conf(conf_path)
    warnings: list[str] = []
    notes: list[str] = []

    if reachable.get("off"):
        notes.append(f"The radio connection is off in {app_name}'s settings, so nothing is sent to Dire Wolf.")
    elif not reachable.get("ok"):
        warnings.append(f"Nothing answers on {host}:{port}, so {app_name} cannot hear or transmit. "
                        f"Check that Dire Wolf is running ({reachable.get('error', 'no answer')}).")
    if conf_error and conf_path:
        warnings.append(conf_error)

    timing: list[dict[str, Any]] = []
    sent = kiss_param_values(kiss_cfg)
    for field, _cmd, unit, kw in KISS_PARAMS:
        conf_raw = _int(conf.get(kw)) if conf else None
        conf_val = conf_raw if conf_raw is not None else (DW_DEFAULTS[kw] if conf else None)
        conf_ms = None if conf_val is None else (conf_val if unit is None else conf_val * unit)
        app_ms = None
        if field in sent:
            app_ms = sent[field] if unit is None else sent[field] * unit
        timing.append({
            "name": kw,
            "unit": "" if unit is None else "ms",
            "conf": conf_ms,
            "conf_is_default": bool(conf) and conf_raw is None,
            "app": app_ms,
            "effective": app_ms if app_ms is not None else conf_ms,
        })

    if conf:
        kissport = _int(conf.get("KISSPORT"))
        if kissport is None:
            kissport = 8001
        if host in ("127.0.0.1", "localhost", "::1") and kissport != port:
            warnings.append(f"direwolf.conf has KISSPORT {kissport}, but {app_name} connects to port {port}.")
        if kissport == 0:
            warnings.append("direwolf.conf turns the KISS TCP port off (KISSPORT 0).")
        mycall = (conf.get("MYCALL") or "").upper()
        if mycall and node_call and _base_call(mycall) != _base_call(node_call):
            warnings.append(f"Dire Wolf's MYCALL {mycall} is a different callsign from this node ({node_call}).")
        counts = conf.get("counts", {})
        beacons = sum(counts.get(k, 0) for k in ("PBEACON", "OBEACON", "TBEACON", "CBEACON", "IBEACON"))
        if beacons and app_beacons:
            warnings.append(f"Dire Wolf sends {beacons} beacon(s) of its own and {app_name} beacons too: "
                            "the station will beacon twice.")
        elif beacons:
            notes.append(f"Dire Wolf sends {beacons} beacon(s) of its own.")
        if counts.get("DIGIPEAT") and app_digipeats:
            warnings.append(f"Dire Wolf digipeats (DIGIPEAT) and {app_name} digipeats too: packets will be repeated twice.")
        elif counts.get("DIGIPEAT"):
            notes.append("Dire Wolf digipeats on its own (DIGIPEAT).")
        if conf.get("IGSERVER") and app_igate:
            warnings.append(f"Dire Wolf runs its own iGate (IGSERVER) and {app_name} gates to APRS-IS too.")
        elif conf.get("IGSERVER"):
            notes.append(f"Dire Wolf runs its own iGate to {conf['IGSERVER']}.")
        if not conf.get("PTT"):
            warnings.append("direwolf.conf has no PTT line, so Dire Wolf may not key the radio (fine for VOX).")
    tx = next(t for t in timing if t["name"] == "TXDELAY")
    if tx["effective"] is not None and tx["effective"] < 150:
        notes.append(f"TXDELAY is {tx['effective']} ms. Many radios (SA818 modules especially) need "
                     "300 ms or more before audio passes; raise it if stations do not decode you.")

    return {
        "host": host,
        "port": port,
        "reachable": bool(reachable.get("ok")),
        "reachable_error": reachable.get("error", ""),
        "conf_path": conf_path,
        "conf_error": conf_error,
        # IGLOGIN carries the APRS-IS passcode: never sent to the browser.
        "conf": {k: v for k, v in (conf or {}).items() if k not in ("counts", "IGLOGIN")},
        "conf_counts": (conf or {}).get("counts", {}),
        "timing": timing,
        "sends_on_connect": describe_params(kiss_cfg),
        "warnings": warnings,
        "notes": notes,
    }
