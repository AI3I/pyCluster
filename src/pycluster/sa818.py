#!/usr/bin/env python3
"""Configure an SA818/SA818S radio module over its serial port.

The SA818 (NiceRF) is a 1 W VHF or UHF FM transceiver module; the Dorji
DRA818 takes the same commands. In this suite it is meant for micro nodes
and testing, typically on a Kits4Hams SHARI board (https://kits4hams.com/),
which pairs the module with a USB sound card for Dire Wolf. A full-power
station would use a regular radio and TNC instead.

Shared by pyCluster, pyPBBS and pyAPRS: the SysOp console's SA818 page uses
it as a library, and the installer copies this same file to
/usr/local/bin/sa818 for shell use and for sa818.service, which re-sends the
saved settings at boot (the module forgets them when power is lost).

Examples:
  sa818 status
  sa818 set --freq 145.690                      # simplex, no tones
  sa818 set --freq 145.690 --squelch 1 --bw wide
  sa818 set --rx 146.940 --tx 146.340 --tx-tone 100.0
  sa818 volume 6
  sa818 filters --emphasis off --highpass off --lowpass off
  sa818 apply                                   # re-send the saved settings

Tones: CTCSS in Hz (e.g. 100.0), DCS as e.g. 023N / 023I, or "none".
Settings live in /etc/sa818.conf (KEY=VALUE; SA818_CONF overrides the path).
Standard library only, so it runs without the apps installed.
"""
from __future__ import annotations

import argparse
import os
import sys
import threading
import time

CONF = os.environ.get("SA818_CONF", "/etc/sa818.conf")
KEYS = ["PORT", "RX", "TX", "TX_TONE", "RX_TONE", "SQUELCH", "BW",
        "VOLUME", "EMPHASIS", "HIGHPASS", "LOWPASS"]
DEFAULTS = {"PORT": "/dev/ttyUSB0", "RX": "145.6900", "TX": "145.6900",
            "TX_TONE": "none", "RX_TONE": "none", "SQUELCH": "1", "BW": "wide",
            "VOLUME": "", "EMPHASIS": "", "HIGHPASS": "", "LOWPASS": ""}
CTCSS = [67.0, 71.9, 74.4, 77.0, 79.7, 82.5, 85.4, 88.5, 91.5, 94.8, 97.4,
         100.0, 103.5, 107.2, 110.9, 114.8, 118.8, 123.0, 127.3, 131.8, 136.5,
         141.3, 146.2, 151.4, 156.7, 162.2, 167.9, 173.8, 179.9, 186.2, 192.8,
         203.5, 210.7, 218.1, 225.7, 233.6, 241.8, 250.3]
DCS = ("023 025 026 031 032 036 043 047 051 053 054 065 071 072 073 074 114 115 116 "
       "122 125 131 132 134 143 145 152 155 156 162 165 172 174 205 212 223 225 226 "
       "243 244 245 246 251 252 255 261 263 265 266 271 274 306 311 315 325 331 332 "
       "343 346 351 356 364 365 371 411 412 413 423 431 432 445 446 452 454 455 462 "
       "464 465 466 503 506 516 523 526 532 546 565 606 612 624 627 631 632 654 662 "
       "664 703 712 723 731 732 734 743 754").split()
# SA818-V covers 134-174 MHz, SA818-U 400-480 MHz.
BANDS = ((134.0, 174.0), (400.0, 480.0))
# One conversation with the radio at a time (console requests run in threads).
_RADIO_LOCK = threading.Lock()


class SA818Error(Exception):
    """A setting the radio cannot take, or a radio that cannot be reached."""


def conf_path() -> str:
    return os.environ.get("SA818_CONF", CONF)


def load_conf(path: str | None = None) -> dict[str, str]:
    path = path or conf_path()
    c = dict(DEFAULTS)
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.split("#", 1)[0].strip()
                if "=" in line:
                    k, v = line.split("=", 1)
                    c[k.strip().upper()] = v.strip().strip('"')
    return c


def save_conf(c: dict[str, str], path: str | None = None) -> None:
    path = path or conf_path()
    text = "# SA818 settings; written by sa818, applied at boot by sa818.service\n"
    text += "".join(f"{k}={c.get(k, '')}\n" for k in KEYS)
    folder = os.path.dirname(path) or "."
    if os.access(folder, os.W_OK):
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(text)
        if os.path.exists(path):
            st = os.stat(path)
            os.chmod(tmp, st.st_mode & 0o7777)
            try:
                os.chown(tmp, st.st_uid, st.st_gid)
            except PermissionError:
                pass
        os.replace(tmp, path)
    else:
        # The apps' service users may write the file (the installer makes it
        # group-writable) but not /etc itself, so rewrite it in place.
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)


def tone_code(t: str | None) -> str:
    """CTCSS Hz, DCS code or none, as the module's 4-character code."""
    t = (t or "none").strip().upper()
    if t in ("", "NONE", "0", "OFF", "0000"):
        return "0000"
    if len(t) == 4 and t[-1] in "NI" and t[:-1] in DCS:
        return t
    if t[-1:] in ("N", "I") and t[:-1].isdigit():
        raise SA818Error(f"{t} is not a standard DCS code")
    try:
        hz = float(t)
    except ValueError:
        raise SA818Error(f"tone {t!r} is not a CTCSS frequency, a DCS code or none") from None
    for i, v in enumerate(CTCSS, 1):
        if abs(v - hz) < 0.05:
            return f"{i:04d}"
    raise SA818Error(f"{t} Hz is not a standard CTCSS tone")


def tone_label(t: str | None) -> str:
    code = tone_code(t)
    if code == "0000":
        return "none"
    if code[-1] in "NI":
        return code
    return f"{CTCSS[int(code) - 1]:.1f}"


def _freq(value: str, what: str) -> str:
    try:
        mhz = float(value)
    except (TypeError, ValueError):
        raise SA818Error(f"{what} frequency {value!r} is not a number in MHz") from None
    if not any(lo <= mhz <= hi for lo, hi in BANDS):
        raise SA818Error(f"{what} frequency {mhz:.4f} MHz is outside 134-174 and 400-480 MHz")
    return f"{mhz:.4f}"


def normalize(raw: dict[str, object], base: dict[str, str] | None = None) -> dict[str, str]:
    """Check settings and return them in /etc/sa818.conf form.

    Raises SA818Error with a plain message for the first bad value.
    """
    c = dict(base or DEFAULTS)
    for k, v in raw.items():
        k = str(k).upper()
        if k in KEYS:
            c[k] = "" if v is None else str(v).strip()
    port = c["PORT"]
    if not port.startswith("/dev/") or ".." in port:
        raise SA818Error(f"serial port {port!r} must be a /dev path")
    c["RX"] = _freq(c["RX"], "Receive")
    c["TX"] = _freq(c["TX"] or c["RX"], "Transmit")
    if (float(c["RX"]) < 300) != (float(c["TX"]) < 300):
        raise SA818Error("receive and transmit must be in the same band")
    for k in ("TX_TONE", "RX_TONE"):
        c[k] = tone_label(c[k])
    try:
        sq = int(c["SQUELCH"] or 1)
    except ValueError:
        raise SA818Error("squelch must be 0-8") from None
    if not 0 <= sq <= 8:
        raise SA818Error("squelch must be 0-8")
    c["SQUELCH"] = str(sq)
    bw = c["BW"].lower()
    bw = {"25": "wide", "1": "wide", "12.5": "narrow", "0": "narrow"}.get(bw, bw)
    if bw not in ("wide", "narrow"):
        raise SA818Error("bandwidth must be wide (25 kHz) or narrow (12.5 kHz)")
    c["BW"] = bw
    if c["VOLUME"]:
        try:
            vol = int(c["VOLUME"])
        except ValueError:
            vol = 0
        if not 1 <= vol <= 8:
            raise SA818Error("volume must be 1-8, or blank to leave it alone")
        c["VOLUME"] = str(vol)
    for k in ("EMPHASIS", "HIGHPASS", "LOWPASS"):
        v = c[k].lower()
        if v not in ("", "on", "off"):
            raise SA818Error(f"{k.lower()} filter must be on, off, or blank")
        c[k] = v
    return c


class Radio:
    def __init__(self, port: str):
        import termios

        try:
            self.fd = os.open(port, os.O_RDWR | os.O_NOCTTY)
        except OSError as exc:
            raise SA818Error(f"cannot open {port}: {exc.strerror}") from None
        a = termios.tcgetattr(self.fd)
        a[0] = 0; a[1] = 0; a[3] = 0
        a[2] = termios.CS8 | termios.CREAD | termios.CLOCAL
        a[4] = a[5] = termios.B9600
        a[6][termios.VMIN] = 0; a[6][termios.VTIME] = 5
        termios.tcsetattr(self.fd, termios.TCSANOW, a)
        termios.tcflush(self.fd, termios.TCIOFLUSH)

    def close(self) -> None:
        os.close(self.fd)

    def __enter__(self) -> "Radio":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def cmd(self, s: str, wait: float = 1.0) -> str:
        os.write(self.fd, (s + "\r\n").encode())
        buf, end = b"", time.time() + wait
        while time.time() < end and not buf.endswith(b"\n"):
            buf += os.read(self.fd, 128)
        return buf.decode(errors="replace").strip()


def program(c: dict[str, str]) -> tuple[bool, list[dict[str, object]]]:
    """Send settings to the radio. Returns (all accepted, per-command log)."""
    log: list[dict[str, object]] = []

    def check(r: Radio, s: str, expect: str) -> bool:
        reply = r.cmd(s)
        ok = reply.replace(" ", "") == expect
        log.append({"command": s, "reply": reply, "ok": ok})
        return ok

    with _RADIO_LOCK, Radio(c["PORT"]) as r:
        if not check(r, "AT+DMOCONNECT", "+DMOCONNECT:0"):
            return False, log
        bw = "1" if c["BW"] == "wide" else "0"
        grp = (f"AT+DMOSETGROUP={bw},{float(c['TX']):.4f},{float(c['RX']):.4f},"
               f"{tone_code(c['TX_TONE'])},{int(c['SQUELCH'])},{tone_code(c['RX_TONE'])}")
        ok = check(r, grp, "+DMOSETGROUP:0")
        if c.get("VOLUME"):
            ok &= check(r, f"AT+DMOSETVOLUME={int(c['VOLUME'])}", "+DMOSETVOLUME:0")
        if c.get("EMPHASIS") or c.get("HIGHPASS") or c.get("LOWPASS"):
            # 1 = bypass (filter off), 0 = filter on; blank counts as on.
            f = lambda k: "1" if c.get(k, "") == "off" else "0"
            ok &= check(r, f"AT+SETFILTER={f('EMPHASIS')},{f('HIGHPASS')},{f('LOWPASS')}",
                        "+DMOSETFILTER:0")
    return ok, log


def query(port: str) -> dict[str, object]:
    """Ask the radio whether it answers, its firmware, and the signal level now."""
    with _RADIO_LOCK, Radio(port) as r:
        connect = r.cmd("AT+DMOCONNECT")
        version = r.cmd("AT+VERSION")
        rssi = r.cmd("RSSI?")
    digits = "".join(ch for ch in rssi.split("=")[-1] if ch.isdigit())
    return {
        "answers": connect.replace(" ", "") == "+DMOCONNECT:0",
        "connect": connect,
        "version": version.split(":", 1)[-1].strip() if version else "",
        "rssi": int(digits) if digits else None,
        "rssi_raw": rssi,
    }


def report(path: str | None = None) -> dict[str, object]:
    """The saved settings and whether this host looks like it has an SA818."""
    path = path or conf_path()
    c = load_conf(path)
    exists = os.path.exists(path)
    port = c["PORT"]
    return {
        "conf_path": path,
        "conf_exists": exists,
        "conf_writable": os.access(path if exists else (os.path.dirname(path) or "."), os.W_OK),
        "port": port,
        "port_present": os.path.exists(port),
        "port_usable": os.access(port, os.R_OK | os.W_OK),
        "config": c,
        "ctcss": [f"{t:.1f}" for t in CTCSS],
        "dcs": DCS,
    }


# --- SysOp console helpers: plain dicts, never raise ----------------------

def console_query() -> dict[str, object]:
    port = load_conf()["PORT"]
    try:
        return {"ok": True, **query(port)}
    except SA818Error as exc:
        return {"ok": False, "error": str(exc)}


def console_program(raw: dict[str, object]) -> dict[str, object]:
    """Check, send to the radio, and save only if the radio took every setting."""
    try:
        c = normalize(raw, base=load_conf())
    except SA818Error as exc:
        return {"ok": False, "error": str(exc), "log": []}
    try:
        ok, log = program(c)
    except SA818Error as exc:
        return {"ok": False, "error": str(exc), "log": []}
    if not log or not log[0]["ok"]:
        return {"ok": False, "error": "The radio did not answer. Nothing was changed or saved.", "log": log}
    if not ok:
        return {"ok": False, "error": "The radio refused a setting (see the replies). The saved settings were not changed.", "log": log}
    try:
        save_conf(c)
    except OSError as exc:
        return {"ok": True, "saved": False, "config": c, "log": log,
                "error": f"The radio took the settings, but {conf_path()} could not be saved ({exc.strerror}), so they last until power is lost."}
    return {"ok": True, "saved": True, "config": c, "log": log}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="sa818", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="op", required=True)
    sub.add_parser("status")
    sub.add_parser("apply")
    s = sub.add_parser("set")
    s.add_argument("--freq"); s.add_argument("--rx"); s.add_argument("--tx")
    s.add_argument("--tone", help="same tone both ways")
    s.add_argument("--tx-tone"); s.add_argument("--rx-tone")
    s.add_argument("--squelch", type=int, choices=range(0, 9))
    s.add_argument("--bw", choices=["wide", "narrow"])
    s.add_argument("--port")
    v = sub.add_parser("volume"); v.add_argument("level", type=int, choices=range(1, 9))
    fl = sub.add_parser("filters")
    for n in ("emphasis", "highpass", "lowpass"):
        fl.add_argument(f"--{n}", choices=["on", "off"])
    a = p.parse_args(argv)
    c = load_conf()

    try:
        if a.op == "status":
            print("saved config:", {k: v for k, v in c.items() if v})
            for k, v in query(c["PORT"]).items():
                print(f"{k}: {v}")
            return 0
        if a.op == "set":
            if a.freq: c["RX"] = c["TX"] = a.freq
            if a.rx: c["RX"] = a.rx
            if a.tx: c["TX"] = a.tx
            if a.tone is not None: c["TX_TONE"] = c["RX_TONE"] = a.tone
            if a.tx_tone is not None: c["TX_TONE"] = a.tx_tone
            if a.rx_tone is not None: c["RX_TONE"] = a.rx_tone
            if a.squelch is not None: c["SQUELCH"] = str(a.squelch)
            if a.bw: c["BW"] = a.bw
            if a.port: c["PORT"] = a.port
        elif a.op == "volume":
            c["VOLUME"] = str(a.level)
        elif a.op == "filters":
            for n in ("emphasis", "highpass", "lowpass"):
                if getattr(a, n): c[n.upper()] = getattr(a, n)
        c = normalize(c)
        ok, log = program(c)
    except SA818Error as exc:
        print(f"sa818: {exc}", file=sys.stderr)
        return 1
    for row in log:
        print(f"{row['command']} -> {row['reply'] or '(no reply)'}{'' if row['ok'] else '   <-- FAILED'}")
    if not log or not log[0]["ok"]:
        print("sa818: the radio did not answer", file=sys.stderr)
    if a.op != "apply" and ok:
        save_conf(c)
        print(f"saved to {conf_path()}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
