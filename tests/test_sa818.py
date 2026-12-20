"""SA818 module: settings checks, and programming a pretend radio on a pty."""
from __future__ import annotations

import os
import threading

import pytest

from pycluster import sa818


class FakeRadio:
    """Answers SA818 AT commands on the master side of a pseudo-terminal."""

    def __init__(self, refuse: str = "", silent: bool = False):
        self.master, slave = os.openpty()
        self.port = os.ttyname(slave)
        self._slave = slave
        self.refuse, self.silent = refuse, silent
        self.seen: list[str] = []
        self._stop = False
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        buf = b""
        while not self._stop:
            try:
                chunk = os.read(self.master, 256)
            except OSError:
                return
            buf += chunk
            while b"\r\n" in buf:
                line, buf = buf.split(b"\r\n", 1)
                cmd = line.decode()
                self.seen.append(cmd)
                if self.silent:
                    continue
                name = cmd.split("=", 1)[0].replace("AT+", "")
                if cmd == "AT+VERSION":
                    reply = "+VERSION:SA818_V5.4"
                elif cmd == "RSSI?":
                    reply = "RSSI=042"
                elif name == "SETFILTER":
                    reply = "+DMOSETFILTER:" + ("1" if self.refuse == name else "0")
                else:
                    reply = f"+{name}:" + ("1" if self.refuse == name else "0")
                os.write(self.master, (reply + "\r\n").encode())

    def close(self):
        self._stop = True
        os.close(self._slave)
        os.close(self.master)


@pytest.fixture
def conf(tmp_path, monkeypatch):
    path = tmp_path / "sa818.conf"
    monkeypatch.setenv("SA818_CONF", str(path))
    return path


def test_normalize_checks_every_setting():
    c = sa818.normalize({"RX": "145.79", "TX": "145.79", "RX_TONE": "100", "TX_TONE": "023n", "VOLUME": "6"})
    assert c["RX"] == "145.7900" and c["RX_TONE"] == "100.0" and c["TX_TONE"] == "023N"
    for bad in ({"RX": "200"}, {"RX": "145", "TX": "440"}, {"TX_TONE": "99"}, {"RX_TONE": "024N"},
                {"SQUELCH": "9"}, {"PORT": "/dev/../etc/passwd"}, {"VOLUME": "0"}, {"BW": "huge"}):
        with pytest.raises(sa818.SA818Error):
            sa818.normalize(bad)


def test_program_sends_the_group_command_and_saves(conf):
    radio = FakeRadio()
    try:
        result = sa818.console_program({"PORT": radio.port, "RX": "145.79", "TX": "145.79",
                                        "TX_TONE": "none", "RX_TONE": "none", "SQUELCH": "1",
                                        "BW": "wide", "VOLUME": "5", "EMPHASIS": "off"})
    finally:
        radio.close()
    assert result["ok"] and result["saved"], result
    assert "AT+DMOSETGROUP=1,145.7900,145.7900,0000,1,0000" in radio.seen
    assert "AT+DMOSETVOLUME=5" in radio.seen and "AT+SETFILTER=1,0,0" in radio.seen
    saved = sa818.load_conf()
    assert saved["RX"] == "145.7900" and saved["VOLUME"] == "5" and saved["PORT"] == radio.port


def test_refused_setting_leaves_saved_file_alone(conf):
    conf.write_text("RX=144.390\nTX=144.390\n", encoding="utf-8")
    before = conf.read_text(encoding="utf-8")
    radio = FakeRadio(refuse="DMOSETGROUP")
    try:
        result = sa818.console_program({"PORT": radio.port, "RX": "145.79", "TX": "145.79"})
    finally:
        radio.close()
    assert not result["ok"] and "refused" in result["error"]
    assert conf.read_text(encoding="utf-8") == before


def test_silent_radio_and_missing_port(conf):
    radio = FakeRadio(silent=True)
    try:
        result = sa818.console_program({"PORT": radio.port, "RX": "145.79"})
    finally:
        radio.close()
    assert not result["ok"] and "did not answer" in result["error"]
    assert not conf.exists()
    result = sa818.console_program({"PORT": "/dev/sa818-test-missing", "RX": "145.79"})
    assert not result["ok"] and "cannot open" in result["error"]


def test_query_reads_version_and_signal(conf):
    radio = FakeRadio()
    conf.write_text(f"PORT={radio.port}\n", encoding="utf-8")
    try:
        r = sa818.console_query()
    finally:
        radio.close()
    assert r["ok"] and r["answers"] and r["version"] == "SA818_V5.4" and r["rssi"] == 42


def test_report_lists_tones_and_file_state(conf):
    r = sa818.report()
    assert r["conf_exists"] is False and len(r["ctcss"]) == 38 and len(r["dcs"]) == 104
