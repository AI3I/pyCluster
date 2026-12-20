from __future__ import annotations

import asyncio

import pytest

from pycluster.ax25.connection import AX25Connection, ConnState
from pycluster.ax25.frame import AX25Address, AX25Frame
from pycluster.config import RFConfig
from pycluster.rf import RfStation, _strip_telnet
from pycluster.transports import parse_transport_dsn


def _cfg(**kw):
    return RFConfig(enabled=True, connect_settle=0.0, **kw)


class _Channel:
    """The station and one or more users' TNCs on an in-memory channel: frames are delivered
    in order with a little airtime, and digipeaters mark themselves repeated."""

    def __init__(self, station: RfStation):
        self.station = station
        self.users: dict[str, AX25Connection] = {}
        self.sent: list[str] = []
        self._q: asyncio.Queue = asyncio.Queue()
        self._pump = asyncio.ensure_future(self._run())

        async def station_send(frame, port):
            self.sent.append(str(frame))
            station.frames_tx += 1
            self._q.put_nowait(("user", frame))

        station._send = station_send
        station.connected = True

    async def _run(self):
        while True:
            dest, frame = await self._q.get()
            await asyncio.sleep(0.003)
            for rep in frame.repeaters:
                rep.ch = True
            if dest == "station":
                await self.station.handle_frame(frame, 0)
            else:
                user = self.users.get(str(frame.dest).upper())
                if user is not None:
                    await user.handle_frame(frame)

    async def connect(self, call: str, via=()):
        reps = [AX25Address.parse(v) for v in via]

        async def user_send(frame):
            frame.repeaters = [AX25Address(r.callsign, r.ssid) for r in reps]
            self.sent.append(str(frame))
            self._q.put_nowait(("station", frame))

        conn = AX25Connection(AX25Address.parse(call), AX25Address.parse(self.station.call), user_send)
        self.users[call.upper()] = conn
        assert await asyncio.wait_for(conn.connect(), 3)
        return conn

    def close(self):
        self._pump.cancel()


async def _read_until(conn: AX25Connection, needle: str, timeout: float = 3.0) -> str:
    buf = ""
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while needle not in buf:
        chunk = await asyncio.wait_for(conn.read(), max(0.01, end - loop.time()))
        if not chunk:
            break
        buf += chunk.decode()
    return buf


def _station(on_session=None, **cfg):
    return RfStation(_cfg(node_call="AI3I-2", **cfg), "AI3I", on_session=on_session)


def test_rf_dsn_is_not_a_node_link_transport():
    with pytest.raises(ValueError, match="unsupported transport scheme"):
        parse_transport_dsn("rf://K3XYZ-2")


def test_a_station_that_connects_gets_a_user_session_by_its_ax25_call():
    async def run():
        seen = {}

        async def on_session(call, reader, writer):
            seen["call"] = call
            seen["path"] = writer.get_extra_info("path_hint")
            writer.write(b"Hello " + call.encode() + b"\r\n" + bytes([255, 241]) + b"> ")
            await writer.drain()
            seen["cmd"] = (await reader.readuntil(b"\r")).decode()
            writer.write(b"bye\r\n")
            await writer.drain()
            writer.close()

        station = _station(on_session)
        ch = _Channel(station)
        user = await ch.connect("K3XYZ-7", via=["WIDE1-1"])
        text = await _read_until(user, "> ")
        assert text == "Hello K3XYZ-7\r\n> "          # Telnet IAC bytes never reach the radio
        await user.write(b"sh/dx\r")
        assert "bye" in await _read_until(user, "bye")
        assert seen == {"call": "K3XYZ-7", "path": "K3XYZ-7 via WIDE1-1", "cmd": "sh/dx\r"}
        await asyncio.sleep(0.2)
        assert user.state == ConnState.DISCONNECTED and station.status()["sessions"] == []
        await station.stop(); ch.close()

    asyncio.run(run())


def test_strip_telnet_removes_negotiation_and_commands():
    assert _strip_telnet(b"a" + bytes([255, 251, 1]) + b"b" + bytes([255, 241]) + b"c") == b"abc"


def test_rf_interface_refuses_connects_without_a_session_handler():
    async def run():
        station = _station(None)
        ch = _Channel(station)
        conn = AX25Connection(AX25Address.parse("K3XYZ"), AX25Address.parse("AI3I-2"),
                              lambda f: ch._q.put_nowait(("station", f)) or asyncio.sleep(0))
        ch.users["K3XYZ"] = conn
        assert await asyncio.wait_for(conn.connect(), 3) is False      # DM: refused
        await station.stop(); ch.close()

    asyncio.run(run())


SPOT = "DX de K1ABC:     {freq}  DL1ABC       cq                             1201Z\r\n"
FAST = dict(spot_batch_size=3, spot_max_wait=60, spot_min_gap=0, spot_yield=False)


async def _users(n=1, **cfg):
    """A station with n connected users; returns station, channel, user conns, writers."""
    writers = {}

    async def on_session(call, reader, writer):
        writers[call] = writer
        while await reader.read(100):
            pass

    station = _station(on_session, **cfg)
    ch = _Channel(station)
    users = [await ch.connect(f"K{i}ABC") for i in range(n)]
    for _ in range(100):
        if len(writers) == n:
            break
        await asyncio.sleep(0.01)
    return station, ch, users, [writers[f"K{i}ABC"] for i in range(n)]


async def _drain_text(conn, wait=0.2):
    await asyncio.sleep(wait)
    out = ""
    while (chunk := await conn.read_nowait()):
        out += chunk.decode()
    return out


def test_live_spots_to_rf_users_go_out_in_batches():
    async def run():
        station, ch, (user,), (w,) = await _users(1, **FAST)
        w.queue_spot(SPOT.format(freq="14025.0"))
        w.queue_spot(SPOT.format(freq="7010.0"))
        assert await _drain_text(user) == "" and station.status()["sessions"][0]["pending_spots"] == 2
        before = sum(1 for x in ch.sent if x.startswith("K0ABC") and "[I " in x)
        w.queue_spot(SPOT.format(freq="3510.0"))
        text = await _drain_text(user)
        assert [line.split()[3] for line in text.splitlines()] == ["14025.0", "7010.0", "3510.0"]
        assert station.spots_sent == 3 and station.spot_batches_sent == 1
        frames = sum(1 for x in ch.sent if x.startswith("K0ABC") and "[I " in x) - before
        assert frames == -(-len(text) // station._cfg.paclen) < 3     # packed, not one per spot
        await station.stop(); ch.close()

    asyncio.run(run())


def test_one_burst_serves_every_rf_user():
    async def run():
        station, ch, users, writers = await _users(2, **{**FAST, "spot_batch_size": 2, "spot_max_wait": 0.3})
        writers[0].queue_spot(SPOT.format(freq="1"))
        writers[1].queue_spot(SPOT.format(freq="2"))
        writers[1].queue_spot(SPOT.format(freq="3"))   # user 1's batch is full: both users go now
        texts = [await _drain_text(u) for u in users]
        assert len(texts[0].splitlines()) == 1 and len(texts[1].splitlines()) == 2
        assert station.spot_batches_sent == 2 and station.spots_sent == 3
        await station.stop(); ch.close()

    asyncio.run(run())


def test_a_small_batch_waits_at_most_spot_max_wait():
    async def run():
        station, ch, (user,), (w,) = await _users(1, **{**FAST, "spot_batch_size": 8, "spot_max_wait": 0.3})
        w.queue_spot(SPOT.format(freq="7010.0"))
        assert await _drain_text(user, 0.1) == ""
        assert "7010.0" in await _drain_text(user, 0.4)
        await station.stop(); ch.close()

    asyncio.run(run())


def test_gap_between_bursts_and_stale_spots_are_dropped():
    async def run():
        station, ch, (user,), (w,) = await _users(1, **{**FAST, "spot_batch_size": 2, "spot_min_gap": 0.5,
                                                         "spot_max_age": 0.3})
        for f in ("1", "2", "3", "4"):
            w.queue_spot(SPOT.format(freq=f))
        assert [l.split()[3] for l in (await _drain_text(user)).splitlines()] == ["1", "2"]
        # By the end of the gap spots 3 and 4 were older than spot_max_age: dropped, not sent.
        assert await _drain_text(user, 0.6) == "" and station.spots_dropped == 2
        await station.stop(); ch.close()

    asyncio.run(run())


def test_spots_yield_to_channel_traffic_then_catch_up_in_a_larger_batch():
    async def run():
        station, ch, (user,), (w,) = await _users(1, **{**FAST, "spot_batch_size": 2, "spot_yield": True,
                                                         "spot_yield_seconds": 0.4, "spot_max_age": 60})
        await user.write(b"sh/dx\r")                    # a user command: channel traffic
        await asyncio.sleep(0.05)
        assert station.status()["spots_yielding"] is True
        for f in ("1", "2", "3", "4"):
            w.queue_spot(SPOT.format(freq=f))
        assert await _drain_text(user, 0.15) == ""        # full batches, but held for the traffic
        text = await _drain_text(user, 0.5)
        assert [l.split()[3] for l in text.splitlines()] == ["1", "2", "3", "4"]
        assert station.spot_batches_sent == 1             # caught up in one larger batch
        await station.stop(); ch.close()

    asyncio.run(run())


def test_broadcast_mode_sends_spots_immediately():
    async def run():
        station, ch, (user,), (w,) = await _users(1, spot_pacing=False)
        w.queue_spot(SPOT.format(freq="7010.0"))
        assert "7010.0" in await _drain_text(user, 0.1)
        await station.stop(); ch.close()

    asyncio.run(run())

def test_rf_station_sends_kiss_timing_on_connect():
    async def run():
        got = bytearray()
        done = asyncio.Event()

        async def handler(reader, writer):
            got.extend(await reader.read(64))
            done.set()
            await asyncio.sleep(0.2)
            writer.close()

        server = await asyncio.start_server(handler, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        station = RfStation(_cfg(kiss_port=port, txdelay_ms=300, persist=63), "AI3I-2")
        station.start()
        await asyncio.wait_for(done.wait(), 3)
        assert station.connected
        await station.stop()
        server.close()
        await server.wait_closed()
        return bytes(got)

    data = asyncio.run(run())
    assert data == bytes([0xC0, 0x01, 30, 0xC0, 0xC0, 0x02, 63, 0xC0])



def test_rf_config_section_loads(tmp_path):
    from pycluster.config import load_config

    src = (__import__("pathlib").Path(__file__).resolve().parents[1] / "config" / "pycluster.toml").read_text()
    p = tmp_path / "pycluster.toml"
    p.write_text(src + '\n[rf]\nenabled = true\nkiss_port = 8010\ntxdelay_ms = 400\ndirewolf_conf = "/etc/direwolf.conf"\n')
    cfg = load_config(p)
    assert cfg.rf.enabled and cfg.rf.kiss_port == 8010 and cfg.rf.txdelay_ms == 400
    assert cfg.rf.direwolf_conf == "/etc/direwolf.conf"



def test_rf_settings_validate_and_apply():
    from pycluster.config import apply_rf_settings

    rf = RFConfig()
    apply_rf_settings(rf, {"enabled": True, "node_call": "ai3i-2", "kiss_host": "127.0.0.1",
                           "kiss_port": "8001", "txdelay_ms": "300", "direwolf_conf": " /etc/direwolf.conf "})
    assert (rf.enabled, rf.node_call, rf.kiss_port, rf.txdelay_ms, rf.direwolf_conf) == (
        True, "AI3I-2", 8001, 300, "/etc/direwolf.conf")
    for bad, msg in (({"node_call": "AI3I-16"}, "node_call"), ({"node_call": "TOOLONG1"}, "node_call"),
                     ({"kiss_port": "0"}, "kiss_port"), ({"maxframe": "9"}, "maxframe"),
                     ({"persist": "x"}, "persist"), ({"kiss_host": "a b"}, "kiss_host")):
        with pytest.raises(ValueError, match=msg):
            apply_rf_settings(RFConfig(), bad)
    apply_rf_settings(rf, {"node_call": ""})
    assert rf.node_call == ""



def test_console_saves_keep_the_rf_section(tmp_path):
    from pycluster.config import load_config, save_config

    src = (__import__("pathlib").Path(__file__).resolve().parents[1] / "config" / "pycluster.toml").read_text()
    base = tmp_path / "pycluster.toml"
    base.write_text(src)
    cfg = load_config(base)
    cfg.rf.enabled = True
    cfg.rf.node_call = "AI3I-2"
    cfg.rf.txdelay_ms = 300
    save_config(base, cfg)          # writes pycluster.local.toml
    again = load_config(base)
    assert again.rf.enabled and again.rf.node_call == "AI3I-2" and again.rf.txdelay_ms == 300



def test_our_own_acks_do_not_count_as_channel_traffic():
    station = RfStation(_cfg(node_call="AI3I-2"), "AI3I-2")
    rr = AX25Frame.dm(AX25Address.parse("AI3I-2"), AX25Address.parse("K3XYZ-2"))
    station.note_activity(rr)
    assert station.last_activity == float("-inf")



def test_paced_spot_settings_have_floors():
    from pycluster.config import apply_rf_settings

    for key, low in (("spot_batch_size", 1), ("spot_max_wait", 14), ("spot_min_gap", 14),
                     ("spot_yield_seconds", 4), ("spot_max_age", 59)):
        with pytest.raises(ValueError, match=key):
            apply_rf_settings(RFConfig(), {key: low})
    rf = RFConfig()
    apply_rf_settings(rf, {"spot_pacing": False, "spot_yield": "off"})
    assert rf.spot_pacing is False and rf.spot_yield is False

