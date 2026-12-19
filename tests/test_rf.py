from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from pycluster import rf as rfmod
from pycluster.config import RFConfig
from pycluster.pathmeta import describe_transport_dsn
from pycluster.rf import RfStation
from pycluster.transports import connect_from_dsn, parse_transport_dsn


def _cfg(**kw):
    return RFConfig(enabled=True, connect_settle=0.0, **kw)


def _pair(on_inbound):
    """Two stations whose KISS output is delivered straight to each other."""
    a = RfStation(_cfg(node_call="AI3I-2"), "AI3I-2")
    b = RfStation(_cfg(node_call="K3XYZ-2"), "K3XYZ-2", on_inbound=on_inbound)
    sent: list = []
    pumps: dict = {}

    def wire(src, dst):
        # One frame at a time with a little airtime, in order, like a real channel.
        queue: asyncio.Queue = asyncio.Queue()

        async def pump():
            while True:
                frame, port = await queue.get()
                await asyncio.sleep(0.005)
                await dst.handle_frame(frame, port)

        async def _send(frame, port):
            sent.append(str(frame))
            # Simulate the digipeater: mark every hop as repeated before delivery.
            for rep in frame.repeaters:
                rep.ch = True
            src.frames_tx += 1
            if not pumps.get(id(src)):
                pumps[id(src)] = asyncio.ensure_future(pump())
            queue.put_nowait((frame, port))

        src._send = _send
        src.connected = True

    wire(a, b)
    wire(b, a)
    return a, b, sent


def test_rf_dsn_parses_destination_and_path():
    spec = parse_transport_dsn("rf://k3xyz-2?via=wide1-1,ai3i-10")
    assert spec.scheme == "rf"
    assert spec.host == "K3XYZ-2"
    assert spec.params["via"] == "wide1-1,ai3i-10"
    assert describe_transport_dsn("rf://k3xyz-2?via=wide1-1") == ("rf", "K3XYZ-2 via WIDE1-1")
    assert describe_transport_dsn("rf://K3XYZ-2") == ("rf", "K3XYZ-2")


def test_rf_dsn_without_station_explains_how_to_enable():
    rfmod.set_active_station(None)
    with pytest.raises(RuntimeError, match=r"\[rf\] enabled"):
        asyncio.run(connect_from_dsn("K3XYZ-2", "rf://K3XYZ-2"))


def test_rf_link_carries_lines_both_ways_through_a_digipeater():
    async def run():
        accepted: dict = {}

        async def on_inbound(call, conn):
            accepted["call"] = call
            accepted["conn"] = conn
            return True

        a, b, sent = _pair(on_inbound)
        out = await a.connect("K3XYZ-2", "K3XYZ-2", ["WIDE1-1"])
        for _ in range(50):
            if "conn" in accepted:
                break
            await asyncio.sleep(0.01)
        inbound = accepted["conn"]
        assert accepted["call"] == "AI3I-2"
        assert inbound.path_hint == "K3XYZ-2<->AI3I-2 via WIDE1-1"

        await out.send_line("PC18^pyCluster test^5457^")
        assert await asyncio.wait_for(inbound.readline(), 2) == "PC18^pyCluster test^5457^"
        await inbound.send_line("PC20^")
        assert await asyncio.wait_for(out.readline(), 2) == "PC20^"
        # Every frame in both directions went through the digipeater.
        assert sent and all("via WIDE1-1" in s for s in sent)
        assert [l["call"] for l in a.status()["links"]] == ["K3XYZ-2"]

        await out.close()
        assert await asyncio.wait_for(inbound.readline(), 2) is None
        await asyncio.sleep(0.05)
        assert a.status()["links"] == [] and b.status()["links"] == []
        await a.stop()
        await b.stop()

    asyncio.run(run())


def test_rf_refuses_callers_that_are_not_cluster_nodes():
    async def run():
        async def on_inbound(call, conn):
            return False

        a, b, _sent = _pair(on_inbound)
        out = await a.connect("K3XYZ-2", "K3XYZ-2")
        line = await asyncio.wait_for(out.readline(), 2)
        assert "node-link port" in line
        assert await asyncio.wait_for(out.readline(), 5) is None
        await a.stop()
        await b.stop()

    asyncio.run(run())


def test_rf_connect_needs_the_tnc():
    station = RfStation(_cfg(), "AI3I-2")
    station.last_error = "Connection refused"
    with pytest.raises(ConnectionError, match="not connected.*Connection refused"):
        asyncio.run(station.connect("K3XYZ", "K3XYZ"))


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
