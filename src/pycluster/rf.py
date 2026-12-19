"""Node links over packet radio, through a KISS TCP TNC such as Dire Wolf.

    pyCluster ──(KISS TCP)──► Dire Wolf ──► radio

One RfStation owns the KISS connection for the node's RF callsign. It runs AX.25
connected mode (the stack shared with pyPBBS, tuned on air there), and hands each link
to the node-link engine as an ordinary line connection:

* outbound: the ``rf://PEER-SSID?via=DIGI1,DIGI2`` peer DSN connects through it;
* inbound: an AX.25 connect from a registered cluster node is accepted as that node
  (the AX.25 source address identifies it, as DXSpider does on AX.25). Anyone else gets
  a short note and is disconnected: this port is for node links.

Digipeated links carry their path on every frame (reversed for inbound callers), and a
frame sent through digipeaters is only acted on once the last one has repeated it.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from .ax25.connection import T1_DEFAULT, AX25Connection, ConnState
from .ax25.frame import AX25Address, AX25Frame, FrameType
from .ax25.kiss import CMD_DATA, decode_stream, encode as kiss_encode
from .ax25.stream import AX25Meta, AX25Reader, AX25Writer
from .direwolf import describe_params, kiss_param_frames

LOG = logging.getLogger(__name__)

RECONNECT_DELAY = 5.0
CONNECT_TIMEOUT = 60.0

# on_inbound(call, conn) -> True when the caller took the link (a cluster node).
OnInbound = Callable[[str, "RfLineConnection"], Awaitable[bool]]


def _plain(addr: AX25Address) -> AX25Address:
    return AX25Address(addr.callsign, addr.ssid)


def _fully_repeated(frame: AX25Frame) -> bool:
    return not frame.repeaters or frame.repeaters[-1].ch


_ACTIVE: "RfStation | None" = None


def active_station() -> "RfStation | None":
    return _ACTIVE


def set_active_station(station: "RfStation | None") -> None:
    global _ACTIVE
    _ACTIVE = station


class RfLineConnection:
    """A connected AX.25 link as a node-link LinkConnection (readline/send_line/close)."""

    def __init__(self, name: str, conn: AX25Connection, path_hint: str, station: "RfStation") -> None:
        self.name = name
        self.transport = "rf"
        self.path_hint = path_hint
        self.remote_call = str(conn.remote_addr).upper()
        self._conn = conn
        self._station = station
        self._reader = AX25Reader(conn, AX25Meta(self.remote_call))
        self._writer = AX25Writer(conn)
        self._lock = asyncio.Lock()

    @property
    def connected(self) -> bool:
        return self._conn.state == ConnState.CONNECTED

    async def readline(self) -> str | None:
        line = await self._reader.readline()
        if line == "" and self._reader.at_eof():
            return None
        return line

    async def send_line(self, line: str) -> None:
        if self._conn.state != ConnState.CONNECTED:
            raise ConnectionError(f"AX.25 link to {self.remote_call} is down")
        async with self._lock:
            self._writer.send_line(line)
            await self._writer.drain()

    async def close(self) -> None:
        await self._station.release(self._conn)


@dataclass
class _Link:
    conn: AX25Connection
    port: int
    path: list[AX25Address]
    inbound: bool
    since: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    line: RfLineConnection | None = None


class RfStation:
    def __init__(self, cfg: Any, node_call: str, on_inbound: OnInbound | None = None) -> None:
        self._cfg = cfg
        self.call = (str(getattr(cfg, "node_call", "") or "").strip() or node_call).upper()
        self._local = AX25Address.parse(self.call)
        self._on_inbound = on_inbound
        self._links: dict[str, _Link] = {}
        self._tasks: set[asyncio.Task] = set()
        self._writer: asyncio.StreamWriter | None = None
        self._write_lock = asyncio.Lock()
        self._task: asyncio.Task | None = None
        self._running = False
        self.connected = False
        self.last_error = ""
        self.last_connected_epoch = 0
        self.frames_rx = 0
        self.frames_tx = 0

    # ------------------------------------------------------------------ KISS link
    def start(self) -> None:
        if self._task is None:
            self._running = True
            self._task = asyncio.create_task(self._run(), name="rf-kiss")

    async def stop(self) -> None:
        self._running = False
        for link in list(self._links.values()):
            link.conn.abandon()
        self._links.clear()
        for task in list(self._tasks):
            task.cancel()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except BaseException:
                pass
            self._task = None
        await self._close_writer()

    async def _close_writer(self) -> None:
        writer, self._writer = self._writer, None
        self.connected = False
        if writer is not None:
            try:
                writer.close()
                await asyncio.wait_for(writer.wait_closed(), 1.0)
            except Exception:
                pass

    async def _run(self) -> None:
        host, port = self._cfg.kiss_host, int(self._cfg.kiss_port)
        while self._running:
            try:
                reader, writer = await asyncio.open_connection(host, port)
                self._writer = writer
                self.connected = True
                self.last_error = ""
                self.last_connected_epoch = int(datetime.now(timezone.utc).timestamp())
                LOG.info("rf: KISS connected to %s:%d as %s", host, port, self.call)
                params = kiss_param_frames(self._cfg, int(self._cfg.kiss_channel))
                if params:
                    writer.write(params)
                    await writer.drain()
                    LOG.info("rf: sent %s", describe_params(self._cfg))
                buf = bytearray()
                while True:
                    chunk = await reader.read(4096)
                    if not chunk:
                        raise ConnectionError("TNC closed the connection")
                    buf.extend(chunk)
                    for kport, cmd, data in decode_stream(buf):
                        if cmd == CMD_DATA and data:
                            await self._deliver(data, kport)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - logged, then reconnect
                self.last_error = str(exc) or exc.__class__.__name__
                LOG.warning("rf: KISS link to %s:%d: %s", host, port, self.last_error)
            finally:
                await self._close_writer()
            if self._running:
                await asyncio.sleep(RECONNECT_DELAY)

    async def _send(self, frame: AX25Frame, port: int) -> None:
        writer = self._writer
        if writer is None or writer.is_closing():
            LOG.debug("rf: TNC not connected, dropping %s", frame)
            return
        async with self._write_lock:
            writer.write(kiss_encode(frame.encode(), port=port))
            await writer.drain()
        self.frames_tx += 1

    async def _deliver(self, data: bytes, port: int) -> None:
        try:
            frame = AX25Frame.decode(data)
        except Exception as exc:  # noqa: BLE001
            LOG.debug("rf: undecodable frame: %s", exc)
            return
        self.frames_rx += 1
        try:
            await self.handle_frame(frame, port)
        except Exception:
            LOG.exception("rf: error handling %s", frame)

    # ------------------------------------------------------------------ AX.25 routing
    def _t1(self) -> float:
        return max(T1_DEFAULT, int(self._cfg.paclen) * 8 / 1200 * 2 + 4.0)

    def _new_conn(self, remote: AX25Address, port: int, path: list[AX25Address]) -> AX25Connection:
        reps = [_plain(r) for r in path]

        async def _send(frame: AX25Frame) -> None:
            if reps:
                frame.repeaters = [_plain(r) for r in reps]
            await self._send(frame, port)

        return AX25Connection(
            local_addr=_plain(self._local), remote_addr=_plain(remote), send_frame_cb=_send,
            t1=self._t1() + 2.0 * len(reps), paclen=int(self._cfg.paclen), maxframe=int(self._cfg.maxframe),
        )

    async def handle_frame(self, frame: AX25Frame, port: int = 0) -> None:
        if not frame.dest.matches(self._local) or not _fully_repeated(frame):
            return
        key = str(frame.src).upper()
        ft = frame.frame_type
        if ft == FrameType.UI:
            return
        if ft == FrameType.SABM:
            await self._handle_sabm(frame, key, port)
            return
        link = self._links.get(key)
        if link is None:
            # Disconnected mode: answer commands with DM, never responses (that loops).
            if not frame.dest.ch or frame.src.ch or ft in (FrameType.UA, FrameType.DM):
                return
            path = [_plain(r) for r in reversed(frame.repeaters)]
            dm = AX25Frame.dm(_plain(frame.src), _plain(self._local), final=frame.pf)
            if path:
                dm.repeaters = path
            await self._send(dm, port)
            return
        await link.conn.handle_frame(frame)

    async def _handle_sabm(self, frame: AX25Frame, key: str, port: int) -> None:
        existing = self._links.get(key)
        if existing is not None and existing.conn.state == ConnState.CONNECTED:
            await existing.conn.handle_frame(frame)   # duplicate SABM: re-acknowledge, keep the link
            return
        if existing is not None:
            existing.conn.abandon()
            self._links.pop(key, None)
        if self._on_inbound is None:
            dm = AX25Frame.dm(_plain(frame.src), _plain(self._local), final=frame.pf)
            dm.repeaters = [_plain(r) for r in reversed(frame.repeaters)]
            await self._send(dm, port)
            return
        path = [_plain(r) for r in reversed(frame.repeaters)]
        conn = self._new_conn(frame.src, port, path)
        link = _Link(conn=conn, port=port, path=path, inbound=True)
        self._links[key] = link
        await conn.handle_frame(frame)
        self._spawn(self._run_inbound(key, link), f"rf-in-{key}")
        LOG.info("rf: connect from %s%s", key, f" via {','.join(map(str, path))}" if path else "")

    def _spawn(self, coro: Awaitable[None], name: str) -> None:
        task = asyncio.create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _run_inbound(self, key: str, link: _Link) -> None:
        conn = link.conn
        loop = asyncio.get_running_loop()
        settle = float(self._cfg.connect_settle)
        while settle > 0:
            wait = settle - (loop.time() - conn.last_sabm_at)
            if wait <= 0:
                break
            await asyncio.sleep(wait)
        if conn.state != ConnState.CONNECTED:
            self._forget(key, conn)
            return
        line = RfLineConnection(key, conn, self._path_hint(key, link.path), self)
        link.line = line
        taken = False
        try:
            taken = bool(self._on_inbound and await self._on_inbound(key, line))
        except Exception:
            LOG.exception("rf: inbound handler failed for %s", key)
        if not taken:
            try:
                await line.send_line(f"{self.call}: this is a DX cluster node-link port. "
                                     "Users, please connect by Telnet. 73")
            except Exception:
                pass
            await self.release(conn)
            return
        await conn._disconnected_event.wait()
        self._forget(key, conn)

    def _path_hint(self, key: str, path: list[AX25Address]) -> str:
        via = f" via {','.join(str(p) for p in path)}" if path else ""
        return f"{self.call}<->{key}{via}"

    def _forget(self, key: str, conn: AX25Connection) -> None:
        link = self._links.get(key)
        if link is not None and link.conn is conn:
            self._links.pop(key, None)
            LOG.info("rf: link with %s ended", key)

    async def release(self, conn: AX25Connection) -> None:
        key = str(conn.remote_addr).upper()
        try:
            if conn.state == ConnState.CONNECTED:
                await conn.disconnect()
            if conn.state == ConnState.AWAITING_RELEASE:
                await conn.wait_released(timeout=self._t1() * 5)
        except Exception:
            pass
        finally:
            self._forget(key, conn)

    async def connect(self, name: str, dest: str, via: list[str] | None = None) -> RfLineConnection:
        if not self.connected:
            raise ConnectionError(f"the RF TNC at {self._cfg.kiss_host}:{self._cfg.kiss_port} is not connected"
                                  + (f" ({self.last_error})" if self.last_error else ""))
        remote = AX25Address.parse(dest.strip().upper())
        key = str(remote).upper()
        if key in self._links:
            raise ConnectionError(f"an AX.25 link with {key} is already up")
        path = [AX25Address.parse(v.strip().upper()) for v in (via or []) if v.strip()]
        port = int(self._cfg.kiss_channel)
        conn = self._new_conn(remote, port, path)
        link = _Link(conn=conn, port=port, path=path, inbound=False)
        self._links[key] = link
        try:
            if not await asyncio.wait_for(conn.connect(), timeout=CONNECT_TIMEOUT):
                raise ConnectionError(f"{key} refused the AX.25 connect")
        except BaseException:
            conn.abandon()
            self._forget(key, conn)
            raise
        line = RfLineConnection(name, conn, self._path_hint(key, path), self)
        link.line = line
        self._spawn(self._watch(key, conn), f"rf-out-{key}")
        LOG.info("rf: connected to %s", key)
        return line

    async def _watch(self, key: str, conn: AX25Connection) -> None:
        await conn._disconnected_event.wait()
        self._forget(key, conn)

    def status(self) -> dict[str, Any]:
        return {
            "call": self.call,
            "kiss": f"{self._cfg.kiss_host}:{self._cfg.kiss_port}",
            "connected": self.connected,
            "last_error": self.last_error,
            "last_connected_epoch": self.last_connected_epoch,
            "frames_rx": self.frames_rx,
            "frames_tx": self.frames_tx,
            "links": [
                {
                    "call": key,
                    "inbound": link.inbound,
                    "via": [str(p) for p in link.path],
                    "state": link.conn.state.name.lower(),
                    "since": int(link.since.timestamp()),
                }
                for key, link in sorted(self._links.items())
            ],
        }
