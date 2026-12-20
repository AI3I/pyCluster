"""RF interface: cluster users on packet radio, through a KISS TCP TNC such as Dire Wolf.

    pyCluster ──(KISS TCP)──► Dire Wolf ──► radio ──► users' TNCs/HTs

One RfStation owns the KISS connection for the node's RF callsign and runs AX.25
connected mode (the stack shared with pyPBBS, tuned on air there). Each station that
connects gets an ordinary cluster user session, logged in by its AX.25 callsign: no
password, email or one-time-code prompts go over the air, and an RF session never has
SysOp rights (an AX.25 callsign is trivially spoofed). Cluster node links are not
offered over RF.

Live spots to RF users are paced (spot_pacing, on by default) so they never monopolise
the channel: one station-wide scheduler sends every RF user's queued spots in the same
burst, when a batch fills or the oldest has waited spot_max_wait; never sooner than
spot_min_gap after the last burst; held while the channel carries other traffic
(spot_yield_seconds), then caught up with a larger batch; and spots older than
spot_max_age are dropped instead of sent late.

Digipeated sessions carry their path on every frame (reversed for inbound callers), and
a frame sent through digipeaters is only acted on once the last one has repeated it.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from .ax25.connection import T1_DEFAULT, AX25Connection, ConnState
from .ax25.frame import AX25Address, AX25Frame, FrameType
from .ax25.kiss import CMD_DATA, decode_stream, encode as kiss_encode
from .direwolf import describe_params, kiss_param_frames

LOG = logging.getLogger(__name__)

RECONNECT_DELAY = 5.0
# Telnet control bytes the session layer may write (keepalive NOP, echo negotiation).
_IAC = 255

# on_session(call, reader, writer): runs one cluster user session to completion.
OnSession = Callable[[str, asyncio.StreamReader, "RfSessionWriter"], Awaitable[None]]


def _plain(addr: AX25Address) -> AX25Address:
    return AX25Address(addr.callsign, addr.ssid)


def _fully_repeated(frame: AX25Frame) -> bool:
    return not frame.repeaters or frame.repeaters[-1].ch


def _strip_telnet(data: bytes) -> bytes:
    """Drop Telnet IAC sequences: AX.25 users have no Telnet client to answer them."""
    if _IAC not in data:
        return data
    out = bytearray()
    i = 0
    while i < len(data):
        b = data[i]
        if b == _IAC:
            i += 3 if i + 1 < len(data) and 251 <= data[i + 1] <= 254 else 2
            continue
        out.append(b)
        i += 1
    return bytes(out)


class RfSessionWriter:
    """The StreamWriter side of an RF user session, written to by the Telnet session code."""

    def __init__(self, station: "RfStation", conn: AX25Connection, path_hint: str) -> None:
        self._station = station
        self._conn = conn
        self._path_hint = path_hint
        self._pending = bytearray()
        self._lock = asyncio.Lock()
        self._closed = False
        self.call = str(conn.remote_addr).upper()
        self.spots: list[tuple[float, str]] = []

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        if name == "path_hint":
            return self._path_hint
        if name == "peername":
            return ("rf", self.call)
        return default

    def write(self, data: bytes) -> None:
        if not self._closed:
            self._pending.extend(_strip_telnet(bytes(data)))

    async def drain(self) -> None:
        if not self._pending:
            return
        if self._conn.state != ConnState.CONNECTED:
            self._pending.clear()
            raise ConnectionResetError(f"AX.25 session with {self.call} is down")
        async with self._lock:
            data, self._pending = bytes(self._pending), bytearray()
            await self._conn.write(data)

    def queue_spot(self, text: str) -> None:
        """A live spot for this user: sent with the next paced burst (or now, unpaced)."""
        if self._closed:
            return
        if not self._station.spot_pacing():
            self.write(text.encode("utf-8", errors="replace"))
            asyncio.ensure_future(self._drain_quietly())
            return
        self.spots.append((time.monotonic(), text))
        self._station.wake_spots()

    async def _drain_quietly(self) -> None:
        try:
            await self.drain()
        except Exception:
            pass

    async def send_spots(self, take: int) -> int:
        batch, self.spots = self.spots[:take], self.spots[take:]
        if not batch or self._conn.state != ConnState.CONNECTED:
            return 0
        self.write("".join(text for _t, text in batch).encode("utf-8", errors="replace"))
        await self.drain()
        return len(batch)

    def is_closing(self) -> bool:
        return self._closed

    def mark_closed(self) -> None:
        self._closed = True
        self.spots.clear()

    def close(self) -> None:
        if not self._closed:
            self.mark_closed()
            asyncio.ensure_future(self._station.release(self._conn))

    async def wait_closed(self) -> None:
        return None


@dataclass
class _RfSession:
    conn: AX25Connection
    port: int
    path: list[AX25Address]
    writer: RfSessionWriter
    since: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class RfStation:
    def __init__(self, cfg: Any, node_call: str, on_session: OnSession | None = None) -> None:
        self._cfg = cfg
        self.call = (str(getattr(cfg, "node_call", "") or "").strip() or node_call).upper()
        self._local = AX25Address.parse(self.call)
        self._on_session = on_session
        self._sessions: dict[str, _RfSession] = {}
        self._tasks: set[asyncio.Task] = set()
        self._writer: asyncio.StreamWriter | None = None
        self._write_lock = asyncio.Lock()
        self._task: asyncio.Task | None = None
        self._running = False
        self._spot_task: asyncio.Task | None = None
        self._spot_wake = asyncio.Event()
        self._last_burst_at = float("-inf")
        self._yielded = False
        self.connected = False
        self.last_error = ""
        self.last_connected_epoch = 0
        self.frames_rx = 0
        self.frames_tx = 0
        self.spots_sent = 0
        self.spot_batches_sent = 0
        self.spots_dropped = 0
        # monotonic time of the last real traffic heard on the channel (not acks of ours)
        self.last_activity = float("-inf")

    # ------------------------------------------------------------------ KISS link
    def start(self) -> None:
        if self._task is None:
            self._running = True
            self._task = asyncio.create_task(self._run(), name="rf-kiss")

    async def stop(self) -> None:
        self._running = False
        for sess in list(self._sessions.values()):
            sess.conn.abandon()
            sess.writer.mark_closed()
        self._sessions.clear()
        for task in list(self._tasks):
            task.cancel()
        if self._spot_task is not None:
            self._spot_task.cancel()
            self._spot_task = None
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
        self.note_activity(frame)
        if not frame.dest.matches(self._local) or not _fully_repeated(frame):
            return
        key = str(frame.src).upper()
        ft = frame.frame_type
        if ft == FrameType.UI:
            return
        if ft == FrameType.SABM:
            await self._handle_sabm(frame, key, port)
            return
        sess = self._sessions.get(key)
        if sess is None:
            # Disconnected mode: answer commands with DM, never responses (that loops).
            if not frame.dest.ch or frame.src.ch or ft in (FrameType.UA, FrameType.DM):
                return
            await self._send_dm(frame, port)
            return
        await sess.conn.handle_frame(frame)

    async def _send_dm(self, frame: AX25Frame, port: int) -> None:
        dm = AX25Frame.dm(_plain(frame.src), _plain(self._local), final=frame.pf)
        path = [_plain(r) for r in reversed(frame.repeaters)]
        if path:
            dm.repeaters = path
        await self._send(dm, port)

    async def _handle_sabm(self, frame: AX25Frame, key: str, port: int) -> None:
        existing = self._sessions.get(key)
        if existing is not None and existing.conn.state == ConnState.CONNECTED:
            await existing.conn.handle_frame(frame)   # duplicate SABM: re-acknowledge, keep the session
            return
        if existing is not None:
            existing.conn.abandon()
            existing.writer.mark_closed()
            self._sessions.pop(key, None)
        if self._on_session is None:
            await self._send_dm(frame, port)
            return
        path = [_plain(r) for r in reversed(frame.repeaters)]
        conn = self._new_conn(frame.src, port, path)
        via = f" via {','.join(str(p) for p in path)}" if path else ""
        writer = RfSessionWriter(self, conn, f"{key}{via}")
        sess = _RfSession(conn=conn, port=port, path=path, writer=writer)
        self._sessions[key] = sess
        await conn.handle_frame(frame)
        self._spawn(self._run_session(key, sess), f"rf-user-{key}")
        LOG.info("rf: connect from %s%s", key, via)

    def _spawn(self, coro: Awaitable[None], name: str) -> None:
        task = asyncio.create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _run_session(self, key: str, sess: _RfSession) -> None:
        conn = sess.conn
        loop = asyncio.get_running_loop()
        # Let the UA go out on its own before the greeting (short peer timers re-SABM).
        settle = float(self._cfg.connect_settle)
        while settle > 0:
            wait = settle - (loop.time() - conn.last_sabm_at)
            if wait <= 0:
                break
            await asyncio.sleep(wait)
        if conn.state != ConnState.CONNECTED:
            self._forget(key, conn)
            return
        reader = asyncio.StreamReader()

        async def pump() -> None:
            try:
                while True:
                    chunk = await conn.read()
                    if not chunk:
                        break
                    reader.feed_data(chunk)
            finally:
                reader.feed_eof()

        pump_task = asyncio.create_task(pump(), name=f"rf-rx-{key}")
        try:
            assert self._on_session is not None
            await self._on_session(key, reader, sess.writer)
        except Exception:
            LOG.exception("rf: session for %s failed", key)
        finally:
            pump_task.cancel()
            sess.writer.mark_closed()
            await self.release(conn)

    def _forget(self, key: str, conn: AX25Connection) -> None:
        sess = self._sessions.get(key)
        if sess is not None and sess.conn is conn:
            self._sessions.pop(key, None)
            LOG.info("rf: session with %s ended", key)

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

    # ------------------------------------------------------------------ spot pacing
    def update_config(self, cfg: Any) -> None:
        """New settings that need no reconnect (spot pacing); the rest need a restart."""
        self._cfg = cfg
        self.wake_spots()

    def spot_pacing(self) -> bool:
        return bool(getattr(self._cfg, "spot_pacing", True))

    def spot_batch_size(self) -> int:
        return max(1, int(getattr(self._cfg, "spot_batch_size", 8) or 8))

    def spot_max_wait(self) -> float:
        return max(0.1, float(getattr(self._cfg, "spot_max_wait", 90) or 90))

    def spot_min_gap(self) -> float:
        return max(0.0, float(getattr(self._cfg, "spot_min_gap", 60) or 0))

    def spot_max_age(self) -> float:
        return max(0.1, float(getattr(self._cfg, "spot_max_age", 300) or 300))

    def spot_yield_seconds(self) -> float:
        if not getattr(self._cfg, "spot_yield", True):
            return 0.0
        return max(0.0, float(getattr(self._cfg, "spot_yield_seconds", 20) or 0))

    def note_activity(self, frame: AX25Frame) -> None:
        """Data and link set-up/tear-down from any station count as channel traffic, users'
        commands included; acknowledgements (RR/RNR/REJ/UA/DM) do not, so our own spots
        never defer themselves."""
        if frame.src.matches(self._local):
            return
        if frame.frame_type in (FrameType.I, FrameType.UI, FrameType.SABM, FrameType.DISC):
            self.last_activity = time.monotonic()
            self.wake_spots()

    def wake_spots(self) -> None:
        self._spot_wake.set()
        if self._spot_task is None or self._spot_task.done():
            self._spot_task = asyncio.create_task(self._spot_scheduler(), name="rf-spots")

    def _queued(self) -> list[RfSessionWriter]:
        return [s.writer for s in self._sessions.values() if s.writer.spots]

    def _next_burst_at(self, now: float) -> tuple[float, bool]:
        """When the next burst may go, and whether it is held back for channel traffic."""
        writers = self._queued()
        batch = self.spot_batch_size()
        if any(len(w.spots) >= batch for w in writers):
            ready = now
        else:
            ready = min(w.spots[0][0] for w in writers) + self.spot_max_wait()
        ready = max(ready, self._last_burst_at + self.spot_min_gap())
        quiet_at = self.last_activity + self.spot_yield_seconds()
        if quiet_at > ready:
            return quiet_at, True
        return ready, False

    def _drop_stale(self, now: float) -> None:
        max_age = self.spot_max_age()
        for w in self._queued():
            fresh = [(t, text) for t, text in w.spots if now - t <= max_age]
            dropped = len(w.spots) - len(fresh)
            if dropped:
                w.spots = fresh
                self.spots_dropped += dropped
                LOG.info("rf: dropped %d stale spot(s) for %s (older than %ds)", dropped, w.call, int(max_age))

    async def _spot_scheduler(self) -> None:
        try:
            while True:
                self._drop_stale(time.monotonic())
                if not self._queued():
                    return
                self._spot_wake.clear()
                at, yielding = self._next_burst_at(time.monotonic())
                self._yielded = self._yielded or yielding
                delay = at - time.monotonic()
                if delay > 0:
                    try:
                        await asyncio.wait_for(self._spot_wake.wait(), timeout=delay)
                    except asyncio.TimeoutError:
                        pass
                    continue        # re-plan: spots, traffic or settings may have changed
                await self._burst(scale=2 if self._yielded else 1)
                self._yielded = False
        except asyncio.CancelledError:
            raise
        except Exception:
            LOG.exception("rf: spot scheduler failed")

    async def _burst(self, *, scale: int = 1) -> None:
        """Every RF user's next batch, back to back: one busy period on the channel."""
        take = self.spot_batch_size() * max(1, scale)
        sent_any = False
        for w in self._queued():
            try:
                n = await w.send_spots(take)
            except Exception as exc:  # noqa: BLE001 - that session is going down
                LOG.debug("rf: spots to %s not sent: %s", w.call, exc)
                continue
            if n:
                sent_any = True
                self.spots_sent += n
                self.spot_batches_sent += 1
        if sent_any:
            self._last_burst_at = time.monotonic()

    def status(self) -> dict[str, Any]:
        return {
            "call": self.call,
            "kiss": f"{self._cfg.kiss_host}:{self._cfg.kiss_port}",
            "connected": self.connected,
            "last_error": self.last_error,
            "last_connected_epoch": self.last_connected_epoch,
            "frames_rx": self.frames_rx,
            "frames_tx": self.frames_tx,
            "spots_sent": self.spots_sent,
            "spot_batches_sent": self.spot_batches_sent,
            "spots_dropped": self.spots_dropped,
            "channel_idle_seconds": (None if self.last_activity == float("-inf")
                                     else round(time.monotonic() - self.last_activity)),
            "spots_yielding": time.monotonic() - self.last_activity < self.spot_yield_seconds(),
            "sessions": [
                {
                    "call": key,
                    "via": [str(p) for p in sess.path],
                    "state": sess.conn.state.name.lower(),
                    "since": int(sess.since.timestamp()),
                    "pending_spots": len(sess.writer.spots),
                }
                for key, sess in sorted(self._sessions.items())
            ],
        }
