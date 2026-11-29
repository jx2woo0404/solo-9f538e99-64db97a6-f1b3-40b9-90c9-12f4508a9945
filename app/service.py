"""Two-group drill service on top of the shared UDP bus.

The service owns:

* one process-wide :class:`~app.engine.UdpBus` - exactly three local UDP
  sockets, one per switch, shared by both groups and kept open across resets;
* two independent :class:`~app.engine.RingEngine` instances (one per group),
  each with its own queues, frames, tick counter and lock;
* a *hold gate* per group.  Arming a hold makes the group's **next** hop
  datagram stop before ``sendto``: the tick request parks until the user
  releases the datagram or resets the group.  While group A is parked, group
  B keeps running normally, even when both groups send to the same switch
  port.

Every datagram is tagged with its group and the group's epoch.  Resetting a
group bumps the epoch, so a withheld datagram that is released afterwards is
recognised by the bus as *stale*: it still physically leaves the original
source socket, but it cannot advance either group and is recorded as an
old-session discard.
"""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from .engine import (
    N_GROUPS,
    N_SWITCHES,
    Frame,
    RingEngine,
    SessionReset,
    UdpBus,
    ValidationError,
    build_sample_engine,
)

# Lifecycle labels used by both the API and the web page.
HELD = "held"            # 暂扣中：数据报尚未离开源端口（重置后仍保持暂扣，等待放行）
RECEIVED = "received"    # 已记实收：放行后被下一跳实收，推进了一跳
STALE = "stale"          # 已作为旧包丢弃：来自已重置的旧场次

HOLD_LABELS = {
    HELD: "暂扣中",
    RECEIVED: "已记实收",
    STALE: "已作为旧包丢弃",
}


@dataclass
class HeldRecord:
    """One withheld next-hop datagram and what eventually happened to it."""

    record_id: str
    group: int
    epoch: int
    frm: int
    to: int
    hop: int
    frame: dict[str, Any]
    status: str = HELD
    tick: int = 0
    created_at: float = field(default_factory=time.time)
    released_at: float | None = None
    note: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "group": self.group,
            "epoch": self.epoch,
            "from": self.frm,
            "from_name": _switch_name(self.frm),
            "to": self.to,
            "to_name": _switch_name(self.to),
            "hop": self.hop,
            "frame": dict(self.frame),
            "status": self.status,
            "status_label": HOLD_LABELS.get(self.status, self.status),
            "tick": self.tick,
            "created_at": self.created_at,
            "released_at": self.released_at,
            "note": self.note,
        }


def _switch_name(index: int) -> str:
    from .engine import SWITCHES

    return SWITCHES[index]


class DrillService:
    """Process-wide manager for the two drill groups and their shared bus."""

    def __init__(self, *, bus: UdpBus | None = None) -> None:
        self.bus = bus or UdpBus()
        # One RLock per group serialises ticks / submits of that group.
        self._group_locks = [threading.RLock() for _ in range(N_GROUPS)]
        self._engines: list[RingEngine | None] = [None] * N_GROUPS
        # Hold state per group.
        self._held_lock = threading.Lock()
        self._holding = [False] * N_GROUPS
        self._parked: list[threading.Event | None] = [None] * N_GROUPS
        # Epoch captured by the currently parked datagram (diagnostics).
        self._parked_epoch = [0] * N_GROUPS
        self._parked_record: list[HeldRecord | None] = [None] * N_GROUPS
        # Append-only ledger of withheld datagrams (survives resets).
        self._ledger: list[HeldRecord] = []

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    def close(self) -> None:
        self.bus.close()

    def _ensure_engine(self, group: int) -> RingEngine:
        engine = self._engines[group]
        if engine is None:
            engine = self._make_engine(group, [2, 2, 2], sample=True)
            self._engines[group] = engine
        return engine

    def _make_engine(
        self, group: int, queues: list[int], *, sample: bool
    ) -> RingEngine:
        epoch = self.bus.epoch(group)
        common: dict[str, Any] = dict(
            udp=True,
            bus=self.bus,
            group=group,
            epoch=epoch,
            hold_gate=self,
        )
        if sample:
            engine = build_sample_engine(queues=queues, **common)
        else:
            engine = RingEngine(queues, **common)
        return engine

    # ------------------------------------------------------------------
    # hold gate (called from RingEngine._send_hop)
    # ------------------------------------------------------------------
    def gate_send(
        self,
        group: int,
        epoch: int,
        frm: int,
        to: int,
        frame: Frame,
        hop: int,
        bus: UdpBus,
    ) -> None:
        """Block before ``sendto`` while the group's hold is armed.

        Four outcomes:

        * released while the session is still current -> the datagram is sent
          for real and synchronously received, one hop is recorded;
        * group reset while parked -> :class:`SessionReset`, nothing sent;
        * hold not armed -> a normal :meth:`UdpBus.exchange`;
        * released after a reset (handled in :meth:`release`) -> the datagram
          goes out stale and never advances anything.
        """
        if not self._holding[group]:
            bus.exchange(group, frm, to, frame, hop)
            return

        record = HeldRecord(
            record_id=uuid.uuid4().hex[:12],
            group=group,
            epoch=epoch,
            frm=frm,
            to=to,
            hop=hop,
            frame=frame.to_dict(),
            tick=self._engines[group].tick_no + 1
            if self._engines[group]
            else 0,
        )
        event = threading.Event()
        with self._held_lock:
            # One-shot: the next datagram is the only one withheld.
            self._holding[group] = False
            self._parked[group] = event
            self._parked_epoch[group] = epoch
            self._parked_record[group] = record
            self._ledger.append(record)
        try:
            while not event.wait(timeout=0.2):
                if self.bus.epoch(group) != epoch:
                    raise SessionReset("group reset while datagram held")
            if self.bus.epoch(group) != epoch:
                raise SessionReset("group reset while datagram held")
        finally:
            with self._held_lock:
                if self._parked[group] is event:
                    self._parked[group] = None
                    self._parked_record[group] = None
        # Released inside the same session: send for real and receive.
        bus.exchange(group, frm, to, frame, hop)
        record.status = RECEIVED
        record.released_at = time.time()
        record.note = "放行后由下一跳交换机实收，本拍只推进这一跳"

    # ------------------------------------------------------------------
    # group operations
    # ------------------------------------------------------------------
    def reset(
        self, group: int, queues: list[int], *, sample: bool
    ) -> RingEngine:
        """Reset one group.  The shared three sockets stay open.

        A tick of this group may be parked in the hold gate while holding the
        group lock.  We therefore invalidate the session first (epoch bump +
        wake the parked thread) and only then take the group lock: the parked
        tick unwinds with :class:`SessionReset` and releases the lock, so the
        reset never deadlocks.  When the group lock is already held by the
        caller (e.g. :meth:`run_sample`), the parked-thread wait is skipped:
        callers are required to ensure no tick is parked in that case.
        """
        group_lock = self._group_locks[group]
        locked_here = not group_lock._is_owned()
        with self._held_lock:
            # Bumping the epoch wakes any parked tick (its datagram was never
            # sent) and invalidates withheld old datagrams.  The withheld
            # datagram itself stays in the ledger as HELD: the user can still
            # release it afterwards, at which point it is sent for real and
            # filed by the bus as a stale old-session datagram.
            new_epoch = self.bus.bump_epoch(group)
            self._holding[group] = False
            parked = self._parked_record[group]
            if parked is not None and parked.status == HELD:
                parked.note = (
                    "该组已重置（当前 epoch=%d）；此为旧场次（epoch=%d）暂扣报文，"
                    "放行后将实发但作为旧包丢弃，不推进任何组"
                    % (new_epoch, parked.epoch)
                )
            if self._parked[group] is not None:
                self._parked[group].set()

        if locked_here:
            group_lock.acquire()
        try:
            new_engine = self._make_engine(group, queues, sample=sample)
            # _make_engine reads the bus epoch itself; assert they agree.
            assert new_engine.epoch == new_epoch
            with self._held_lock:
                self._parked[group] = None
                self._parked_record[group] = None
                self._engines[group] = new_engine
            return new_engine
        finally:
            if locked_here:
                group_lock.release()

    def submit(
        self,
        group: int,
        source: int,
        body: str,
        *,
        frame_id: str | None = None,
    ) -> Frame:
        with self._group_locks[group]:
            engine = self._ensure_engine(group)
            return engine.submit(source, body, frame_id=frame_id)

    def arm_hold(self, group: int) -> dict[str, Any]:
        """Withhold the group's next hop datagram.

        Must not take the group lock: a tick of this group may be parked in
        the hold gate while holding that lock, and taking it here would
        deadlock.  All hold state is already protected by ``_held_lock``.
        """
        with self._held_lock:
            if self._parked[group] is not None:
                raise ValidationError("该组已有一个暂扣中的数据报，请先放行")
            self._holding[group] = True
            return {"group": group, "holding": True}

    def release(self, group: int, record_id: str | None = None) -> HeldRecord:
        """Release a withheld datagram from its original source socket."""
        with self._held_lock:
            record = self._find_record(group, record_id)
            if record is None:
                raise ValidationError("没有可放行的暂扣数据报")
            if record.status != HELD:
                return record
            current_epoch = self.bus.epoch(group)
            parked = self._parked_record[group]
            is_parked = parked is record
            frame = Frame(
                id=record.frame["id"],
                source=record.frame["source"],
                seq=record.frame["seq"],
                body=record.frame["body"],
                hops=record.frame["hops"],
            )

        if is_parked and record.epoch == current_epoch:
            # Same session: wake the parked tick, which performs the real
            # sendto + synchronous receive and then commits exactly one hop.
            event = self._parked[group]
            assert event is not None
            event.set()
            # Wait until the parked tick marks the outcome.
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                with self._held_lock:
                    if record.status != HELD:
                        return record
                time.sleep(0.02)
            return record

        # Old session (or otherwise no live parked tick): send the datagram
        # for real.  Its epoch no longer matches, so the bus files it as
        # stale and it cannot advance either group - even if the new session
        # reused the same frame id.
        self.bus.send_held(
            group, record.epoch, record.frm, record.to, frame, record.hop
        )
        key = (frame.id, record.hop, record.frm, record.to)
        stale = self.bus.take_stale(group, key, timeout=2.0)
        with self._held_lock:
            record.status = STALE
            record.released_at = time.time()
            record.note = (
                "旧场次（epoch=%d）的数据报；当前场次为 epoch=%d，已实收但不推进任何组"
                % (record.epoch, current_epoch)
            )
            if stale is None:
                record.note += "（接收侧未在超时内登记旧包）"
            return record

    def _find_record(
        self, group: int, record_id: str | None
    ) -> HeldRecord | None:
        if record_id is not None:
            for record in reversed(self._ledger):
                if record.group == group and record.record_id == record_id:
                    return record
            return None
        # Default: the group's currently parked datagram, else its latest HELD.
        if self._parked_record[group] is not None:
            return self._parked_record[group]
        for record in reversed(self._ledger):
            if record.group == group and record.status == HELD:
                return record
        return None

    def tick(self, group: int) -> dict[str, Any]:
        """Advance the group one tick; transparently supports a parked hold."""
        with self._group_locks[group]:
            engine = self._ensure_engine(group)
            try:
                report = engine.tick()
            except SessionReset as exc:
                return {
                    "aborted": True,
                    "reason": str(exc),
                    "report": None,
                }
            return {"aborted": False, "reason": "", "report": report.to_dict()}

    def run_sample(self, group: int, max_ticks: int) -> dict[str, Any]:
        # Reject holds *before* taking the group lock: a parked tick thread
        # may be holding that lock while waiting for release, and blocking on
        # it here would self-deadlock.
        with self._held_lock:
            if self._parked[group] is not None or self._holding[group]:
                raise ValidationError("该组有暂扣中的数据报，请先放行或重置")
        group_lock = self._group_locks[group]
        group_lock.acquire()
        try:
            with self._held_lock:
                if self._parked[group] is not None or self._holding[group]:
                    raise ValidationError(
                        "该组有暂扣中的数据报，请先放行或重置"
                    )
            # Build a fresh sample session directly.  We must not call
            # reset() here: this thread already holds the (re-entrant) group
            # lock, and reset() would wait for a parked tick that can only
            # release that lock - a self-deadlock.  The hold check above
            # guarantees no tick is parked.
            with self._held_lock:
                new_epoch = self.bus.bump_epoch(group)
            engine = self._make_engine(group, [2, 2, 2], sample=True)
            assert engine.epoch == new_epoch
            with self._held_lock:
                self._engines[group] = engine
            reports = []
            for _ in range(max_ticks):
                if not engine.has_work():
                    break
                report = engine.tick()
                reports.append(report.to_dict())
                if report.stalled:
                    break
            return {
                "reports": reports,
                "ticks_used": len(reports),
                "within_8_ticks": not engine.has_work() and len(reports) <= 8,
            }
        finally:
            group_lock.release()

    # ------------------------------------------------------------------
    # introspection
    # ------------------------------------------------------------------
    def group_snapshot(
        self, group: int, *, include_trace: bool = True
    ) -> dict[str, Any]:
        from .engine import QUEUE_MAX, QUEUE_MIN, SWITCHES

        engine = self._ensure_engine(group)
        with engine.lock:
            snap = engine.snapshot()
            if include_trace:
                snap["frame_trace"] = engine.frame_trace()
            snap["order_violations"] = engine.order_violations()
            snap["done"] = not engine.has_work()
            snap["constraints"] = {
                "queues_min": QUEUE_MIN,
                "queues_max": QUEUE_MAX,
                "switches": list(SWITCHES),
                "hop_limit": 2,
                "max_frames_per_egress_per_tick": 1,
            }
        with self._held_lock:
            snap["holding_armed"] = self._holding[group]
            parked = self._parked_record[group]
            snap["held_parked"] = parked.to_dict() if parked is not None else None
            snap["held_records"] = [
                r.to_dict() for r in self._ledger if r.group == group
            ]
        return snap

    def overview(self) -> dict[str, Any]:
        return {
            "n_groups": N_GROUPS,
            "udp_ports": self.bus.ports,
            "groups": [
                {
                    "group": g,
                    "epoch": self.bus.epoch(g),
                    "exists": self._engines[g] is not None,
                }
                for g in range(N_GROUPS)
            ],
        }
