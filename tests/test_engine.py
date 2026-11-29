import itertools
import random

import pytest

from app.engine import (
    HOP_LIMIT,
    N_SWITCHES,
    SWITCHES,
    Frame,
    RingEngine,
    ValidationError,
    build_sample_engine,
    run_ticks,
)


def build_frame(frame_id: str, source: int, seq: int) -> Frame:
    return Frame(id=frame_id, source=source, seq=seq, body=f"block-{seq}")


def drain(engine: RingEngine, limit: int = 5000) -> list:
    reports = []
    while engine.has_work():
        report = engine.tick()
        reports.append(report)
        assert not report.stalled, report.to_dict()
        if len(reports) >= limit:
            raise AssertionError("did not drain")
    return reports


def shot(engine: RingEngine):
    return tuple(tuple((f.id, f.source, f.hops) for f in q) for q in engine.queues)


def test_builtin_sample_finishes_in_six_ticks():
    engine = build_sample_engine(udp=False)
    reports = []
    for _ in range(8):
        if not engine.has_work():
            break
        reports.append(engine.tick())
    assert engine.tick_no == 6, engine.snapshot()["last_report"]
    assert len(engine.delivered) == 9
    assert not engine.has_work()
    assert [r.tick for r in reports] == [1, 2, 3, 4, 5, 6]
    for report in reports:
        assert report.progressed and not report.stalled
    assert engine.order_violations() == []
    assert len(set(engine.delivered_ids)) == 9


def test_every_frame_takes_exactly_two_hops():
    engine = build_sample_engine(udp=False)
    drain(engine)
    for event in engine.frame_trace():
        if event["kind"] == "hop":
            assert event["hop"] == 1
            assert event["to"] == (event["from"] + 1) % N_SWITCHES
        elif event["kind"] == "deliver":
            assert event["hop"] == HOP_LIMIT
        elif event["kind"] == "admit":
            assert event["hop"] == 0
    delivered_from = {
        e["frame_id"]: e["from"] for e in engine.frame_trace() if e["kind"] == "deliver"
    }
    for frame in engine.delivered:
        assert delivered_from[frame.id] == (frame.source + 1) % N_SWITCHES


def test_three_way_single_slot_drains():
    """Three sources, one slot per egress, three frames each: no cyclic wait."""
    engine = RingEngine([1, 1, 1], udp=False)
    for s in range(N_SWITCHES):
        for k in range(3):
            engine.submit(s, f"single-{s}-{k}")
    reports = drain(engine)
    assert len(reports) == 10
    assert len(engine.delivered) == 9
    assert engine.order_violations() == []
    assert [len(q) for q in engine.queues] == [0, 0, 0]
    for report in reports:
        assert report.progressed and not report.stalled


def test_one_slot_one_frame_each():
    engine = RingEngine([1, 1, 1], udp=False)
    for s in range(N_SWITCHES):
        engine.submit(s, f"one-{s}")
    drain(engine)
    assert len(engine.delivered) == 3
    # delivered in submission order per source trivially
    assert sorted(f.id for f in engine.delivered) == sorted(
        f"sw-{'abc'[s]}#1" for s in range(3)
    )


@pytest.mark.parametrize(
    "caps", list(itertools.product([1, 2, 3, 4], repeat=3))
)
def test_all_capacity_combinations_never_deadlock(caps):
    engine = RingEngine(list(caps), udp=False)
    rnd = random.Random(sum(caps))
    submitted = 0
    for _ in range(12):
        for s in range(N_SWITCHES):
            if rnd.random() < 0.7:
                engine.submit(s, f"cap-{caps}-{submitted}")
                submitted += 1
        report = engine.tick()
        assert not report.stalled, (caps, report.to_dict())
    drain(engine)
    assert len(engine.delivered) == submitted
    assert len(set(engine.delivered_ids)) == submitted
    assert engine.order_violations() == []


def test_delivery_order_matches_submission_order_per_source():
    engine = RingEngine([3, 1, 4], udp=False)
    expected = {}
    for seq in range(12):
        for s in range(N_SWITCHES):
            body = f"src{s}-msg{seq}"
            frame = engine.submit(s, body)
            expected.setdefault(s, []).append(frame.id)
    drain(engine)
    for s in range(N_SWITCHES):
        got = [f.id for f in engine.delivered if f.source == s]
        assert got == expected[s]
    assert engine.order_violations() == []


def test_frames_never_exceed_capacity_or_one_move_per_egress():
    engine = RingEngine([2, 3, 4], udp=False)
    for seq in range(6):
        for s in range(N_SWITCHES):
            engine.submit(s, f"load-{s}-{seq}")
    while engine.has_work():
        before = shot(engine)
        report = engine.tick()
        assert all(
            len(q) <= cap for q, cap in zip(engine.queues, engine.caps)
        ), (engine.snapshot(), report.to_dict())
        moved = 0
        for event in report.events:
            if event.kind in ("hop", "deliver"):
                moved += 1
        assert moved <= N_SWITCHES
        for i in range(N_SWITCHES):
            sends = [
                e
                for e in report.events
                if e.frm == i and e.kind in ("hop", "deliver")
            ]
            assert len(sends) <= 1, report.to_dict()
        # exactly one hop per moving frame per tick
        for event in report.events:
            if event.kind == "hop":
                assert event.hop == 1
            if event.kind == "deliver":
                assert event.hop == 2
        del before


def test_admission_is_fifo_and_only_into_empty_own_queue():
    engine = RingEngine([2, 2, 2], udp=False)
    for k in range(3):
        engine.submit(0, f"fifo-{k}")
    assert [f.seq for f in engine.pending[0]] == [0, 1, 2]
    # Block the first hop so the admitted frame stays in the source queue:
    # fill the next egress and give it a first-hop frame at its head.
    engine.queues[1] = [
        build_frame("block0", 1, 0),
        build_frame("block1", 1, 1),
    ]
    engine.tick()
    assert engine.queues[0][0].seq == 0
    assert engine.queues[0][0].hops == 0
    assert [f.seq for f in engine.pending[0]] == [1, 2]
    # empty-only: the queue is not empty at admission time, so nothing new
    # is admitted on the next tick.
    frame0 = engine.queues[0][0]
    engine.queues[1].pop(0)  # let the blocker's second hop happen
    engine.tick()
    assert [f.seq for f in engine.pending[0]] == [1, 2]
    assert [f.id for f in engine.queues[1]] == [frame0.id]


def test_duplicate_and_bad_input_rejected():
    engine = RingEngine([2, 2, 2], udp=False)
    engine.submit(0, "a", frame_id="dup")
    with pytest.raises(ValidationError):
        engine.submit(0, "b", frame_id="dup")
    with pytest.raises(ValidationError):
        engine.submit(3, "c")
    with pytest.raises(ValidationError):
        engine.submit(0, "")
    with pytest.raises(ValidationError):
        RingEngine([0, 2, 2], udp=False)
    with pytest.raises(ValidationError):
        RingEngine([2, 2, 2, 2], udp=False)


def test_real_udp_round_trip():
    engine = build_sample_engine(udp=True)
    ports = engine.ports
    assert len(set(ports)) == 3
    reports = drain(engine)
    assert engine.tick_no == 6
    assert len(engine.delivered) == 9
    assert all(r.progressed for r in reports)
    engine.close()


def test_udp_uses_real_datagrams(monkeypatch):
    """Every committed hop must have been received from a real UDP socket."""
    import socket as socket_mod

    sender = socket_mod.socket
    sent = []

    class RecordingSocket:
        def __init__(self, *args, **kwargs):
            self._sock = sender(*args, **kwargs)

        def sendto(self, data, addr):
            sent.append((addr, data))
            return self._sock.sendto(data, addr)

        def __getattr__(self, name):
            return getattr(self._sock, name)

    monkeypatch.setattr(socket_mod, "socket", RecordingSocket)
    engine = build_sample_engine(udp=True)
    drain(engine)
    engine.close()
    # 18 real link crossings: 9 frames x 2 hops
    assert len(sent) == 18
    import json

    seen = set()
    for addr, data in sent:
        payload = json.loads(data)
        seen.add((payload["id"], payload["hop"]))
    assert len(seen) == 18
    assert all(addr[0] == "127.0.0.1" for addr, _ in sent)


def test_snapshot_shape():
    engine = build_sample_engine(udp=False)
    engine.tick()
    snap = engine.snapshot()
    assert [q["switch"] for q in snap["queues"]] == list(SWITCHES)
    assert [q["capacity"] for q in snap["queues"]] == [2, 2, 2]
    assert [p["count"] for p in snap["pending"]] == [2, 2, 2]
    assert snap["delivered_count"] == 0
    assert snap["last_report"]["tick"] == 1
    assert snap["last_report"]["reserved"] == [1, 1, 1]
    assert len(snap["history"]) == 1
