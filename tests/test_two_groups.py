"""Tests for the two-group drill service, the shared UDP bus and the hold gate.

These tests spin up the real :class:`UdpBus` (three local UDP sockets) and
exercise both groups from real threads, including a tick parked while its
datagram is withheld.
"""

import threading
import time

import pytest

from app.engine import (
    N_GROUPS,
    N_SWITCHES,
    SessionReset,
    UdpBus,
    build_sample_engine,
)
from app.service import (
    HELD,
    RECEIVED,
    STALE,
    DrillService,
)


@pytest.fixture()
def service():
    bus = UdpBus()
    svc = DrillService(bus=bus)
    try:
        yield svc
    finally:
        svc.close()


def _wait_until(predicate, timeout=5.0, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def test_bus_has_exactly_three_sockets_shared_by_both_groups(service):
    ports = service.bus.ports
    assert len(ports) == N_SWITCHES
    assert len(set(ports)) == N_SWITCHES
    for g in range(N_GROUPS):
        service.reset(g, [2, 2, 2], sample=True)
        # reset must not re-bind anything
        assert service.bus.ports == ports
    # each group's engine reports the same shared ports
    for g in range(N_GROUPS):
        assert service._engines[g].ports == ports


def test_both_groups_drain_independently_with_real_udp(service):
    for g in range(N_GROUPS):
        service.reset(g, [2, 2, 2], sample=True)
        while service._engines[g].has_work():
            out = service.tick(g)
            assert not out["aborted"]
            assert out["report"]["progressed"]
    for g in range(N_GROUPS):
        snap = service.group_snapshot(g)
        assert snap["done"]
        assert snap["delivered_count"] == 9
        assert snap["order_violations"] == []


def test_same_frame_ids_in_both_groups_never_cross_talk(service):
    for g in range(N_GROUPS):
        service.reset(g, [2, 2, 2], sample=False)
        for s in range(N_SWITCHES):
            service.submit(g, s, f"g{g}-body-{s}", frame_id=f"SAME{s}")
    # strictly interleaved ticks
    for _ in range(6):
        service.tick(0)
        service.tick(1)
    s0 = service.group_snapshot(0)
    s1 = service.group_snapshot(1)
    assert s0["done"] and s1["done"]
    assert [f["id"] for f in s0["delivered"]] == [
        f["id"] for f in s1["delivered"]
    ]
    # identical ids but each group kept its own payloads
    assert {f["body"] for f in s0["delivered"]} == {
        "g0-body-0", "g0-body-1", "g0-body-2"
    }
    assert {f["body"] for f in s1["delivered"]} == {
        "g1-body-0", "g1-body-1", "g1-body-2"
    }


def test_group_keeps_receiving_on_shared_port_while_other_group_waits(service):
    # group 0 parks on a held datagram
    service.reset(0, [2, 2, 2], sample=True)
    service.arm_hold(0)
    box = {}
    th = threading.Thread(target=lambda: box.update(t=service.tick(0)))
    th.start()
    assert _wait_until(lambda: service._parked_record[0] is not None)
    try:
        # group 1 sends to the very same destination ports while group 0 waits
        service.reset(1, [2, 2, 2], sample=False)
        for s in range(N_SWITCHES):
            service.submit(1, s, f"g1-{s}", frame_id=f"G{s}")
        out1 = service.tick(1)
        assert out1["aborted"] is False
        assert out1["report"]["progressed"]
        # and can fully drain
        while service._engines[1].has_work():
            out1 = service.tick(1)
            assert not out1["aborted"]
        assert service.group_snapshot(1)["done"]
        # group 0 is still parked, nothing committed
        assert th.is_alive()
        assert service._parked_record[0].status == HELD
        assert service._engines[0].tick_no == 0
    finally:
        service.release(0)
        th.join(timeout=5)
    assert not th.is_alive()
    assert box["t"]["aborted"] is False
    assert service._engines[0].tick_no == 1


def test_hold_then_release_records_exactly_one_hop(service):
    service.reset(0, [2, 2, 2], sample=True)
    service.arm_hold(0)
    box = {}
    th = threading.Thread(target=lambda: box.update(t=service.tick(0)))
    th.start()
    assert _wait_until(lambda: service._parked_record[0] is not None)
    parked = service._parked_record[0]
    assert parked.status == HELD
    history_before = len(service._engines[0].history)

    record = service.release(0)
    th.join(timeout=5)
    assert record.status == RECEIVED
    assert box["t"]["aborted"] is False
    # exactly one tick committed, and the released datagram was a real hop
    assert len(service._engines[0].history) == history_before + 1
    report = box["t"]["report"]
    hop_events = [e for e in report["events"] if e["kind"] in ("hop", "deliver")]
    assert any(
        e["frame_id"] == parked.frame["id"]
        and e["from"] == parked.frm
        and e["to"] == parked.to
        and e["hop"] == parked.hop
        for e in hop_events
    )


def test_reset_while_held_aborts_tick_and_keeps_datagram_without_sending(service):
    service.reset(0, [2, 2, 2], sample=True)
    service.arm_hold(0)
    box = {}
    th = threading.Thread(target=lambda: box.update(t=service.tick(0)))
    th.start()
    assert _wait_until(lambda: service._parked_record[0] is not None)
    old = service._parked_record[0]
    old_epoch = old.epoch

    service.reset(0, [2, 2, 2], sample=False)
    th.join(timeout=5)
    assert not th.is_alive()
    assert box["t"]["aborted"] is True
    assert isinstance(box["t"].get("reason"), str) and box["t"]["reason"]
    # new session, new epoch; old record is still on file as HELD
    assert service.bus.epoch(0) == old_epoch + 1
    assert old.status == HELD
    assert service._parked_record[0] is None
    # tick number not burned by the aborted tick
    assert service._engines[0].tick_no == 0


def test_releasing_old_datagram_after_reset_is_stale_and_advances_nothing(service):
    service.reset(0, [2, 2, 2], sample=True)
    service.arm_hold(0)
    box = {}
    th = threading.Thread(target=lambda: box.update(t=service.tick(0)))
    th.start()
    assert _wait_until(lambda: service._parked_record[0] is not None)
    old = service._parked_record[0]
    old_id = old.frame["id"]
    service.reset(0, [2, 2, 2], sample=False)
    th.join(timeout=5)

    # new session reuses the SAME frame id and already makes progress
    service.submit(0, 0, "new-session", frame_id=old_id)
    service.tick(0)
    snap_before = service.group_snapshot(0)

    record = service.release(0, record_id=old.record_id)
    assert record.status == STALE
    snap_after = service.group_snapshot(0)
    # the stale datagram cannot advance either group
    assert snap_after["tick"] == snap_before["tick"]
    assert snap_after["frame_trace"] == snap_before["frame_trace"]
    assert snap_after["delivered_count"] == snap_before["delivered_count"]
    # ledger shows all three lifecycle states are representable
    statuses = {r["status"] for r in snap_after["held_records"]}
    assert STALE in statuses


def test_other_group_unaffected_when_one_group_reset_under_hold(service):
    for g in range(N_GROUPS):
        service.reset(g, [2, 2, 2], sample=True)
    service.arm_hold(0)
    box = {}
    th = threading.Thread(target=lambda: box.update(t=service.tick(0)))
    th.start()
    assert _wait_until(lambda: service._parked_record[0] is not None)

    g1_tick = service._engines[1].tick_no
    g1_epoch = service.bus.epoch(1)
    service.reset(0, [1, 1, 1], sample=False)
    th.join(timeout=5)
    # group 1's engine/epoch/state untouched
    assert service.bus.epoch(1) == g1_epoch
    out = service.tick(1)
    assert not out["aborted"]
    assert service._engines[1].tick_no == g1_tick + 1
    assert service._engines[0].caps == [1, 1, 1]


def test_hold_is_one_shot(service):
    service.reset(0, [2, 2, 2], sample=True)
    service.arm_hold(0)
    box = {}
    th = threading.Thread(target=lambda: box.update(t=service.tick(0)))
    th.start()
    assert _wait_until(lambda: service._parked_record[0] is not None)
    service.release(0)
    th.join(timeout=5)
    # after release, subsequent ticks are not intercepted
    out = service.tick(0)
    assert not out["aborted"]
    assert service.group_snapshot(0)["holding_armed"] is False


def test_arm_hold_rejected_when_already_parked(service):
    from app.engine import ValidationError

    service.reset(0, [2, 2, 2], sample=True)
    service.arm_hold(0)
    th = threading.Thread(target=service.tick, args=(0,))
    th.start()
    assert _wait_until(lambda: service._parked_record[0] is not None)
    try:
        with pytest.raises(ValidationError):
            service.arm_hold(0)
    finally:
        service.release(0)
        th.join(timeout=5)


def test_reset_keeps_ports_and_bus_receiver_threads(service):
    ports = list(service.bus.ports)
    for _ in range(3):
        service.reset(0, [2, 2, 2], sample=True)
        service.reset(1, [1, 1, 1], sample=False)
    assert service.bus.ports == ports
    # the bus still works after several resets
    out = service.tick(0)
    assert not out["aborted"] and out["report"]["progressed"]


def test_snapshot_exposes_hold_state_and_ledger(service):
    service.reset(0, [2, 2, 2], sample=True)
    service.arm_hold(0)
    th = threading.Thread(target=service.tick, args=(0,))
    th.start()
    assert _wait_until(lambda: service._parked_record[0] is not None)
    try:
        snap = service.group_snapshot(0)
        assert snap["holding_armed"] is False  # consumed by the parked hop
        assert snap["held_parked"] is not None
        assert snap["held_parked"]["status"] == HELD
        assert snap["held_records"][0]["status_label"] == "暂扣中"
    finally:
        service.release(0)
        th.join(timeout=5)
    snap = service.group_snapshot(0)
    assert snap["held_parked"] is None
    assert snap["held_records"][0]["status"] == RECEIVED


def test_stale_datagram_blocked_even_when_both_groups_reuse_frame_id(service):
    """Exact acceptance scenario: after a hold+reset, both current sessions
    use the same frame id as the withheld old datagram; releasing the old one
    must still advance neither group."""
    service.reset(0, [2, 2, 2], sample=False)
    service.reset(1, [2, 2, 2], sample=False)
    for s in range(N_SWITCHES):
        service.submit(0, s, f"old-g0-{s}", frame_id=f"X{s}")
    service.arm_hold(0)
    box = {}
    th = threading.Thread(target=lambda: box.update(t=service.tick(0)))
    th.start()
    assert _wait_until(lambda: service._parked_record[0] is not None)
    old = service._parked_record[0]
    held_id = old.frame["id"]

    # reset group 0 and start a new session reusing every id, group 1 too
    service.reset(0, [2, 2, 2], sample=False)
    th.join(timeout=5)
    for s in range(N_SWITCHES):
        service.submit(0, s, f"new-g0-{s}", frame_id=f"X{s}")
        service.submit(1, s, f"g1-{s}", frame_id=f"X{s}")
    # advance both current sessions a little with the same ids in flight
    service.tick(0)
    service.tick(1)
    before0 = service.group_snapshot(0)
    before1 = service.group_snapshot(1)

    record = service.release(0, record_id=old.record_id)
    assert record.status == STALE
    after0 = service.group_snapshot(0)
    after1 = service.group_snapshot(1)
    assert after0["frame_trace"] == before0["frame_trace"]
    assert after1["frame_trace"] == before1["frame_trace"]
    assert after0["tick"] == before0["tick"]
    assert after1["tick"] == before1["tick"]
    # the reused id still belongs to the live sessions, which drain fully
    while service._engines[0].has_work():
        assert not service.tick(0)["aborted"]
    while service._engines[1].has_work():
        assert not service.tick(1)["aborted"]
    s0, s1 = service.group_snapshot(0), service.group_snapshot(1)
    assert s0["done"] and s1["done"]
    assert held_id in {f["id"] for f in s0["delivered"]}
    assert held_id in {f["id"] for f in s1["delivered"]}


def test_stale_datagram_from_one_group_never_enters_other_groups_queue(service):
    # hold + reset group 0, then release the old datagram while group 1 runs
    service.reset(0, [2, 2, 2], sample=True)
    service.reset(1, [2, 2, 2], sample=False)
    for s in range(N_SWITCHES):
        service.submit(1, s, f"g1-{s}", frame_id=f"X{s}")
    service.arm_hold(0)
    box = {}
    th = threading.Thread(target=lambda: box.update(t=service.tick(0)))
    th.start()
    assert _wait_until(lambda: service._parked_record[0] is not None)
    old = service._parked_record[0]
    service.reset(0, [2, 2, 2], sample=False)
    th.join(timeout=5)

    g1_before = service.group_snapshot(1)
    record = service.release(0, record_id=old.record_id)
    assert record.status == STALE
    g1_after = service.group_snapshot(1)
    assert g1_after["frame_trace"] == g1_before["frame_trace"]
    # and group 1 still drains fine afterwards
    while service._engines[1].has_work():
        out = service.tick(1)
        assert not out["aborted"]
    assert service.group_snapshot(1)["done"]


def test_legacy_standalone_engine_still_owns_private_bus():
    engine = build_sample_engine(udp=True)
    try:
        assert len(engine.ports) == 3
        reports = []
        while engine.has_work():
            reports.append(engine.tick())
        assert len(engine.delivered) == 9
        assert all(r.progressed for r in reports)
    finally:
        engine.close()
