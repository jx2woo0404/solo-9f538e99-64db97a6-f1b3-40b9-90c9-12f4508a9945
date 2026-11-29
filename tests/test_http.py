import os
from collections import Counter

import pytest
import requests


BASE = os.environ.get("DRILL_URL")


class Api:
    """HTTP access to a running drill (local uvicorn or docker compose)."""

    def __init__(self, base: str) -> None:
        self.base = base
        self.s = requests.Session()

    def state(self):
        r = self.s.get(f"{self.base}/api/state", timeout=10)
        r.raise_for_status()
        return r.json()

    def reset(self, queues, sample=True):
        r = self.s.post(
            f"{self.base}/api/reset",
            json={"queues": list(queues), "sample": sample},
            timeout=10,
        )
        if r.status_code != 200:
            raise RuntimeError(r.text)
        return r.json()

    def submit(self, source, body, frame_id=None):
        payload = {"source": source, "body": body}
        if frame_id is not None:
            payload["frame_id"] = frame_id
        r = self.s.post(f"{self.base}/api/submit", json=payload, timeout=10)
        return r

    def tick(self, steps=1):
        r = self.s.post(f"{self.base}/api/tick?steps={steps}", timeout=120)
        r.raise_for_status()
        return r.json()

    def run_sample(self, **params):
        r = self.s.post(f"{self.base}/api/run-sample", params=params, timeout=120)
        r.raise_for_status()
        return r.json()


@pytest.fixture(scope="session")
def api():
    if BASE:
        yield Api(BASE)
        return
    from fastapi.testclient import TestClient
    from app.main import app

    class LocalApi(Api):
        def __init__(self):
            self.base = None
            self.client = TestClient(app)
            self.client.__enter__()

        def state(self):
            return self.client.get("/api/state").json()

        def reset(self, queues, sample=True):
            r = self.client.post(
                "/api/reset", json={"queues": list(queues), "sample": sample}
            )
            if r.status_code != 200:
                raise RuntimeError(r.text)
            return r.json()

        def submit(self, source, body, frame_id=None):
            payload = {"source": source, "body": body}
            if frame_id is not None:
                payload["frame_id"] = frame_id
            return self.client.post("/api/submit", json=payload)

        def tick(self, steps=1):
            return self.client.post(f"/api/tick?steps={steps}").json()

        def run_sample(self, **params):
            return self.client.post("/api/run-sample", params=params).json()

    api = LocalApi()
    yield api
    api.client.__exit__(None, None, None)


def _drive(api, max_ticks=60):
    out = api.tick(20)
    total = 0
    while not out["state"]["done"] and total < max_ticks:
        assert not any(r["stalled"] for r in out["reports"]), out["reports"]
        total += len(out["reports"])
        out = api.tick(20)
    return out["state"]


def test_sample_finishes_within_8_ticks(api):
    out = api.run_sample(max_ticks=8)
    assert out["delivered"] == 9, out
    assert out["within_8_ticks"] is True, out
    assert out["ticks_used"] <= 8, out
    state = out["state"]
    assert state["done"] is True
    assert state["order_violations"] == []
    ids = [f["id"] for f in state["delivered"]]
    assert len(ids) == len(set(ids)) == 9
    for r in out["reports"]:
        assert r["progressed"], r
        assert r["stalled"] is False


def test_sample_delivery_order_per_source(api):
    out = api.run_sample(max_ticks=8)
    by_src = {}
    for f in out["state"]["delivered"]:
        by_src.setdefault(f["source"], []).append(f["seq"])
    for src, seqs in by_src.items():
        assert seqs == sorted(seqs), (src, seqs)


def test_three_way_single_slot_each(api):
    """Three paths sharing one slot per egress (1/1/1) still drain cleanly."""
    api.reset([1, 1, 1], sample=False)
    for src in range(3):
        for k in range(3):
            r = api.submit(src, f"slot-{src}-{k}")
            assert r.status_code == 200, r.text
    state = _drive(api)
    assert state["done"]
    assert state["delivered_count"] == 9
    assert state["order_violations"] == []


def test_submit_between_ticks_and_live_drain(api):
    api.reset([2, 2, 2], sample=False)
    for src in range(3):
        assert api.submit(src, f"first-{src}").status_code == 200
    api.tick(1)
    for src in range(3):
        assert api.submit(src, f"second-{src}").status_code == 200
    api.tick(1)
    for src in range(3):
        assert api.submit(src, f"third-{src}").status_code == 200
    state = _drive(api)
    assert state["delivered_count"] == 9
    bodies = [f["body"] for f in state["delivered"]]
    assert Counter(bodies) == Counter(
        [f"{p}-{s}" for s in range(3) for p in ("first", "second", "third")]
    )


def test_slot_limits_respected(api):
    api.reset([1, 1, 1], sample=False)
    for src in range(3):
        for k in range(3):
            api.submit(src, f"limit-{src}-{k}")
    for _ in range(3):
        out = api.tick(1)
        for cap, occ in zip([1, 1, 1], out["state"]["last_report"]["occupancy"]):
            assert occ <= cap, out
    state = _drive(api)
    assert state["done"]


def test_invalid_inputs(api):
    assert api.submit(9, "bad").status_code == 422
    assert api.submit(0, "").status_code == 422


def test_invalid_capacity_rejected(api):
    api.reset([2, 2, 2], sample=False)
    if api.base:
        r = api.s.post(
            f"{api.base}/api/reset", json={"queues": [5, 1, 1], "sample": True}
        )
        assert r.status_code == 400
    else:
        r = api.client.post(
            "/api/reset", json={"queues": [5, 1, 1], "sample": True}
        )
        assert r.status_code == 400
    api.reset([2, 2, 2], sample=True)
