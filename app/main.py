"""FastAPI application for the storage-replication ring drill."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from .engine import (
    N_SWITCHES,
    QUEUE_MAX,
    QUEUE_MIN,
    SWITCHES,
    RingEngine,
    ValidationError,
    build_sample_engine,
)

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"

_engine: RingEngine | None = None
_engine_lock = asyncio.Lock()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    yield
    global _engine
    if _engine is not None:
        _engine.close()
        _engine = None


app = FastAPI(
    title="存储复制环网演练", version="1.0.0", lifespan=lifespan
)


class ResetRequest(BaseModel):
    queues: list[int] = Field(
        default_factory=lambda: [2, 2, 2],
        description="每个出口的队列位数量，长度 3，取值 1-4",
    )
    sample: bool = Field(True, description="是否装入内置样例（每台 3 帧）")


class SubmitRequest(BaseModel):
    source: int = Field(..., ge=0, lt=N_SWITCHES, description="源端交换机下标 0/1/2")
    body: str = Field(..., min_length=1, max_length=4096, description="帧正文")
    frame_id: str | None = Field(default=None, max_length=128, description="可选帧编号")


def _require_engine() -> RingEngine:
    if _engine is None:
        raise HTTPException(status_code=409, detail="请先初始化演练")
    return _engine


def _get_engine() -> RingEngine:
    global _engine
    if _engine is None:
        _engine = build_sample_engine()
    return _engine


def _snapshot(engine: RingEngine, include_trace: bool = True) -> dict[str, Any]:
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
    return snap


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/state")
def state() -> dict[str, Any]:
    return _snapshot(_get_engine())


@app.post("/api/reset")
async def reset(req: ResetRequest) -> dict[str, Any]:
    global _engine
    if len(req.queues) != N_SWITCHES:
        raise HTTPException(status_code=400, detail="queues 必须包含 3 个容量")
    async with _engine_lock:
        try:
            new_engine = (
                build_sample_engine(queues=req.queues)
                if req.sample
                else RingEngine(queues=req.queues)
            )
        except ValidationError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if _engine is not None:
            _engine.close()
        _engine = new_engine
        return _snapshot(_engine)


@app.post("/api/submit")
async def submit(req: SubmitRequest) -> dict[str, Any]:
    engine = _require_engine()
    async with _engine_lock:
        with engine.lock:
            try:
                frame = engine.submit(req.source, req.body, frame_id=req.frame_id)
            except ValidationError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            return {
                "frame": frame.to_dict(),
                "pending": [len(p) for p in engine.pending],
            }


@app.post("/api/tick")
async def tick(steps: int = 1) -> dict[str, Any]:
    """Advance the ring. ``steps`` may be 1..20 (single-step UI uses 1)."""
    if not (1 <= steps <= 20):
        raise HTTPException(status_code=400, detail="steps 必须在 1..20")
    engine = _require_engine()
    reports = []
    async with _engine_lock:
        for _ in range(steps):
            with engine.lock:
                if not engine.has_work():
                    break
                report = engine.tick()
            reports.append(report.to_dict())
            if report.stalled:
                break
        snap = _snapshot(engine)
    return {"reports": reports, "state": snap}


@app.post("/api/run-sample")
async def run_sample(
    max_ticks: int = 8, queues: list[int] | None = None
) -> dict[str, Any]:
    """Reset the built-in sample and run it until done or ``max_ticks``."""
    global _engine
    if not (1 <= max_ticks <= 200):
        raise HTTPException(status_code=400, detail="max_ticks 必须在 1..200")
    caps = queues if queues is not None else [2, 2, 2]
    async with _engine_lock:
        try:
            new_engine = build_sample_engine(queues=caps)
        except ValidationError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if _engine is not None:
            _engine.close()
        _engine = new_engine
        with _engine.lock:
            reports = []
            for _ in range(max_ticks):
                if not _engine.has_work():
                    break
                report = _engine.tick()
                reports.append(report.to_dict())
                if report.stalled:
                    break
        snap = _snapshot(_engine)
    within = snap["done"] and len(reports) <= 8
    return {
        "reports": reports,
        "state": snap,
        "delivered": snap["delivered_count"],
        "ticks_used": len(reports),
        "within_8_ticks": within,
    }
