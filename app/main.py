"""FastAPI application for the two-group storage-replication ring drill."""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from .engine import (
    N_GROUPS,
    N_SWITCHES,
    ValidationError,
)
from .service import DrillService

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"

_service: DrillService | None = None


def get_service() -> DrillService:
    global _service
    if _service is None:
        _service = DrillService()
    return _service


@asynccontextmanager
async def lifespan(_app: FastAPI):
    # The single shared UdpBus (three UDP sockets) is created lazily; close
    # it once on shutdown.  Group resets never touch the sockets.
    get_service()
    yield
    global _service
    if _service is not None:
        _service.close()
        _service = None


app = FastAPI(
    title="存储复制环网演练（双组）", version="2.0.0", lifespan=lifespan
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


class ReleaseRequest(BaseModel):
    record_id: str | None = Field(
        default=None, max_length=64, description="可选：指定暂扣记录编号"
    )


def _check_group(group: int) -> None:
    if not isinstance(group, int) or not (0 <= group < N_GROUPS):
        raise HTTPException(status_code=400, detail="group 必须是 0 或 1")


def _check_queues(queues: list[int]) -> None:
    if len(queues) != N_SWITCHES:
        raise HTTPException(status_code=400, detail="queues 必须包含 3 个容量")


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/overview")
def overview() -> dict[str, Any]:
    return get_service().overview()


@app.get("/api/groups/{group}/state")
def group_state(group: int) -> dict[str, Any]:
    _check_group(group)
    return get_service().group_snapshot(group)


@app.post("/api/groups/{group}/reset")
def group_reset(group: int, req: ResetRequest) -> dict[str, Any]:
    _check_group(group)
    _check_queues(req.queues)
    service = get_service()
    try:
        service.reset(group, req.queues, sample=req.sample)
    except ValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return service.group_snapshot(group)


@app.post("/api/groups/{group}/submit")
def group_submit(group: int, req: SubmitRequest) -> dict[str, Any]:
    _check_group(group)
    service = get_service()
    try:
        frame = service.submit(
            group, req.source, req.body, frame_id=req.frame_id
        )
    except ValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    engine = service._engines[group]
    return {
        "frame": frame.to_dict(),
        "pending": [len(p) for p in engine.pending],
    }


@app.post("/api/groups/{group}/tick")
def group_tick(group: int, steps: int = 1) -> dict[str, Any]:
    """Advance the group.  ``steps`` may be 1..20 (single-step UI uses 1).

    If a hold is armed the first hop parks until the datagram is released;
    the request therefore stays open while the datagram is withheld.
    """
    _check_group(group)
    if not (1 <= steps <= 20):
        raise HTTPException(status_code=400, detail="steps 必须在 1..20")
    service = get_service()
    reports = []
    aborted = []
    for _ in range(steps):
        engine = service._ensure_engine(group)
        if not engine.has_work() and not service._holding[group]:
            break
        result = service.tick(group)
        if result["aborted"]:
            aborted.append(result["reason"])
            break
        reports.append(result["report"])
        if result["report"].get("stalled"):
            break
    snap = service.group_snapshot(group)
    return {"reports": reports, "state": snap, "aborted": aborted}


@app.post("/api/groups/{group}/run-sample")
def group_run_sample(group: int, max_ticks: int = 8) -> dict[str, Any]:
    _check_group(group)
    if not (1 <= max_ticks <= 200):
        raise HTTPException(status_code=400, detail="max_ticks 必须在 1..200")
    service = get_service()
    try:
        out = service.run_sample(group, max_ticks)
    except ValidationError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    snap = service.group_snapshot(group)
    return {
        **out,
        "state": snap,
        "delivered": snap["delivered_count"],
    }


@app.post("/api/groups/{group}/hold")
def group_hold(group: int) -> dict[str, Any]:
    """Arm a one-shot hold on the group's next hop datagram."""
    _check_group(group)
    service = get_service()
    try:
        out = service.arm_hold(group)
    except ValidationError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return out


@app.post("/api/groups/{group}/release")
def group_release(group: int, req: ReleaseRequest | None = None) -> dict[str, Any]:
    """Release a withheld datagram from its original source socket."""
    _check_group(group)
    record_id = req.record_id if req is not None else None
    service = get_service()
    try:
        record = service.release(group, record_id=record_id)
    except ValidationError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"record": record.to_dict(), "state": service.group_snapshot(group)}


# ----------------------------------------------------------------------
# Legacy aliases (pre-two-group API) - operate on group 0 so older tests
# and scripts keep working.
# ----------------------------------------------------------------------
@app.get("/api/state")
def legacy_state() -> dict[str, Any]:
    return group_state(0)


@app.post("/api/reset")
def legacy_reset(req: ResetRequest) -> dict[str, Any]:
    return group_reset(0, req)


@app.post("/api/submit")
def legacy_submit(req: SubmitRequest) -> dict[str, Any]:
    return group_submit(0, req)


@app.post("/api/tick")
def legacy_tick(steps: int = 1) -> dict[str, Any]:
    return group_tick(0, steps)


@app.post("/api/run-sample")
def legacy_run_sample(max_ticks: int = 8) -> dict[str, Any]:
    return group_run_sample(0, max_ticks)
