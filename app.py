from typing import Annotated
from datetime import UTC, datetime, timedelta

from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from db import get_session, init_db
from jobs import (
    cleanup_terminal_queue,
    reset_database,
    run_queue_janitor,
    run_request_finalizer,
    run_request_scheduler,
    run_operation_dispatcher,
)
from models import REQUEST_SCHEDULED, CapacityAdjustmentRequest, ResourceOperationExecution, ResourceOperationQueue
from scripts.seed import build_seed, seed_database


app = FastAPI(title="Resource Orchestration Demo", version="0.1.0")


class ScheduleRequestBody(BaseModel):
    scheduled_at: datetime | None = Field(
        default=None,
        description="Absolute schedule date/time. Naive datetimes are interpreted as UTC.",
    )
    scheduled_in_seconds: int | None = Field(
        default=None,
        ge=0,
        description="Relative schedule offset from now, in seconds.",
    )


class BulkScheduleRequestBody(ScheduleRequestBody):
    request_ids: list[int] = Field(
        min_length=1,
        description="Request IDs to schedule with the same date/time.",
    )


def as_dict(model: object) -> dict:
    return {column.name: getattr(model, column.name) for column in model.__table__.columns}


def utcnow() -> datetime:
    return datetime.now(UTC)


def _resolve_schedule(body: ScheduleRequestBody) -> datetime:
    if body.scheduled_at is not None and body.scheduled_in_seconds is not None:
        raise HTTPException(
            status_code=400,
            detail="Use only one of scheduled_at or scheduled_in_seconds.",
        )
    if body.scheduled_in_seconds is not None:
        return utcnow() + timedelta(seconds=body.scheduled_in_seconds)
    if body.scheduled_at is not None:
        if body.scheduled_at.tzinfo is None:
            return body.scheduled_at.replace(tzinfo=UTC)
        return body.scheduled_at.astimezone(UTC)
    raise HTTPException(status_code=400, detail="scheduled_at or scheduled_in_seconds is required.")


def _count_by_status(session: Session, model: type) -> dict[str, int]:
    rows = session.execute(select(model.status, func.count()).group_by(model.status)).all()
    return {status: count for status, count in rows}


def _request_monitor_items(session: Session) -> list[dict]:
    requests = list(session.scalars(select(CapacityAdjustmentRequest).order_by(CapacityAdjustmentRequest.id)))
    queue_counts = session.execute(
        select(
            ResourceOperationQueue.request_id,
            ResourceOperationQueue.status,
            func.count(),
        ).group_by(ResourceOperationQueue.request_id, ResourceOperationQueue.status)
    ).all()

    counts_by_request: dict[int, dict[str, int]] = {}
    for request_id, status, count in queue_counts:
        counts_by_request.setdefault(request_id, {})[status] = count

    items = []
    for request in requests:
        row = as_dict(request)
        payload = request.source_payload or {}
        status_counts = counts_by_request.get(request.id, {})
        row["payload_resource_count"] = len(payload.get("resources", []))
        row["queue_total"] = sum(status_counts.values())
        row["queue_status_counts"] = status_counts
        items.append(row)
    return items


@app.on_event("startup")
def startup() -> None:
    init_db()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/requests")
def list_requests(
    session: Annotated[Session, Depends(get_session)],
    status: Annotated[str | None, Query()] = None,
) -> list[dict]:
    query = select(CapacityAdjustmentRequest).order_by(CapacityAdjustmentRequest.id)
    if status:
        query = query.where(CapacityAdjustmentRequest.status == status)
    rows = session.scalars(query)
    return [as_dict(row) for row in rows]


@app.get("/queue")
def list_queue(
    session: Annotated[Session, Depends(get_session)],
    status: Annotated[str | None, Query()] = None,
) -> list[dict]:
    query = select(ResourceOperationQueue).order_by(ResourceOperationQueue.request_id, ResourceOperationQueue.id)
    if status:
        query = query.where(ResourceOperationQueue.status == status)
    return [as_dict(row) for row in session.scalars(query)]


@app.get("/executions")
def list_executions(
    session: Annotated[Session, Depends(get_session)],
    request_id: Annotated[int | None, Query()] = None,
    queue_id: Annotated[int | None, Query()] = None,
    status: Annotated[str | None, Query()] = None,
) -> list[dict]:
    query = select(ResourceOperationExecution).order_by(ResourceOperationExecution.id)
    if request_id is not None:
        query = query.where(ResourceOperationExecution.request_id == request_id)
    if queue_id is not None:
        query = query.where(ResourceOperationExecution.queue_id == queue_id)
    if status:
        query = query.where(ResourceOperationExecution.status == status)
    rows = session.scalars(query)
    return [as_dict(row) for row in rows]


@app.get("/monitor/summary", tags=["monitor"])
def monitor_summary(session: Annotated[Session, Depends(get_session)]) -> dict:
    return {
        "requests": _count_by_status(session, CapacityAdjustmentRequest),
        "queue": _count_by_status(session, ResourceOperationQueue),
        "executions": _count_by_status(session, ResourceOperationExecution),
    }


@app.get("/monitor/requests", tags=["monitor"])
def monitor_requests(session: Annotated[Session, Depends(get_session)]) -> dict:
    return {"counts": _count_by_status(session, CapacityAdjustmentRequest), "items": _request_monitor_items(session)}


@app.get("/monitor/queue", tags=["monitor"])
def monitor_queue(
    session: Annotated[Session, Depends(get_session)],
    status: Annotated[str | None, Query()] = None,
) -> dict:
    return {"counts": _count_by_status(session, ResourceOperationQueue), "items": list_queue(session, status)}


@app.get("/monitor/executions", tags=["monitor"])
def monitor_executions(
    session: Annotated[Session, Depends(get_session)],
    request_id: Annotated[int | None, Query()] = None,
    queue_id: Annotated[int | None, Query()] = None,
    status: Annotated[str | None, Query()] = None,
) -> dict:
    return {
        "counts": _count_by_status(session, ResourceOperationExecution),
        "items": list_executions(session, request_id, queue_id, status),
    }


@app.patch("/requests/{request_id}/schedule", tags=["requests"])
def schedule_request(
    request_id: int,
    body: ScheduleRequestBody,
    session: Annotated[Session, Depends(get_session)],
) -> dict:
    scheduled_at = _resolve_schedule(body)
    request = session.get(CapacityAdjustmentRequest, request_id)
    if request is None:
        raise HTTPException(status_code=404, detail="Request not found.")
    if request.status != REQUEST_SCHEDULED:
        raise HTTPException(
            status_code=409,
            detail=f"Only Scheduled requests can be rescheduled. Current status: {request.status}.",
        )

    request.scheduled_at = scheduled_at
    request.updated_at = utcnow()
    session.commit()
    session.refresh(request)
    return as_dict(request)


@app.patch("/requests/schedule", tags=["requests"])
def schedule_requests(
    body: BulkScheduleRequestBody,
    session: Annotated[Session, Depends(get_session)],
) -> dict:
    scheduled_at = _resolve_schedule(body)
    unique_ids = list(dict.fromkeys(body.request_ids))
    requests = {
        request.id: request
        for request in session.scalars(select(CapacityAdjustmentRequest).where(CapacityAdjustmentRequest.id.in_(unique_ids)))
    }

    updated = []
    skipped = []
    now = utcnow()
    for request_id in unique_ids:
        request = requests.get(request_id)
        if request is None:
            skipped.append({"request_id": request_id, "reason": "not_found"})
            continue
        if request.status != REQUEST_SCHEDULED:
            skipped.append(
                {
                    "request_id": request_id,
                    "reason": "not_scheduled",
                    "status": request.status,
                }
            )
            continue

        request.scheduled_at = scheduled_at
        request.updated_at = now
        updated.append(request_id)

    session.commit()
    return {
        "scheduled_at": scheduled_at,
        "updated_count": len(updated),
        "updated_request_ids": updated,
        "skipped": skipped,
    }


@app.post("/reset")
def reset(
    session: Annotated[Session, Depends(get_session)],
    reseed: Annotated[bool, Query()] = True,
    requests_count: Annotated[int | None, Query(ge=1)] = None,
    total_resources: Annotated[int | None, Query(ge=1)] = None,
) -> dict:
    cleared = reset_database(session)
    if not reseed:
        return {"cleared": cleared, "reseeded": False}
    if (requests_count is None) != (total_resources is None):
        raise HTTPException(
            status_code=400,
            detail="requests_count and total_resources must be used together.",
        )

    seed = build_seed(requests_count=requests_count, total_resources=total_resources)
    seeded = seed_database(seed, clear_existing=False)
    return {"cleared": cleared, "reseeded": True, "seed": seeded}


@app.post("/tick/scheduler")
def tick_scheduler(session: Annotated[Session, Depends(get_session)]) -> dict[str, int]:
    return run_request_scheduler(session)


@app.post("/tick/dispatcher")
def tick_dispatcher(session: Annotated[Session, Depends(get_session)]) -> dict[str, int]:
    return run_operation_dispatcher(session)


@app.post("/tick/finalizer")
def tick_finalizer(session: Annotated[Session, Depends(get_session)]) -> dict[str, int]:
    return run_request_finalizer(session)


@app.post("/tick/janitor")
def tick_janitor(session: Annotated[Session, Depends(get_session)]) -> dict[str, int]:
    return run_queue_janitor(session)


@app.post("/actions/scheduler", tags=["actions"])
def action_scheduler(session: Annotated[Session, Depends(get_session)]) -> dict[str, int]:
    return run_request_scheduler(session)


@app.post("/actions/dispatcher", tags=["actions"])
def action_dispatcher(session: Annotated[Session, Depends(get_session)]) -> dict[str, int]:
    return run_operation_dispatcher(session)


@app.post("/actions/finalizer", tags=["actions"])
def action_finalizer(session: Annotated[Session, Depends(get_session)]) -> dict[str, int]:
    return run_request_finalizer(session)


@app.post("/actions/janitor", tags=["actions"])
def action_janitor(session: Annotated[Session, Depends(get_session)]) -> dict[str, int]:
    return run_queue_janitor(session)


@app.post("/actions/queue/cleanup-terminal", tags=["actions"])
def action_cleanup_terminal_queue(
    session: Annotated[Session, Depends(get_session)],
    older_than_seconds: Annotated[int | None, Query(ge=0)] = None,
    force: Annotated[bool, Query()] = False,
    include_failed: Annotated[bool, Query()] = False,
) -> dict:
    return cleanup_terminal_queue(
        session,
        older_than_seconds=older_than_seconds,
        force=force,
        include_failed=include_failed,
    )
