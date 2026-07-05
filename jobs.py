import logging
from datetime import UTC, datetime, timedelta

from sqlalchemy import delete, func, or_, select, update
from sqlalchemy.orm import Session

from celery_app import celery_app
from config import settings
from db import SessionLocal, init_db
from models import (
    APPROVAL_APPROVED,
    QUEUE_CANCELLED,
    QUEUE_COMPLETED,
    QUEUE_FAILED,
    QUEUE_PENDING,
    QUEUE_QUEUED,
    QUEUE_RUNNING,
    QUEUE_SKIPPED,
    QUEUE_TERMINAL_STATUSES,
    REQUEST_COMPLETED_FULLY,
    REQUEST_COMPLETED_PARTIALLY,
    REQUEST_CANCELLED,
    REQUEST_FAILED,
    REQUEST_RUNNING,
    REQUEST_SCHEDULED,
    CapacityAdjustmentRequest,
    ResourceOperationExecution,
    ResourceOperationQueue,
)


logger = logging.getLogger(__name__)


def utcnow() -> datetime:
    return datetime.now(UTC)


def reset_database(session: Session) -> dict[str, int]:
    executions = session.execute(delete(ResourceOperationExecution)).rowcount or 0
    queue_items = session.execute(delete(ResourceOperationQueue)).rowcount or 0
    requests = session.execute(delete(CapacityAdjustmentRequest)).rowcount or 0
    session.commit()
    logger.warning(
        "[RESET] DATABASE_CLEARED requests=%s queue_items=%s executions=%s",
        requests,
        queue_items,
        executions,
    )
    return {"requests": requests, "queue_items": queue_items, "executions": executions}


def _queue_rows_from_request(request: CapacityAdjustmentRequest) -> list[ResourceOperationQueue]:
    payload = request.source_payload or {}
    rows: list[ResourceOperationQueue] = []
    for resource in payload.get("resources", []):
        rows.append(
            ResourceOperationQueue(
                request_id=request.id,
                resource_name=resource["resource_name"],
                resource_ref=resource.get("resource_ref"),
                provider_endpoint=resource["provider_endpoint"],
                target_capacity_units=int(resource["target_capacity_units"]),
                target_memory_units=int(resource["target_memory_units"]),
                target_state=resource.get("target_state", "ACTIVE"),
                operation=resource.get("operation", "Mixed"),
                status=QUEUE_PENDING,
                max_attempts=int(resource.get("max_attempts", settings.max_attempts)),
            )
        )
    return rows


def run_request_scheduler(session: Session) -> dict[str, int]:
    now = utcnow()

    query = (
        select(CapacityAdjustmentRequest)
        .where(
            CapacityAdjustmentRequest.status == REQUEST_SCHEDULED,
            CapacityAdjustmentRequest.approval_status == APPROVAL_APPROVED,
            CapacityAdjustmentRequest.scheduled_at.is_not(None),
            CapacityAdjustmentRequest.scheduled_at <= now,
        )
        .order_by(CapacityAdjustmentRequest.scheduled_at, CapacityAdjustmentRequest.id)
    )

    candidates = list(session.scalars(query))
    if settings.max_concurrent_requests is not None:
        running_count = session.scalar(
            select(func.count()).select_from(CapacityAdjustmentRequest).where(
                CapacityAdjustmentRequest.status == REQUEST_RUNNING
            )
        )
        slots = max(settings.max_concurrent_requests - int(running_count or 0), 0)
        candidates = candidates[:slots]
        logger.info(
            "[SCHEDULER] CAPACITY max_concurrent_requests=%s running=%s slots=%s candidates=%s",
            settings.max_concurrent_requests,
            running_count,
            slots,
            len(candidates),
        )

    promoted = 0
    queued_rows = 0
    for request in candidates:
        result = session.execute(
            update(CapacityAdjustmentRequest)
            .where(CapacityAdjustmentRequest.id == request.id, CapacityAdjustmentRequest.status == REQUEST_SCHEDULED)
            .values(status=REQUEST_RUNNING, started_at=now, updated_at=now)
        )
        if result.rowcount != 1:
            continue

        rows = _queue_rows_from_request(request)
        session.add_all(rows)
        promoted += 1
        queued_rows += len(rows)
        logger.warning(
            "[SCHEDULER] REQUEST_PICKED request_id=%s external_id=%s scheduled_at=%s queue_rows=%s",
            request.id,
            request.external_id,
            request.scheduled_at,
            len(rows),
        )

    session.commit()
    logger.warning("[SCHEDULER] DONE promoted=%s queue_rows_created=%s", promoted, queued_rows)
    return {"promoted": promoted, "queue_rows_created": queued_rows}


def run_operation_dispatcher(session: Session) -> dict[str, int]:
    now = utcnow()
    capacity = None
    if settings.max_in_flight is not None:
        in_flight = session.scalar(
            select(func.count()).select_from(ResourceOperationQueue).where(
                ResourceOperationQueue.status.in_([QUEUE_QUEUED, QUEUE_RUNNING])
            )
        )
        capacity = max(settings.max_in_flight - int(in_flight or 0), 0)
        if capacity == 0:
            logger.info(
                "[DISPATCHER] NO_CAPACITY max_in_flight=%s in_flight=%s",
                settings.max_in_flight,
                in_flight,
            )
            return {"dispatched": 0, "capacity": 0}

    query = (
        select(ResourceOperationQueue)
        .where(
            ResourceOperationQueue.status == QUEUE_PENDING,
            or_(
                ResourceOperationQueue.retry_after.is_(None),
                ResourceOperationQueue.retry_after <= now,
            ),
        )
        .order_by(ResourceOperationQueue.request_id, ResourceOperationQueue.id)
    )
    if capacity is not None:
        query = query.limit(capacity)

    dispatched = 0
    publish_failed = 0
    for item in list(session.scalars(query)):
        item_id = item.id
        result = session.execute(
            update(ResourceOperationQueue)
            .where(ResourceOperationQueue.id == item_id, ResourceOperationQueue.status == QUEUE_PENDING)
            .values(status=QUEUE_QUEUED, queued_at=now, last_error=None, updated_at=now)
        )
        if result.rowcount != 1:
            continue
        session.commit()

        try:
            celery_app.send_task("tasks.execute_resource_operation", args=[item_id])
            dispatched += 1
            logger.warning(
                "[DISPATCHER] OPERATION_QUEUED queue_id=%s request_id=%s resource_name=%s",
                item_id,
                item.request_id,
                item.resource_name,
            )
        except Exception as exc:  # pragma: no cover - depends on broker availability.
            logger.exception("Failed to publish queue item %s", item_id)
            session.execute(
                update(ResourceOperationQueue)
                .where(ResourceOperationQueue.id == item_id, ResourceOperationQueue.status == QUEUE_QUEUED)
                .values(status=QUEUE_PENDING, queued_at=None, last_error=str(exc), updated_at=utcnow())
            )
            session.commit()
            publish_failed += 1

    logger.warning("[DISPATCHER] DONE dispatched=%s publish_failed=%s", dispatched, publish_failed)
    return {"dispatched": dispatched, "publish_failed": publish_failed}


def run_request_finalizer(session: Session) -> dict[str, int]:
    now = utcnow()
    finalized = 0
    for request in list(
        session.scalars(
            select(CapacityAdjustmentRequest)
            .where(CapacityAdjustmentRequest.status == REQUEST_RUNNING)
            .order_by(CapacityAdjustmentRequest.id)
        )
    ):
        counts = dict(
            session.execute(
                select(ResourceOperationQueue.status, func.count())
                .where(ResourceOperationQueue.request_id == request.id)
                .group_by(ResourceOperationQueue.status)
            ).all()
        )
        total = sum(counts.values())
        terminal_total = sum(counts.get(status, 0) for status in QUEUE_TERMINAL_STATUSES)
        if total == 0 or terminal_total != total:
            continue

        completed = counts.get(QUEUE_COMPLETED, 0) + counts.get(QUEUE_SKIPPED, 0)
        failed = counts.get(QUEUE_FAILED, 0)
        cancelled = counts.get(QUEUE_CANCELLED, 0)
        skipped = counts.get(QUEUE_SKIPPED, 0)
        if cancelled == total:
            final_status = REQUEST_CANCELLED
        elif failed == 0:
            final_status = REQUEST_COMPLETED_FULLY
        elif completed == 0:
            final_status = REQUEST_FAILED
        else:
            final_status = REQUEST_COMPLETED_PARTIALLY

        result = session.execute(
            update(CapacityAdjustmentRequest)
            .where(CapacityAdjustmentRequest.id == request.id, CapacityAdjustmentRequest.status == REQUEST_RUNNING)
            .values(
                status=final_status,
                completed_count=completed,
                failed_count=failed,
                skipped_count=skipped,
                completed_at=now,
                updated_at=now,
            )
        )
        finalized += int(result.rowcount == 1)
        if result.rowcount == 1:
            logger.warning(
                "[FINALIZER] REQUEST_DONE request_id=%s external_id=%s final_status=%s completed=%s failed=%s skipped=%s",
                request.id,
                request.external_id,
                final_status,
                completed,
                failed,
                skipped,
            )

    session.commit()
    logger.warning("[FINALIZER] DONE finalized=%s", finalized)
    return {"finalized": finalized}


def run_queue_janitor(session: Session) -> dict[str, int]:
    now = utcnow()
    running_deadline = now - timedelta(seconds=settings.lease_timeout_running_seconds)
    queued_deadline = now - timedelta(seconds=settings.lease_timeout_queued_seconds)
    retention_deadline = now - timedelta(seconds=settings.queue_retention_completed_seconds)

    stale_running_ids = list(
        session.scalars(
            select(ResourceOperationQueue.id).where(
                ResourceOperationQueue.status == QUEUE_RUNNING,
                ResourceOperationQueue.claimed_at < running_deadline,
            )
        )
    )
    stale_queued_ids = list(
        session.scalars(
            select(ResourceOperationQueue.id).where(
                ResourceOperationQueue.status == QUEUE_QUEUED,
                ResourceOperationQueue.queued_at < queued_deadline,
            )
        )
    )

    reset_running = session.execute(
        update(ResourceOperationQueue)
        .where(
            ResourceOperationQueue.status == QUEUE_RUNNING,
            ResourceOperationQueue.claimed_at < running_deadline,
        )
        .values(
            status=QUEUE_PENDING,
            attempts=ResourceOperationQueue.attempts + 1,
            retry_after=None,
            last_error="Running lease expired; returned to Pending by janitor",
            claimed_at=None,
            worker_id=None,
            updated_at=now,
        )
    ).rowcount or 0
    for queue_id in stale_running_ids:
        logger.warning(
            "[JANITOR] OPERATION_RESET_PENDING reason=running_timeout queue_id=%s timeout_seconds=%s",
            queue_id,
            settings.lease_timeout_running_seconds,
        )

    reset_queued = session.execute(
        update(ResourceOperationQueue)
        .where(
            ResourceOperationQueue.status == QUEUE_QUEUED,
            ResourceOperationQueue.queued_at < queued_deadline,
        )
        .values(
            status=QUEUE_PENDING,
            queued_at=None,
            last_error="Queued lease expired; returned to Pending by janitor",
            updated_at=now,
        )
    ).rowcount or 0
    for queue_id in stale_queued_ids:
        logger.warning(
            "[JANITOR] OPERATION_RESET_PENDING reason=queued_timeout queue_id=%s timeout_seconds=%s",
            queue_id,
            settings.lease_timeout_queued_seconds,
        )

    cleaned = session.execute(
        delete(ResourceOperationQueue).where(
            ResourceOperationQueue.status.in_([QUEUE_COMPLETED, QUEUE_SKIPPED, QUEUE_CANCELLED]),
            ResourceOperationQueue.completed_at < retention_deadline,
        )
    ).rowcount or 0
    if cleaned:
        logger.warning(
            "[JANITOR] QUEUE_CLEANED cleaned=%s retention_seconds=%s",
            cleaned,
            settings.queue_retention_completed_seconds,
        )

    warned = session.scalar(
        select(func.count()).select_from(CapacityAdjustmentRequest).where(
            CapacityAdjustmentRequest.status == REQUEST_RUNNING,
            CapacityAdjustmentRequest.started_at < now - timedelta(seconds=settings.request_warn_after_seconds),
        )
    )
    session.commit()
    logger.warning(
        "[JANITOR] DONE reset_running=%s reset_queued=%s cleaned=%s running_warn_count=%s",
        reset_running,
        reset_queued,
        cleaned,
        int(warned or 0),
    )
    return {
        "reset_running": reset_running,
        "reset_queued": reset_queued,
        "cleaned": cleaned,
        "running_warn_count": int(warned or 0),
    }


def cleanup_terminal_queue(
    session: Session,
    older_than_seconds: int | None = None,
    force: bool = False,
    include_failed: bool = False,
) -> dict[str, int | bool | list[str]]:
    now = utcnow()
    statuses = [QUEUE_COMPLETED, QUEUE_SKIPPED, QUEUE_CANCELLED]
    if include_failed:
        statuses.append(QUEUE_FAILED)

    query = delete(ResourceOperationQueue).where(ResourceOperationQueue.status.in_(statuses))
    if not force:
        retention_seconds = (
            older_than_seconds
            if older_than_seconds is not None
            else settings.queue_retention_completed_seconds
        )
        query = query.where(ResourceOperationQueue.completed_at < now - timedelta(seconds=retention_seconds))
    else:
        retention_seconds = 0

    cleaned = session.execute(query).rowcount or 0
    session.commit()
    logger.warning(
        "[JANITOR] QUEUE_TERMINAL_CLEANUP cleaned=%s force=%s older_than_seconds=%s statuses=%s",
        cleaned,
        force,
        retention_seconds,
        ",".join(statuses),
    )
    return {
        "cleaned": cleaned,
        "force": force,
        "older_than_seconds": retention_seconds,
        "statuses": statuses,
    }


@celery_app.task(name="jobs.request_scheduler")
def request_scheduler_task() -> dict[str, int]:
    init_db()
    with SessionLocal() as session:
        return run_request_scheduler(session)


@celery_app.task(name="jobs.operation_dispatcher")
def operation_dispatcher_task() -> dict[str, int]:
    init_db()
    with SessionLocal() as session:
        return run_operation_dispatcher(session)


@celery_app.task(name="jobs.request_finalizer")
def request_finalizer_task() -> dict[str, int]:
    init_db()
    with SessionLocal() as session:
        return run_request_finalizer(session)


@celery_app.task(name="jobs.queue_janitor")
def queue_janitor_task() -> dict[str, int]:
    init_db()
    with SessionLocal() as session:
        return run_queue_janitor(session)
