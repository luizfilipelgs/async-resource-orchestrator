import random
import socket
import logging
from datetime import UTC, datetime, timedelta

from sqlalchemy import select, update

from celery_app import celery_app
from config import settings
from db import SessionLocal, init_db
from models import (
    QUEUE_FAILED,
    QUEUE_PENDING,
    QUEUE_QUEUED,
    QUEUE_RUNNING,
    ResourceOperationExecution,
    ResourceOperationQueue,
)
from providers import FakeResourceProvider

logger = logging.getLogger(__name__)

# The provider is the single external integration boundary (a Port). Swap this
# for a real ``ResourceProvider`` implementation to integrate an actual provider.
provider = FakeResourceProvider(settings)


def utcnow() -> datetime:
    return datetime.now(UTC)


def _worker_id() -> str:
    return f"{socket.gethostname()}:{random.randint(1000, 9999)}"


def _backoff_seconds(attempts: int) -> int:
    backoff = settings.retry_backoff_seconds
    return backoff[min(max(attempts - 1, 0), len(backoff) - 1)]


@celery_app.task(name="tasks.execute_resource_operation")
def execute_resource_operation(queue_id: int) -> dict[str, str | int]:
    init_db()
    worker_id = _worker_id()
    started_at = utcnow()

    with SessionLocal() as session:
        claim = session.execute(
            update(ResourceOperationQueue)
            .where(ResourceOperationQueue.id == queue_id, ResourceOperationQueue.status == QUEUE_QUEUED)
            .values(status=QUEUE_RUNNING, worker_id=worker_id, claimed_at=started_at, updated_at=started_at)
        )
        session.commit()
        if claim.rowcount != 1:
            logger.info("[WORKER] CLAIM_LOST queue_id=%s worker_id=%s", queue_id, worker_id)
            return {"queue_id": queue_id, "status": "claim_lost"}

        item = session.scalar(select(ResourceOperationQueue).where(ResourceOperationQueue.id == queue_id))
        if item is None:
            return {"queue_id": queue_id, "status": "missing"}

        logger.warning(
            "[WORKER] OPERATION_CLAIMED queue_id=%s request_id=%s resource_name=%s worker_id=%s",
            queue_id,
            item.request_id,
            item.resource_name,
            worker_id,
        )

        result = provider.apply(item)
        duration = result.duration_seconds
        target_status = result.status
        error_category = result.error_category
        error_message = result.error_message
        completed_at = utcnow()

        if target_status == QUEUE_PENDING:
            next_attempt = item.attempts + 1
            if next_attempt >= item.max_attempts:
                target_status = QUEUE_FAILED
                error_message = f"Max attempts reached after transient error: {error_category}"
                retry_after = None
                completed_value = completed_at
            else:
                retry_after = completed_at + timedelta(seconds=_backoff_seconds(next_attempt))
                completed_value = None

            close = session.execute(
                update(ResourceOperationQueue)
                .where(
                    ResourceOperationQueue.id == queue_id,
                    ResourceOperationQueue.status == QUEUE_RUNNING,
                    ResourceOperationQueue.worker_id == worker_id,
                )
                .values(
                    status=target_status,
                    attempts=next_attempt,
                    retry_after=retry_after,
                    last_error=error_message,
                    claimed_at=None,
                    worker_id=None,
                    completed_at=completed_value,
                    updated_at=completed_at,
                )
            )
            session.commit()
            if close.rowcount != 1:
                logger.warning(
                    "[WORKER] CLOSE_LOST queue_id=%s worker_id=%s target_status=%s",
                    queue_id,
                    worker_id,
                    target_status,
                )
                return {"queue_id": queue_id, "status": "close_lost"}
            if target_status == QUEUE_PENDING:
                logger.warning(
                    "[WORKER] OPERATION_RETRY_PENDING queue_id=%s worker_id=%s attempts=%s retry_after=%s error=%s",
                    queue_id,
                    worker_id,
                    next_attempt,
                    retry_after,
                    error_category,
                )
                return {"queue_id": queue_id, "status": QUEUE_PENDING}

        else:
            close = session.execute(
                update(ResourceOperationQueue)
                .where(
                    ResourceOperationQueue.id == queue_id,
                    ResourceOperationQueue.status == QUEUE_RUNNING,
                    ResourceOperationQueue.worker_id == worker_id,
                )
                .values(
                    status=target_status,
                    attempts=ResourceOperationQueue.attempts + 1,
                    last_error=error_message,
                    completed_at=completed_at,
                    updated_at=completed_at,
                )
            )
            session.commit()
            if close.rowcount != 1:
                logger.warning(
                    "[WORKER] CLOSE_LOST queue_id=%s worker_id=%s target_status=%s",
                    queue_id,
                    worker_id,
                    target_status,
                )
                return {"queue_id": queue_id, "status": "close_lost"}

        final_item = session.scalar(select(ResourceOperationQueue).where(ResourceOperationQueue.id == queue_id))
        if final_item is None:
            return {"queue_id": queue_id, "status": "missing_after_close"}

        session.add(
            ResourceOperationExecution(
                request_id=final_item.request_id,
                queue_id=final_item.id,
                resource_name=final_item.resource_name,
                status=final_item.status,
                attempts=final_item.attempts,
                worker_id=worker_id,
                duration_seconds=duration,
                error_category=error_category,
                error_message=error_message,
                started_at=started_at,
                completed_at=completed_at,
            )
        )
        session.commit()
        logger.warning(
            "[WORKER] OPERATION_DONE queue_id=%s request_id=%s resource_name=%s status=%s worker_id=%s duration_seconds=%s error=%s",
            final_item.id,
            final_item.request_id,
            final_item.resource_name,
            final_item.status,
            worker_id,
            duration,
            error_category,
        )
        return {"queue_id": queue_id, "status": final_item.status}
