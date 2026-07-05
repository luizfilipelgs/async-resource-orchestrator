from celery import Celery

from config import settings


celery_app = Celery(
    "resource_orchestrator",
    broker=settings.celery_broker_url,
    backend=settings.celery_result_backend,
    include=["jobs", "tasks"],
)

celery_app.conf.update(
    timezone="UTC",
    enable_utc=True,
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=settings.worker_prefetch_multiplier,
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    beat_schedule={
        "request-scheduler": {
            "task": "jobs.request_scheduler",
            "schedule": settings.scheduler_interval_seconds,
        },
        "operation-dispatcher": {
            "task": "jobs.operation_dispatcher",
            "schedule": settings.dispatch_interval_seconds,
        },
        "request-finalizer": {
            "task": "jobs.request_finalizer",
            "schedule": settings.finalizer_interval_seconds,
        },
        "queue-janitor": {
            "task": "jobs.queue_janitor",
            "schedule": settings.janitor_interval_seconds,
        },
    },
)

# Celery CLI discovers either "app" or "celery" inside the module passed to -A.
app = celery_app
