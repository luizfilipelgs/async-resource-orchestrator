from datetime import datetime

from sqlalchemy import JSON, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint, func, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from db import Base


REQUEST_SCHEDULED = "Scheduled"
REQUEST_RUNNING = "Running"
REQUEST_COMPLETED_FULLY = "Completed Fully"
REQUEST_COMPLETED_PARTIALLY = "Completed Partially"
REQUEST_FAILED = "Failed"
REQUEST_CANCELLED = "Cancelled"

APPROVAL_APPROVED = "APPROVED"

QUEUE_PENDING = "Pending"
QUEUE_QUEUED = "Queued"
QUEUE_RUNNING = "Running"
QUEUE_COMPLETED = "Completed"
QUEUE_FAILED = "Failed"
QUEUE_CANCELLED = "Cancelled"
QUEUE_SKIPPED = "Skipped"
QUEUE_TERMINAL_STATUSES = (QUEUE_COMPLETED, QUEUE_FAILED, QUEUE_CANCELLED, QUEUE_SKIPPED)


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class CapacityAdjustmentRequest(TimestampMixin, Base):
    __tablename__ = "orch_adjustment_request"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    external_id: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    status: Mapped[str] = mapped_column(String(40), nullable=False, default=REQUEST_SCHEDULED)
    approval_status: Mapped[str] = mapped_column(String(40), nullable=False, default=APPROVAL_APPROVED)
    scheduled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    summary: Mapped[str | None] = mapped_column(Text)
    source_payload: Mapped[dict | None] = mapped_column(JSON)
    total_resources: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    completed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    queue_items: Mapped[list["ResourceOperationQueue"]] = relationship(
        back_populates="request", cascade="all, delete-orphan"
    )


class ResourceOperationQueue(TimestampMixin, Base):
    __tablename__ = "orch_operation_queue"
    __table_args__ = (
        UniqueConstraint("request_id", "resource_name", name="uq_operation_queue_request_resource"),
        Index(
            "ix_operation_queue_pending_retry",
            "status",
            "retry_after",
            postgresql_where=text("status = 'Pending'"),
        ),
        Index(
            "ix_operation_queue_queued_at",
            "status",
            "queued_at",
            postgresql_where=text("status = 'Queued'"),
        ),
        Index(
            "ix_operation_queue_running_claimed_at",
            "status",
            "claimed_at",
            postgresql_where=text("status = 'Running'"),
        ),
        Index("ix_operation_queue_request_status", "request_id", "status"),
        Index(
            "ix_operation_queue_provider_in_flight",
            "provider_endpoint",
            "status",
            postgresql_where=text("status IN ('Queued', 'Running')"),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    request_id: Mapped[int] = mapped_column(
        ForeignKey("orch_adjustment_request.id", ondelete="CASCADE"), nullable=False
    )
    resource_name: Mapped[str] = mapped_column(String(200), nullable=False)
    resource_ref: Mapped[str | None] = mapped_column(String(100))
    provider_endpoint: Mapped[str] = mapped_column(String(500), nullable=False)
    target_capacity_units: Mapped[int] = mapped_column(Integer, nullable=False)
    target_memory_units: Mapped[int] = mapped_column(Integer, nullable=False)
    target_state: Mapped[str] = mapped_column(String(20), nullable=False, default="ACTIVE")
    operation: Mapped[str] = mapped_column(String(20), nullable=False, default="Mixed")
    status: Mapped[str] = mapped_column(String(20), nullable=False, default=QUEUE_PENDING)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=3)
    retry_after: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(Text)
    queued_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    worker_id: Mapped[str | None] = mapped_column(String(200))

    request: Mapped[CapacityAdjustmentRequest] = relationship(back_populates="queue_items")
    executions: Mapped[list["ResourceOperationExecution"]] = relationship(back_populates="queue_item")


class ResourceOperationExecution(TimestampMixin, Base):
    __tablename__ = "orch_operation_execution"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    request_id: Mapped[int] = mapped_column(
        ForeignKey("orch_adjustment_request.id", ondelete="CASCADE"), nullable=False
    )
    queue_id: Mapped[int] = mapped_column(
        ForeignKey("orch_operation_queue.id", ondelete="CASCADE"), nullable=False
    )
    resource_name: Mapped[str] = mapped_column(String(200), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False)
    worker_id: Mapped[str] = mapped_column(String(200), nullable=False)
    duration_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_category: Mapped[str | None] = mapped_column(String(100))
    error_message: Mapped[str | None] = mapped_column(Text)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    queue_item: Mapped[ResourceOperationQueue] = relationship(back_populates="executions")
