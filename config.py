import os
from dataclasses import dataclass

from dotenv import load_dotenv


load_dotenv()


def _int_env(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    return int(value)


def _float_env(name: str, default: float) -> float:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    return float(value)


def _optional_int_env(name: str) -> int | None:
    value = os.getenv(name)
    if value is None or value == "":
        return None
    return int(value)


def _int_list_env(name: str, default: list[int]) -> list[int]:
    value = os.getenv(name)
    if value is None or value.strip() == "":
        return default
    return [int(item.strip()) for item in value.split(",") if item.strip()]


@dataclass(frozen=True)
class Settings:
    database_url: str = os.getenv(
        "DATABASE_URL",
        "postgresql+psycopg2://orchestrator:orchestrator@localhost:5432/orchestrator",
    )
    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    celery_broker_url: str = os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/0")
    celery_result_backend: str = os.getenv("CELERY_RESULT_BACKEND", "redis://localhost:6379/1")

    scheduler_interval_seconds: int = _int_env("SCHEDULER_INTERVAL_SECONDS", 60)
    dispatch_interval_seconds: int = _int_env("DISPATCH_INTERVAL_SECONDS", 30)
    finalizer_interval_seconds: int = _int_env("FINALIZER_INTERVAL_SECONDS", 300)
    janitor_interval_seconds: int = _int_env("JANITOR_INTERVAL_SECONDS", 300)

    lease_timeout_running_seconds: int = _int_env("LEASE_TIMEOUT_RUNNING_SECONDS", 2700)
    lease_timeout_queued_seconds: int = _int_env("LEASE_TIMEOUT_QUEUED_SECONDS", 300)
    request_warn_after_seconds: int = _int_env("REQUEST_WARN_AFTER_SECONDS", 21600)
    queue_retention_completed_seconds: int = _int_env(
        "QUEUE_RETENTION_COMPLETED_SECONDS",
        _int_env("QUEUE_RETENTION_COMPLETED_DAYS", 30 * 24 * 60 * 60),
    )

    max_attempts: int = _int_env("MAX_ATTEMPTS", 3)
    retry_backoff_seconds: list[int] = None
    max_concurrent_requests: int | None = _optional_int_env("MAX_CONCURRENT_REQUESTS")
    max_in_flight: int | None = _optional_int_env("MAX_IN_FLIGHT")

    operation_min_seconds: int = _int_env("OPERATION_MIN_SECONDS", 5)
    operation_max_seconds: int = _int_env("OPERATION_MAX_SECONDS", 10)
    operation_long_seconds: int = _int_env("OPERATION_LONG_SECONDS", 60)
    operation_long_probability: float = _float_env("OPERATION_LONG_PROBABILITY", 0.15)
    operation_failure_probability: float = _float_env("OPERATION_FAILURE_PROBABILITY", 0.10)

    worker_prefetch_multiplier: int = _int_env("WORKER_PREFETCH_MULTIPLIER", 1)

    def __post_init__(self) -> None:
        if self.retry_backoff_seconds is None:
            object.__setattr__(
                self,
                "retry_backoff_seconds",
                _int_list_env("RETRY_BACKOFF_SECONDS", [60, 300, 900]),
            )


settings = Settings()
