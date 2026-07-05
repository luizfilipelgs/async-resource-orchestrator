"""Fake resource provider used for the demo.

Simulates a provider operation with a randomized duration and a configurable
failure probability. All behaviour is driven by ``Settings`` (a configurable,
fictional policy), so no real external system is contacted. Swap this for a
real ``ResourceProvider`` implementation to integrate an actual provider.
"""

import random
import time

from config import Settings, settings as default_settings
from models import (
    QUEUE_COMPLETED,
    QUEUE_FAILED,
    QUEUE_PENDING,
    QUEUE_SKIPPED,
    ResourceOperationQueue,
)
from providers.base import OperationResult

TRANSIENT_ERRORS = ("PROVIDER_5XX", "CONNECTION_RESET", "SESSION_EXPIRED", "NETWORK_TIMEOUT")
TERMINAL_ERRORS = ("INSUFFICIENT_CAPACITY", "RESOURCE_NOT_FOUND", "PERMISSION_DENIED")


class FakeResourceProvider:
    """Simulated provider: sleeps for a randomized duration then reports an outcome."""

    def __init__(self, config: Settings | None = None) -> None:
        self._settings = config or default_settings

    def _operation_duration(self) -> int:
        if random.random() < self._settings.operation_long_probability:
            return self._settings.operation_long_seconds
        return random.randint(self._settings.operation_min_seconds, self._settings.operation_max_seconds)

    def _decide_outcome(self, item: ResourceOperationQueue) -> tuple[str, str | None, str | None]:
        if item.target_capacity_units <= 0 or item.target_memory_units <= 0:
            return QUEUE_FAILED, "VALIDATION_ERROR", "target_capacity_units and target_memory_units must be positive"
        if item.operation == "Noop":
            return QUEUE_SKIPPED, None, None
        if random.random() >= self._settings.operation_failure_probability:
            return QUEUE_COMPLETED, None, None

        error = random.choice((*TRANSIENT_ERRORS, *TERMINAL_ERRORS))
        if error in TRANSIENT_ERRORS:
            return QUEUE_PENDING, error, f"Transient simulated error: {error}"
        return QUEUE_FAILED, error, f"Terminal simulated error: {error}"

    def apply(self, item: ResourceOperationQueue) -> OperationResult:
        duration = self._operation_duration()
        time.sleep(duration)
        status, error_category, error_message = self._decide_outcome(item)
        return OperationResult(
            status=status,
            error_category=error_category,
            error_message=error_message,
            duration_seconds=duration,
        )
