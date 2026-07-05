"""Port for the external resource provider.

This is the single integration boundary of the orchestrator. The domain and
worker code depend only on this Protocol, never on a concrete provider. To wire
a real infrastructure provider, implement ``ResourceProvider`` and inject it in
``tasks.py`` in place of ``FakeResourceProvider``.
"""

from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from models import ResourceOperationQueue


@dataclass(frozen=True)
class OperationResult:
    """Outcome of applying a single capacity operation.

    ``status`` is one of the ``QUEUE_*`` status constants (``models.py``).
    ``error_category``/``error_message`` are populated only on transient or
    terminal failures; both are ``None`` on success or skip.
    """

    status: str
    error_category: str | None = None
    error_message: str | None = None
    duration_seconds: int = 0


@runtime_checkable
class ResourceProvider(Protocol):
    """Applies a capacity operation to a single resource.

    Implementations may block for the duration of the operation; the worker
    calls ``apply`` synchronously within its task. The returned duration is
    recorded on the execution log for observability.
    """

    def apply(self, item: ResourceOperationQueue) -> OperationResult: ...
