import argparse
import json
import random
from datetime import UTC, datetime

from sqlalchemy import delete, select

from db import SessionLocal, init_db
from models import (
    APPROVAL_APPROVED,
    REQUEST_SCHEDULED,
    CapacityAdjustmentRequest,
    ResourceOperationExecution,
    ResourceOperationQueue,
)


CAPACITY_CHOICES = [2, 4, 8, 16, 32]
DEFAULT_RESOURCE_COUNTS = [20, 20, 20, 10, 10, 10, 5, 5, 5, 5]
OPERATIONS = ["Scale_Up", "Scale_Down", "Mixed"]
PROVIDER_ENDPOINTS = [
    "https://provider-a.example.internal",
    "https://provider-b.example.internal",
    "https://provider-c.example.internal",
]


def _random_target(current: int) -> int:
    choices = [value for value in CAPACITY_CHOICES if value != current]
    return random.choice(choices)


def _build_resource(request_index: int, resource_index: int) -> dict:
    current_capacity = random.choice(CAPACITY_CHOICES)
    current_memory_units = random.choice(CAPACITY_CHOICES)
    target_capacity = _random_target(current_capacity)
    target_memory_units = _random_target(current_memory_units)

    return {
        "resource_name": f"res-r{request_index:02d}-op{resource_index:03d}",
        "resource_ref": f"res-{request_index}{resource_index:04d}",
        "provider_endpoint": random.choice(PROVIDER_ENDPOINTS),
        "current_capacity_units": current_capacity,
        "current_memory_units": current_memory_units * 1024,
        "target_capacity_units": target_capacity,
        "target_memory_units": target_memory_units * 1024,
        "target_state": "ACTIVE",
        "operation": random.choice(OPERATIONS),
    }


def _uniform_resource_counts(requests_count: int, total_resources: int) -> list[int]:
    if requests_count <= 0:
        raise ValueError("requests_count must be greater than zero")
    if total_resources < requests_count:
        raise ValueError("total_resources must be greater than or equal to requests_count")

    base_per_request = total_resources // requests_count
    remainder = total_resources % requests_count
    return [
        base_per_request + (1 if request_index <= remainder else 0)
        for request_index in range(1, requests_count + 1)
    ]


def build_seed(requests_count: int | None = None, total_resources: int | None = None) -> dict:
    resource_counts = (
        _uniform_resource_counts(requests_count, total_resources)
        if requests_count is not None and total_resources is not None
        else DEFAULT_RESOURCE_COUNTS
    )
    generated_at = datetime.now(UTC).isoformat()

    requests = []
    resource_number = 1
    for request_index, resource_count in enumerate(resource_counts, start=1):
        resources = []
        for _ in range(resource_count):
            resources.append(_build_resource(request_index, resource_number))
            resource_number += 1

        requests.append(
            {
                "external_id": f"REQ-SEED-{request_index:03d}",
                "summary": f"Synthetic batch {request_index} with {resource_count} resources",
                "approval_status": "APPROVED",
                "resources": resources,
            }
        )

    return {
        "generated_at": generated_at,
        "requests_count": len(resource_counts),
        "total_resources": sum(resource_counts),
        "resource_counts": resource_counts,
        "requests": requests,
    }


def _clear_database() -> dict[str, int]:
    with SessionLocal() as session:
        executions = session.execute(delete(ResourceOperationExecution)).rowcount or 0
        queue_items = session.execute(delete(ResourceOperationQueue)).rowcount or 0
        requests = session.execute(delete(CapacityAdjustmentRequest)).rowcount or 0
        session.commit()
        return {"requests": requests, "queue_items": queue_items, "executions": executions}


def seed_database(seed: dict, clear_existing: bool) -> dict[str, int | dict[str, int]]:
    init_db()
    cleared = _clear_database() if clear_existing else {"requests": 0, "queue_items": 0, "executions": 0}

    inserted = 0
    updated = 0
    skipped = 0
    with SessionLocal() as session:
        for payload in seed["requests"]:
            external_id = payload["external_id"]
            existing = session.scalar(
                select(CapacityAdjustmentRequest).where(CapacityAdjustmentRequest.external_id == external_id)
            )
            if existing:
                if existing.status != REQUEST_SCHEDULED:
                    skipped += 1
                    continue
                existing.summary = payload["summary"]
                existing.approval_status = payload.get("approval_status", APPROVAL_APPROVED)
                existing.scheduled_at = None
                existing.source_payload = payload
                existing.total_resources = len(payload["resources"])
                updated += 1
                print(
                    "[SEED] REQUEST_SCHEDULED "
                    f"action=updated request_id={existing.id} external_id={external_id} "
                    f"resources={len(payload['resources'])}"
                )
                continue

            request = CapacityAdjustmentRequest(
                external_id=external_id,
                status=REQUEST_SCHEDULED,
                approval_status=payload.get("approval_status", APPROVAL_APPROVED),
                scheduled_at=None,
                summary=payload["summary"],
                source_payload=payload,
                total_resources=len(payload["resources"]),
            )
            session.add(request)
            session.flush()
            inserted += 1
            print(
                "[SEED] REQUEST_SCHEDULED "
                f"action=inserted request_id={request.id} external_id={external_id} "
                f"resources={len(payload['resources'])}"
            )

        session.commit()

    return {"inserted": inserted, "updated": updated, "skipped": skipped, "cleared": cleared}


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed dynamic capacity-adjustment requests directly into the database.")
    parser.add_argument(
        "--requests",
        type=int,
        default=None,
        help="Optional number of requests for uniform custom generation.",
    )
    parser.add_argument(
        "--resources",
        type=int,
        default=None,
        help="Optional total number of resources for uniform custom generation.",
    )
    parser.add_argument(
        "--keep-existing",
        action="store_true",
        help="Do not clear existing requests, queue items, and executions before seeding.",
    )
    args = parser.parse_args()

    if (args.requests is None) != (args.resources is None):
        parser.error("--requests and --resources must be used together.")

    seed = build_seed(requests_count=args.requests, total_resources=args.resources)
    result = seed_database(seed, clear_existing=not args.keep_existing)

    print(
        json.dumps(
            {
                "generated": {
                    "requests": seed["requests_count"],
                    "resources": seed["total_resources"],
                    "resource_counts": seed["resource_counts"],
                },
                **result,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
