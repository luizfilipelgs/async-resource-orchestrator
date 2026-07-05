# Resource Orchestration Demo

A lightweight reference implementation of **asynchronous scheduling and execution of automated policies over generic compute resources**, built with FastAPI, Postgres, Redis, a Celery Worker and Celery Beat.

A request groups N target resources; a scheduler promotes it when its scheduled window arrives; each resource enters a DB-backed operational queue; workers apply the capacity operation through a pluggable `ResourceProvider` (a fake adapter simulates outcomes); periodic Beat jobs reconcile dispatch, finalization, and recovery of expired leases.

It demonstrates a **DB-as-queue / transactional-outbox** pattern with compare-and-swap state transitions, at-least-once execution with retry/backoff, and lease-based crash recovery — **with no real external integration** (the provider call is fully simulated).

## How to Run

```bash
docker compose up --build
```

The API comes up at `http://localhost:8000`.

Compose also runs `seed-requests` automatically once Postgres is healthy. That service runs `python seed_requests.py --keep-existing`, creates the tables if needed, and inserts the default dataset of 10 requests and 110 resources before starting FastAPI, worker, and Beat. Requests are inserted without a schedule date; they only become eligible once you schedule them via Swagger/API.

Interfaces:

- Swagger: `http://localhost:8000/docs`
- Flower: `http://localhost:5555`
- Adminer: `http://localhost:8080`

Adminer already points at the Compose Postgres. Use:

- System: `PostgreSQL`
- Server: `postgres`
- User: `orchestrator`
- Password: `orchestrator`
- Database: `orchestrator`

Useful endpoints:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/requests
curl http://localhost:8000/queue
curl http://localhost:8000/executions
curl http://localhost:8000/monitor/summary
curl http://localhost:8000/monitor/requests
curl http://localhost:8000/monitor/queue
curl http://localhost:8000/monitor/executions
curl -X POST http://localhost:8000/reset
```

`POST /reset` clears requests, queue, and logs and, by default, recreates the initial dataset of 10 requests without a schedule date. To wipe everything without recreating:

```bash
curl -X POST 'http://localhost:8000/reset?reseed=false'
```

There are also manual action endpoints to make testing easier without waiting for Beat:

```bash
curl -X POST http://localhost:8000/actions/scheduler
curl -X POST http://localhost:8000/actions/dispatcher
curl -X POST http://localhost:8000/actions/finalizer
curl -X POST http://localhost:8000/actions/janitor
curl -X POST 'http://localhost:8000/actions/queue/cleanup-terminal?force=true'
```

To reschedule a request still in `Scheduled`:

```bash
curl -X PATCH http://localhost:8000/requests/1/schedule \
  -H 'Content-Type: application/json' \
  -d '{"scheduled_in_seconds": 120}'
```

To make a request eligible immediately:

```bash
curl -X PATCH http://localhost:8000/requests/1/schedule \
  -H 'Content-Type: application/json' \
  -d '{"scheduled_in_seconds": 0}'
```

To schedule several requests at once:

```bash
curl -X PATCH http://localhost:8000/requests/schedule \
  -H 'Content-Type: application/json' \
  -d '{"request_ids": [1, 2, 3], "scheduled_in_seconds": 0}'
```

## Flow

1. `seed_requests.py` inserts `Scheduled` requests directly into `orch_adjustment_request`, without `scheduled_at`.
2. You schedule a request via `PATCH /requests/{request_id}/schedule`.
3. The `request_scheduler` promotes eligible requests to `Running`.
4. For each promoted request, it creates one row per resource in `orch_operation_queue` with status `Pending`.
5. `operation_dispatcher` performs a conditional update `Pending -> Queued` and publishes `tasks.execute_resource_operation` to Celery.
6. The worker performs a conditional claim `Queued -> Running`, applies the operation through the `ResourceProvider` (a few simulated seconds), and closes it as `Completed`, `Failed`, `Skipped`, or returns it to `Pending` with `retry_after`.
7. `request_finalizer` closes the request as `Completed Fully`, `Completed Partially`, or `Failed` once all resources reach a terminal state.
8. `queue_janitor` returns aged `Queued`/`Running` rows to `Pending` and removes old completed queue rows.

If queue materialization looks off, open `GET /monitor/requests`. Each item shows:

- `payload_resource_count`: how many resources exist in the request payload.
- `queue_total`: how many rows were created in the queue for that request.
- `queue_status_counts`: distribution of the request's queue rows by status.

## Swapping the fake provider for a real integration

The only external boundary is the `ResourceProvider` **Port** in [providers/base.py](providers/base.py). The demo ships a `FakeResourceProvider` ([providers/fake.py](providers/fake.py)) that simulates duration and outcomes based on configurable probabilities.

To integrate a real provider, implement the Port and inject it in place of the fake — no changes to the jobs, worker state machine, or schema are required:

```python
# providers/real.py
from providers.base import OperationResult, ResourceProvider
from models import ResourceOperationQueue

class RealResourceProvider:  # structurally satisfies ResourceProvider
    def apply(self, item: ResourceOperationQueue) -> OperationResult:
        ...  # call the actual provider, translate the result

# tasks.py
# provider = FakeResourceProvider(settings)
provider = RealResourceProvider(...)
```

## Environment Variables

The main settings live in `.env`. Use `.env.example` as a base. Timeouts, retries, retention, and concurrency limits are **configurable, fictional policies** — tune them freely for demonstration.

| Variable | Default | Meaning |
|---|---:|---|
| `DATABASE_URL` | `postgresql+psycopg2://orchestrator:orchestrator@postgres:5432/orchestrator` | SQLAlchemy URL of the Postgres used as the source of truth for requests, queue, and logs. |
| `REDIS_URL` | `redis://redis:6379/0` | Generic Redis URL. Available for auxiliary use. |
| `CELERY_BROKER_URL` | `redis://redis:6379/0` | Celery broker. This is where the dispatcher publishes tasks for the workers. |
| `CELERY_RESULT_BACKEND` | `redis://redis:6379/1` | Celery result backend. Used by Celery/Flower for execution metadata. |
| `SCHEDULER_INTERVAL_SECONDS` | `30` | Frequency of the `request_scheduler` Beat job, which promotes requests `Scheduled -> Running`. |
| `DISPATCH_INTERVAL_SECONDS` | `10` | Frequency of the `operation_dispatcher` Beat job, which publishes `Pending` resources to Celery. |
| `FINALIZER_INTERVAL_SECONDS` | `60` | Frequency of the `request_finalizer` Beat job, which closes requests when all resources have finished. |
| `JANITOR_INTERVAL_SECONDS` | `300` | Frequency of the `queue_janitor` Beat job, which recovers expired leases and performs cleanup. |
| `LEASE_TIMEOUT_RUNNING_SECONDS` | `50` | Max time a resource may stay `Running` before it is considered abandoned and returned to `Pending`. |
| `LEASE_TIMEOUT_QUEUED_SECONDS` | `120` | Max time a resource may stay `Queued` without a worker picking it up before returning to `Pending`. |
| `REQUEST_WARN_AFTER_SECONDS` | `180` | Time after which a `Running` request is considered slow. Currently surfaced as a counter in the janitor. |
| `QUEUE_RETENTION_COMPLETED_SECONDS` | `180` | Retention, in seconds, for completed, skipped, or cancelled queue rows. `Failed` rows are not auto-cleaned. |
| `MAX_ATTEMPTS` | `3` | Max attempts per resource before turning a recurring transient error into `Failed`. |
| `RETRY_BACKOFF_SECONDS` | `30,60,120` | List of retry delays, in seconds, for transient errors. The first failure uses the first value, the second uses the second, and so on. |
| `MAX_CONCURRENT_REQUESTS` | `1` | Optional cap on concurrent `Running` requests. Empty means unlimited. |
| `MAX_IN_FLIGHT` | `20` | Optional cap on resources in `Queued + Running`. Empty means unlimited. |
| `OPERATION_MIN_SECONDS` | `5` | Minimum duration of a simulated resource operation. |
| `OPERATION_MAX_SECONDS` | `15` | Maximum duration of a simulated short operation. |
| `OPERATION_LONG_SECONDS` | `60` | Duration of the long simulation, used to mimic slower operations. |
| `OPERATION_LONG_PROBABILITY` | `0.15` | Probability a resource uses the long duration instead of the short one. |
| `OPERATION_FAILURE_PROBABILITY` | `0.10` | Probability a resource fails in the simulation. May produce a transient or terminal error. |
| `WORKER_CONCURRENCY` | `20` | Number of concurrent tasks in the Compose Celery worker. |
| `WORKER_PREFETCH_MULTIPLIER` | `1` | How many tasks each worker process prefetches. `1` avoids holding too many long tasks locally. |

If your `.env` still has `QUEUE_RETENTION_COMPLETED_DAYS`, it is accepted as a legacy alias, but in this demo the value is interpreted as seconds.

## Dynamic Seed

The seeder generates 10 requests by default, totaling 110 resources:

- 3 requests with 20 resources
- 3 requests with 10 resources
- 4 requests with 5 resources

On each run, the current and target capacity/memory values are generated randomly between 2 and 32. Memory is stored in normalized units (`×1024`), so `32` becomes `32768`.

Compose already runs the seed automatically. To regenerate the dataset manually after the environment is up:

```bash
docker compose run --rm seed-requests
```

You can also customize the volumes:

```bash
docker compose run --rm seed-requests python seed_requests.py --keep-existing --requests 3 --resources 60
```

To preserve existing data and only upsert requests still in `Scheduled`:

```bash
docker compose run --rm seed-requests python seed_requests.py --keep-existing
```

To clear requests, queue, and executions before generating a new dataset, run the seeder without `--keep-existing`:

```bash
docker compose run --rm seed-requests python seed_requests.py --requests 3 --resources 60
```
