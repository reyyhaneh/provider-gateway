# Provider Gateway

One Django endpoint forwards JSON requests to three providers, selects available capacity, controls traffic,
saves request metadata, and returns the provider's response. This is the current
working version; the limits and future improvements are described below.

## 1. Setup, running, and benchmarking

You need Docker Desktop running and `make`. Run commands from the repository root.
For a fresh setup, copy the example configuration; keep an existing `.env`:

```sh
cp .env.example .env
```

The example currently lacks provider URLs. Add these entries to the new `.env`:

```dotenv
PROVIDER_A_URL=http://92.114.51.251:8001/v1/process
PROVIDER_B_URL=http://92.114.51.251:8002/v1/process
PROVIDER_C_URL=http://92.114.51.251:8003/v1/process
```

```sh
make up          # Build/start services and apply migrations
make test        # Run tests; last verified result: 87 passed
make superuser   # Create an admin account
make logs        # Follow web logs
```

Send a request and view its status and correlation headers:

```sh
curl -i -X POST http://localhost:8000/api/v1/process/ \
  -H 'Content-Type: application/json' \
  -d '{"message":"hello"}'
```

View saved records at [Django admin](http://localhost:8000/admin/) and JSON metrics
at [/metrics](http://localhost:8000/metrics). `make help` lists all shortcuts.

For local testing, replace the provider URL values with
`http://mock-a:9000/v1/process`, `http://mock-b:9000/v1/process`, and
`http://mock-c:9000/v1/process`. Run `make reload` after any `.env` changes.
The local mocks simulate delays of 0.5, 2, and 3 seconds, but not every real-provider
failure. Compose starts them alongside web, PostgreSQL, and Redis.

Run benchmark stages separately, changing concurrency to 1, 3, 8, and 15:

```sh
make benchmark ARGS="--concurrency 1 --duration 60 --rate 5"
```

The script uses a 20-second client timeout, no retries, and at most 10,000 attempts.
It stops launching after the duration and waits for in-flight calls to finish.
JSON reports go into `benchmark-results/`. They separate successful latency from
rejections, upstream errors, and client errors. Allow previous calls and cooldowns
to finish between stages. See [BENCHMARKING.md](BENCHMARKING.md) for all options.

## 2. Architectural overview and technology rationale

```mermaid
flowchart LR
    Client --> Gateway[Request ID and admission checks]
    Gateway --> Route[Validate JSON and select provider]
    Route <--> Redis[Redis quotas and cooldowns]
    Route --> Pool[Shared HTTPX client]
    Pool <--> Providers[Providers A, B and C]
    Pool --> Result[Response or handled error]
    Result --> DB[Save metadata in PostgreSQL]
    DB --> Reply[Return response to client]
    Gateway -.-> Telemetry[JSON logs and metrics]
    Result -.-> Telemetry
```

- **Django** provides the route, ORM, migrations, and admin. **Uvicorn/ASGI** allows
  asynchronous provider calls, so network waiting does not block the event loop.
- **HTTPX** supplies a shared connection pool. Each worker starts one client and
  closes it on shutdown. The view passes it into the provider service, making it
  easy to replace with a mock client in tests.
- **Redis** shares short-lived quotas, concurrency leases, and cooldowns between
  workers. **PostgreSQL** stores request history in a persistent Docker volume.
- **Docker Compose** starts the local environment and runs migrations before web
  startup. No Celery or background message broker is used in this version.

The implementation covers the task's service requirements as follows:

| Requirement | Current solution |
| --- | --- |
| Service implementation | `POST /api/v1/process/` accepts a JSON object and reserves an eligible provider with available capacity. Provider responses normally pass through. |
| Reliability and fault tolerance | Shared HTTP pool, bounded timeouts, controlled error responses, and Redis cooldowns after upstream 429 responses. |
| Concurrency and rate limiting | Early gateway admission plus atomic Redis checks for shared gateway/provider capacity and rolling one-second quotas. |
| Persistence and data design | One PostgreSQL metadata row per completed valid request, with a read-only Django admin view. |
| Observability | Gateway UUID returned and forwarded as `X-Request-ID`, provider IDs saved separately, JSON logs, and per-worker metrics. |
| Benchmarking | Configurable closed-loop HTTPX script reporting RPS, average/P95/P99 latency, status counts, and errors. |

Core code is in `gateway/views.py`, `gateway/models.py`, and `gateway/services/`.
Service modules separate HTTP client lifecycle, routing, cooldowns, traffic control,
persistence, and observability. Tests use mock HTTP clients, isolated PostgreSQL
test data, and unique Redis namespaces.

## 3. Trade-offs made and known bottlenecks

**Bounded work instead of queues.** Uvicorn caps concurrency at 100 per worker.
API admission defaults to 50 active requests per worker, with a 64 KiB body limit
and five-second upload deadline. Redis also limits shared active upstream calls.
Overload is rejected immediately rather than accumulating waiting requests.

| Provider | Shared concurrent calls | Admissions per rolling second |
| --- | ---: | ---: |
| A | 2 | 2 |
| B | 3 | 5 |
| C | 3 | 5 |

These conservative defaults are configurable through `.env`. Redis uses its own
clock and atomic Lua checks to avoid worker races and fixed-window boundary
bursts. Concurrency leases are released on completion, failure, or cancellation;
20-second expiry recovers abandoned slots. Redis failure blocks new upstream
calls, trading availability for protection.

**Reuse connections, but limit waiting.** Each HTTP pool allows 100 connections,
20 idle connections, and a 10-second idle expiry. Connect timeout is three seconds;
pool wait is one second. Read/write inactivity timeouts are 12 seconds, with a
separate 12-second overall upstream-call deadline.

**Cooldowns are limited to upstream 429.** `Retry-After` seconds or HTTP dates
control the delay; missing/invalid values default to one second. All providers
cooling down produces 503 with the earliest retry time. Timeouts and 5xx responses
do not open a circuit breaker. Automatic POST retries are avoided because they
could duplicate processing without idempotency support.

**Capacity-aware routing.** The benchmark exposed avoidable rejections when B
was full but A could still accept work. Routing now works as follows:

1. Start with the next provider in rotation, skipping known cooldowns.
2. Ask Redis to check cooldown, concurrency, and rate quota and reserve a slot
   in one atomic operation. A capacity check alone would race with other workers.
3. If that provider is full, locally rate-limited, or newly cooling down, try the
   next provider. Each provider is checked at most once; there is no waiting queue.
4. Hold the successful reservation while sending exactly one upstream POST, then
   release it on completion, failure, or cancellation. Logs and persistence use
   the provider actually admitted, not the initial preference.

Shared gateway saturation or Redis failure stops selection immediately. If no
provider accepts the request, capacity exhaustion takes priority (503), followed
by local rate exhaustion (429), then cooldown (503 with the earliest retry time).
Checking another provider happens only before sending: upstream 429/5xx,
timeouts, and connection failures are never retried. Round-robin is still the
starting preference, not latency-weighted routing or a guarantee of success.

**Errors remain distinguishable.** Local rate limits return 429; capacity,
Redis, pool, and cooldown failures return 503; upstream connection failures return
502; timeouts return 504. Provider errors normally pass through unchanged.
API-generated rate/capacity rejections include `Retry-After`.

**Telemetry stays simple.** Logs include IDs, provider, statuses, duration, and
errors without request/response bodies or authorization headers. Metrics count
requests, errors, in-flight work, and latency buckets. They are per worker, reset
on restart, and are not Prometheus format. Server-level rejections appear only in
Uvicorn logs. Business-specific payload validation is not yet implemented.

## 4. Scaling and persistence strategy for 1,000–10,000 RPS

The current version **has not demonstrated 1,000–10,000 RPS**. Shared provider
limits and slow upstream calls constrain throughput even if more web workers
are added. Workers must share the same Redis namespace and quota settings.

Today, `RequestRecord` stores gateway/provider request IDs, insert time, selected
provider, gateway/upstream status, duration, body sizes, and a short error.
IDs and creation time are indexed for lookup. Request/response bodies are not
stored. The view awaits one insert before returning; the stored duration excludes
that write, while log duration includes it.

This is best-effort persistence: failed writes are logged without replacing a
completed provider response. Crashes before insertion can lose records. Invalid
requests and early admission rejections have logs/metrics but no database row.

Further scaling should be guided by measurements:

- Add a durable queue and batched background inserts if direct writes become the
  bottleneck; define delivery/retry rules so audit records are not silently lost.
- Add retention, time-based partitioning, and measured database connection-pool
  sizing as data volume grows.
- Scale web workers while preserving shared provider quotas, then measure Redis
  capacity and aggregate metrics across workers.
- Measure capacity-aware routing before increasing provider limits. A queue can
  absorb bursts, but cannot increase provider processing capacity.

These are planned improvements, not features already implemented. The current
Compose configuration uses development credentials and reload mode; production
settings, access controls, and coordinated migrations remain deployment work.

## 5. Benchmark findings summary

**Baseline before capacity-aware routing:** real-provider runs on December 2,
2026 used a **60-second launch window and the
same 5-RPS launch cap** at every concurrency level. Throughput includes drain time.

| Concurrency | Requests | Total RPS | Successful RPS | Success rate | Gateway rejections | Upstream errors | Gateway timeouts |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 21 | 0.345 | 0.328 | 95.2% | 0 | 1 | 0 |
| 3 | 64 | 0.989 | 0.896 | 90.6% | 0 | 5 | 1 |
| 8 | 295 | 4.245 | 2.590 | 61.0% | 94 | 21 | 0 |
| 15 | 300 | 4.682 | 2.887 | 61.7% | 105 | 10 | 0 |

Successful-request latency, excluding fast rejections:

| Concurrency | Average | P95 | P99 |
| --- | ---: | ---: | ---: |
| 1 | 3.03 s | 7.24 s | 9.57 s |
| 3 | 3.01 s | 9.33 s | 9.91 s |
| 8 | 2.16 s | 8.13 s | 9.98 s |
| 15 | 2.08 s | 7.22 s | 9.44 s |

**What we learned:** at concurrency 15, 105 requests were rejected locally:
68 assigned to B, 36 to C, and one to A. B's successful calls averaged about six
seconds, keeping its three slots occupied. Round-robin kept selecting it while A
could potentially accept more work. Gateway rejection latency averaged about
14 ms, and no client transport errors occurred in any of the four reports.

These results motivated the capacity-aware routing change described in section 3.
The change is now implemented and covered by tests, including competing workers,
fallback, slot cleanup, and ensuring upstream operations are not retried. Rerun
the same four benchmark settings to measure the effect; the numbers above are
historical and do not claim a measured improvement from the new code.

These short, capped, closed-loop runs do not establish maximum capacity. Small
samples make P99 uncertain; the load client also shared the web container's
resources. Lower all-request averages under load partly reflect fast rejections,
not faster processing. Raw reports are in [benchmark-results/](benchmark-results/).

Further details: [pooling](POOLING.md), [traffic control](TRAFFIC_CONTROL.md),
[persistence](PERSISTENCE.md), [observability](OBSERVABILITY.md), and
[benchmarking](BENCHMARKING.md).
