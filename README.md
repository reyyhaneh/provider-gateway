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
to finish between stages. Use `--output benchmark-results/name.json` to choose
an output file (an existing file is replaced), `--payload '{"message":"test"}'`
for custom input, and `--max-requests` to cap attempts. `--rate 0` disables pacing.
Concurrency is not RPS: slow responses reduce the launch rate. Percentiles use
nearest rank; compare successful latency separately from fast rejection latency.

Use `make check` for Django checks, `make migrate` for migrations, `make dbshell`
for PostgreSQL, and `make down` to stop services while keeping database data.
`make test ARGS="tests/test_capacity_routing.py -v"` runs a selected test file.
Tests use a separate PostgreSQL test database and isolated Redis namespaces;
they do not flush the shared Redis database.

## 2. Architectural overview and technology rationale

![Implemented provider gateway architecture](diagrams/architecture.png)

[Open the scalable SVG diagram](diagrams/architecture.svg).

The main request path runs inside the web container. Redis holds quotas,
reservations, and cooldowns; PostgreSQL stores metadata after processing.
Early input/admission rejections skip the database write. Redis cooldown updates
and reservation cleanup also run on their relevant result/error paths. The pool
and Redis client are created at ASGI startup and closed on shutdown. `/metrics`
reads worker-local counters, while `/admin/` reads saved PostgreSQL records.
Provider A/B/C are either the real endpoints or local mocks, selected through
`.env`; a request is sent to only one admitted provider. Database save failures
are logged without replacing a completed provider response.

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
calls, trading availability for protection. Configure shared state with
`REDIS_URL` (default `redis://redis:6379/0`) and `TRAFFIC_NAMESPACE` (default
`provider-gateway`); numeric limits must be positive. Redis is checked at startup.
Lease expiry is recovery, not a strict guarantee during long process pauses;
Redis data loss/failover can reset quotas. Failed releases are logged and expire.

**Reuse connections, but limit waiting.** Each HTTP pool allows 100 connections,
20 idle connections, and a 10-second idle expiry. Connect timeout is three seconds;
pool wait is one second. Pool settings live in `gateway/services/http_client.py`.
Use ASGI/Uvicorn, not Django runserver or WSGI, for this shared async client.
Connections return to the pool after response bodies are read. Each worker owns
its own pool; more workers multiply connection limits. Environment proxies are
disabled with `trust_env=False`. Read/write inactivity timeouts are 12 seconds, with a
separate 12-second overall upstream-call deadline.

**Cooldowns are limited to upstream 429.** `Retry-After` seconds or HTTP dates
control the delay; missing/invalid values default to one second. All providers
cooling down produces 503 with the earliest retry time. Timeouts and 5xx responses
do not open a circuit breaker. Automatic POST retries are avoided because they
could duplicate processing without idempotency support. Zero or a past HTTP date
adds no delay; values above 2,147,483,647 seconds fall back to one second. HTTP-date
parsing uses the gateway UTC clock. Cooldowns can be extended but not shortened.
Local quota rejections do not create cooldowns. If recording a cooldown fails,
the gateway returns 503, even if the provider has already responded with 429.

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
Uvicorn logs.

Gateway log lines use the `request_completed` event with UTC timestamp, method,
provider, both statuses, IDs, duration, and error classification. Context variables
keep simultaneous requests separate. Exception class names are recorded without
raw exception messages/tracebacks. Gateway UUIDs are newly generated rather than
trusting client-supplied IDs. Provider `X-Request-ID` takes precedence over a JSON
`request_id` field (parsed only for responses up to 64 KiB); captured IDs are
limited to 128 characters and are not authorization credentials.

`/metrics` is GET-only JSON with `requests_total`, `errors_total` (status >=400),
`in_flight`, and `by_provider` counts, averages, and cumulative latency buckets.
Buckets are 100, 500, 1000, 2500, 5000, 10000, 15000, 30000 ms and infinity.
Request IDs are never metric labels. The endpoint and admin are excluded from
API metrics. Internal audit status 499 represents cancellation/disconnection.
Keep the current localhost-only exposure for local use.

## 4. Scaling and persistence strategy for handling 1,000–10,000 RPS

The implementation uses asynchronous provider calls, a shared HTTP
connection pool, Redis traffic limits, and PostgreSQL request records. These
choices keep resource use bounded and let multiple requests run at the same time.
However, **the project has not demonstrated 1,000–10,000 RPS**. Its best measured
successful throughput was about **2.95 RPS** with the configured provider limits.

**Scaling the gateway.** More web workers can handle more incoming connections.
Each worker has its own HTTP pool and local admission limit, while Redis shares
provider quotas, concurrency reservations, and cooldowns across workers. This
prevents adding workers from multiplying the allowed traffic to a provider.
Workers must use the same Redis namespace and limit settings.

**Saving request records.** PostgreSQL receives one metadata insert when a valid
processing request finishes. Records contain IDs, provider, statuses, duration,
body sizes, and errors. Bodies are not stored, keeping each row smaller. The
request ID and save time are indexed for lookup, and a Docker volume preserves
data across container restarts. Successful and failed requests were verified in
the database and can be inspected through Django admin.

The write is awaited before returning the response. If saving fails, the gateway
logs the failure and preserves the provider's result. This avoids encouraging a
retry of an operation that may already have succeeded, but it means recording
is best-effort: database failures or a worker crash can lose records. Invalid
input and early admission rejections have logs and metrics rather than database
rows. This version does not use a background queue or batched writes.

**Strategy for the target load:**

| Area | What would be needed at higher traffic |
| --- | --- |
| Provider capacity | Confirm that provider quotas and response times can support the target. Gateway scaling cannot create upstream capacity. |
| Web workers | Add workers gradually and measure CPU, memory, connections, and rejection rates. Keep shared Redis limits in place. |
| Database writes | Measure write time first. If individual inserts become a bottleneck, use a durable queue and batched writes with retries and duplicate protection. |
| Stored history | Define retention and archive old records; use time-based partitions when data volume justifies them. |
| Connections and Redis | Size database connection pools across all workers and load-test Redis admission operations. |
| Operations | Aggregate worker metrics, use production settings, and run migrations as a coordinated deployment step. |

These are the scaling requirements identified by the final design, not features
claimed as implemented or tested at the target rate. The existing benchmarks
measure the complete gateway/provider setup; they do not establish PostgreSQL's
maximum write speed. Higher-load tests would need enough upstream capacity and
a separate load generator before a 1,000–10,000 RPS claim could be made.

## 5. Benchmark findings summary

The eight reports in [benchmark-results/](benchmark-results/) cover two rounds:
the original round-robin routing on December 2, 2026, and capacity-aware routing
on December 3. Each run used a 60-second launch window, a 5-RPS launch cap, and
a 20-second client timeout. Throughput includes time spent finishing in-flight
requests. These results describe the current retained implementation history.

**Before capacity-aware routing**

| Concurrency | Requests | Total RPS | Successful RPS | Success rate | Gateway rejections | Upstream errors | Gateway timeouts |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 21 | 0.345 | 0.328 | 95.2% | 0 | 1 | 0 |
| 3 | 64 | 0.989 | 0.896 | 90.6% | 0 | 5 | 1 |
| 8 | 295 | 4.245 | 2.590 | 61.0% | 94 | 21 | 0 |
| 15 | 300 | 4.682 | 2.887 | 61.7% | 105 | 10 | 0 |

**After capacity-aware routing**

| Concurrency | Requests | Total RPS | Successful RPS | Success rate | Gateway rejections | Upstream errors | Gateway timeouts |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 25 | 0.416 | 0.366 | 88.0% | 0 | 3 | 0 |
| 3 | 66 | 1.023 | 0.930 | 90.9% | 0 | 6 | 0 |
| 8 | 275 | 3.986 | 2.913 | 73.1% | 56 | 18 | 0 |
| 15 | 300 | 4.513 | 2.949 | 65.3% | 90 | 13 | 1 |

**Successful-request latency**

These figures exclude quick rejections, so they show the time spent on requests
that actually succeeded.

| Concurrency | Before average / P95 / P99 | After average / P95 / P99 |
| --- | --- | --- |
| 1 | 3.03 s / 7.24 s / 9.57 s | 2.70 s / 5.99 s / 7.28 s |
| 3 | 3.01 s / 9.33 s / 9.91 s | 3.06 s / 8.79 s / 9.60 s |
| 8 | 2.16 s / 8.13 s / 9.98 s | 2.05 s / 7.87 s / 9.78 s |
| 15 | 2.08 s / 7.22 s / 9.44 s | 2.11 s / 7.03 s / 9.47 s |

**What the results tell us**

At low concurrency, the gateway was not rejecting requests for lack of capacity.
Providers still returned occasional errors, and one baseline request timed out.
That tells us some failures come from the external service even when our gateway
is not busy. The baseline report also shows B taking about 5.5 seconds on average
(including errors), compared with about 0.8 seconds for A.

The clearest improvement is at concurrency 8. Capacity-aware routing increased
successful throughput from **2.590 to 2.913 RPS**, about **12.5%**, and reduced
local rejections from **94 to 56**, about **40% fewer**. It completed 201 successful
requests instead of 180. Checking another provider before giving up made better
use of the capacity already available.

At concurrency 15, the improvement was smaller: successful throughput rose from
**2.887 to 2.949 RPS**, about **2%**, while local rejections fell from 105 to 90.
The higher load still reached configured limits. More concurrent callers did not
produce a similar increase in successful work.

For the current routing, concurrency 8 and 15 achieved almost the same successful
throughput: **2.913 versus 2.949 RPS**. However, success rate fell from **73.1% to
65.3%**, and local rejections rose from 56 to 90. At this tested rate and these
limits, increasing concurrency beyond 8 mostly added rejected work.

Successful average latency stayed around two seconds at higher concurrency, but
P95 remained around seven to eight seconds and P99 around nine to ten seconds.
The slow tail has not disappeared. Lower all-request averages can also be caused
by fast rejections or a different provider mix, so they do not prove that the
providers became faster.

All eight reports have **zero client-side transport errors**. Local capacity
rejections averaged roughly **14 ms**, which is consistent with the intended
fail-fast behavior. In the new reports, `unknown` provider means no provider was
admitted, not that a selected provider's identity was lost.

The next useful improvement is to record why each provider was skipped: full,
rate-limited, or cooling down. That would show which limit causes the remaining
rejections before changing settings. Keep the current limits until repeated runs
provide a clear reason to adjust them.

These are single, short, closed-loop runs against variable external providers,
not proof of maximum capacity or guaranteed gains. P99 is uncertain with small
samples, and the benchmark client shared the web container's resources. Repeat
the same runs several times before drawing stronger conclusions.
