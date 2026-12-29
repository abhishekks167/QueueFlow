# QueueFlow

**A durable background-job orchestration portfolio project with an explainable retry decision trace.**

QueueFlow separates a request that submits work from the worker that performs it. A small Python HTTP server, a SQLite queue, and a responsive vanilla-JavaScript dashboard run locally without installing application dependencies. The job lifecycle, retry policy and manual dead-letter redrives are persisted rather than inferred from the current status alone.

> Original implementation for this portfolio. It is a local learning/demo system, not a production distributed queue or a clone of an existing commercial platform.

## Quick start

Requires **Python 3.10+**. No pip install is needed. Node.js 20+ is required only for the browser simulator regression tests.

```powershell
# Windows (PowerShell)
python app.py
# Optional wrapper in a trusted project directory:
.\scripts\start.ps1 -Port 8765 -Workers 2
```

```bash
# macOS/Linux
python3 app.py
# Optional wrapper with a separate demo database:
./scripts/start.sh --db demo.db --workers 2
```

Open **http://127.0.0.1:8765**, select **Run demo**, and watch the five synthetic workflows progress:
- Invoice digest and numeric aggregation succeed.
- A flaky job fails once and then succeeds on retry.
- A permanently failing job enters the dead-letter queue.
- A scheduled report waits until its delay is due.

Select a job row to inspect its payload, result, lifecycle and retry decisions. Submit another job with the **New job** form. Cancel queued jobs or redrive dead jobs. The dashboard polls every second; worker count is the configured count, not a live heartbeat metric.

To reset only demo data, stop the server and choose a **new** database with `--db new-demo.db`. Existing data is not deleted automatically.

## Actual demonstration evidence

The following two images are visualizations of the actual HTTP API responses and persisted event history from a verified local run. They are **not screenshots of the frontend**. The GUI code is implemented; the browser executable was unavailable in the build environment, so interactive GUI/browser compatibility remains to be verified on a computer with Chromium.

| Worker lifecycle and output | Persistence after backend restart |
|---|---|
| ![Actual HTTP output and lifecycle](docs/actual-api-worker-result.png) | ![Actual persisted dashboard counts after restart](docs/actual-api-persistence.png) |

## Why this project is interesting

| Capability | Engineering rationale |
|---|---|
| Atomic claim | SQLite `BEGIN IMMEDIATE` serializes competing claims; only an eligible queued job is leased. |
| Idempotent API | A unique client key plus canonical request fingerprint returns the same job for a repeated request, and rejects conflicting reuse. |
| Priority + scheduling | Eligible jobs are ordered by descending priority and ascending scheduled availability and creation time. |
| Lease fencing | Every claim has a random token; stale workers cannot commit completion after lease expiry or reassignment. |
| Explainable retry trace | Every retry/dead-letter decision stores the attempt count, remaining budget, delay, next availability, reason and policy as structured metadata. |
| Redrive lineage | A manual redrive resets the attempt budget without erasing history or changing job identity. |
| Bounded failure lab | Four allowlisted, deterministic workflow types show success, transient failure and permanent failure without arbitrary code execution. |
| Reproducible benchmark | A configurable workload measures local queue overhead and verifies that every expected unique ID finishes once in a failure-free run. |

The original design choice is to treat failed work as something an operator must understand, not simply retry. The decision trace makes the backoff math and budget visible in the API and the detail panel. An operator replay preserves the original identity and previous lifecycle history, so the reason for every retry or redrive remains inspectable.

## Architecture

```mermaid
flowchart LR
    B[Browser dashboard] -->|HTTP JSON| A[Python API]
    A -->|enqueue / inspect / cancel / redrive| DB[(SQLite WAL)]
    W1[Worker 01] -->|atomic lease| DB
    W2[Worker 02] -->|atomic lease| DB
    W1 --> H[Allowlisted workflow handlers]
    W2 --> H
    H -->|token-fenced result or failure| DB
    DB --> E[Persisted job and event history]
    E --> A
```

**State machine:**

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running: eligible + lease
    queued --> canceled: operator cancels
    running --> succeeded: fenced completion
    running --> queued: retry or lease recovery
    running --> dead: attempt limit reached
    dead --> queued: operator redrive
    succeeded --> [*]
    canceled --> [*]
```

- One producer endpoint records work immediately. Worker threads concurrently claim and execute bounded local tasks.
- Jobs and lifecycle events are written in one SQLite transaction for every meaningful state change.
- Default lease duration is 30 seconds, with no lease heartbeat. Because demo tasks are small (about 0.35 seconds), the fixed lease is intentionally simple. Long-running real workflows would need renewals or chunking.
- Failed attempt `n` waits `min(60, 2 × 2^(n−1))` seconds by default, unless the attempt budget is exhausted. Expired leases are also resolved through the same policy. The decision trace records the actual chosen delay and next eligible time rather than only a textual status.
- A unique token fences stale results. **At-least-once execution** is possible after failure or lease expiry; the system does not promise exactly-once execution. Real-world side effects would need handler-level idempotency or a transactional outbox.
- SQLite WAL is a practical choice for a local single-host demo. It trades horizontally distributed/high-write concurrency for simple deployment. There is no Redis, message-broker or cloud dependency.

## HTTP API

All mutations accept JSON with `Content-Type: application/json`. IDs are individual job strings returned by the API. Endpoints bind to loopback by default.

| Method | Route | Behavior |
|---|---|---|
| GET | `/api/health` | Service readiness and configured worker count |
| GET | `/api/overview` | State counts, activity stream, retries, mean end-to-end duration |
| GET | `/api/jobs?status=queued` | Optional exact state filter; newest 100 jobs |
| GET | `/api/jobs/{id}` | Job, persisted events, retry decisions and redrive count |
| POST | `/api/jobs` | Submit; 201 if new, 200 if same idempotent request |
| POST | `/api/demo` | Enqueue five controlled synthetic workflows |
| POST | `/api/jobs/{id}/cancel` | Cancel only when queued |
| POST | `/api/jobs/{id}/redrive` | Replay only dead jobs, preserving original identity |

### Submit and inspect

```bash
curl -X POST http://127.0.0.1:8765/api/jobs \
  -H "Content-Type: application/json" \
  -d '{"name":"Monthly report","kind":"transform","payload":{"values":[12,7,28,3]},"priority":8,"max_attempts":3,"delay_seconds":2,"idempotency_key":"report-001"}'
```

```powershell
$body = @{
  name = "Monthly report"; kind = "transform"
  payload = @{ values = @(12,7,28,3) }
  priority = 8; max_attempts = 3; delay_seconds = 2
  idempotency_key = "report-001"
} | ConvertTo-Json
$response = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8765/api/jobs -ContentType application/json -Body $body
Invoke-RestMethod ("http://127.0.0.1:8765/api/jobs/" + $response.job.id)
```

Send the same JSON with the same key again; it returns the same job ID with `created:false`. Changing the request but retaining the key returns HTTP 409.

Supported kinds: `digest` (local SHA-256 text digest), `transform` (numeric sort/count/sum), `flaky` (fails first attempt), `always_fail` (bounded permanent-failure demo).

A retry event contains metadata such as:

```json
{
  "decision": "retry",
  "attempt": 1,
  "max_attempts": 3,
  "attempts_remaining": 2,
  "delay_seconds": 2,
  "next_available_at": 1800000000.0,
  "reason": "Simulated transient upstream failure",
  "policy": "capped exponential backoff"
}
```

The timestamp above is illustrative. Real API timestamps reflect the actual run. A dead-letter decision contains zero delay and null next availability; an operator redrive records the previous attempts and retains the job ID.

## Test and benchmark

```sh
python -m unittest discover -v
node --test tests/static-demo.test.cjs
python benchmark.py --jobs 100 --workers 4
```

The Python suite covers real HTTP request/response, concurrent claims, priority/scheduling, idempotency, persistence, validation, cancellation, retry/redrive decisions, stale-worker fencing, migration from the earlier event schema, and demo handler output. JavaScript tests validate script syntax and the browser simulator's scheduling, duplicate prevention, transform result, retry metadata, lineage and localStorage persistence using a deterministic mocked clock and storage. They are **logic-level tests, not browser UI automation**.

The benchmark runs a disposable local SQLite database with deterministic trivial jobs. It reports measured enqueue/replay and claim/complete timings, and asserts that every expected ID completes uniquely in a failure-free run. Numbers depend on the host; this is not a production throughput claim.

GitHub Actions workflow `.github/workflows/ci.yml` is configured for Python 3.10 and 3.12 on Windows and Ubuntu plus Node 20 simulator tests. The suite was run locally; hosted CI requires pushing the repository to GitHub.

## Vercel: interactive browser-only demo

The `vercel-demo/` directory holds a self-contained static web experience with simulated workers and localStorage. It is explicitly labeled **INTERACTIVE BROWSER SIMULATOR · NOT A SERVER** in the UI. No user registration or backend database is required.

1. Import the authorized GitHub repository into Vercel.
2. Choose **Other** as the framework preset, `vercel-demo` as the Root Directory, and no build command.
3. Deploy the static files. Vercel can serve the experience independently of the real server.
4. Run the demo and inspect completed jobs and retry decisions in that browser; each browser keeps its own local state.

The simulation mirrors the conceptual lifecycle and demonstrates UI interactions, but it is not the actual worker service and its digest is intentionally simulated. The genuine queue needs a continuously running Python process and durable storage. This repository does not provide a production cloud deployment or claim a Vercel URL.

## Layout

```
QueueFlow/
├── app.py                   # HTTP API, persistent queue, allowlisted workers
├── index.html               # responsive live backend dashboard
├── benchmark.py             # controlled, deterministic queue experiment
├── test_queue.py            # queue core and migration tests
├── test_http.py             # real server/worker HTTP integration tests
├── tests/static-demo.test.cjs
├── scripts/start.sh
├── scripts/start.ps1
├── docs/                    # actual API data evidence, not browser screenshots
├── vercel-demo/             # browser-only simulator, independent of Python server
└── .github/workflows/ci.yml
```

## Limitations and next production steps

- Local loopback-only application, **not authenticated or internet-ready**. Deploying the real backend publicly would require authentication, authorization, rate limits, TLS and operational controls.
- Fixed-size priority queue may starve lower priorities if higher-priority jobs continuously arrive; fair scheduling is a future enhancement.
- No distributed workers or multi-tenant isolation. SQLite is single-host; production alternatives include a broker or database with appropriate distributed coordination.
- Fixed 30-second lease with no heartbeat and at-least-once delivery semantics. Integrate handler deduplication and lease renewal for long-running workloads.
- No paid products or external targets; all handlers use synthetic or user-supplied local inputs only.

## Interview walkthrough

1. Why does a background queue make API responses quick and reliable?
2. How does a unique idempotency key differ from exactly-once execution?
3. Explain how `BEGIN IMMEDIATE` and lease tokens solve competing claims and stale completions.
4. Demonstrate the flaky workflow's first failure, retry budget and backoff record, then compare the dead-letter case.
5. Why does redrive preserve the same job ID instead of silently creating a new one?
6. Describe the failure-free benchmark and why it is not a distributed-systems throughput claim.
7. Explain the Vercel simulator versus the actual Python/SQLite backend and the tradeoffs of hosting each.
