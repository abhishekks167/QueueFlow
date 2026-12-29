# QueueFlow
A lightweight, interview-ready background job queue with a live operations dashboard. Work in progress; preserved pending project selection.

## Run locally
Requires Python 3.10+ with no additional dependencies.
```sh
python app.py
python -m unittest -v
```
Open http://127.0.0.1:8765 and choose **Run demo**. For a clean database use `python app.py --db demo.db`. The local server binds to loopback; it is not a production-authenticated hosted service. Each worker uses SQLite transactions, claim leases and token-checked completion; recovery is at-least-once, not exactly-once. Handlers are bounded, local demos.

Features: persistent jobs and event history, idempotent enqueue, priority and delay scheduling, two workers by default, exponential retry, dead-letter redrive, queued cancellation, live dashboard.

## Browser demo / Vercel
The `vercel-demo/` folder is a separate browser-only simulator, explicitly labeled as such. It uses localStorage and simulated workers, not the Python/SQLite backend. Import the repo into Vercel and select this folder as the root, without build command. It has not been published or browser-tested yet. The Python queue requires a long-running worker host and persistent storage, not a Vercel serverless function.

## API
GET /api/overview, /api/jobs, /api/jobs/{id}, /api/health; POST JSON to /api/jobs, /api/demo, /api/jobs/{id}/cancel or /api/jobs/{id}/redrive.

## Verification
Nine automated tests passed for queue logic including concurrent claim, lease recovery, stale completion fencing, idempotency, priority/scheduling, dead-letter/redrive, persistence, cancel, validation, and demo workflows. An end-to-end HTTP run confirmed enqueue (201), repeat idempotent request (200), actual transformed result, transient retry and recovery, dead letter, and all six job IDs persisted across a backend restart. Browser GUI verification remains pending because the local Chromium renderer was unavailable.
