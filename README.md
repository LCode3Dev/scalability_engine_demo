# Scalability Engine — demo project

This repository contains a small Python engine designed to illustrate core patterns from "Building Data-Intensive Applications" in a compact, easy-to-read demo. It focuses on three qualities:

- Scalability — components are decoupled so you can swap in a distributed queue/broker to scale horizontally.
- Reliability — enqueue operations are recorded to an append-only JSONL log for durability; workers implement retries and idempotence guards.
- Maintainability — small, well-separated modules, tests and a simple API make the system easy to understand and evolve.

This project is intentionally minimal: it's a learning artifact, not a production-ready system. Use it as a starting point to experiment with durable logs, worker design, and swapping different queue backends (Redis, Kafka, etc.).

## What you'll find here

- `scalability_engine/storage.py` — an append-only JSONL storage abstraction (durable log).
- `scalability_engine/queue.py` — an in-memory queue plus `PersistentQueue` that appends enqueue ops to the log.
- `scalability_engine/producer.py` — small producer wrapper that enqueues payloads.
- `scalability_engine/worker.py` — worker that polls the queue, runs a handler with retries/backoff and keeps a processed set for idempotence.
- `scalability_engine/runner.py` — a simple CLI demo that enqueues sample messages, runs the worker loop and prints the log replay.
- `scalability_engine/api.py` — a small FastAPI app exposing endpoints to produce messages, replay the log, view metrics and control a demo worker thread.
- `tests/test_engine.py` — basic pytest tests (append/replay and queue+worker).

## Quickstart (local)

Requirements: Python 3.11+ (this repo was tested with the workspace Python executable). Install dependencies:

```powershell
C:/Python313/python.exe -m pip install -r requirements.txt
C:/Python313/python.exe -m pip install fastapi uvicorn
```

Run tests:

```powershell
C:/Python313/python.exe -m pytest -q
```

Run the demo runner (prints handled items and replay of the append-only log):

```powershell
C:/Python313/python.exe -m scalability_engine.runner
```

Start the HTTP backend (FastAPI + uvicorn):

```powershell
C:/Python313/python.exe -m uvicorn scalability_engine.asgi:application --reload
```

API endpoints (demo):

- POST /produce — body: {"data": {...}} → enqueues payload
- GET /replay — returns array of appended enqueue operations
- GET /metrics — basic queue metrics (length, inflight)
- POST /worker/start — start a demo worker thread
- POST /worker/stop — stop the demo worker

Example enqueue with curl/HTTPie:

```powershell
# example using curl in PowerShell
curl -X POST "http://127.0.0.1:8000/produce" -H "Content-Type: application/json" -d '{"data": {"id": 1, "msg":"hello"}}'
```

## Design notes (why these choices)

- Append-only log: the project uses an append-only JSONL file (`data/log.jsonl`) to record every enqueue operation. This gives a durable, replayable source-of-truth that can be used to recover state after crashes or to audit what happened.
- Decoupling: producers, queue, storage and workers are separate modules. This makes it simple to replace any piece (for example, swap `InMemoryQueue` for Redis or Kafka).
- Retries and idempotence: the worker retries failed deliveries and uses a processed set to avoid duplicate processing in the demo. For production, you'd persist processed markers and/or use transactional writes to achieve stronger guarantees.
- Simplicity for learning: the in-memory queue keeps the demo small and easy to reason about. The same patterns apply when you replace the queue with a distributed broker.

## Limitations and realistic next steps

This is intentionally minimal. To make this engine suitable for production, consider:

- Durable acks: record ack operations persistently so restarts don't re-deliver already-processed items.
- Distributed queue: replace `InMemoryQueue` with Redis Streams, Kafka or another broker to allow multiple processes to share the same queue.
- Separate workers: run workers as separate processes/containers instead of threads inside the API server.
- Metrics, health and observability: add Prometheus metrics, structured logs and health/readiness endpoints.
- Authentication and rate-limiting for the API.
- Add more tests: crash/recovery integration tests and API tests.

## Contributing and experiments

Feel free to open PRs that:

- Add a Redis-backed queue implementation and a small benchmark demonstrating horizontal scaling (more worker processes).
- Persist processed IDs and add a recovery test that demonstrates no double-processing after restart.
- Add a Dockerfile and docker-compose setup to run the API and a broker together for local experiments.

## License

This demo is MIT-style (add your preferred license) — see `LICENSE` if included.

---

If you want, I can also add a short `CONTRIBUTING.md` and example `docker-compose.yml` to show the recommended production stack (Redis/Kafka + multiple worker containers + API). Which would be most helpful next?

