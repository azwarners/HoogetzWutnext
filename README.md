# HoogetzWutnext

Durable local scheduling and work distribution for autonomous task workers.

## Initial scope

Python 3.10+, SQLite, no runtime dependencies. Submit JSON-object payloads,
claim FIFO work within a named lane, persist results, request cooperative
cancellation and inspect jobs. One active job per lane and per worker identity;
different lanes can run concurrently. The scheduler does not know about LLMs,
Redless, MCP, GitHub, or shell commands.

```bash
python -m pip install -e '.[dev]'
python -m pytest -q
```

```python
from hoogetzwutnext import JobQueue, Outcome, Worker

class ExampleBackend:
    def execute(self, job, cancellation):
        return Outcome("succeeded", {"answer": job.payload["task"]})

queue = JobQueue("/tmp/hwn-example/jobs.db")
job = queue.submit({"task": "Hello"}, lane="cpu")
worker = Worker(queue, ExampleBackend(), worker_id="cpu-1", lane="cpu")
worker.run_once()
print(queue.get(job.id).result)
```

The submitting process can exit before the worker starts. A separate process
can call Worker.run_forever(stop_event). Redless integration will provide
the real backend and service entry points; no arbitrary command runner is
provided here.

## State and recovery

Queued jobs are ordered by database insertion sequence. Claims are atomic
across local processes. A claim token fences terminal updates. Cancellation
of queued jobs is immediate; running cancellation is only a request until
the backend confirms it. A backend may finish normally before it observes
the request.

A crash leaves the active job and its lane blocked; an ambiguous backend
outcome also blocks the lane. Neither is automatically replayed. An operator
must independently verify execution has stopped (including remote inference)
before calling resolve_abandoned(job_id, confirmed_stopped=True, reason=...).
The original job is marked failed, never silently requeued. Deliberate
resubmission creates a new job. No lease expiry, automatic retry, or assumed
remote cancellation is implemented.

## Trust boundary

Use a private, service-owned local directory for the database, not a network
filesystem. Payloads and results are stored as provided, so do not include
credentials. The Python interface is trusted operator/backend infrastructure,
not an authentication or tenant isolation boundary. Claim tokens are internal
and must not be exposed to MCP callers. The future Redless-MCP adapter must
authorize callers, validate job payloads, use administrator-configured lanes
and tool ceilings, and avoid exposing operator recovery. Workers are responsible
for actual execution isolation and for accurately reporting termination.

Development takes place on dev; main is reserved for accepted releases.
