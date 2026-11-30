"""Sequential worker interface for administrator-supplied execution backends."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from .queue import Job, JobQueue


@dataclass(frozen=True)
class Outcome:
    state: Literal["succeeded", "failed", "cancelled", "uncertain"]
    result: dict[str, Any]


class Backend(Protocol):
    def execute(self, job: Job, cancellation: threading.Event) -> Outcome:
        """Return only when done, or uncertain if cessation cannot be established."""
        ...


class Worker:
    def __init__(self, queue: JobQueue, backend: Backend, *, worker_id: str,
                 lane: str = "default", poll_seconds: float = 0.5):
        if not 0 < poll_seconds <= 60:
            raise ValueError("poll_seconds must be in (0, 60]")
        self.queue, self.backend = queue, backend
        self.worker_id, self.lane, self.poll_seconds = worker_id, lane, poll_seconds

    def run_once(self) -> Job | None:
        job = self.queue.claim(self.worker_id, lane=self.lane)
        if job is None:
            return None
        assert job.claim_token is not None
        cancellation, done = threading.Event(), threading.Event()

        def watch() -> None:
            while not done.is_set():
                try:
                    state = self.queue.get(job.id).state
                except Exception:
                    # Fail safe: request stop rather than continue without supervision.
                    cancellation.set()
                    return
                if state != "running":
                    cancellation.set()
                    return
                done.wait(self.poll_seconds)

        monitor = threading.Thread(target=watch, daemon=True)
        monitor.start()
        try:
            try:
                outcome = self.backend.execute(job, cancellation)
                if not isinstance(outcome, Outcome):
                    raise TypeError("backend must return Outcome")
                if outcome.state == "cancelled" and not cancellation.is_set():
                    raise ValueError("backend reported cancellation without a request")
                return self.queue.finish(job.id, job.claim_token, state=outcome.state, result=outcome.result)
            except Exception as exc:
                # An exception does not prove external execution stopped.
                return self.queue.finish(job.id, job.claim_token, state="uncertain",
                                         result={"error_type": type(exc).__name__, "reason": "backend outcome uncertain"})
        finally:
            done.set()
            monitor.join()

    def run_forever(self, stop: threading.Event) -> None:
        """Stop accepting work when requested; do not silently abandon an active job."""
        while not stop.is_set():
            if self.run_once() is None:
                stop.wait(self.poll_seconds)
