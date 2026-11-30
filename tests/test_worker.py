import threading

from hoogetzwutnext import JobQueue, Outcome, Worker


class EchoBackend:
    def execute(self, job, cancellation):
        return Outcome("succeeded", {"answer": job.payload["task"]})


class BlockingBackend:
    def __init__(self):
        self.started = threading.Event()

    def execute(self, job, cancellation):
        self.started.set()
        if cancellation.wait(5):
            return Outcome("cancelled", {"stopped": True})
        return Outcome("uncertain", {})


class BrokenBackend:
    def execute(self, job, cancellation):
        raise RuntimeError("sensitive detail")


def test_worker_executes_and_persists_result(tmp_path):
    queue = JobQueue(tmp_path / "jobs.db")
    job = queue.submit({"task": "hello"})
    worker = Worker(queue, EchoBackend(), worker_id="worker")
    assert worker.run_once().result == {"answer": "hello"}
    assert queue.get(job.id).state == "succeeded"
    assert worker.run_once() is None


def test_running_cancellation_requires_backend_confirmation(tmp_path):
    queue = JobQueue(tmp_path / "jobs.db")
    job = queue.submit({})
    backend = BlockingBackend()
    worker = Worker(queue, backend, worker_id="worker", poll_seconds=0.01)
    thread = threading.Thread(target=worker.run_once)
    thread.start()
    try:
        assert backend.started.wait(2)
        assert queue.cancel(job.id).state == "cancellation_requested"
    finally:
        thread.join(6)
    assert not thread.is_alive()
    assert queue.get(job.id).state == "cancelled"
    assert queue.get(job.id).result == {"stopped": True}


def test_backend_failure_does_not_automatically_retry(tmp_path):
    queue = JobQueue(tmp_path / "jobs.db")
    job = queue.submit({})
    queue.submit({})
    worker = Worker(queue, BrokenBackend(), worker_id="worker")
    assert worker.run_once().state == "uncertain"
    assert "sensitive detail" not in str(queue.get(job.id).result)
    assert worker.run_once() is None
