from concurrent.futures import ThreadPoolExecutor

import pytest

from hoogetzwutnext import JobQueue, QueueConflict


def test_fifo_persists_across_reopen_and_separates_lanes(tmp_path):
    path = tmp_path / "jobs.db"
    queue = JobQueue(path)
    first = queue.submit({"task": "one"}, lane="cpu")
    second = queue.submit({"task": "two"}, lane="cpu")
    gpu = queue.submit({"task": "three"}, lane="gpu")
    queue = JobQueue(path)
    claimed = queue.claim("cpu-worker", lane="cpu")
    assert claimed.id == first.id
    assert queue.claim("other-cpu", lane="cpu") is None
    assert queue.claim("gpu-worker", lane="gpu").id == gpu.id
    queue.finish(first.id, claimed.claim_token, state="succeeded", result={"answer": "done"})
    assert JobQueue(path).get(first.id).result == {"answer": "done"}
    assert queue.claim("cpu-worker", lane="cpu").id == second.id


def test_concurrent_claims_only_one_wins(tmp_path):
    queue = JobQueue(tmp_path / "jobs.db")
    job = queue.submit({"task": "one"})
    queue.submit({"task": "two"})
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda n: queue.claim(f"worker-{n}"), range(16)))
    claimed = [j for j in results if j is not None]
    assert len(claimed) == 1 and claimed[0].id == job.id


def test_cancellation_and_stale_claim(tmp_path):
    queue = JobQueue(tmp_path / "jobs.db")
    waiting = queue.submit({})
    assert queue.cancel(waiting.id).state == "cancelled"
    assert queue.claim("worker") is None
    job = queue.submit({})
    claimed = queue.claim("worker")
    assert queue.cancel(job.id).state == "cancellation_requested"
    with pytest.raises(QueueConflict):
        queue.finish(job.id, "wrong", state="cancelled", result={})
    assert queue.finish(job.id, claimed.claim_token, state="cancelled", result={}).state == "cancelled"
    assert queue.cancel(job.id).state == "cancelled"


def test_interrupted_claim_is_not_replayed(tmp_path):
    path = tmp_path / "jobs.db"
    queue = JobQueue(path)
    first = queue.submit({})
    second = queue.submit({})
    claimed = queue.claim("worker")
    queue = JobQueue(path)
    assert queue.claim("replacement") is None
    with pytest.raises(ValueError):
        queue.resolve_abandoned(first.id, confirmed_stopped=False, reason="restart")
    queue.resolve_abandoned(first.id, confirmed_stopped=True, reason="verified process stopped")
    with pytest.raises(QueueConflict):
        queue.finish(first.id, claimed.claim_token, state="succeeded", result={})
    assert queue.claim("replacement").id == second.id


def test_uncertain_blocks_lane_and_worker(tmp_path):
    queue = JobQueue(tmp_path / "jobs.db")
    job = queue.submit({}, lane="cpu")
    claimed = queue.claim("worker", lane="cpu")
    queue.finish(job.id, claimed.claim_token, state="uncertain", result={})
    queue.submit({}, lane="cpu")
    queue.submit({}, lane="gpu")
    assert queue.claim("other", lane="cpu") is None
    assert queue.claim("worker", lane="gpu") is None
    assert queue.claim("gpu-worker", lane="gpu") is not None
    assert queue.list(lane="cpu")[1].id == job.id
