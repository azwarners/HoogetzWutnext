"""Transactional local SQLite queue. No execution or model dependencies."""

from __future__ import annotations

import json
import sqlite3
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class QueueConflict(RuntimeError):
    """A requested transition is invalid or the claim is no longer current."""


@dataclass(frozen=True)
class Job:
    id: str
    lane: str
    payload: dict[str, Any]
    state: str
    submitted_at: str
    updated_at: str
    worker_id: str | None
    claim_token: str | None
    result: dict[str, Any] | None


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _encode(value: dict[str, Any]) -> str:
    if not isinstance(value, dict):
        raise ValueError("payload and result must be JSON objects")
    return json.dumps(value, allow_nan=False, ensure_ascii=False)


def _name(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 128:
        raise ValueError("lane and worker names must be nonblank and at most 128 characters")
    return value


class JobQueue:
    """Each method opens its own connection; safe for local threads/processes."""

    def __init__(self, path: str | Path):
        self.path = Path(path).resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    id TEXT NOT NULL UNIQUE,
                    lane TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN (
                        'queued', 'running', 'cancellation_requested',
                        'succeeded', 'failed', 'cancelled', 'uncertain'
                    )),
                    submitted_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    worker_id TEXT,
                    claim_token TEXT,
                    result TEXT
                );
                CREATE INDEX IF NOT EXISTS jobs_fifo ON jobs(lane, state, seq);
                CREATE UNIQUE INDEX IF NOT EXISTS jobs_active_lane ON jobs(lane)
                    WHERE state IN ('running', 'cancellation_requested', 'uncertain');
                CREATE UNIQUE INDEX IF NOT EXISTS jobs_active_worker ON jobs(worker_id)
                    WHERE state IN ('running', 'cancellation_requested', 'uncertain');
            """)

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA synchronous=FULL")
            yield db
        finally:
            db.close()

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    @staticmethod
    def _job(row: sqlite3.Row) -> Job:
        return Job(
            id=row["id"], lane=row["lane"], payload=json.loads(row["payload"]),
            state=row["state"], submitted_at=row["submitted_at"], updated_at=row["updated_at"],
            worker_id=row["worker_id"], claim_token=row["claim_token"],
            result=json.loads(row["result"]) if row["result"] is not None else None,
        )

    def _get(self, db: sqlite3.Connection, job_id: str) -> Job:
        row = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        return self._job(row)

    def submit(self, payload: dict[str, Any], *, lane: str = "default") -> Job:
        encoded, lane, job_id, now = _encode(payload), _name(lane), uuid.uuid4().hex, _now()
        with self._write() as db:
            db.execute(
                "INSERT INTO jobs(id,lane,payload,state,submitted_at,updated_at) VALUES(?,?,?,'queued',?,?)",
                (job_id, lane, encoded, now, now),
            )
            return self._get(db, job_id)

    def get(self, job_id: str) -> Job:
        with self._connect() as db:
            return self._get(db, job_id)

    def list(self, *, lane: str | None = None, limit: int = 100) -> list[Job]:
        if not isinstance(limit, int) or not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        with self._connect() as db:
            if lane is None:
                rows = db.execute("SELECT * FROM jobs ORDER BY seq DESC LIMIT ?", (limit,))
            else:
                rows = db.execute("SELECT * FROM jobs WHERE lane=? ORDER BY seq DESC LIMIT ?", (_name(lane), limit))
            return [self._job(row) for row in rows]

    def claim(self, worker_id: str, *, lane: str = "default") -> Job | None:
        worker_id, lane = _name(worker_id), _name(lane)
        with self._write() as db:
            active = db.execute(
                "SELECT 1 FROM jobs WHERE (lane=? OR worker_id=?) "
                "AND state IN ('running','cancellation_requested','uncertain')",
                (lane, worker_id),
            ).fetchone()
            if active:
                return None
            row = db.execute(
                "SELECT id FROM jobs WHERE lane=? AND state='queued' ORDER BY seq LIMIT 1", (lane,)
            ).fetchone()
            if row is None:
                return None
            db.execute(
                "UPDATE jobs SET state='running', worker_id=?, claim_token=?, updated_at=? WHERE id=?",
                (worker_id, uuid.uuid4().hex, _now(), row["id"]),
            )
            return self._get(db, row["id"])

    def cancel(self, job_id: str) -> Job:
        with self._write() as db:
            job = self._get(db, job_id)
            if job.state == "queued":
                db.execute(
                    "UPDATE jobs SET state='cancelled', updated_at=?, result=? WHERE id=?",
                    (_now(), _encode({"reason": "cancelled before execution"}), job_id),
                )
            elif job.state == "running":
                db.execute("UPDATE jobs SET state='cancellation_requested', updated_at=? WHERE id=?", (_now(), job_id))
            return self._get(db, job_id)

    def finish(self, job_id: str, claim_token: str, *, state: str, result: dict[str, Any]) -> Job:
        if state not in {"succeeded", "failed", "cancelled", "uncertain"}:
            raise ValueError("invalid completion state")
        encoded = _encode(result)
        with self._write() as db:
            changed = db.execute(
                "UPDATE jobs SET state=?, result=?, updated_at=? WHERE id=? AND claim_token=? "
                "AND state IN ('running','cancellation_requested')",
                (state, encoded, _now(), job_id, claim_token),
            )
            if changed.rowcount != 1:
                raise QueueConflict("claim is no longer active")
            return self._get(db, job_id)

    def resolve_abandoned(self, job_id: str, *, confirmed_stopped: bool, reason: str) -> Job:
        """Operator-only: release a stranded lane after verifying execution has stopped."""
        if confirmed_stopped is not True or not isinstance(reason, str) or not reason.strip():
            raise ValueError("explicit stop confirmation and reason required")
        with self._write() as db:
            changed = db.execute(
                "UPDATE jobs SET state='failed', result=?, updated_at=?, claim_token=NULL "
                "WHERE id=? AND state IN ('running','cancellation_requested','uncertain')",
                (_encode({"reason": reason, "recovery": "operator_confirmed_stopped"}), _now(), job_id),
            )
            if changed.rowcount != 1:
                raise QueueConflict("job is not abandoned or active")
            return self._get(db, job_id)
