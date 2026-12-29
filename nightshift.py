"""A small single-host work queue. Jobs are data, never executable commands."""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
from dataclasses import dataclass
import json
import math
import sqlite3
import time


class LeaseLost(RuntimeError):
    """The job expired, was already settled, or belongs to another claim."""


@dataclass(frozen=True)
class Claim:
    job_id: int
    payload: dict
    attempt: int
    worker: str
    deadline: float


_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
 id INTEGER PRIMARY KEY,
 job_key TEXT UNIQUE NOT NULL,
 payload TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('ready','running','done','dead')),
 attempts INTEGER NOT NULL DEFAULT 0,
 max_attempts INTEGER NOT NULL CHECK(max_attempts BETWEEN 1 AND 50),
 available REAL NOT NULL,
 worker TEXT,
 deadline REAL,
 error TEXT,
 CHECK ((state = 'running') = (deadline IS NOT NULL)),
 CHECK ((state = 'running') = (worker IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS due_jobs ON jobs(state, available, id);
CREATE INDEX IF NOT EXISTS due_leases ON jobs(state, deadline);
CREATE TABLE IF NOT EXISTS events (
 seq INTEGER PRIMARY KEY,
 job_id INTEGER NOT NULL REFERENCES jobs(id),
 at REAL NOT NULL,
 action TEXT NOT NULL,
 worker TEXT,
 attempt INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS job_history ON events(job_id,seq);
"""


def _seconds(value, *, allow_zero=False):
    if not math.isfinite(value) or value < 0 or (not allow_zero and value == 0):
        raise ValueError("Invalid duration in seconds")
    return float(value)


class Queue:
    """Use an on-disk database. Each operation owns its SQLite connection."""

    def __init__(self, path, clock=time.time):
        self.path, self.clock = str(path), clock
        if self.path in ("", ":memory:"):
            raise ValueError("Specify a persistent SQLite file")
        with closing(self._connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(_SCHEMA)

    def _connect(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        return db

    @contextmanager
    def _write(self):
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            with db:
                yield db, self.clock()

    @staticmethod
    def _event(db, job_id, now, action, worker, attempt):
        db.execute(
            "INSERT INTO events(job_id, at, action, worker, attempt) VALUES(?,?,?,?,?)",
            (job_id, now, action, worker, attempt),
        )

    def enqueue(self, key: str, payload: dict, *, delay=0, max_attempts=3) -> int:
        """A key names one immutable payload; the original schedule wins on retry."""
        if not isinstance(key, str) or not key.strip() or not isinstance(payload, dict):
            raise ValueError("Supply a job key and a JSON object")
        if type(max_attempts) is not int or not 1 <= max_attempts <= 50:
            raise ValueError("max_attempts must be an integer from 1 to 50")
        raw = json.dumps(payload, allow_nan=False, sort_keys=True, separators=(",", ":"))
        delay = _seconds(delay, allow_zero=True)
        with self._write() as (db, now):
            existing = db.execute("SELECT id, payload FROM jobs WHERE job_key=?", (key,)).fetchone()
            if existing:
                if raw != existing["payload"]:
                    raise ValueError("Key already used for a different payload")
                return existing["id"]
            cursor = db.execute(
                """INSERT INTO jobs(job_key,payload,state,max_attempts,available)
                   VALUES(?,?,'ready',?,?)""", (key, raw, max_attempts, now + delay)
            )
            job_id = cursor.lastrowid
            self._event(db, job_id, now, "queued", None, 0)
            return job_id

    def _reap(self, db, now):
        expired = db.execute(
            """SELECT * FROM jobs WHERE state='running' AND deadline<=?
               ORDER BY deadline,id""", (now,)
        ).fetchall()
        for row in expired:
            exhausted = row["attempts"] >= row["max_attempts"]
            db.execute(
                """UPDATE jobs SET state=?, available=?, deadline=NULL, worker=NULL,
                   error='lease expired' WHERE id=?""",
                ("dead" if exhausted else "ready", now, row["id"]),
            )
            self._event(db, row["id"], now, "expired", row["worker"], row["attempts"])
            if exhausted:
                self._event(db, row["id"], now, "dead", None, row["attempts"])
        return len(expired)

    def reap(self):
        with self._write() as (db, now):
            return self._reap(db, now)

    def claim(self, worker: str, *, lease=30) -> Claim | None:
        if not isinstance(worker, str) or not worker.strip():
            raise ValueError("Missing worker name")
        lease = _seconds(lease)
        with self._write() as (db, now):
            self._reap(db, now)
            row = db.execute(
                """SELECT * FROM jobs WHERE state='ready' AND available<=?
                   ORDER BY available,id LIMIT 1""", (now,)
            ).fetchone()
            if row is None:
                return None
            deadline, attempt = now + lease, row["attempts"] + 1
            db.execute(
                """UPDATE jobs SET state='running', attempts=?, worker=?, deadline=?
                   WHERE id=?""", (attempt, worker, deadline, row["id"])
            )
            self._event(db, row["id"], now, "claimed", worker, attempt)
            return Claim(row["id"], json.loads(row["payload"]), attempt, worker, deadline)

    @staticmethod
    def _live(db, claim, now):
        row = db.execute(
            """SELECT * FROM jobs WHERE id=? AND worker=? AND attempts=?
               AND state='running' AND deadline>?""",
            (claim.job_id, claim.worker, claim.attempt, now),
        ).fetchone()
        if not row:
            raise LeaseLost("The claim is no longer active")
        return row

    def extend(self, claim, *, seconds=30) -> Claim:
        seconds = _seconds(seconds)
        with self._write() as (db, now):
            row = self._live(db, claim, now)
            deadline = row["deadline"] + seconds
            db.execute("UPDATE jobs SET deadline=? WHERE id=?", (deadline, claim.job_id))
            self._event(db, claim.job_id, now, "renewed", claim.worker, claim.attempt)
            return Claim(claim.job_id, claim.payload, claim.attempt, claim.worker, deadline)

    def complete(self, claim):
        with self._write() as (db, now):
            self._live(db, claim, now)
            db.execute(
                "UPDATE jobs SET state='done',worker=NULL,deadline=NULL,error=NULL WHERE id=?",
                (claim.job_id,),
            )
            self._event(db, claim.job_id, now, "done", claim.worker, claim.attempt)

    def fail(self, claim, reason: str):
        with self._write() as (db, now):
            row = self._live(db, claim, now)
            dead = row["attempts"] >= row["max_attempts"]
            delay = 0 if dead else min(300, 2 ** (claim.attempt - 1))
            db.execute(
                """UPDATE jobs SET state=?,available=?,worker=NULL,deadline=NULL,error=?
                   WHERE id=?""",
                ("dead" if dead else "ready", now + delay, str(reason)[:500], claim.job_id),
            )
            self._event(db, claim.job_id, now, "dead" if dead else "retry", claim.worker, claim.attempt)

    def snapshot(self, job_id):
        """Read a consistent job and transition log, with no side effects."""
        with closing(self._connect()) as db:
            db.execute("BEGIN")
            row = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                raise KeyError(job_id)
            state = dict(row)
            state["payload"] = json.loads(row["payload"])
            state["events"] = [dict(r) for r in db.execute(
                "SELECT * FROM events WHERE job_id=? ORDER BY seq", (job_id,)
            )]
            return state


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="nightshift.sqlite3")
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("put", help="Enqueue a JSON object")
    add.add_argument("key")
    add.add_argument("payload", type=json.loads)
    add.add_argument("--delay", type=float, default=0)
    commands.add_parser("show", help="Print a job and its history").add_argument("id", type=int)
    commands.add_parser("reap", help="Release expired claims")
    args = parser.parse_args()
    queue = Queue(args.db)
    try:
        if args.command == "put":
            result = {"id": queue.enqueue(args.key, args.payload, delay=args.delay)}
        elif args.command == "show":
            result = queue.snapshot(args.id)
        else:
            result = {"expired": queue.reap()}
    except (KeyError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
