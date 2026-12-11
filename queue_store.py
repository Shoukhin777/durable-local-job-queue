# Created and owned by Shoukhin.
"""SQLite-backed local durable job queue; does not execute job payloads."""
import contextlib
import json
import math
import secrets
import sqlite3
import time

MAX_PAYLOAD = 64 * 1024

def _number(value, name, low, high):
    if type(value) not in (int, float):
        raise ValueError(name + " must be numeric")
    try:
        value = float(value)
    except OverflowError:
        raise ValueError(name + " must be finite") from None
    if not math.isfinite(value) or not low <= value <= high:
        raise ValueError(name + " outside allowed range")
    return value

def _id(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 200:
        raise ValueError("job ID must contain 1 to 200 characters")
    return value

def _payload(value):
    if not isinstance(value, dict):
        raise ValueError("payload must be a JSON object")
    try:
        # Round-trip validation also rejects nonstring keys at nested levels.
        def validate(x):
            if isinstance(x, dict):
                if any(not isinstance(k, str) for k in x):
                    raise ValueError("JSON keys must be strings")
                for child in x.values():
                    validate(child)
            elif isinstance(x, list):
                for child in x:
                    validate(child)
            elif x is not None and type(x) not in (str, bool, int, float):
                raise ValueError("payload must contain JSON values")
        validate(value)
        encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=True)
    except (TypeError, ValueError, RecursionError):
        raise ValueError("invalid JSON payload") from None
    if len(encoded.encode("utf-8")) > MAX_PAYLOAD:
        raise ValueError("payload exceeds 64 KiB")
    return encoded

class Queue:
    """Single-machine persistent queue with expiring, token-checked leases.

    A successful acknowledgement proves only that the current lease was valid,
    not that any external side effect happened exactly once.
    """
    def __init__(self, path, clock=time.time):
        self.path = str(path)
        if self.path == ":memory:":
            raise ValueError("a persistent database file is required")
        self.clock = clock
        with self._transaction() as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    payload TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('queued','leased','done','failed')),
                    available REAL NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL,
                    token TEXT,
                    expires REAL,
                    created REAL NOT NULL
                )
            """)
            db.execute("CREATE INDEX IF NOT EXISTS jobs_available ON jobs(state, available, created, id)")

    @contextlib.contextmanager
    def _transaction(self):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def _now(self):
        return _number(self.clock(), "clock", 0, 10**12)

    def enqueue(self, job_id, payload, max_attempts=3, delay=0):
        job_id, encoded = _id(job_id), _payload(payload)
        if type(max_attempts) is not int or not 1 <= max_attempts <= 100:
            raise ValueError("max_attempts must be an integer from 1 to 100")
        delay = _number(delay, "delay", 0, 365 * 86400)
        with self._transaction() as db:
            now = self._now()
            previous = db.execute("SELECT payload,max_attempts FROM jobs WHERE id=?", (job_id,)).fetchone()
            if previous:
                if previous["payload"] != encoded or previous["max_attempts"] != max_attempts:
                    raise ValueError("job ID reused with different parameters")
                return False
            db.execute("INSERT INTO jobs(id,payload,state,available,max_attempts,created) VALUES(?,?,'queued',?,?,?)",
                       (job_id, encoded, now + delay, max_attempts, now))
            return True

    def claim(self, lease_seconds=30):
        lease = _number(lease_seconds, "lease", 0.001, 86400)
        with self._transaction() as db:
            now = self._now()
            # Exhausted expired jobs are terminal failures, never reassigned.
            db.execute("UPDATE jobs SET state='failed',token=NULL,expires=NULL WHERE state='leased' AND expires<=? AND attempts>=max_attempts", (now,))
            row = db.execute("""SELECT * FROM jobs
                WHERE attempts<max_attempts AND
                ((state='queued' AND available<=?) OR (state='leased' AND expires<=?))
                ORDER BY CASE WHEN state='leased' THEN expires ELSE available END, created, id LIMIT 1""",
                (now, now)).fetchone()
            if row is None:
                return None
            token = secrets.token_urlsafe(24)
            expires = now + lease
            db.execute("UPDATE jobs SET state='leased',attempts=attempts+1,token=?,expires=? WHERE id=?",
                       (token, expires, row["id"]))
            return {"id":row["id"], "payload":json.loads(row["payload"]),
                    "token":token, "expires":expires, "attempt":row["attempts"]+1}

    def acknowledge(self, job_id, token):
        return self._finish(job_id, token, True, 0)

    def retry(self, job_id, token, delay=0):
        return self._finish(job_id, token, False, _number(delay,"delay",0,365*86400))

    def _finish(self, job_id, token, success, delay):
        job_id = _id(job_id)
        if not isinstance(token, str) or not token:
            raise ValueError("lease token required")
        with self._transaction() as db:
            now = self._now()
            row = db.execute("SELECT * FROM jobs WHERE id=? AND state='leased' AND expires>?", (job_id,now)).fetchone()
            if row is None or not secrets.compare_digest(row["token"].encode("utf-8"), token.encode("utf-8")):
                return False
            state = "done" if success else ("failed" if row["attempts"] >= row["max_attempts"] else "queued")
            db.execute("UPDATE jobs SET state=?,available=?,token=NULL,expires=NULL WHERE id=?",
                       (state, now + delay, job_id))
            return True

    def status(self, job_id):
        """Return metadata only, without a payload or a lease token."""
        with self._transaction() as db:
            now = self._now()
            db.execute("UPDATE jobs SET state='failed',token=NULL,expires=NULL WHERE state='leased' AND expires<=? AND attempts>=max_attempts", (now,))
            row = db.execute("SELECT id,state,attempts,max_attempts,available,expires FROM jobs WHERE id=?", (_id(job_id),)).fetchone()
            return dict(row) if row is not None else None
