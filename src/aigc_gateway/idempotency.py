"""SQLite WAL-backed Idempotency-Key store for high-cost AIGC endpoints.

In T2V (text-to-video) / I2V / TTS services where a single GPU job costs real compute
money and takes 10-120 seconds, mobile/web network retries MUST NOT trigger duplicate
generation jobs. This store enforces:
- Atomic INSERT-OR-IGNORE reservation via SQLite PRIMARY KEY uniqueness
- Payload SHA-256 fingerprint verification (409 Conflict if same key reused with mutated body)
- Safe replay of cached results once completed, or in-flight status while running
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any


class IdempotencyConflictError(ValueError):
    """Raised when an Idempotency-Key is reused with a different request payload."""


@dataclass
class IdempotencyReservation:
    outcome: str  # acquired | replayed | in_progress
    idempotency_key: str
    job_id: str
    response: dict[str, Any] | None = None


class IdempotencyStore:
    """Thread-safe SQLite WAL Idempotency-Key coordinator."""

    def __init__(self, db_path: str | Path = ":memory:", ttl_seconds: float = 86400.0) -> None:
        self._db_path = str(db_path)
        self.ttl_seconds = ttl_seconds
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS idempotency_records (
                idempotency_key TEXT PRIMARY KEY,
                payload_hash TEXT NOT NULL,
                job_id TEXT NOT NULL,
                status TEXT NOT NULL,
                response_json TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        self._conn.commit()

    @staticmethod
    def fingerprint(payload: dict[str, Any]) -> str:
        canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def reserve_or_get(
        self,
        idempotency_key: str,
        payload: dict[str, Any],
        proposed_job_id: str,
    ) -> IdempotencyReservation:
        """Atomically acquires execution rights or returns existing job/result."""
        if not idempotency_key or not idempotency_key.strip():
            raise ValueError("idempotency_key must be non-empty")
        fp = self.fingerprint(payload)
        now = time.time()

        with self._lock:
            cur = self._conn.execute(
                """
                INSERT OR IGNORE INTO idempotency_records
                    (idempotency_key, payload_hash, job_id, status, response_json, created_at, updated_at)
                VALUES (?, ?, ?, 'IN_PROGRESS', NULL, ?, ?)
                """,
                (idempotency_key, fp, proposed_job_id, now, now),
            )
            self._conn.commit()
            if cur.rowcount == 1:
                return IdempotencyReservation(
                    outcome="acquired",
                    idempotency_key=idempotency_key,
                    job_id=proposed_job_id,
                )

            row = self._conn.execute(
                """
                SELECT payload_hash, job_id, status, response_json
                FROM idempotency_records
                WHERE idempotency_key = ?
                """,
                (idempotency_key,),
            ).fetchone()
            assert row is not None
            stored_fp, stored_job_id, status, resp_json = row
            if stored_fp != fp:
                raise IdempotencyConflictError(
                    f"Idempotency-Key '{idempotency_key}' was already used with a different request payload."
                )
            if status == "COMPLETED" and resp_json is not None:
                return IdempotencyReservation(
                    outcome="replayed",
                    idempotency_key=idempotency_key,
                    job_id=stored_job_id,
                    response=json.loads(resp_json),
                )
            return IdempotencyReservation(
                outcome="in_progress",
                idempotency_key=idempotency_key,
                job_id=stored_job_id,
            )

    def mark_completed(self, idempotency_key: str, response: dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                """
                UPDATE idempotency_records
                SET status = 'COMPLETED', response_json = ?, updated_at = ?
                WHERE idempotency_key = ?
                """,
                (json.dumps(response, ensure_ascii=False), time.time(), idempotency_key),
            )
            self._conn.commit()

    def mark_failed(self, idempotency_key: str) -> None:
        """Releases key on terminal non-billed system failure so caller may safely retry."""
        with self._lock:
            self._conn.execute(
                "DELETE FROM idempotency_records WHERE idempotency_key = ? AND status = 'IN_PROGRESS'",
                (idempotency_key,),
            )
            self._conn.commit()

    def close(self) -> None:
        self._conn.close()
