"""SQLite command ledger simulating DynamoDB conditional writes and state machine."""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

TERMINAL_STATES = {"EXECUTED", "FAILED", "TIMEOUT"}
NON_TERMINAL_STATES = {"ACCEPTED", "RECEIVED"}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class CommandStore:
    """Thread-safe SQLite store enforcing monotonic command state transitions."""

    def __init__(self, db_path: str | Path = "commands.db") -> None:
        self.db_path = str(db_path)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS commands (
                    command_id TEXT PRIMARY KEY,
                    device_id TEXT NOT NULL,
                    command_type TEXT NOT NULL,
                    parameters_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    failure_reason TEXT,
                    timeout_seconds REAL NOT NULL,
                    created_at TEXT NOT NULL,
                    received_at TEXT,
                    completed_at TEXT,
                    updated_at TEXT NOT NULL
                )
                """
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_commands_device ON commands(device_id, created_at)"
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @staticmethod
    def _row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        d = dict(row)
        d["parameters"] = json.loads(d.pop("parameters_json"))
        return d

    def create_command(
        self,
        *,
        command_id: str,
        device_id: str,
        command_type: str,
        parameters: dict[str, Any],
        timeout_seconds: float,
    ) -> tuple[dict[str, Any], bool]:
        """Insert a new command in ACCEPTED state. Returns (record, created)."""
        now = utc_now_iso()
        with self._lock:
            try:
                self._conn.execute(
                    """
                    INSERT INTO commands (
                        command_id, device_id, command_type, parameters_json,
                        status, failure_reason, timeout_seconds,
                        created_at, received_at, completed_at, updated_at
                    ) VALUES (?, ?, ?, ?, 'ACCEPTED', NULL, ?, ?, NULL, NULL, ?)
                    """,
                    (
                        command_id,
                        device_id,
                        command_type,
                        json.dumps(parameters),
                        timeout_seconds,
                        now,
                        now,
                    ),
                )
                self._conn.commit()
                created = True
            except sqlite3.IntegrityError:
                created = False

            row = self._conn.execute(
                "SELECT * FROM commands WHERE command_id = ?", (command_id,)
            ).fetchone()
            record = self._row_to_dict(row)
            assert record is not None
            return record, created

    def mark_received(
        self, *, device_id: str, command_id: str, received_at: str | None = None
    ) -> bool:
        """Transition ACCEPTED -> RECEIVED. Returns True if updated."""
        ts = received_at or utc_now_iso()
        now = utc_now_iso()
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE commands
                SET status = 'RECEIVED',
                    received_at = COALESCE(received_at, ?),
                    updated_at = ?
                WHERE command_id = ? AND device_id = ? AND status = 'ACCEPTED'
                """,
                (ts, now, command_id, device_id),
            )
            self._conn.commit()
            return cur.rowcount == 1

    def mark_terminal(
        self,
        *,
        device_id: str,
        command_id: str,
        status: str,
        completed_at: str | None = None,
        failure_reason: str | None = None,
    ) -> bool:
        """Transition ACCEPTED|RECEIVED -> EXECUTED|FAILED|TIMEOUT. Returns True if updated."""
        if status not in TERMINAL_STATES:
            raise ValueError(f"Invalid terminal status: {status}")
        ts = completed_at or utc_now_iso()
        now = utc_now_iso()
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE commands
                SET status = ?,
                    failure_reason = ?,
                    completed_at = ?,
                    updated_at = ?
                WHERE command_id = ?
                  AND device_id = ?
                  AND status IN ('ACCEPTED', 'RECEIVED')
                """,
                (status, failure_reason, ts, now, command_id, device_id),
            )
            self._conn.commit()
            return cur.rowcount == 1

    def delete_if_accepted(self, command_id: str) -> bool:
        """Delete a command only if it is still in ACCEPTED (e.g. rollback on publish failure)."""
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM commands WHERE command_id = ? AND status = 'ACCEPTED'",
                (command_id,),
            )
            self._conn.commit()
            return cur.rowcount == 1

    def get_command(self, command_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM commands WHERE command_id = ?", (command_id,)
            ).fetchone()
            return self._row_to_dict(row)

    def list_commands(self, device_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if device_id:
                rows = self._conn.execute(
                    "SELECT * FROM commands WHERE device_id = ? ORDER BY created_at DESC, rowid DESC",
                    (device_id,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM commands ORDER BY created_at DESC, rowid DESC"
                ).fetchall()
            return [self._row_to_dict(r) for r in rows if r is not None]
