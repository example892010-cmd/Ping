"""SQLite persistence for ANIFLIX.

The Telegram archive channel remains the file store and legacy state recovery source.
SQLite stores a versioned state snapshot plus verified archive metadata. Existing
archive messages and deep-link IDs are never modified by this module.
"""
from __future__ import annotations

import json
import logging
import os
import shutil
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)
SCHEMA_VERSION = 2


class SQLiteStore:
    def __init__(self, path: str = "data/aniflix.sqlite3"):
        self.path = str(path or "data/aniflix.sqlite3")
        Path(self.path).expanduser().resolve().parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._connection = self._connect()
        try:
            self._migrate()
        except Exception:
            self._connection.close()
            raise

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=20, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 20000")
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    def _migrate(self) -> None:
        with self._lock:
            integrity = self._connection.execute("PRAGMA quick_check").fetchone()[0]
            if integrity != "ok":
                raise sqlite3.DatabaseError(f"SQLite integrity check failed: {integrity}")
            current = int(self._connection.execute("PRAGMA user_version").fetchone()[0])
            if current > SCHEMA_VERSION:
                raise RuntimeError(
                    f"Database schema {current} is newer than this bot supports ({SCHEMA_VERSION})."
                )
            existing_file = os.path.exists(self.path) and os.path.getsize(self.path) > 0
            if existing_file and current < SCHEMA_VERSION:
                backup_path = self.path + ".pre-migration.bak"
                if not os.path.exists(backup_path):
                    backup = sqlite3.connect(backup_path)
                    try:
                        self._connection.backup(backup)
                    finally:
                        backup.close()
                    logger.info("Created pre-migration SQLite backup.")

            existing_tables = {
                row[0] for row in self._connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            known_tables = {"state_snapshot", "file_records", "link_records", "app_settings"}
            user_tables = existing_tables - {"sqlite_sequence"}
            if user_tables and not (user_tables & known_tables):
                backup_path = self.path + ".pre-migration.bak"
                if existing_file and not os.path.exists(backup_path):
                    backup = sqlite3.connect(backup_path)
                    try:
                        self._connection.backup(backup)
                    finally:
                        backup.close()
                raise RuntimeError(
                    "Existing SQLite file has an unrecognized schema. A backup was created; "
                    "refusing to modify it until the database is inspected."
                )

            expected_columns = {
                "state_snapshot": {"singleton_id", "revision", "payload", "updated_at"},
                "file_records": {
                    "id", "source_chat_id", "source_message_id", "archive_chat_id",
                    "archive_message_id", "media_type", "file_unique_id", "file_name",
                    "file_size", "caption", "uploader_id", "created_at",
                },
                "link_records": {"id", "payload", "link_type", "archive_message_id", "created_at"},
                "app_settings": {"namespace", "key", "value", "updated_at"},
            }
            for table_name in user_tables & known_tables:
                columns = {
                    row[1] for row in self._connection.execute(
                        f"PRAGMA table_info({table_name})"
                    )
                }
                if not expected_columns[table_name].issubset(columns):
                    backup_path = self.path + ".pre-migration.bak"
                    if existing_file and not os.path.exists(backup_path):
                        backup = sqlite3.connect(backup_path)
                        try:
                            self._connection.backup(backup)
                        finally:
                            backup.close()
                    raise RuntimeError(
                        f"Existing SQLite table {table_name!r} has an incompatible schema. "
                        "A backup was created; refusing to modify it."
                    )

            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS state_snapshot (
                    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                    revision INTEGER NOT NULL DEFAULT 0,
                    payload TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS file_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source_chat_id INTEGER NOT NULL,
                    source_message_id INTEGER NOT NULL,
                    archive_chat_id INTEGER NOT NULL,
                    archive_message_id INTEGER NOT NULL UNIQUE,
                    media_type TEXT,
                    file_unique_id TEXT,
                    file_name TEXT,
                    file_size INTEGER NOT NULL DEFAULT 0,
                    caption TEXT,
                    uploader_id INTEGER,
                    created_at TEXT NOT NULL,
                    UNIQUE(source_chat_id, source_message_id)
                );
                CREATE INDEX IF NOT EXISTS idx_file_records_unique
                    ON file_records(file_unique_id);
                CREATE TABLE IF NOT EXISTS link_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    payload TEXT NOT NULL UNIQUE,
                    link_type TEXT NOT NULL,
                    archive_message_id INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS app_settings (
                    namespace TEXT NOT NULL,
                    key TEXT NOT NULL,
                    value TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY(namespace, key)
                );
                CREATE TABLE IF NOT EXISTS scheduled_message_deletions (
                    chat_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    delete_at REAL NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY(chat_id, message_id)
                );
                CREATE INDEX IF NOT EXISTS idx_scheduled_message_deletions_due
                    ON scheduled_message_deletions(delete_at);
                """
            )
            self._connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            self._connection.commit()

    def load_state(self) -> Optional[tuple[dict[str, Any], int]]:
        with self._lock:
            row = self._connection.execute(
                "SELECT payload, revision FROM state_snapshot WHERE singleton_id = 1"
            ).fetchone()
            if not row:
                return None
            data = json.loads(row["payload"])
            if not isinstance(data, dict):
                raise ValueError("SQLite state snapshot is not a JSON object")
            return data, int(row["revision"])

    def save_state(self, state: dict[str, Any], revision: int) -> None:
        payload = json.dumps(state, ensure_ascii=False, separators=(",", ":"))
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO state_snapshot(singleton_id, revision, payload, updated_at)
                VALUES(1, ?, ?, ?)
                ON CONFLICT(singleton_id) DO UPDATE SET
                    revision=excluded.revision,
                    payload=excluded.payload,
                    updated_at=excluded.updated_at
                """,
                (int(revision), payload, now),
            )

    def find_file(self, source_chat_id: int, source_message_id: int) -> Optional[dict[str, Any]]:
        with self._lock:
            row = self._connection.execute(
                """SELECT * FROM file_records
                   WHERE source_chat_id=? AND source_message_id=?""",
                (int(source_chat_id), int(source_message_id)),
            ).fetchone()
            return dict(row) if row else None

    def record_file(
        self, *, source_chat_id: int, source_message_id: int,
        archive_chat_id: int, archive_message_id: int,
        media_type: str = "", file_unique_id: str = "", file_name: str = "",
        file_size: int = 0, caption: str = "", uploader_id: Optional[int] = None,
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO file_records(
                    source_chat_id, source_message_id, archive_chat_id,
                    archive_message_id, media_type, file_unique_id, file_name,
                    file_size, caption, uploader_id, created_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_chat_id, source_message_id) DO UPDATE SET
                    archive_chat_id=excluded.archive_chat_id,
                    archive_message_id=excluded.archive_message_id,
                    media_type=excluded.media_type,
                    file_unique_id=excluded.file_unique_id,
                    file_name=excluded.file_name,
                    file_size=excluded.file_size,
                    caption=excluded.caption,
                    uploader_id=excluded.uploader_id
                """,
                (
                    int(source_chat_id), int(source_message_id), int(archive_chat_id),
                    int(archive_message_id), str(media_type or ""), str(file_unique_id or ""),
                    str(file_name or ""), max(0, int(file_size or 0)), str(caption or ""),
                    int(uploader_id) if uploader_id else None, now,
                ),
            )

    def record_link(self, payload: str, link_type: str, archive_message_id: int,
                    archive_chat_id: Optional[int] = None) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connection:
            self._connection.execute(
                """INSERT OR IGNORE INTO link_records(payload, link_type, archive_message_id, created_at)
                   VALUES(?, ?, ?, ?)""",
                (str(payload), str(link_type), int(archive_message_id), now),
            )

    def get_app_setting(self, namespace: str, key: str, default: Any = None) -> Any:
        """Read an application setting stored outside the archive state snapshot."""
        with self._lock:
            row = self._connection.execute(
                "SELECT value FROM app_settings WHERE namespace=? AND key=?",
                (str(namespace), str(key)),
            ).fetchone()
        if not row:
            return default
        try:
            return json.loads(row["value"])
        except (TypeError, json.JSONDecodeError):
            return default

    def get_app_settings(self, namespace: str) -> dict[str, Any]:
        """Read all settings for one namespace, decoding their JSON values."""
        with self._lock:
            rows = self._connection.execute(
                "SELECT key, value FROM app_settings WHERE namespace=?",
                (str(namespace),),
            ).fetchall()
        result: dict[str, Any] = {}
        for row in rows:
            try:
                result[str(row["key"])] = json.loads(row["value"])
            except (TypeError, json.JSONDecodeError):
                logger.warning("Ignoring malformed app setting %s/%s", namespace, row["key"])
        return result

    def set_app_setting(self, namespace: str, key: str, value: Any) -> None:
        """Persist one application setting without putting secrets in remote state."""
        encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connection:
            self._connection.execute(
                """INSERT INTO app_settings(namespace, key, value, updated_at)
                   VALUES(?, ?, ?, ?)
                   ON CONFLICT(namespace, key) DO UPDATE SET
                       value=excluded.value, updated_at=excluded.updated_at""",
                (str(namespace), str(key), encoded, now),
            )

    def schedule_message_deletion(self, chat_id: int, message_id: int, delete_at: float) -> None:
        """Persist one delivered-message deletion deadline; archive messages are never queued."""
        self.schedule_message_deletions([{
            "chat_id": chat_id, "message_id": message_id, "delete_at": delete_at
        }])

    def schedule_message_deletions(self, jobs: list[dict[str, Any]],
                                   retrieval_link: Optional[str] = None) -> None:
        """Persist one retrieval's deletion deadlines in a single SQLite transaction."""
        if not jobs:
            return
        now = datetime.now(timezone.utc).isoformat()
        values = [
            (int(job["chat_id"]), int(job["message_id"]), float(job["delete_at"]), now)
            for job in jobs
            if int(job["chat_id"]) != 0 and int(job["message_id"]) > 0
        ]
        if not values:
            return
        with self._lock, self._connection:
            self._connection.executemany(
                "INSERT INTO scheduled_message_deletions(chat_id, message_id, delete_at, created_at) "
                "VALUES(?, ?, ?, ?) ON CONFLICT(chat_id, message_id) "
                "DO UPDATE SET delete_at=excluded.delete_at",
                values,
            )

    def get_due_message_deletions(self, now: float, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT chat_id, message_id, delete_at FROM scheduled_message_deletions "
                "WHERE delete_at<=? ORDER BY delete_at LIMIT ?",
                (float(now), max(1, min(1000, int(limit)))),
            ).fetchall()
        return [dict(row) for row in rows]

    def remove_scheduled_message_deletion(self, chat_id: int, message_id: int) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                "DELETE FROM scheduled_message_deletions WHERE chat_id=? AND message_id=?",
                (int(chat_id), int(message_id)),
            )

    def retry_scheduled_message_deletion(self, chat_id: int, message_id: int,
                                         delay_seconds: float, error: str = "") -> None:
        next_attempt = time.time() + max(5.0, float(delay_seconds))
        with self._lock, self._connection:
            self._connection.execute(
                "UPDATE scheduled_message_deletions SET delete_at=? WHERE chat_id=? AND message_id=?",
                (next_attempt, int(chat_id), int(message_id)),
            )

    def close(self) -> None:
        with self._lock:
            self._connection.close()
