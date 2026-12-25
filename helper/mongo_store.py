"""MongoDB persistence adapter exposing the legacy ANIFLIX store interface.

The adapter deliberately keeps the synchronous methods consumed by the existing
ANIFLIX handlers. PyMongo uses short server-selection/socket timeouts; Telegram
archive messages remain the file store and this database stores metadata only.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any, Optional

from pymongo import MongoClient, ASCENDING
from pymongo.errors import DuplicateKeyError

logger = logging.getLogger(__name__)


class MongoStore:
    def __init__(self, uri: str, db_name: str):
        if not uri or not db_name:
            raise ValueError("MONGO_URI and MONGO_DB_NAME are required")
        self.uri = uri
        self.db_name = db_name
        self.client = MongoClient(
            uri,
            serverSelectionTimeoutMS=8000,
            connectTimeoutMS=8000,
            socketTimeoutMS=15000,
            retryWrites=True,
            appname="ANIFLIX-FileStore",
            tz_aware=True,
        )
        self.db = self.client[db_name]
        self.states = self.db["state_snapshot"]
        self.files = self.db["file_records"]
        self.links = self.db["link_records"]
        self.settings = self.db["app_settings"]
        self.deletions = self.db["scheduled_message_deletions"]
        self.link_clicks = self.db["link_click_records"]
        self.user_controls = self.db["user_controls"]
        self.db_channels = self.db["db_channels"]
        self._ready = False

    def ensure_connected(self) -> None:
        """Ping and create indexes once, called during async startup via a worker thread."""
        if self._ready:
            return
        self.client.admin.command("ping")
        self._ensure_indexes()
        self._ready = True

    def _ensure_indexes(self) -> None:
        self.files.create_index([("source_chat_id", ASCENDING), ("source_message_id", ASCENDING)], unique=True)
        self.files.create_index([("archive_chat_id", ASCENDING), ("archive_message_id", ASCENDING)], unique=True)
        self.files.create_index("file_unique_id")
        self.links.create_index("payload", unique=True)
        self.settings.create_index([("namespace", ASCENDING), ("key", ASCENDING)], unique=True)
        self.deletions.create_index([("delete_at", ASCENDING)])
        self.deletions.create_index([("chat_id", ASCENDING), ("message_id", ASCENDING)], unique=True)
        self.link_clicks.create_index([("payload", ASCENDING), ("user_id", ASCENDING)], unique=True)
        self.link_clicks.create_index([("clicked_at", ASCENDING)])
        self.user_controls.create_index("updated_at")

    def load_state(self) -> Optional[tuple[dict[str, Any], int]]:
        doc = self.states.find_one({"_id": 1})
        if not doc:
            return None
        data = doc.get("payload")
        if isinstance(data, str):
            data = json.loads(data)
        if not isinstance(data, dict):
            raise ValueError("MongoDB state snapshot is not a JSON object")
        data = dict(data)
        legacy_message_id = doc.get("legacy_state_message_id")
        if legacy_message_id is not None:
            data.setdefault("_state_message_id", int(legacy_message_id))
        return data, int(doc.get("revision", 0))

    def save_state(self, state: dict[str, Any], revision: int) -> None:
        payload = dict(state)
        state_message_id = payload.pop("_state_message_id", None)
        update = {"payload": payload, "revision": int(revision), "updated_at": datetime.now(timezone.utc)}
        if state_message_id is not None:
            update["legacy_state_message_id"] = int(state_message_id)
        self.states.update_one({"_id": 1}, {"$set": update}, upsert=True)

    def find_file(self, source_chat_id: int, source_message_id: int) -> Optional[dict[str, Any]]:
        doc = self.files.find_one({"source_chat_id": int(source_chat_id), "source_message_id": int(source_message_id)})
        return self._clean_id(doc)

    def record_file(self, *, source_chat_id: int, source_message_id: int, archive_chat_id: int,
                    archive_message_id: int, media_type: str = "", file_unique_id: str = "",
                    file_name: str = "", file_size: int = 0, caption: str = "",
                    uploader_id: Optional[int] = None) -> None:
        query = {"source_chat_id": int(source_chat_id), "source_message_id": int(source_message_id)}
        self.files.update_one(query, {"$set": {
            **query,
            "archive_chat_id": int(archive_chat_id),
            "archive_message_id": int(archive_message_id),
            "media_type": str(media_type or ""),
            "file_unique_id": str(file_unique_id or ""),
            "file_name": str(file_name or ""),
            "file_size": max(0, int(file_size or 0)),
            "caption": str(caption or ""),
            "uploader_id": int(uploader_id) if uploader_id else None,
            "created_at": datetime.now(timezone.utc),
        }}, upsert=True)

    def record_link(self, payload: str, link_type: str, archive_message_id: int,
                    archive_chat_id: Optional[int] = None) -> None:
        payload = str(payload)
        self.links.update_one({"payload": payload}, {"$setOnInsert": {
            "payload": payload, "link_type": str(link_type),
            "archive_message_id": int(archive_message_id),
            "archive_chat_id": int(archive_chat_id) if archive_chat_id else None,
            "created_at": datetime.now(timezone.utc),
        }}, upsert=True)

    def get_link(self, payload: str) -> Optional[dict[str, Any]]:
        return self._clean_id(self.links.find_one({"payload": str(payload)}))

    def record_unique_link_click(self, payload: str, user_id: int, clicked_at=None) -> bool:
        """Record a user's first click for a link; atomic unique-key upsert."""
        from pymongo.errors import DuplicateKeyError
        stamp = clicked_at or datetime.now(timezone.utc)
        try:
            result = self.link_clicks.update_one(
                {"payload": str(payload), "user_id": int(user_id)},
                {"$setOnInsert": {"payload": str(payload), "user_id": int(user_id),
                                  "clicked_at": stamp}},
                upsert=True,
            )
            return bool(result.upserted_id)
        except DuplicateKeyError:
            return False

    def get_link_click_summary(self) -> dict[str, Any]:
        total = self.link_clicks.count_documents({})
        by_link = list(self.link_clicks.aggregate([
            {"$group": {"_id": "$payload", "unique_clicks": {"$sum": 1}}},
            {"$sort": {"unique_clicks": -1, "_id": 1}},
            {"$limit": 30},
        ]))
        peak = list(self.link_clicks.aggregate([
            {"$group": {"_id": {"$hour": {"date": "$clicked_at", "timezone": "Asia/Kolkata"}},
                        "unique_clicks": {"$sum": 1}}},
            {"$sort": {"unique_clicks": -1, "_id": 1}}, {"$limit": 1},
        ]))
        recent = list(self.link_clicks.find({}, {"_id": 0, "payload": 1, "user_id": 1, "clicked_at": 1})
                      .sort("clicked_at", -1).limit(20))
        return {"total": int(total), "by_link": by_link,
                "peak_hour": peak[0] if peak else None, "recent": recent}

    def get_app_setting(self, namespace: str, key: str, default: Any = None) -> Any:
        doc = self.settings.find_one({"namespace": str(namespace), "key": str(key)})
        if not doc:
            return default
        # App settings are written as native BSON values. The SQLite importer
        # decodes the old JSON text before inserting, so a genuine string such as
        # "false", "1", or an API key must never be coerced on read.
        return doc.get("value", default)

    def get_app_settings(self, namespace: str) -> dict[str, Any]:
        return {
            str(doc.get("key")): doc.get("value")
            for doc in self.settings.find({"namespace": str(namespace)})
        }

    def set_app_setting(self, namespace: str, key: str, value: Any) -> None:
        # Store native BSON values. Legacy JSON text values are decoded on read.
        self.settings.update_one(
            {"namespace": str(namespace), "key": str(key)},
            {"$set": {"value": value, "updated_at": datetime.now(timezone.utc)}},
            upsert=True,
        )

    def schedule_message_deletion(self, chat_id: int, message_id: int, delete_at: float,
                                  retrieval_link: Optional[str] = None) -> None:
        self.deletions.update_one(
            {"chat_id": int(chat_id), "message_id": int(message_id)},
            {"$set": {"delete_at": float(delete_at), "retrieval_link": retrieval_link,
                      "created_at": datetime.now(timezone.utc)}},
            upsert=True,
        )

    def get_due_message_deletions(self, now: float, limit: int = 100) -> list[dict[str, Any]]:
        docs = self.deletions.find({"delete_at": {"$lte": float(now)}}).sort("delete_at", ASCENDING).limit(max(1, min(1000, int(limit))))
        return [self._clean_id(doc) for doc in docs]

    def remove_scheduled_message_deletion(self, chat_id: int, message_id: int) -> None:
        self.deletions.delete_one({"chat_id": int(chat_id), "message_id": int(message_id)})

    # Extra Yato account-management features.
    def set_user_banned(self, user_id: int, banned: bool) -> None:
        self.user_controls.update_one({"_id": int(user_id)}, {"$set": {
            "banned": bool(banned), "updated_at": datetime.now(timezone.utc)
        }}, upsert=True)

    def is_user_banned(self, user_id: int) -> bool:
        doc = self.user_controls.find_one({"_id": int(user_id)}, {"banned": 1})
        return bool(doc and doc.get("banned"))

    def set_user_premium(self, user_id: int, expires_at: Optional[datetime]) -> None:
        self.user_controls.update_one({"_id": int(user_id)}, {"$set": {
            "premium_expires_at": expires_at,
            "premium_updated_at": datetime.now(timezone.utc),
            "updated_at": datetime.now(timezone.utc),
        }}, upsert=True)

    def get_user_premium_expiry(self, user_id: int):
        doc = self.user_controls.find_one({"_id": int(user_id)}, {"premium_expires_at": 1})
        return doc.get("premium_expires_at") if doc else None

    def is_user_premium(self, user_id: int) -> bool:
        doc = self.user_controls.find_one({"_id": int(user_id)}, {"premium_expires_at": 1, "premium_updated_at": 1})
        if not doc or "premium_updated_at" not in doc:
            return False
        expiry = doc.get("premium_expires_at")
        return expiry is None or expiry > datetime.now(timezone.utc)

    def list_premium_users(self) -> list[int]:
        now = datetime.now(timezone.utc)
        return [int(doc["_id"]) for doc in self.user_controls.find({
            "premium_updated_at": {"$exists": True},
            "$or": [{"premium_expires_at": None}, {"premium_expires_at": {"$gt": now}}],
        }, {"_id": 1})]

    def remove_user_premium(self, user_id: int) -> None:
        self.user_controls.update_one({"_id": int(user_id)}, {"$unset": {
            "premium_expires_at": "", "premium_updated_at": ""
        }, "$set": {"updated_at": datetime.now(timezone.utc)}}, upsert=True)

    def set_db_channels(self, channels: dict[str, dict]) -> None:
        self.db_channels.update_one({"_id": "config"}, {"$set": {"channels": channels}}, upsert=True)

    def get_db_channels(self) -> dict[str, dict]:
        doc = self.db_channels.find_one({"_id": "config"})
        return doc.get("channels", {}) if doc else {}

    def close(self) -> None:
        self.client.close()

    @staticmethod
    def _clean_id(doc):
        if not doc:
            return None
        doc.pop("_id", None)
        return doc
