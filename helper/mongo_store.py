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

from pymongo import MongoClient, ASCENDING, UpdateOne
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
        self.link_clicks = self.db["link_clicks"]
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
        # One first-click record per Telegram user per generated link. This
        # compound unique index makes simultaneous/repeated clicks idempotent.
        self.link_clicks.create_index([("payload", ASCENDING), ("user_id", ASCENDING)], unique=True)
        self.link_clicks.create_index([("first_clicked_at", ASCENDING)])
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
                      "created_at": datetime.now(timezone.utc), "retry_count": 0,
                      "last_error": None}},
            upsert=True,
        )

    def schedule_message_deletions(self, jobs: list[dict[str, Any]],
                                   retrieval_link: Optional[str] = None) -> None:
        """Upsert a complete retrieval's deletion queue using one MongoDB bulk write."""
        if not jobs:
            return
        now = datetime.now(timezone.utc)
        operations = []
        for job in jobs:
            chat_id = int(job["chat_id"])
            message_id = int(job["message_id"])
            delete_at = float(job["delete_at"])
            if chat_id == 0 or message_id <= 0:
                continue
            operations.append(UpdateOne(
                {"chat_id": chat_id, "message_id": message_id},
                {"$set": {
                    "delete_at": delete_at,
                    "retrieval_link": retrieval_link,
                    "created_at": now,
                    "retry_count": 0,
                    "last_error": None,
                }},
                upsert=True,
            ))
        if operations:
            self.deletions.bulk_write(operations, ordered=False)

    def get_due_message_deletions(self, now: float, limit: int = 100) -> list[dict[str, Any]]:
        docs = self.deletions.find({"delete_at": {"$lte": float(now)}}).sort("delete_at", ASCENDING).limit(max(1, min(1000, int(limit))))
        return [self._clean_id(doc) for doc in docs]

    def remove_scheduled_message_deletion(self, chat_id: int, message_id: int) -> None:
        self.deletions.delete_one({"chat_id": int(chat_id), "message_id": int(message_id)})

    def retry_scheduled_message_deletion(self, chat_id: int, message_id: int,
                                         delay_seconds: float, error: str = "") -> None:
        """Keep a failed deletion durable and move its next retry into the future."""
        self.deletions.update_one(
            {"chat_id": int(chat_id), "message_id": int(message_id)},
            {"$set": {
                "delete_at": datetime.now(timezone.utc).timestamp() + max(5.0, float(delay_seconds)),
                "last_error": str(error or "Telegram deletion not confirmed")[:500],
                "last_retry_at": datetime.now(timezone.utc),
            }, "$inc": {"retry_count": 1}},
        )

    def has_pending_deletions_for_link(self, chat_id: int, retrieval_link: str) -> bool:
        return self.deletions.count_documents({
            "chat_id": int(chat_id), "retrieval_link": str(retrieval_link)
        }) > 0

    def record_unique_link_click(self, payload: str, user_id: int, *,
                                 username: str = "", first_name: str = "",
                                 last_name: str = "") -> bool:
        """Store only the first click by a user on a particular generated link."""
        payload = str(payload or "").strip()
        user_id = int(user_id)
        if not payload or user_id <= 0:
            return False
        now = datetime.now(timezone.utc)
        try:
            result = self.link_clicks.update_one(
                {"payload": payload, "user_id": user_id},
                {"$setOnInsert": {
                    "payload": payload,
                    "user_id": user_id,
                    "username": str(username or "").lstrip("@")[:64],
                    "first_name": str(first_name or "")[:128],
                    "last_name": str(last_name or "")[:128],
                    "first_clicked_at": now,
                }},
                upsert=True,
            )
            return result.upserted_id is not None
        except DuplicateKeyError:
            # Another simultaneous request inserted the same (link, user) pair.
            return False

    def get_total_unique_link_clicks(self) -> int:
        return int(self.link_clicks.count_documents({}))

    def get_link_click_summaries(self, limit: int = 25) -> list[dict[str, Any]]:
        pipeline = [
            {"$group": {
                "_id": "$payload",
                "unique_clicks": {"$sum": 1},
                "first_clicked_at": {"$min": "$first_clicked_at"},
                "last_clicked_at": {"$max": "$first_clicked_at"},
            }},
            {"$sort": {"unique_clicks": -1, "last_clicked_at": -1}},
            {"$limit": max(1, min(100, int(limit)))},
        ]
        results = []
        for item in self.link_clicks.aggregate(pipeline):
            payload = str(item.get("_id") or "")
            link = self.links.find_one({"payload": payload}, {
                "link_type": 1, "archive_message_id": 1, "archive_chat_id": 1
            }) or {}
            results.append({
                "payload": payload,
                "unique_clicks": int(item.get("unique_clicks", 0)),
                "first_clicked_at": item.get("first_clicked_at"),
                "last_clicked_at": item.get("last_clicked_at"),
                "link_type": link.get("link_type", "generated link"),
                "archive_message_id": link.get("archive_message_id"),
                "archive_chat_id": link.get("archive_chat_id"),
            })
        return results

    def get_link_click_count(self, payload: str) -> int:
        return int(self.link_clicks.count_documents({"payload": str(payload)}))

    def get_link_click_users(self, payload: str, limit: int = 50) -> list[dict[str, Any]]:
        cursor = self.link_clicks.find(
            {"payload": str(payload)},
            {"user_id": 1, "username": 1, "first_name": 1, "last_name": 1,
             "first_clicked_at": 1},
        ).sort("first_clicked_at", ASCENDING).limit(max(1, min(100, int(limit))))
        return [self._clean_id(doc) for doc in cursor]

    def get_link_click_peak_stats(self) -> dict[str, list[dict[str, Any]]]:
        timezone_name = "Asia/Kolkata"
        hour_expr = {"$hour": {"date": "$first_clicked_at", "timezone": timezone_name}}
        day_expr = {"$dayOfWeek": {"date": "$first_clicked_at", "timezone": timezone_name}}
        period_expr = {"$switch": {
            "branches": [
                {"case": {"$and": [{"$gte": [hour_expr, 5]}, {"$lt": [hour_expr, 12]}]}, "then": "Morning"},
                {"case": {"$and": [{"$gte": [hour_expr, 12]}, {"$lt": [hour_expr, 17]}]}, "then": "Afternoon"},
                {"case": {"$and": [{"$gte": [hour_expr, 17]}, {"$lt": [hour_expr, 21]}]}, "then": "Evening"},
            ],
            "default": "Night",
        }}
        def grouped(key_expr):
            return list(self.link_clicks.aggregate([
                {"$project": {"bucket": key_expr}},
                {"$group": {"_id": "$bucket", "clicks": {"$sum": 1}}},
                {"$sort": {"clicks": -1, "_id": 1}},
            ]))
        return {
            "hours": grouped(hour_expr),
            "periods": grouped(period_expr),
            "days": grouped(day_expr),
        }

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
