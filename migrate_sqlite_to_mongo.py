"""One-time, read-only ANIFLIX SQLite/JSON -> MongoDB migration.

Run from the project root after supplying your real production backups:
  python migrate_sqlite_to_mongo.py --sqlite aniflix.sqlite3 --state-json bot_state_data.json

The source files are opened read-only and never modified or deleted. MongoDB
records are inserted idempotently. Existing destination records are never
replaced by an older or conflicting source record. A newer verified source
state snapshot may replace an older Mongo state snapshot, but equal-revision
conflicts stop the migration for manual review.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path
from typing import Any

from pymongo import MongoClient, ASCENDING
from pymongo.errors import DuplicateKeyError


def _state_candidates(sqlite_path: Path, json_path: Path) -> list[tuple[int, dict[str, Any], str, Any]]:
    candidates: list[tuple[int, dict[str, Any], str, Any]] = []
    if sqlite_path.is_file():
        source = sqlite3.connect(f"file:{sqlite_path.resolve()}?mode=ro", uri=True)
        source.row_factory = sqlite3.Row
        try:
            tables = {row[0] for row in source.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "state_snapshot" in tables:
                row = source.execute("SELECT payload, revision FROM state_snapshot WHERE singleton_id=1").fetchone()
                if row:
                    state = json.loads(row["payload"])
                    if not isinstance(state, dict):
                        raise RuntimeError("SQLite state_snapshot payload is not a JSON object")
                    state = dict(state)
                    # Normalize the same state metadata fields removed from the
                    # legacy JSON candidate so equal-revision snapshots compare
                    # their actual settings, while retaining the Telegram
                    # recovery message ID separately.
                    state.pop("_revision", None)
                    state_message_id = state.pop("_state_message_id", None)
                    candidates.append((int(row["revision"]), state, "SQLite", state_message_id))
        finally:
            source.close()
    if json_path.is_file():
        with json_path.open("r", encoding="utf-8") as handle:
            state = json.load(handle)
        if not isinstance(state, dict):
            raise RuntimeError("Legacy JSON state must be a JSON object")
        state = dict(state)
        revision = int(state.pop("_revision", 0) or 0)
        state_message_id = state.pop("_state_message_id", None)
        candidates.append((revision, state, "legacy JSON", state_message_id))
    return candidates


def _import_state(db, candidates, summary) -> None:
    if not candidates:
        return
    candidates.sort(key=lambda item: item[0], reverse=True)
    top = candidates[0]
    if len(candidates) > 1 and candidates[0][0] == candidates[1][0] and candidates[0][1] != candidates[1][1]:
        summary["conflicts"].append(
            f"State snapshots from {candidates[0][2]} and {candidates[1][2]} have equal revision {top[0]} but different contents"
        )
        return
    revision, payload, source, state_message_id = top
    existing = db["state_snapshot"].find_one({"_id": 1})
    if existing is None:
        db["state_snapshot"].insert_one({
            "_id": 1, "payload": payload, "revision": int(revision),
            "legacy_state_message_id": state_message_id,
            "imported_from": source,
        })
        summary["state"] = f"imported revision {revision} from {source}"
        return
    current_revision = int(existing.get("revision", 0))
    if revision > current_revision:
        db["state_snapshot"].update_one({"_id": 1, "revision": current_revision}, {"$set": {
            "payload": payload, "revision": int(revision),
            "legacy_state_message_id": state_message_id,
            "imported_from": source,
        }})
        summary["state"] = f"updated from revision {current_revision} to {revision} using {source}"
    elif revision == current_revision and payload != existing.get("payload"):
        summary["conflicts"].append(
            f"Mongo and {source} state both have revision {revision}, but their contents differ; Mongo was preserved"
        )
        summary["state"] = f"revision {revision} conflict; Mongo preserved"
    else:
        summary["state"] = f"Mongo revision {current_revision} is newer or equal; Mongo preserved"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sqlite", default="aniflix.sqlite3")
    parser.add_argument("--state-json", default="bot_state_data.json")
    parser.add_argument("--mongo-uri", default=os.getenv("MONGO_URI"))
    parser.add_argument("--mongo-db-name", default=os.getenv("MONGO_DB_NAME"))
    args = parser.parse_args()

    if not args.mongo_uri or not args.mongo_db_name:
        parser.error("Set MONGO_URI and MONGO_DB_NAME or pass both command-line options")
    sqlite_path, json_path = Path(args.sqlite), Path(args.state_json)
    if not sqlite_path.is_file() and not json_path.is_file():
        parser.error(f"Neither source exists: {sqlite_path} and {json_path}")

    if sqlite_path.is_file():
        source = sqlite3.connect(f"file:{sqlite_path.resolve()}?mode=ro", uri=True)
        try:
            integrity = source.execute("PRAGMA quick_check").fetchone()[0]
            if integrity != "ok":
                raise RuntimeError(f"SQLite integrity check failed: {integrity}")
        finally:
            source.close()

    client = MongoClient(args.mongo_uri, serverSelectionTimeoutMS=8000, connectTimeoutMS=8000)
    try:
        client.admin.command("ping")
        db = client[args.mongo_db_name]
        db["file_records"].create_index([("source_chat_id", ASCENDING), ("source_message_id", ASCENDING)], unique=True)
        db["file_records"].create_index([("archive_chat_id", ASCENDING), ("archive_message_id", ASCENDING)], unique=True)
        db["link_records"].create_index("payload", unique=True)
        db["app_settings"].create_index([("namespace", ASCENDING), ("key", ASCENDING)], unique=True)
        db["scheduled_message_deletions"].create_index([("delete_at", ASCENDING)])
        db["scheduled_message_deletions"].create_index([("chat_id", ASCENDING), ("message_id", ASCENDING)], unique=True)

        summary = {
            "state": "not found", "file_records": 0, "existing_files_preserved": 0,
            "link_records": 0, "existing_links_preserved": 0, "app_settings": 0,
            "scheduled_deletions": 0, "conflicts": [],
        }
        _import_state(db, _state_candidates(sqlite_path, json_path), summary)

        if sqlite_path.is_file():
            source = sqlite3.connect(f"file:{sqlite_path.resolve()}?mode=ro", uri=True)
            source.row_factory = sqlite3.Row
            try:
                tables = {row[0] for row in source.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                if "file_records" in tables:
                    for row in source.execute("SELECT * FROM file_records"):
                        item = dict(row)
                        key = {"source_chat_id": int(item["source_chat_id"]), "source_message_id": int(item["source_message_id"])}
                        doc = {**item, **key, "archive_chat_id": int(item["archive_chat_id"]),
                               "archive_message_id": int(item["archive_message_id"])}
                        try:
                            result = db["file_records"].update_one(key, {"$setOnInsert": doc}, upsert=True)
                            if result.upserted_id is not None:
                                summary["file_records"] += 1
                            else:
                                found = db["file_records"].find_one(key)
                                if (int(found.get("archive_chat_id", 0)), int(found.get("archive_message_id", 0))) != (doc["archive_chat_id"], doc["archive_message_id"]):
                                    summary["conflicts"].append(f"file {key}: destination already points to a different archive message; destination preserved")
                                else:
                                    summary["existing_files_preserved"] += 1
                        except DuplicateKeyError as exc:
                            summary["conflicts"].append(f"file {key}: unique archive-message collision: {exc}")
                if "link_records" in tables:
                    for row in source.execute("SELECT * FROM link_records"):
                        item = dict(row)
                        payload = str(item["payload"])
                        doc = {**item, "payload": payload, "archive_message_id": int(item["archive_message_id"])}
                        try:
                            result = db["link_records"].update_one({"payload": payload}, {"$setOnInsert": doc}, upsert=True)
                            if result.upserted_id is not None:
                                summary["link_records"] += 1
                            else:
                                found = db["link_records"].find_one({"payload": payload})
                                if int(found.get("archive_message_id", -1)) != doc["archive_message_id"]:
                                    summary["conflicts"].append(f"link {payload}: destination points to a different archive message; destination preserved")
                                else:
                                    summary["existing_links_preserved"] += 1
                        except DuplicateKeyError as exc:
                            summary["conflicts"].append(f"link {payload}: duplicate payload collision: {exc}")
                if "app_settings" in tables:
                    for row in source.execute("SELECT * FROM app_settings"):
                        item = dict(row)
                        key = {"namespace": str(item["namespace"]), "key": str(item["key"])}
                        value = json.loads(item["value"])
                        result = db["app_settings"].update_one(key, {"$setOnInsert": {
                            **key, "value": value, "updated_at": item.get("updated_at")
                        }}, upsert=True)
                        if result.upserted_id is not None:
                            summary["app_settings"] += 1
                if "scheduled_message_deletions" in tables:
                    for row in source.execute("SELECT * FROM scheduled_message_deletions"):
                        item = dict(row)
                        key = {"chat_id": int(item["chat_id"]), "message_id": int(item["message_id"])}
                        result = db["scheduled_message_deletions"].update_one(key, {"$setOnInsert": {
                            **key, "delete_at": float(item["delete_at"]), "created_at": item.get("created_at")
                        }}, upsert=True)
                        if result.upserted_id is not None:
                            summary["scheduled_deletions"] += 1
            finally:
                source.close()

        print(json.dumps(summary, indent=2, default=str))
        if summary["conflicts"]:
            print("Migration finished with conflicts. Resolve them before running the bot.", file=sys.stderr)
            return 2
        print("Migration completed. Source SQLite/JSON backups were not modified or deleted.")
        return 0
    finally:
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())
