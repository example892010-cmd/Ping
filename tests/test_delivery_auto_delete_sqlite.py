import time

from helper.sqlite_store import SQLiteStore


def test_scheduled_delivery_deletion_survives_database_reopen(tmp_path):
    database_path = tmp_path / "aniflix.sqlite3"
    store = SQLiteStore(str(database_path))
    deadline = time.time() + 1800
    store.schedule_message_deletion(-100123, 456, deadline)
    assert store.get_due_message_deletions(deadline - 1) == []
    store.close()

    reopened = SQLiteStore(str(database_path))
    due = reopened.get_due_message_deletions(deadline)
    assert due == [{"chat_id": -100123, "message_id": 456, "delete_at": deadline}]
    reopened.remove_scheduled_message_deletion(-100123, 456)
    assert reopened.get_due_message_deletions(deadline) == []
    reopened.close()


def test_scheduled_delivery_deletion_updates_existing_deadline(tmp_path):
    store = SQLiteStore(str(tmp_path / "aniflix.sqlite3"))
    store.schedule_message_deletion(123, 10, 1000)
    store.schedule_message_deletion(123, 10, 2000)
    due = store.get_due_message_deletions(2000)
    assert len(due) == 1
    assert due[0]["delete_at"] == 2000
    store.close()


def test_batch_scheduled_deletions_are_written_together(tmp_path):
    store = SQLiteStore(str(tmp_path / "aniflix.sqlite3"))
    store.schedule_message_deletions([
        {"chat_id": 321, "message_id": 11, "delete_at": 3000},
        {"chat_id": 321, "message_id": 12, "delete_at": 3000},
        {"chat_id": 321, "message_id": 13, "delete_at": 3000},
    ], retrieval_link="https://t.me/example?start=batch_test")

    due = store.get_due_message_deletions(3000, limit=10)
    assert [(item["chat_id"], item["message_id"]) for item in due] == [
        (321, 11), (321, 12), (321, 13)
    ]
    assert all(item["delete_at"] == 3000 for item in due)
    store.close()
