from helper.mongo_store import MongoStore


class RecordingCollection:
    def __init__(self):
        self.operations = None
        self.ordered = None

    def bulk_write(self, operations, ordered=True):
        self.operations = list(operations)
        self.ordered = ordered


def test_mongodb_schedules_all_files_with_one_bulk_write():
    store = object.__new__(MongoStore)
    collection = RecordingCollection()
    store.deletions = collection

    store.schedule_message_deletions(
        [
            {"chat_id": 12345, "message_id": 100, "delete_at": 2000},
            {"chat_id": 12345, "message_id": 101, "delete_at": 2000},
            {"chat_id": 12345, "message_id": 102, "delete_at": 2000},
        ],
        retrieval_link="https://t.me/example?start=batch_test",
    )

    assert collection.operations is not None
    assert len(collection.operations) == 3
    assert collection.ordered is False
