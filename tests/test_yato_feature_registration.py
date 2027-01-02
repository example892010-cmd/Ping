import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class YatoFeatureRegistrationTests(unittest.TestCase):
    def test_photo_commands_are_registered(self):
        source = (ROOT / "helper" / "yato_features.py").read_text(encoding="utf-8")
        self.assertIn('(set_photo_command, ["setstartphoto", "setwelcomephoto"])', source)
        self.assertIn('(set_photo_command, ["setfsubphoto"])', source)
        self.assertIn('(remove_photo_command, ["removestartphoto", "removewelcomephoto"])', source)
        self.assertIn('(remove_photo_command, ["removefsubphoto"])', source)

    def test_old_channel_ids_are_retained_when_removed(self):
        source = (ROOT / "helper" / "yato_features.py").read_text(encoding="utf-8")
        self.assertIn('info["removed_from_rotation"] = True', source)
        self.assertIn('info["is_active"] = False', source)
        self.assertNotIn('registry.pop(', source)
        bot_source = (ROOT / "bot.py").read_text(encoding="utf-8")
        self.assertIn("link_reader = getattr(database, \"get_link\", None)", bot_source)
        self.assertIn("asyncio.to_thread(link_reader, param)", bot_source)

    def test_yato_cancel_is_scoped_and_consumed_messages_are_tracked(self):
        source = (ROOT / "helper" / "yato_features.py").read_text(encoding="utf-8")
        self.assertIn('(cancel_yato_command, ["cancel"])', source)
        self.assertIn('bot.yato_consumed_private_messages = consumed_messages', source)
        self.assertIn('mark_consumed(message)', source)

    def test_migration_normalizes_state_metadata_before_comparison(self):
        source = (ROOT / "migrate_sqlite_to_mongo.py").read_text(encoding="utf-8")
        self.assertIn('state.pop("_state_message_id", None)', source)
        self.assertIn('candidates.append((int(row["revision"]), state, "SQLite", state_message_id))', source)

    def test_mongodb_deletion_queue_is_unique_per_delivered_message(self):
        source = (ROOT / "helper" / "mongo_store.py").read_text(encoding="utf-8")
        self.assertIn('self.deletions.create_index([("chat_id", ASCENDING), ("message_id", ASCENDING)], unique=True)', source)

    def test_original_batch_command_is_not_overridden(self):
        source = (ROOT / "helper" / "yato_features.py").read_text(encoding="utf-8")
        self.assertIn('(dbbatch_command, ["dbbatch"])', source)
        self.assertNotIn('(dbbatch_command, ["batch"])', source)


if __name__ == "__main__":
    unittest.main()
