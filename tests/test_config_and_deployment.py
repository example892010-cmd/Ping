import unittest
from pathlib import Path
from config import load_settings

ROOT = Path(__file__).resolve().parents[1]
BASE = {
    "BOT_TOKEN": "123456:TEST_TOKEN",
    "API_ID": "12345",
    "API_HASH": "test_hash",
    "OWNER_ID": "123456789",
    "ADMIN_ID": "987654321",
    "MONGO_URI": "mongodb://localhost:27017",
    "MONGO_DB_NAME": "FileStore",
    "DB_CHANNEL": "-1001234567890",
}


class ConfigAndDeploymentTests(unittest.TestCase):
    def test_settings_load_and_owner_is_admin(self):
        settings = load_settings(BASE)
        self.assertEqual(settings.archive_channel_id, -1001234567890)
        self.assertEqual(settings.admins, (123456789, 987654321))
        self.assertFalse(settings.protect_content)

    def test_old_protect_content_environment_setting_is_ignored(self):
        settings = load_settings({**BASE, "PROTECT_CONTENT": "true"})
        self.assertFalse(settings.protect_content)

    def test_extra_admins_are_parsed(self):
        source = {**BASE, "ADMINS": "111, 222;333"}
        self.assertEqual(load_settings(source).admins, (111, 222, 333, 123456789, 987654321))

    def test_batch_reader_session_is_optional_and_not_echoed(self):
        self.assertIsNone(load_settings(BASE).batch_user_session_string)
        settings = load_settings({**BASE, "BATCH_USER_SESSION_STRING": "private-session"})
        self.assertEqual(settings.batch_user_session_string, "private-session")

    def test_missing_token_and_invalid_channel_fail(self):
        with self.assertRaisesRegex(ValueError, "BOT_TOKEN"):
            load_settings({k: v for k, v in BASE.items() if k != "BOT_TOKEN"})
        with self.assertRaisesRegex(ValueError, "beginning with -100"):
            load_settings({**BASE, "DB_CHANNEL": "-12345"})

    def test_only_canonical_bot_token_and_db_channel_names_are_required(self):
        with self.assertRaisesRegex(ValueError, "BOT_TOKEN"):
            load_settings({**{k: v for k, v in BASE.items() if k != "BOT_TOKEN"}, "TOKEN": BASE["BOT_TOKEN"]})
        with self.assertRaisesRegex(ValueError, "DB_CHANNEL"):
            load_settings({**{k: v for k, v in BASE.items() if k != "DB_CHANNEL"}, "ARCHIVE_CHANNEL_ID": BASE["DB_CHANNEL"]})

    def test_mongodb_is_the_runtime_database_and_exact_eight_env_vars_are_present(self):
        requirements = (ROOT / "requirements.txt").read_text().lower()
        self.assertIn("pymongo", requirements)
        render = (ROOT / "render.yaml").read_text()
        for key in ("API_ID", "API_HASH", "BOT_TOKEN", "OWNER_ID", "ADMIN_ID", "MONGO_URI", "MONGO_DB_NAME", "DB_CHANNEL"):
            self.assertIn(f"key: {key}", render)
        self.assertIn("MongoStore", (ROOT / "helper/state_store.py").read_text())
        self.assertIn("MongoClient", (ROOT / "helper/mongo_store.py").read_text())

    def test_render_blueprint_is_free_web_service(self):
        render = (ROOT / "render.yaml").read_text()
        self.assertIn("type: web", render)
        self.assertIn("plan: free", render)
        self.assertIn("healthCheckPath: /health", render)
        self.assertIn("startCommand: python main.py", render)

    def test_runtime_uses_mongodb_and_delivery_auto_delete_is_separate_from_archive_cleanup(self):
        state_source = (ROOT / "helper/state_store.py").read_text()
        mongo_source = (ROOT / "helper/mongo_store.py").read_text()
        self.assertIn("MongoStore", state_source)
        self.assertIn("MongoClient", mongo_source)
        bot_source = (ROOT / "bot.py").read_text()
        storage_source = (ROOT / "helper/storage.py").read_text()
        sqlite_source = (ROOT / "helper/sqlite_store.py").read_text()
        self.assertIn("async def _finish_auto_collection", bot_source)
        self.assertIn("await client.delete_messages(channel_id, source_ids[offset:offset + 100])", bot_source)
        self.assertIn("# Delete only the messages in this completed batch", bot_source)
        self.assertIn('callback_data="adm_autodel"', bot_source)
        self.assertIn('"delivery_auto_delete"', bot_source)
        self.assertIn("def on_delivered(delivered: Message)", bot_source)
        self.assertIn("_schedule_delivered_messages_deletion(", bot_source)
        self.assertIn("schedule_message_deletions", bot_source)
        self.assertIn("scheduled_message_deletions", sqlite_source)
        self.assertIn("scheduled_message_deletions", mongo_source)
        self.assertIn("on_delivered", storage_source)

    def test_no_production_get_chat_history_calls(self):
        production_files = [ROOT / "main.py", ROOT / "bot.py", ROOT / "config.py"]
        production_files.extend((ROOT / "helper").glob("*.py"))
        for path in production_files:
            self.assertNotIn(".get_chat_history(", path.read_text(), str(path))


if __name__ == "__main__":
    unittest.main()
