"""Regression tests for the low-latency Telegram file retrieval path."""
import ast
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "bot.py").read_text(encoding="utf-8")
TREE = ast.parse(SOURCE)


def function_node(name):
    return next(
        node for node in TREE.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name
    )


def calls_in(node):
    return [
        item.func.id if isinstance(item.func, ast.Name)
        else item.func.attr if isinstance(item.func, ast.Attribute)
        else ""
        for item in ast.walk(node)
        if isinstance(item, ast.Call)
    ]


class DeliverySpeedRegressionTests(unittest.TestCase):
    def test_file_delivery_settings_are_loaded_once_as_one_snapshot(self):
        node = function_node("_deliver_start_payload")
        calls = [item for item in ast.walk(node) if isinstance(item, ast.Call)]
        to_thread_calls = [
            call for call in calls
            if isinstance(call.func, ast.Attribute) and call.func.attr == "to_thread"
        ]
        self.assertEqual(len(to_thread_calls), 2)
        helper_calls = set(calls_in(node))
        self.assertIn("_delivery_protect_content", helper_calls)
        self.assertIn("_delivery_hide_caption", helper_calls)
        self.assertIn("_delivery_reply_markup", helper_calls)

    def test_user_tracking_and_click_analytics_are_after_link_processing(self):
        node = function_node("start_handler")
        try_node = next(
            item for item in ast.walk(node)
            if isinstance(item, ast.Try)
            and any(
                "_record_link_click" in ast.get_source_segment(SOURCE, statement)
                for statement in item.finalbody
            )
        )
        main_path = ast.get_source_segment(SOURCE, try_node)
        cleanup_path = "\n".join(
            ast.get_source_segment(SOURCE, statement) for statement in try_node.finalbody
        )
        self.assertIn("return await _process_start_payload", main_path)
        self.assertIn("_record_link_click", cleanup_path)
        self.assertIn("await record_start_user()", cleanup_path)
        self.assertIn("await asyncio.to_thread(_record_link_click", cleanup_path)
        self.assertIn("await asyncio.to_thread(", ast.get_source_segment(SOURCE, node))

    def test_batch_auto_delete_is_scheduled_after_delivery_in_one_bulk_operation(self):
        finish = function_node("_finish_delivery_auto_delete")
        callback = function_node("_deliver_start_payload")
        callback_source = ast.get_source_segment(SOURCE, callback)
        finish_source = ast.get_source_segment(SOURCE, finish)
        self.assertIn("_schedule_delivered_messages_deletion(", finish_source)
        self.assertNotIn("_schedule_delivered_message_deletion(", callback_source)
        self.assertIn("delivered_messages.append(delivered)", callback_source)

    def test_mongodb_and_sqlite_support_bulk_deletion_scheduling(self):
        mongo_source = (ROOT / "helper" / "mongo_store.py").read_text(encoding="utf-8")
        sqlite_source = (ROOT / "helper" / "sqlite_store.py").read_text(encoding="utf-8")
        self.assertIn("def schedule_message_deletions(", mongo_source)
        self.assertIn("self.deletions.bulk_write(operations, ordered=False)", mongo_source)
        self.assertIn("def schedule_message_deletions(", sqlite_source)
        self.assertIn("self._connection.executemany(", sqlite_source)

    def test_delivery_auto_delete_settings_are_not_read_per_file(self):
        schedule = function_node("_schedule_delivered_message_deletion")
        self.assertIn("if settings is None:", ast.get_source_segment(SOURCE, schedule))
        finish = function_node("_finish_delivery_auto_delete")
        self.assertIn("settings = _auto_delete_settings()", ast.get_source_segment(SOURCE, finish))

    def test_single_file_storage_uses_direct_copy_and_batch_uses_bulk_forward(self):
        storage_source = (ROOT / "helper" / "storage.py").read_text(encoding="utf-8")
        self.assertIn("copy_method = getattr(client, \"copy_message\", None)", storage_source)
        self.assertIn("delivered_message = await copy_method(**kwargs)", storage_source)
        self.assertIn("await client.forward_messages(", storage_source)
        self.assertIn("message_ids=valid_ids", storage_source)


    def test_disabled_shortener_skips_premium_database_lookup(self):
        node = function_node("_process_start_payload")
        source_segment = ast.get_source_segment(SOURCE, node)
        self.assertIn('shortener = await asyncio.to_thread(_url_shortener_settings)', source_segment)
        self.assertIn('if shortener["enabled"]:', source_segment)
        self.assertIn('bot.state_store.database.is_user_premium, user_id', source_segment)
        self.assertIn('is_exempt = True', source_segment)


if __name__ == "__main__":
    unittest.main()
