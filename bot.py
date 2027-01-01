import asyncio
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from typing import Dict, List, Optional, Iterable
from urllib.parse import urlparse
from pyrogram import Client, filters
from pyrogram.types import (
    Message,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    CallbackQuery
)
from pyrogram.errors import (
    FloodWait,
    UserNotParticipant,
    MessageNotModified
)

import config
from helper.state_store import StateStore
from helper.link_codec import (
    decode_batch,
    decode_batch_manifest_id,
    decode_message_id,
    encode_batch_manifest_id,
    encode_message_id,
    decode_yato_message_reference,
)
from helper.storage import (
    MAX_BATCH_MESSAGES,
    Storage,
    deliver_archived_batch,
    deliver_archived_messages,
    save_batch_manifest,
)
from helper.upload_order import ordered_archive_message_ids, sort_upload_messages
from helper.url_shortener import (
    is_http_url,
    make_shortener_start_param,
    normalize_shortener_domain,
    shorten_url,
    unwrap_shortener_start_param,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("ANIFLIX-FILE-STORE-BOT")

# In-memory tracking for multi-file /getlink upload sessions
USER_UPLOAD_SESSIONS: Dict[int, Dict] = {}
# In-memory tracking for /batch forwarding sessions
USER_BATCH_SESSIONS: Dict[int, Dict] = {}
# One-shot, channel-scoped /getlinkauto collection sessions.
AUTO_CHANNEL_SESSIONS: Dict[int, Dict] = {}
AUTO_COLLECTION_MIN = 1
AUTO_COLLECTION_MAX = 10
AUTO_COLLECTION_DEFAULT = 3
ADMIN_PENDING_ACTIONS: Dict[int, str] = {}
ADMIN_PENDING_DATA: Dict[int, Dict] = {}
AUTO_DELETE_WORKER_TASK = None


def _get_archive_channel_id() -> int:
    return bot.settings.archive_channel_id


def _get_admins() -> List[int]:
    return list(bot.settings.admins)


class AniflixBot(Client):
    def __init__(self, settings=None):
        self.settings = settings or config.load_settings()
        super().__init__(
            name=self.settings.session_name,
            api_id=self.settings.api_id,
            api_hash=self.settings.api_hash,
            bot_token=self.settings.bot_token,
            workers=8
        )
        self.archive_channel_id = self.settings.archive_channel_id
        self.db_channels = {}
        self.primary_db_channel = self.archive_channel_id
        self.state_store = StateStore(
            self, self.archive_channel_id,
            mongo_uri=self.settings.mongo_uri,
            mongo_db_name=self.settings.mongo_db_name,
        )
        self.file_storage = Storage(self, self.archive_channel_id, self.state_store.database)
        self.batch_reader = None
        if self.settings.batch_user_session_string:
            self.batch_reader = Client(
                name=f"{self.settings.session_name}_batch_reader",
                api_id=self.settings.api_id,
                api_hash=self.settings.api_hash,
                session_string=self.settings.batch_user_session_string,
                no_updates=True,
            )

    async def start(self):
        await super().start()
        try:
            if self.batch_reader:
                await self.batch_reader.start()
                logger.info("Optional MTProto batch reader started.")
            me = await self.get_me()
            self.username = me.username
            self.started_at = time.time()
            logger.info(f"Bot started as @{self.username}")
            if hasattr(self.state_store.database, "ensure_connected"):
                await asyncio.to_thread(self.state_store.database.ensure_connected)
            await self.state_store.load_state()
            logger.info("Bot state initialized successfully.")
            channel_registry = self.state_store.database.get_db_channels()
            base_id = int(self.settings.archive_channel_id)
            if str(base_id) not in channel_registry:
                channel_registry[str(base_id)] = {
                    "name": "Primary Archive (original)", "is_primary": True,
                    "is_active": True, "added_by": self.settings.owner_id,
                }
            selected_primary = next((int(cid) for cid, item in channel_registry.items()
                                     if item.get("is_primary") and item.get("is_active", True)), base_id)
            for channel_id_text, channel_data in list(channel_registry.items()):
                if not channel_data.get("is_active", True):
                    continue
                try:
                    chat = await self.get_chat(int(channel_id_text))
                    channel_data["name"] = getattr(chat, "title", None) or channel_data.get("name", "Archive")
                    channel_data["is_active"] = True
                except Exception as exc:
                    channel_data["is_active"] = False
                    logger.warning("Configured archive channel %s is currently unavailable: %s", channel_id_text, exc)
            if not channel_registry.get(str(selected_primary), {}).get("is_active", False):
                fallback_primary = next(
                    (int(cid) for cid, item in channel_registry.items() if item.get("is_active", False)),
                    None,
                )
                if fallback_primary is None:
                    raise RuntimeError(
                        "No accessible active archive channel is available. "
                        "Check bot administrator permissions or activate a registered DB channel. "
                        "No existing archive channel or stored file was changed."
                    )
                selected_primary = fallback_primary
            for cid, data in channel_registry.items():
                data["is_primary"] = int(cid) == selected_primary
            self.state_store.database.set_db_channels(channel_registry)
            self.db_channels = channel_registry
            self.primary_db_channel = selected_primary
            self.archive_channel_id = selected_primary
            self.file_storage.archive_channel_id = selected_primary
            logger.info("Active archive channel selected: %s", selected_primary)
            global AUTO_DELETE_WORKER_TASK
            if AUTO_DELETE_WORKER_TASK is None or AUTO_DELETE_WORKER_TASK.done():
                AUTO_DELETE_WORKER_TASK = asyncio.create_task(_auto_delete_worker())
        except Exception:
            if self.batch_reader and self.batch_reader.is_connected:
                await self.batch_reader.stop()
            await super().stop()
            raise

    async def stop(self, *args):
        global AUTO_DELETE_WORKER_TASK
        if AUTO_DELETE_WORKER_TASK and not AUTO_DELETE_WORKER_TASK.done():
            AUTO_DELETE_WORKER_TASK.cancel()
            try:
                await AUTO_DELETE_WORKER_TASK
            except asyncio.CancelledError:
                pass
            AUTO_DELETE_WORKER_TASK = None
        await self.state_store.save_state()
        if self.batch_reader and self.batch_reader.is_connected:
            await self.batch_reader.stop()
        await super().stop(*args)
        self.state_store.close()
        logger.info("Bot stopped cleanly.")


bot = AniflixBot()


def _schedule_background_task(coro, label: str) -> None:
    """Run non-blocking bookkeeping off the critical user-delivery path."""
    async def _runner():
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Background task failed: %s", label)

    try:
        asyncio.create_task(_runner())
    except RuntimeError:
        logger.debug("Could not schedule background task %s; no running loop.", label)


# ------------------- HELPER FUNCTIONS ------------------- #

def is_admin(user_id: int) -> bool:
    if user_id in _get_admins():
        return True
    admins = bot.state_store.get_admins()
    return user_id in admins


def is_owner(user_id: int) -> bool:
    return user_id == bot.settings.owner_id


def _member_status_name(member) -> str:
    return str(getattr(member, "status", "")).upper().split(".")[-1]


def _is_joined_member(member) -> bool:
    status = _member_status_name(member)
    if status in {"MEMBER", "ADMINISTRATOR", "OWNER", "CREATOR"}:
        return True
    if status == "RESTRICTED":
        return bool(getattr(member, "is_member", False))
    return False


async def _has_recorded_pending_fsub_request(client: Client, channel_id: int, user_id: int) -> bool:
    try:
        stats_by_channel = bot.state_store.get("fsub_stats", {})
        stats = stats_by_channel.get(str(int(channel_id)), {}) if isinstance(stats_by_channel, dict) else {}
        pending_ids = {int(value) for value in stats.get("pending", [])}
        accepted_ids = {int(value) for value in stats.get("accepted", [])}
        closed_ids = {int(value) for value in stats.get("closed", [])}

        if int(user_id) in pending_ids:
            return True
        if int(user_id) in accepted_ids or int(user_id) in closed_ids:
            return False

        return bool(bot.state_store.has_fsub_join_request(channel_id, user_id))
    except Exception:
        logger.exception(
            "Could not verify recorded FSUB join request (channel=%s, user=%s)",
            channel_id, user_id,
        )
        return False


async def check_fsub(client: Client, user_id: int) -> List[Dict]:
    fsub_channels = list(bot.state_store.get_fsub_channels())
    if len(fsub_channels) == 0:
        return []

    async def inspect_channel(ch: Dict):
        chat_identifier = ch.get("id") or ch.get("username")
        channel_id = int(ch.get("id") or 0)
        is_request_channel = bool(
            ch.get("join_request") or ch.get("type") == "join_request"
        )
        has_saved_request = bool(
            is_request_channel
            and channel_id
            and bot.state_store.has_fsub_join_request(channel_id, user_id)
        )
        try:
            member = await client.get_chat_member(chat_identifier, user_id)
            if not _is_joined_member(member):
                if is_request_channel and channel_id and await _has_recorded_pending_fsub_request(
                    client, channel_id, user_id
                ):
                    return None, None

                waiting = dict(ch)
                timer_minutes = int(waiting.get("timer_minutes") or 0)
                if timer_minutes > 0:
                    try:
                        invite_kwargs = {
                            "chat_id": channel_id,
                            "creates_join_request": is_request_channel,
                            "expire_date": datetime.now(timezone.utc) + timedelta(minutes=timer_minutes),
                        }
                        fresh_invite = await client.create_chat_invite_link(**invite_kwargs)
                        waiting["runtime_link"] = fresh_invite.invite_link
                    except Exception as exc:
                        waiting["invite_unavailable"] = True
                        logger.warning("Could not create timed FSUB invite for channel %s: %s", channel_id, exc)
                return waiting, None

            if has_saved_request:
                return None, (channel_id, True)
            if channel_id and not is_request_channel:
                return None, (channel_id, False)
            return None, None

        except UserNotParticipant:
            if is_request_channel and channel_id and await _has_recorded_pending_fsub_request(
                client, channel_id, user_id
            ):
                return None, None
            return dict(ch), None
        except Exception as exc:
            if is_request_channel and channel_id and await _has_recorded_pending_fsub_request(
                client, channel_id, user_id
            ):
                return None, None
            logger.warning("FSUB membership check failed for %s: %s", chat_identifier, exc)
            return dict(ch), None

    results = await asyncio.gather(*(inspect_channel(channel) for channel in fsub_channels))
    unjoined = []
    for ch, record_action in results:
        if ch is not None:
            unjoined.append(ch)
        if record_action:
            channel_id, accepted = record_action
            _schedule_background_task(
                bot.state_store.record_fsub_member(channel_id, user_id, accepted=accepted),
                "fsub_member_record",
            )
    return unjoined


# ------------------- PERSISTENT DELIVERY AUTO DELETE ------------------- #

AUTO_DELETE_NAMESPACE = "delivery_auto_delete"
AUTO_DELETE_DEFAULTS = {
    "enabled": False,
    "minutes": 30,
    "warning_enabled": True,
    "warning_message": "⚠️ These files will be deleted in {time}.",
}


def _get_delivery_options() -> tuple[bool, bool, Optional[InlineKeyboardMarkup]]:
    """Fetch delivery settings once per request: (protect_content, hide_caption, reply_markup)."""
    protect_content = False
    hide_caption = False
    reply_markup = None
    try:
        delivery_settings = bot.state_store.database.get_app_settings("delivery") or {}
        protect_content = bool(delivery_settings.get("protect_content", False))
        hide_caption = bool(delivery_settings.get("hide_caption", False))
        enabled = bool(delivery_settings.get("button_enabled", False))
        label = str(delivery_settings.get("button_label", "")).strip()[:64]
        url = str(delivery_settings.get("button_url", "")).strip()
        if enabled and label and url.startswith(("https://", "http://", "tg://")):
            reply_markup = InlineKeyboardMarkup([[InlineKeyboardButton(label, url=url)]])
    except Exception:
        logger.exception("Could not load delivery settings")
    return protect_content, hide_caption, reply_markup


def _delivery_protect_content() -> bool:
    return _get_delivery_options()[0]


def _delivery_hide_caption() -> bool:
    return _get_delivery_options()[1]


def _delivery_reply_markup():
    return _get_delivery_options()[2]


def _retrieval_link(param: str) -> str:
    return f"https://t.me/{bot.username}?start={param}"


def _auto_delete_settings() -> Dict:
    saved = bot.state_store.database.get_app_settings(AUTO_DELETE_NAMESPACE)
    settings = dict(AUTO_DELETE_DEFAULTS)
    settings.update({key: value for key, value in saved.items() if key in settings})
    try:
        settings["minutes"] = max(30, min(1440, int(settings.get("minutes", 30))))
    except (TypeError, ValueError):
        settings["minutes"] = 30
    settings["enabled"] = bool(settings.get("enabled"))
    settings["warning_enabled"] = bool(settings.get("warning_enabled"))
    warning_message = settings.get("warning_message")
    if not isinstance(warning_message, str) or not warning_message.strip():
        settings["warning_message"] = AUTO_DELETE_DEFAULTS["warning_message"]
    else:
        settings["warning_message"] = warning_message.strip()[:1000]
    return settings


def _schedule_delivered_message_deletion(
    delivered_message: Message,
    retrieval_link: Optional[str] = None,
    delete_at: Optional[float] = None,
) -> None:
    settings = _auto_delete_settings()
    if not settings["enabled"]:
        return
    chat_id = int(getattr(getattr(delivered_message, "chat", None), "id", 0) or 0)
    message_id = int(getattr(delivered_message, "id", 0) or 0)
    if chat_id <= 0 or message_id <= 0:
        return
    deadline = float(delete_at or (time.time() + settings["minutes"] * 60))
    database = bot.state_store.database
    try:
        database.schedule_message_deletion(chat_id, message_id, deadline, retrieval_link)
    except TypeError:
        database.schedule_message_deletion(chat_id, message_id, deadline)

    global AUTO_DELETE_WORKER_TASK
    if AUTO_DELETE_WORKER_TASK is None or AUTO_DELETE_WORKER_TASK.done():
        try:
            AUTO_DELETE_WORKER_TASK = asyncio.create_task(_auto_delete_worker())
        except RuntimeError:
            logger.exception("Could not start auto-delete worker from delivery handler")


def _auto_delete_duration_label(minutes: int) -> str:
    if minutes % 60 == 0:
        hours = minutes // 60
        return f"{hours} hour" if hours == 1 else f"{hours} hours"
    return f"{minutes} minute" if minutes == 1 else f"{minutes} minutes"


async def _finish_delivery_auto_delete(
    client: Client,
    user_id: int,
    delivered_messages: List[Message],
    retrieval_link: str,
) -> None:
    settings = _auto_delete_settings()
    if not settings["enabled"] or not delivered_messages:
        return

    deadline = time.time() + settings["minutes"] * 60
    for delivered in delivered_messages:
        _schedule_delivered_message_deletion(delivered, retrieval_link, deadline)

    if not settings["warning_enabled"]:
        return

    duration = _auto_delete_duration_label(settings["minutes"])
    warning_text = (
        settings["warning_message"]
        .replace("{time}", duration)
        .replace("{minutes}", str(settings["minutes"]))
    )
    try:
        warning = await client.send_message(user_id, warning_text, parse_mode=None)
        _schedule_delivered_message_deletion(warning, retrieval_link=None, delete_at=deadline)
    except Exception:
        logger.exception("Could not send the auto-delete warning to user %s", user_id)


async def _auto_delete_worker() -> None:
    database = bot.state_store.database
    while True:
        retrieval_notices = {}
        try:
            due = database.get_due_message_deletions(time.time(), limit=1000)
            grouped = {}
            for item in due:
                grouped.setdefault(int(item["chat_id"]), []).append(item)

            for chat_id, chat_items in grouped.items():
                for offset in range(0, len(chat_items), 100):
                    chunk = chat_items[offset:offset + 100]
                    message_ids = [int(item["message_id"]) for item in chunk]
                    try:
                        await bot.delete_messages(chat_id, message_ids)
                    except FloodWait as wait:
                        delay = max(5, int(getattr(wait, "value", 1) or 1))
                        for item in chunk:
                            database.retry_scheduled_message_deletion(
                                chat_id, int(item["message_id"]), delay, "Telegram FloodWait"
                            )
                        continue
                    except Exception as exc:
                        logger.warning(
                            "Bulk auto-delete request failed for chat %s (%s messages): %s",
                            chat_id, len(message_ids), exc,
                        )

                    try:
                        remaining = await bot.get_messages(chat_id, message_ids)
                        if not isinstance(remaining, (list, tuple)):
                            remaining = [remaining]
                        remaining_ids = {
                            int(getattr(msg, "id", 0) or 0)
                            for msg in remaining
                            if msg and not getattr(msg, "empty", False)
                        }
                    except Exception as exc:
                        logger.warning(
                            "Could not verify auto-delete for chat %s; retaining %s jobs: %s",
                            chat_id, len(chunk), exc,
                        )
                        for item in chunk:
                            database.retry_scheduled_message_deletion(
                                chat_id, int(item["message_id"]), 30, str(exc)
                            )
                        continue

                    for item in chunk:
                        message_id = int(item["message_id"])
                        if message_id in remaining_ids:
                            retry_count = int(item.get("retry_count", 0) or 0)
                            delay = min(300, 10 * (2 ** min(retry_count, 5)))
                            database.retry_scheduled_message_deletion(
                                chat_id, message_id, delay,
                                "Telegram returned but message still exists after deletion",
                            )
                            continue

                        database.remove_scheduled_message_deletion(chat_id, message_id)
                        retrieval_link = item.get("retrieval_link")
                        if retrieval_link:
                            retrieval_notices[(chat_id, retrieval_link)] = True

            for chat_id, retrieval_link in retrieval_notices:
                has_pending = getattr(database, "has_pending_deletions_for_link", None)
                if callable(has_pending) and has_pending(chat_id, retrieval_link):
                    continue
                try:
                    await bot.send_message(
                        chat_id,
                        "🗑️ Your previous files were automatically deleted. Use the button to retrieve them again.",
                        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("♻️ Get Files Again", url=retrieval_link)]]),
                    )
                except Exception as exc:
                    logger.info("Could not send auto-delete retrieval notice to %s: %s", chat_id, exc)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Auto-delete worker cycle failed; scheduled jobs remain persisted for retry.")

        await asyncio.sleep(5)


# ------------------- COMMAND: /START ------------------- #

async def _deliver_start_payload(
    client: Client,
    user_id: int,
    message: Message,
    param: str,
    *,
    start_ts: Optional[float] = None,
    fsub_ms: float = 0.0,
):
    """Deliver a single file, a new ordered manifest, or a legacy bounded range."""
    t0 = start_ts if start_ts is not None else time.perf_counter()
    delivered_messages: List[Message] = []
    auto_delete_finalized = False
    db_ms = 0.0
    manifest_ms = 0.0
    archive_ms = 0.0
    delivery_ms = 0.0

    def track_delivered_message(delivered: Message) -> Message:
        if delivered:
            delivered_messages.append(delivered)
        return delivered

    on_delivered = lambda delivered: _schedule_delivered_message_deletion(
        track_delivered_message(delivered), _retrieval_link(param)
    )

    async def finalize_delivery() -> None:
        nonlocal auto_delete_finalized
        if auto_delete_finalized:
            return
        auto_delete_finalized = True
        try:
            await _finish_delivery_auto_delete(
                client, user_id, delivered_messages, _retrieval_link(param)
            )
        except Exception:
            logger.exception("Could not finalize delivery auto-delete for user %s", user_id)

    try:
        db_start = time.perf_counter()
        link_record = bot.state_store.database.get_link(param) if hasattr(bot.state_store.database, "get_link") else None
        protect_content, hide_caption, delivery_markup = _get_delivery_options()
        db_ms = (time.perf_counter() - db_start) * 1000.0

        archive_channel_id = int((link_record or {}).get("archive_chat_id") or bot.settings.archive_channel_id)
        registered_ids = [int(bot.settings.archive_channel_id)]
        registered_ids.extend(int(cid) for cid in getattr(bot, "db_channels", {}).keys())
        if link_record and link_record.get("archive_chat_id"):
            registered_ids.append(int(link_record["archive_chat_id"]))

        yato_reference = decode_yato_message_reference(param, registered_ids)
        if yato_reference:
            yato_channel_id, yato_message_ids = yato_reference
            deliv_start = time.perf_counter()
            sent_count, failed_count = await deliver_archived_messages(
                client,
                yato_channel_id,
                yato_message_ids,
                user_id,
                protect_content,
                on_delivered=on_delivered,
                reply_markup=delivery_markup,
                hide_caption=hide_caption,
            )
            delivery_ms = (time.perf_counter() - deliv_start) * 1000.0
            _schedule_background_task(bot.state_store.update_stats(total_views=1), "update_views")
            if sent_count == 0:
                return await message.reply_text("❌ No files in this FileStore-Yato link are available in its original archive channel.")
            await finalize_delivery()
            if failed_count:
                await message.reply_text(f"⚠️ Yato link delivered: `{sent_count}` messages; `{failed_count}` unavailable.")
            return

        if param.startswith("batch_"):
            payload = param[6:]
            manifest_id = decode_batch_manifest_id(payload)
            if manifest_id is not None:
                man_start = time.perf_counter()
                deliv_start = time.perf_counter()
                sent_count, failed_count = await deliver_archived_batch(
                    client,
                    archive_channel_id,
                    manifest_id,
                    user_id,
                    protect_content,
                    on_delivered=on_delivered,
                    reply_markup=delivery_markup,
                    hide_caption=hide_caption,
                )
                elapsed_batch = (time.perf_counter() - man_start) * 1000.0
                manifest_ms = elapsed_batch
                delivery_ms = (time.perf_counter() - deliv_start) * 1000.0
                _schedule_background_task(bot.state_store.update_stats(total_views=1), "update_views")
                if sent_count == 0:
                    return await message.reply_text("❌ No files in this batch are available.")
                await finalize_delivery()
                if failed_count:
                    await message.reply_text(
                        f"⚠️ Batch delivered: `{sent_count}` files; `{failed_count}` unavailable."
                    )
                return

            start_id, end_id = decode_batch(payload)
            if end_id - start_id + 1 > MAX_BATCH_MESSAGES:
                return await message.reply_text(
                    f"❌ This legacy batch exceeds the {MAX_BATCH_MESSAGES}-message safety limit."
                )
            deliv_start = time.perf_counter()
            sent_count, failed_count = await deliver_archived_messages(
                client,
                archive_channel_id,
                list(range(start_id, end_id + 1)),
                user_id,
                protect_content,
                on_delivered=on_delivered,
                reply_markup=delivery_markup,
                hide_caption=hide_caption,
            )
            delivery_ms = (time.perf_counter() - deliv_start) * 1000.0
            _schedule_background_task(bot.state_store.update_stats(total_views=1), "update_views")
            if sent_count == 0:
                return await message.reply_text("❌ No files in this batch are available.")
            await finalize_delivery()
            if failed_count:
                await message.reply_text(
                    f"⚠️ Legacy batch delivered: `{sent_count}` files; `{failed_count}` unavailable."
                )
            return

        message_id = decode_message_id(param)
        arch_start = time.perf_counter()
        deliv_start = time.perf_counter()
        ok = await bot.file_storage.deliver_message(
            user_id, message_id, protect_content,
            on_delivered=on_delivered,
            reply_markup=delivery_markup,
            hide_caption=hide_caption,
            archive_channel_id=archive_channel_id,
        )
        now_ms = time.perf_counter()
        archive_ms = (now_ms - arch_start) * 1000.0
        delivery_ms = (now_ms - deliv_start) * 1000.0
        if not ok:
            return await message.reply_text("❌ This file is no longer available in the archive.")
        _schedule_background_task(bot.state_store.update_stats(total_views=1), "update_views")
        await finalize_delivery()
    except Exception as exc:
        if delivered_messages:
            await finalize_delivery()
        logger.warning("Start payload could not be delivered: %s", exc)
        await message.reply_text("❌ This link is corrupted, invalid, or expired.")
    finally:
        total_ms = (time.perf_counter() - t0) * 1000.0
        logger.info(
            "DELIVERY_TIMING user=%s payload_type=%s fsub=%.1fms db=%.1fms manifest=%.1fms archive=%.1fms telegram_delivery=%.1fms total=%.1fms",
            user_id,
            "batch" if param.startswith("batch_") else "single",
            fsub_ms,
            db_ms,
            manifest_ms,
            archive_ms,
            delivery_ms,
            total_ms,
        )


async def start_handler(client: Client, message: Message):
    req_start = time.perf_counter()
    user_id = message.from_user.id
    _schedule_background_task(
        bot.state_store.record_user(
            user_id,
            first_name=getattr(message.from_user, "first_name", "") or "",
            last_name=getattr(message.from_user, "last_name", "") or "",
            username=getattr(message.from_user, "username", "") or "",
        ),
        "record_user",
    )
    if bot.state_store.database.is_user_banned(user_id):
        return await message.reply_text("⛔ You are blocked from using this bot.")
    args = getattr(message, "command", []) or []
    if len(args) > 1:
        param = args[1]
        _schedule_background_task(
            asyncio.to_thread(
                _record_link_click_sync,
                param,
                int(message.from_user.id),
                getattr(message.from_user, "username", "") or "",
                getattr(message.from_user, "first_name", "") or "",
                getattr(message.from_user, "last_name", "") or "",
            ),
            "record_link_click",
        )
        fsub_start = time.perf_counter()
        unjoined = await check_fsub(client, user_id)
        fsub_ms = (time.perf_counter() - fsub_start) * 1000.0
        if unjoined:
            fsub_text = bot.state_store.get("fsub_message")
            default_fsub_text = (
                "⚠️ **Access Denied!**\n\n"
                "You must join our official channels to access files stored here.\n"
                "Join each channel below and tap **Try Again**."
            )
            return await _reply_configured_message(
                message,
                fsub_text,
                default_text=default_fsub_text,
                reply_markup=get_fsub_keyboard(unjoined, redirect_data=param),
            )
        return await _process_start_payload(
            client, user_id, message, param,
            start_ts=req_start, fsub_ms=fsub_ms,
        )
    return await _reply_welcome(message, message.from_user.first_name)


def _record_link_click_sync(param: str, uid: int, username: str, first_name: str, last_name: str) -> None:
    database = bot.state_store.database
    recorder = getattr(database, "record_unique_link_click", None)
    if not callable(recorder):
        return
    payload = _normalise_click_payload(param)
    try:
        recorder(payload, uid, username=username, first_name=first_name, last_name=last_name)
    except Exception:
        logger.exception("Could not record unique click for link payload %s", payload[:32])
