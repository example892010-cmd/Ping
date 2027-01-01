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
        # Keep Pyrogram Client.storage reserved for its internal MTProto session backend.
        self.file_storage = Storage(self, self.archive_channel_id, self.state_store.database)
        self.batch_reader = None
        if self.settings.batch_user_session_string:
            # Optional user authorization is isolated to /batch source reads.
            # Never log or persist the session string in project files.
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
            # Connect to MongoDB before loading settings; keep its network handshake
            # off the Telegram event loop.
            if hasattr(self.state_store.database, "ensure_connected"):
                await asyncio.to_thread(self.state_store.database.ensure_connected)
            # Initialize remote state safely without get_chat_history
            await self.state_store.load_state()
            logger.info("Bot state initialized successfully.")
            # Seed/restore the Yato-compatible multi-archive-channel registry.
            channel_registry = self.state_store.database.get_db_channels()
            base_id = int(self.settings.archive_channel_id)
            if str(base_id) not in channel_registry:
                channel_registry[str(base_id)] = {
                    "name": "Primary Archive (original)", "is_primary": True,
                    "is_active": True, "added_by": self.settings.owner_id,
                }
            selected_primary = next((int(cid) for cid, item in channel_registry.items()
                                     if item.get("is_primary") and item.get("is_active", True)), base_id)
            # Verify channels but retain records when one is temporarily inaccessible.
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


@bot.on_chat_member_updated(filters.channel)
async def record_fsub_membership_update(client: Client, update):
    """Count only Telegram membership updates, never button presses or requests."""
    try:
        channel_id = int(update.chat.id)
        old_member = getattr(update, "old_chat_member", None)
        new_member = getattr(update, "new_chat_member", None)
        user = getattr(new_member, "user", None)
        if not user:
            return
        became_member = _is_joined_member(new_member) and not (
            _is_joined_member(old_member) if old_member else False
        )
        if not became_member:
            return
        for channel in bot.state_store.get_fsub_channels():
            if int(channel.get("id") or 0) != channel_id:
                continue
            is_request_channel = bool(channel.get("join_request") or channel.get("type") == "join_request")
            if is_request_channel:
                if bot.state_store.has_fsub_join_request(channel_id, int(user.id)):
                    await bot.state_store.record_fsub_member(channel_id, int(user.id), accepted=True)
            else:
                await bot.state_store.record_fsub_member(channel_id, int(user.id))
            return
    except Exception:
        logger.exception("Could not record FSUB membership update")


@bot.on_chat_join_request(filters.channel)
async def record_fsub_join_request(client: Client, request):
    """Persist a user's request only when it used our configured FSUB invite."""
    try:
        channel_id = int(request.chat.id)
        user_id = int(request.from_user.id)
        invite = getattr(request, "invite_link", None)
        received_link = getattr(invite, "invite_link", None) if invite else None
        for channel in bot.state_store.get_fsub_channels():
            configured_id = int(channel.get("id") or 0)
            is_request_channel = bool(
                channel.get("join_request") or channel.get("type") == "join_request"
            )
            if configured_id != channel_id or not is_request_channel:
                continue
            if not received_link or received_link != channel.get("link"):
                logger.info(
                    "Ignoring join request not made through the configured FSUB link "
                    "(channel=%s, user=%s).", channel_id, user_id
                )
                return
            await bot.state_store.record_fsub_join_request(channel_id, user_id)
            logger.info(
                "Recorded FSUB join request (channel=%s, user=%s).",
                channel_id, user_id
            )
            return
    except Exception:
        logger.exception("Could not record incoming FSUB join request")


# ------------------- CHANNEL AUTO-LINK HELPERS ------------------- #


def _get_auto_collection_count() -> int:
    """Return the saved /getlinkauto message count, bounded from 1 through 10."""
    value = bot.state_store.get("auto_collect_count", AUTO_COLLECTION_DEFAULT)
    try:
        value = int(value)
    except (TypeError, ValueError):
        value = AUTO_COLLECTION_DEFAULT
    return max(AUTO_COLLECTION_MIN, min(AUTO_COLLECTION_MAX, value))


async def _save_auto_collection_count(value: int) -> int:
    """Persist a valid message count and return the saved value."""
    value = max(AUTO_COLLECTION_MIN, min(AUTO_COLLECTION_MAX, int(value)))
    await bot.state_store.set("auto_collect_count", value)
    return value


AUTO_EPISODE_PATTERNS = (
    re.compile(r"(?<![A-Za-z0-9])S\s*(?P<season>\d{1,2})\s*EP?\s*(?P<episode>\d{1,4})(?!\d)", re.I),
    re.compile(r"(?<![A-Za-z0-9])S\s*(?P<season>\d{1,2})\s*E\s*(?P<episode>\d{1,4})(?!\d)", re.I),
    re.compile(r"\bSeason\s*(?P<season>\d{1,2})\s*Episode\s*(?P<episode>\d{1,4})(?!\d)", re.I),
    re.compile(r"(?<!\d)(?P<season>\d{1,2})\s*[xX]\s*(?P<episode>\d{1,4})(?!\d)"),
)
AUTO_QUALITY_PATTERN = re.compile(r"(?<!\d)(480|720|1080)\s*p(?![A-Za-z0-9])", re.I)


def _auto_message_candidates(message) -> List[str]:
    values = []
    for field in ("document", "video", "audio", "animation", "photo"):
        media = getattr(message, field, None)
        filename = getattr(media, "file_name", None) if media else None
        if filename:
            values.append(str(filename))
    for field in ("caption", "text"):
        value = getattr(message, field, None)
        if value:
            values.append(str(value))
    return list(dict.fromkeys(value.strip() for value in values if value and value.strip()))


def _auto_message_filename(message) -> str:
    candidates = _auto_message_candidates(message)
    return candidates[0] if candidates else ""


def _clean_detected_anime_title(value: str) -> str:
    title = re.sub(r"\.[A-Za-z0-9]{2,5}$", "", str(value or "")).strip()
    title = re.sub(r"^\s*@[^\s]+\s*(?:[-–—:]\s*)?", "", title)
    title = re.sub(r"\[[^]]*\]|\([^)]*\)|\{[^}]*\}", " ", title)
    title = re.sub(r"[_|]+", " ", title)
    title = re.sub(r"\s*[-–—:]+\s*$", "", title)
    title = re.sub(r"\s+", " ", title).strip(" ._-–—:")
    return title.upper()


def detect_collected_metadata(messages: Iterable[Message]) -> dict:
    title = ""
    episodes = {}
    qualities = set()
    detected_files = 0
    for message in messages:
        candidates = _auto_message_candidates(message)
        matched_filename = None
        episode_match = None
        for candidate in candidates:
            quality = AUTO_QUALITY_PATTERN.search(candidate)
            if quality:
                qualities.add(f"{quality.group(1)}p")
            for pattern in AUTO_EPISODE_PATTERNS:
                found = pattern.search(candidate)
                if found:
                    matched_filename = candidate
                    episode_match = found
                    break
            if episode_match:
                break
        if not episode_match or matched_filename is None:
            continue
        try:
            season = int(episode_match.group("season"))
            episode = int(episode_match.group("episode"))
        except (TypeError, ValueError):
            continue
        episodes.setdefault(season, set()).add(episode)
        detected_files += 1
        if not title:
            title = _clean_detected_anime_title(matched_filename[:episode_match.start()])
    return {
        "title": title or "ANIME FILES",
        "episodes": episodes,
        "episode_count": sum(len(items) for items in episodes.values()),
        "qualities": [q for q in ("480p", "720p", "1080p") if q in qualities],
        "detected_files": detected_files,
    }


def build_collected_metadata_text(metadata: dict, url: str, message_count: int) -> str:
    lines = ["/batch1renamed", (metadata.get("title") or "ANIME FILES").upper()]
    episodes = metadata.get("episodes") or {}
    for season in sorted(episodes):
        season_number = int(season)
        season_label = f"{season_number:02d}" if season_number < 10 else str(season_number)
        lines.append(f"Season {season_label}")
        lines.extend(f"{int(ep):02d}" for ep in sorted(episodes[season]))
    if not episodes:
        lines.append("Season 01")
    lines.append(url)
    return "\n".join(lines)


def _auto_collection_settings_text() -> str:
    count = _get_auto_collection_count()
    return (
        "📥 **EPI COLLECTING SETTINGS**\n\n"
        f"Messages for each link: **{count} / {AUTO_COLLECTION_MAX}**\n\n"
        "Use **Previous** or **Next** to change the count. "
        "The setting is saved automatically and applies to the next `/getlinkauto` session.\n\n"
        "The bot collects exactly the first selected number of messages, creates one link, "
        "and stops. Any extra messages are left untouched."
    )


def _auto_collection_settings_keyboard() -> InlineKeyboardMarkup:
    count = _get_auto_collection_count()
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("⬅️ Previous", callback_data="adm_epicollect_prev"),
            InlineKeyboardButton(f"{count} / 10", callback_data="adm_epicollect_refresh"),
            InlineKeyboardButton("Next ➡️", callback_data="adm_epicollect_next"),
        ],
        [InlineKeyboardButton("🔙 Admin Panel", callback_data="adm_back")],
    ])


async def _finish_auto_collection(
    client: Client, channel_id: int, session: dict, messages: List[Message]
) -> None:
    """Archive exactly the selected messages and publish one combined batch link."""
    status_message = None
    archived_ids = []
    expected_count = int(session.get("expected_count") or len(messages))
    try:
        if len(messages) != expected_count:
            raise RuntimeError(
                f"Expected {expected_count} messages, but received {len(messages)}."
            )

        ordered_messages = sorted(messages, key=lambda item: int(item.id))
        for position, source in enumerate(ordered_messages, start=1):
            archived = await bot.file_storage.store_message(source)
            if not archived:
                raise RuntimeError(
                    f"Could not verify source message {source.id} in the archive."
                )
            archived_ids.append(int(archived.id))
            logger.info(
                "/getlinkauto channel %s: archived message %s/%s (source id=%s)",
                channel_id, position, expected_count, source.id,
            )

        manifest_id = await save_batch_manifest(
            bot, bot.archive_channel_id, archived_ids
        )
        code = encode_batch_manifest_id(manifest_id)
        if not code:
            raise RuntimeError("Could not encode the collected-message batch link.")
        try:
            bot.state_store.database.record_link(
                "batch_" + code, "batch_manifest", manifest_id, bot.archive_channel_id
            )
        except Exception:
            logger.exception("Could not record /getlinkauto link metadata.")

        url = f"https://t.me/{bot.username}?start=batch_{code}"
        metadata = detect_collected_metadata(ordered_messages)
        result_text = build_collected_metadata_text(
            metadata, url, len(archived_ids)
        )
        status_message = await client.send_message(
            channel_id, result_text, parse_mode=None
        )

        try:
            await bot.state_store.update_stats(
                total_links=1, total_files=len(archived_ids)
            )
        except Exception:
            logger.exception("Could not update statistics after /getlinkauto success.")

        source_ids = [int(item.id) for item in ordered_messages]
        delete_failed = False
        for offset in range(0, len(source_ids), 100):
            try:
                await client.delete_messages(channel_id, source_ids[offset:offset + 100])
            except Exception:
                delete_failed = True
                logger.exception(
                    "Could not delete collected /getlinkauto messages from channel %s",
                    channel_id,
                )
        if delete_failed and status_message:
            try:
                await status_message.edit_text(
                    result_text + "\n\n⚠️ The link is ready, but one or more original messages could not be deleted.",
                    parse_mode=None,
                )
            except Exception:
                logger.exception("Could not update /getlinkauto completion message.")

        logger.info(
            "/getlinkauto finished in channel %s: generated one link for %s messages",
            channel_id, len(archived_ids),
        )
    except Exception as exc:
        logger.exception("/getlinkauto failed in channel %s", channel_id)
        try:
            await client.send_message(
                channel_id,
                f"❌ Could not create the combined link: {exc}\n"
                "The original collected messages were kept. Start `/getlinkauto` again to retry with a new batch.",
                parse_mode=None,
            )
        except Exception:
            logger.exception("Could not send /getlinkauto error message.")


# ------------------- SQLITE URL SHORTENER ------------------- #

URL_SHORTENER_NAMESPACE = "url_shortener"
URL_SHORTENER_DEFAULTS = {
    "enabled": False,
    "domain": "",
    "api_key": "",
    "tutorial_link": "",
    "bypass_users": [],
}


def _url_shortener_settings() -> Dict:
    saved = bot.state_store.database.get_app_settings(URL_SHORTENER_NAMESPACE)
    result = dict(URL_SHORTENER_DEFAULTS)
    result.update({key: value for key, value in saved.items() if key in result})
    if not isinstance(result.get("bypass_users"), list):
        result["bypass_users"] = []
    result["bypass_users"] = sorted({
        int(value) for value in result["bypass_users"]
        if str(value).lstrip("-").isdigit() and int(value) > 0
    })
    result["enabled"] = bool(result.get("enabled"))
    return result


async def _set_url_shortener_setting(key: str, value) -> None:
    if key not in URL_SHORTENER_DEFAULTS:
        raise KeyError(f"Unknown URL shortener setting: {key}")
    bot.state_store.database.set_app_setting(URL_SHORTENER_NAMESPACE, key, value)


def _url_shortener_panel_text() -> str:
    settings = _url_shortener_settings()
    api_key = str(settings.get("api_key") or "")
    masked_api = ("•" * max(4, min(12, len(api_key) - 4)) + api_key[-4:]) if api_key else "Not configured"
    status = "✅ ENABLED" if settings["enabled"] else "❌ DISABLED"
    credentials = "✅ Configured" if settings.get("domain") and api_key else "⚠️ Missing domain/API key"
    tutorial = settings.get("tutorial_link") or "Not configured"
    bypass_count = len(settings.get("bypass_users", []))
    return (
        "🔗 **URL SHORTENER SETTINGS**\n\n"
        f"• Status: **{status}**\n"
        f"• Provider: `{settings.get('domain') or 'Not configured'}`\n"
        f"• API key: `{masked_api}`\n"
        f"• Credentials: {credentials}\n"
        f"• Tutorial: `{tutorial}`\n"
        f"• Premium/bypass users: `{bypass_count}`\n\n"
        "When enabled, regular users receive a shortened continuation link before file delivery. "
        "Owner and configured premium/bypass users receive direct files."
    )


def _url_shortener_panel_keyboard() -> InlineKeyboardMarkup:
    settings = _url_shortener_settings()
    toggle_label = "⛔ Disable Shortener" if settings["enabled"] else "✅ Enable Shortener"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(toggle_label, callback_data="adm_shortener_toggle")],
        [InlineKeyboardButton("⚙️ Set Domain + API Key", callback_data="adm_shortener_credentials")],
        [InlineKeyboardButton("📚 Set Tutorial Link", callback_data="adm_shortener_tutorial")],
        [InlineKeyboardButton("🧪 Test Shortener", callback_data="adm_shortener_test")],
        [InlineKeyboardButton("➕ Add Premium Bypass", callback_data="adm_shortener_add_bypass"),
         InlineKeyboardButton("➖ Remove Premium Bypass", callback_data="adm_shortener_remove_bypass")],
        [InlineKeyboardButton("🔙 Admin Panel", callback_data="adm_back")],
    ])


async def _process_start_payload(
    client: Client,
    user_id: int,
    message: Message,
    param: str,
    *,
    start_ts: Optional[float] = None,
    fsub_ms: float = 0.0,
):
    """Apply shortener gates and retain ANIFLIX plus FileStore-Yato continuation formats."""
    if param.startswith("yu3elk") and param.endswith("7") and len(param) > 7:
        legacy_payload = param[6:-1]
        known_channels = [int(bot.settings.archive_channel_id)]
        known_channels.extend(int(cid) for cid in getattr(bot, "db_channels", {}).keys())
        legacy_record = bot.state_store.database.get_link(legacy_payload)
        if legacy_record and legacy_record.get("archive_chat_id"):
            known_channels.append(int(legacy_record["archive_chat_id"]))
        if decode_yato_message_reference(legacy_payload, known_channels):
            return await _deliver_start_payload(
                client, user_id, message, legacy_payload,
                start_ts=start_ts, fsub_ms=fsub_ms,
            )
        return await message.reply_text("❌ This legacy FileStore-Yato short link is invalid or its archive channel is not registered.")

    signing_secret = str(bot.settings.bot_token)
    original_param, is_verified_short_link = unwrap_shortener_start_param(param, signing_secret)
    if param.startswith("as1_") and not is_verified_short_link:
        return await message.reply_text(
            "❌ This shortener link is invalid or has expired. Please open the original file link again."
        )
    if is_verified_short_link:
        return await _deliver_start_payload(
            client, user_id, message, original_param,
            start_ts=start_ts, fsub_ms=fsub_ms,
        )

    shortener = _url_shortener_settings()
    exempt_users = set(shortener.get("bypass_users", []))
    is_exempt = (user_id == bot.settings.owner_id or user_id in exempt_users
                 or bot.state_store.database.is_user_premium(user_id))
    if shortener["enabled"] and not is_exempt:
        if not shortener.get("domain") or not shortener.get("api_key"):
            return await message.reply_text(
                "⚠️ The URL shortener is enabled but not configured correctly. Please contact the bot administrator."
            )
        try:
            signed_param = make_shortener_start_param(param, signing_secret)
            destination = f"https://t.me/{bot.username}?start={signed_param}"
            short_link = await shorten_url(destination, shortener["domain"], shortener["api_key"])
        except Exception as exc:
            logger.warning("URL shortener could not create a link: %s", exc)
            return await message.reply_text(
                "⚠️ The shortener service is temporarily unavailable. Your file link is safe; please try again later."
            )

        buttons = [[InlineKeyboardButton("🔗 OPEN FILE LINK", url=short_link)]]
        tutorial = str(shortener.get("tutorial_link") or "").strip()
        if tutorial:
            buttons.append([InlineKeyboardButton("📚 HOW TO OPEN", url=tutorial)])
        return await message.reply_text(
            "🔐 **Your file link is ready!**\n\n"
            "Open the shortened link below to continue to your requested files.",
            reply_markup=InlineKeyboardMarkup(buttons),
        )

    return await _deliver_start_payload(
        client, user_id, message, param,
        start_ts=start_ts, fsub_ms=fsub_ms,
    )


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


def _forwarded_channel(message: Message):
    chat = getattr(message, "forward_from_chat", None)
    if chat is not None:
        return chat
    origin = getattr(message, "forward_origin", None)
    return getattr(origin, "chat", None) if origin is not None else None


async def _verify_bot_can_manage_invites(client: Client, channel_id: int):
    bot_identity = await client.get_me()
    bot_member = await client.get_chat_member(channel_id, bot_identity.id)
    status = _member_status_name(bot_member)
    if status not in {"ADMINISTRATOR", "OWNER"}:
        raise PermissionError("I am not an administrator in that channel. Promote me first.")
    if status != "OWNER":
        privileges = getattr(bot_member, "privileges", None)
        if not privileges or not getattr(privileges, "can_invite_users", False):
            raise PermissionError(
                "I am an administrator, but I need the 'Invite Users via Link' permission."
            )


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
    """Check every FSUB channel concurrently without weakening verification."""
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


def get_fsub_keyboard(unjoined: List[Dict], redirect_data: Optional[str] = None) -> InlineKeyboardMarkup:
    buttons = []
    for ch in unjoined:
        name = ch.get("name", "Join Channel")
        if ch.get("invite_unavailable"):
            buttons.append([InlineKeyboardButton(
                text=f"{name} (tap to refresh invite)",
                callback_data="fsub_invite_retry",
            )])
            continue
        link = ch.get("runtime_link") or ch.get("link") or f"https://t.me/{str(ch.get('username', '')).lstrip('@')}"
        buttons.append([InlineKeyboardButton(text=name, url=link)])

    try_again_data = f"try_again_{redirect_data}" if redirect_data else "try_again"
    buttons.append([InlineKeyboardButton(text="🔄 Try Again", callback_data=try_again_data)])
    return InlineKeyboardMarkup(buttons)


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


async def _set_auto_delete_setting(key: str, value) -> None:
    if key not in AUTO_DELETE_DEFAULTS:
        raise KeyError(f"Unknown auto-delete setting: {key}")
    if key in {"enabled", "warning_enabled"}:
        value = bool(value)
    elif key == "warning_message":
        value = str(value or "").strip()
        if not value or len(value) > 1000 or "{time}" not in value:
            raise ValueError("Warning text must be 1–1000 characters and include {time}.")
    bot.state_store.database.set_app_setting(AUTO_DELETE_NAMESPACE, key, value)


async def _delete_private_source_messages(chat_id: int, message_ids: Iterable[int], label: str) -> None:
    ids = sorted({int(item) for item in message_ids if int(item) > 0})
    if not chat_id or not ids:
        return
    for offset in range(0, len(ids), 100):
        try:
            await bot.delete_messages(int(chat_id), ids[offset:offset + 100])
        except Exception:
            logger.exception("Could not delete original private %s messages", label)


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


def _auto_delete_panel_text() -> str:
    settings = _auto_delete_settings()
    status = "✅ ENABLED" if settings["enabled"] else "❌ DISABLED"
    minutes = settings["minutes"]
    duration = _auto_delete_duration_label(minutes)
    preview = settings["warning_message"][:180].replace("`", "'").replace("\n", " ")
    return (
        "🗑️ **DELIVERED FILE AUTO-DELETE**\n\n"
        f"• Status: **{status}**\n"
        f"• Delete after: **{duration}**\n\n"
        f"• Warning message: **{'ENABLED' if settings['warning_enabled'] else 'DISABLED'}**\n"
        f"• Warning text: `{preview}`\n\n"
        "The countdown starts after the complete delivery. The delivered copies and warning are deleted together. "
        "Original archive-channel messages, stored links and batch manifests are never deleted.\n\n"
        "Use `{time}` in the warning text to insert the selected timer. Allowed timer: 30 minutes to 24 hours."
    )


def _auto_delete_panel_keyboard() -> InlineKeyboardMarkup:
    settings = _auto_delete_settings()
    toggle = "⛔ Disable Auto Delete" if settings["enabled"] else "✅ Enable Auto Delete"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(toggle, callback_data="adm_autodel_toggle")],
        [InlineKeyboardButton("⏱️ Set Timer (30 min – 24 hours)", callback_data="adm_autodel_timer")],
        [InlineKeyboardButton(
            "⛔ Disable Warning" if settings["warning_enabled"] else "✅ Enable Warning",
            callback_data="adm_autodel_warning_toggle",
        )],
        [InlineKeyboardButton("✏️ Edit Warning Message", callback_data="adm_autodel_warning_message")],
        [InlineKeyboardButton("🔙 Admin Panel", callback_data="adm_back")],
    ])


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
                now_ms = time.perf_counter()
                manifest_ms = (now_ms - man_start) * 1000.0
                delivery_ms = (now_ms - deliv_start) * 1000.0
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


async def _reply_configured_message(
    message: Message,
    content,
    *,
    default_text: str,
    reply_markup=None,
    replacements: Optional[Dict[str, str]] = None,
):
    if not content:
        content = default_text

    sender = getattr(message, "from_user", None)
    sender_first = str(getattr(sender, "first_name", None) or "there")
    sender_last = str(getattr(sender, "last_name", None) or "")
    sender_username = getattr(sender, "username", None)
    sender_mention = str(getattr(sender, "mention", None) or sender_first)
    placeholder_values = {
        "user": sender_first,
        "first": sender_first,
        "last": sender_last,
        "username": ("@" + str(sender_username)) if sender_username else "None",
        "mention": sender_mention,
        "id": str(getattr(sender, "id", "")),
    }
    placeholder_values.update({str(key): str(value) for key, value in (replacements or {}).items()})

    if isinstance(content, dict) and content.get("type") in {"photo", "photo_url"} and (content.get("file_id") or content.get("url")):
        caption = content.get("caption") or ""
        for key, value in placeholder_values.items():
            caption = caption.replace("{" + key + "}", value)
        return await message.reply_photo(
            photo=content.get("file_id") or content.get("url"),
            caption=caption or None,
            reply_markup=reply_markup,
        )

    text = content if isinstance(content, str) else default_text
    for key, value in placeholder_values.items():
        text = text.replace("{" + key + "}", value)
    return await message.reply_text(text, reply_markup=reply_markup)


def _admin_message_payload(message: Message):
    photo = getattr(message, "photo", None)
    if photo:
        if isinstance(photo, (list, tuple)):
            photo = next(
                (item for item in reversed(photo) if getattr(item, "file_id", None)),
                None,
            )
        file_id = getattr(photo, "file_id", None) if photo is not None else None
        if file_id:
            return {
                "type": "photo",
                "file_id": file_id,
                "caption": (getattr(message, "caption", None) or "").strip(),
            }

    text = (getattr(message, "text", None) or getattr(message, "caption", None) or "").strip()
    return text or None


async def _reply_welcome(message: Message, first_name: str = "there"):
    welcome = bot.state_store.get("welcome_message")
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("ONGOING ANIME", url=bot.settings.ongoing_url)],
        [InlineKeyboardButton("ANIME REQUEST GROUP", url=bot.settings.support_url)],
    ])
    default_text = (
        f"👋 Hello, **{first_name}**!\n\n"
        "Welcome to **ANIFLIX FILE STORE BOT**.\n"
        "Open a saved file link to access its files. File storage and link generation are reserved for the bot owner and admins."
    )
    return await _reply_configured_message(
        message,
        welcome,
        default_text=default_text,
        reply_markup=kb,
        replacements={"user": first_name},
    )


def _normalise_click_payload(param: str) -> str:
    value = str(param or "")
    if value.startswith("yu3elk") and value.endswith("7") and len(value) > 7:
        return value[6:-1]
    try:
        original, verified = unwrap_shortener_start_param(value, str(bot.settings.bot_token))
        if verified:
            return original
    except Exception:
        logger.debug("Could not unwrap link-click payload", exc_info=True)
    return value


def _record_link_click_sync(param: str, uid: int, username: str, first_name: str, last_name: str) -> None:
    database = bot.state_store.database
    recorder = getattr(database, "record_unique_link_click", None)
    if not callable(recorder):
        return
    payload = _normalise_click_payload(param)
    try:
        recorder(
            payload,
            uid,
            username=username,
            first_name=first_name,
            last_name=last_name,
        )
    except Exception:
        logger.exception("Could not record unique click for link payload %s", payload[:32])


def _record_link_click(param: str, user) -> None:
    _record_link_click_sync(
        param,
        int(user.id),
        username=getattr(user, "username", "") or "",
        first_name=getattr(user, "first_name", "") or "",
        last_name=getattr(user, "last_name", "") or "",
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


bot.on_message(filters.command("start") & filters.private)(start_handler)


@bot.on_callback_query()
async def callback_router(client: Client, query: CallbackQuery):
    data = query.data
    user_id = query.from_user.id

    if data.startswith("adm_") and not is_admin(user_id):
        return await query.answer("⛔ Unauthorized.", show_alert=True)
    if data.startswith("gen_link_") and not is_admin(user_id):
        return await query.answer("⛔ Only admins can save files or generate links.", show_alert=True)

    if data == "fsub_invite_retry":
        unjoined = await check_fsub(client, user_id)
        if unjoined:
            redirect_data = None
            current_markup = getattr(query.message, "reply_markup", None)
            for row in getattr(current_markup, "inline_keyboard", []) or []:
                for button in row:
                    callback_data = getattr(button, "callback_data", None)
                    if callback_data and callback_data.startswith("try_again_"):
                        redirect_data = callback_data.split("try_again_", 1)[1]
                        break
                if redirect_data:
                    break
            await query.message.edit_reply_markup(
                reply_markup=get_fsub_keyboard(unjoined, redirect_data=redirect_data)
            )
            return await query.answer("Invite refreshed where Telegram allowed it. Tap the channel button again.", show_alert=True)
        return await query.answer("✅ Verification passed. Tap Try Again to continue.", show_alert=True)

    if data.startswith("try_again"):
        param = data.split("try_again_", 1)[1] if "_" in data else None
        unjoined = await check_fsub(client, user_id)
        if unjoined:
            await query.message.edit_reply_markup(
                reply_markup=get_fsub_keyboard(unjoined, redirect_data=param)
            )
            return await query.answer("⚠️ You still haven't joined all required channels!", show_alert=True)
        await query.answer("✅ Verification passed!")
        if param:
            try:
                return await _process_start_payload(client, user_id, query.message, param)
            finally:
                try:
                    await query.message.delete()
                except Exception as exc:
                    logger.debug("Could not remove verified FSUB prompt: %s", exc)
        await query.message.delete()
        return await _reply_welcome(query.message, query.from_user.first_name)


def register_handlers(app: Client):
    """Compatibility export; handlers are registered once by decorators above."""
    if app is not bot:
        raise ValueError("ANIFLIX handlers are bound to the configured bot client.")
    return True


# Add only the Yato features absent from the original ANIFLIX workflow.
from helper.yato_features import register_yato_features
register_yato_features(
    bot,
    is_admin=is_admin,
    is_owner=is_owner,
    reply_configured_message=_reply_configured_message,
    admin_message_payload=_admin_message_payload,
)


if __name__ == "__main__":
    bot.run()
