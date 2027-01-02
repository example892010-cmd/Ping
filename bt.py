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
            workers=32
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
                # A persisted inactive flag is an administrator choice; do not
                # silently reactivate it on restart. Active channels are checked
                # and marked unavailable on a permission/API failure.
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
            # Do not count requests made through unrelated channel invite links.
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


# Filename metadata detection used by /getlinkauto. This is independent from
# collection count: every selected message is archived into ONE link, while the
# filenames are scanned to build the episode/title summary.
AUTO_EPISODE_PATTERNS = (
    re.compile(r"(?<![A-Za-z0-9])S\s*(?P<season>\d{1,2})\s*EP?\s*(?P<episode>\d{1,4})(?!\d)", re.I),
    re.compile(r"(?<![A-Za-z0-9])S\s*(?P<season>\d{1,2})\s*E\s*(?P<episode>\d{1,4})(?!\d)", re.I),
    re.compile(r"\bSeason\s*(?P<season>\d{1,2})\s*Episode\s*(?P<episode>\d{1,4})(?!\d)", re.I),
    re.compile(r"(?<!\d)(?P<season>\d{1,2})\s*[xX]\s*(?P<episode>\d{1,4})(?!\d)"),
)
AUTO_QUALITY_PATTERN = re.compile(r"(?<!\d)(480|720|1080)\s*p(?![A-Za-z0-9])", re.I)


def _auto_message_candidates(message) -> List[str]:
    """Return every possible filename/caption source; Telegram may expose the
    real uploaded name in the caption while the media file_name is generic."""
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
    # Preserve order while removing duplicate strings.
    return list(dict.fromkeys(value.strip() for value in values if value and value.strip()))


def _auto_message_filename(message) -> str:
    """Compatibility helper: return the first available filename/caption."""
    candidates = _auto_message_candidates(message)
    return candidates[0] if candidates else ""


def _clean_detected_anime_title(value: str) -> str:
    title = re.sub(r"\.[A-Za-z0-9]{2,5}$", "", str(value or "")).strip()
    # Remove uploader/channel tags without consuming the actual anime title.
    title = re.sub(r"^\s*@[^\s]+\s*(?:[-–—:]\s*)?", "", title)
    title = re.sub(r"\[[^]]*\]|\([^)]*\)|\{[^}]*\}", " ", title)
    title = re.sub(r"[_|]+", " ", title)
    title = re.sub(r"\s*[-–—:]+\s*$", "", title)
    title = re.sub(r"\s+", " ", title).strip(" ._-–—:")
    # Remove common residual uploader labels if the prefix is separated by a dash.
    return title.upper()


def detect_collected_metadata(messages: Iterable[Message]) -> dict:
    """Detect title, season/episode numbers, and qualities from all message text."""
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
    """Format the result exactly like /batch1renamed, with no blank lines."""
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

        # Keep Telegram channel order even if multiple update workers were active.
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

        # These messages are at most 10, so one ordered manifest is sufficient.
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

        # Delete only the messages in this completed batch. Later messages are untouched.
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
    """Read shortener settings from the dedicated SQLite settings table."""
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


async def _process_start_payload(client: Client, user_id: int, message: Message, param: str):
    """Apply shortener gates and retain ANIFLIX plus FileStore-Yato continuation formats."""
    # Legacy FileStore-Yato shortener links used yu3elk{payload}7 as an
    # unsigned continuation wrapper. Accept it only when the inner payload
    # decodes to a channel that this bot knows (or an indexed historical link).
    if param.startswith("yu3elk") and param.endswith("7") and len(param) > 7:
        legacy_payload = param[6:-1]
        known_channels = [int(bot.settings.archive_channel_id)]
        known_channels.extend(int(cid) for cid in getattr(bot, "db_channels", {}).keys())
        legacy_record = bot.state_store.database.get_link(legacy_payload)
        if legacy_record and legacy_record.get("archive_chat_id"):
            known_channels.append(int(legacy_record["archive_chat_id"]))
        if decode_yato_message_reference(legacy_payload, known_channels):
            return await _deliver_start_payload(client, user_id, message, legacy_payload)
        return await message.reply_text("❌ This legacy FileStore-Yato short link is invalid or its archive channel is not registered.")

    signing_secret = str(bot.settings.bot_token)
    original_param, is_verified_short_link = unwrap_shortener_start_param(param, signing_secret)
    if param.startswith("as1_") and not is_verified_short_link:
        return await message.reply_text(
            "❌ This shortener link is invalid or has expired. Please open the original file link again."
        )
    if is_verified_short_link:
        return await _deliver_start_payload(client, user_id, message, original_param)

    # The shortener is disabled by default. Do not perform a premium-user
    # MongoDB lookup for every ordinary file click when it cannot affect the
    # result. Keep the settings read off the asyncio event loop as well.
    shortener = await asyncio.to_thread(_url_shortener_settings)
    if shortener["enabled"]:
        exempt_users = set(shortener.get("bypass_users", []))
        is_exempt = (
            user_id == bot.settings.owner_id
            or user_id in exempt_users
            or await asyncio.to_thread(
                bot.state_store.database.is_user_premium, user_id
            )
        )
    else:
        is_exempt = True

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

    return await _deliver_start_payload(client, user_id, message, param)


# ------------------- HELPER FUNCTIONS ------------------- #

def is_admin(user_id: int) -> bool:
    if user_id in _get_admins():
        return True
    admins = bot.state_store.get_admins()
    return user_id in admins


def is_owner(user_id: int) -> bool:
    return user_id == bot.settings.owner_id


def _member_status_name(member) -> str:
    """Normalize Pyrogram enum/string statuses without assuming enum formatting."""
    return str(getattr(member, "status", "")).upper().split(".")[-1]


def _is_joined_member(member) -> bool:
    # Pending requests are not membership. Restricted users count only if Telegram
    # explicitly reports is_member=True.
    status = _member_status_name(member)
    if status in {"MEMBER", "ADMINISTRATOR", "OWNER", "CREATOR"}:
        return True
    if status == "RESTRICTED":
        return bool(getattr(member, "is_member", False))
    return False


def _forwarded_channel(message: Message):
    """Return the channel chat from either legacy or modern Telegram forward metadata."""
    chat = getattr(message, "forward_from_chat", None)
    if chat is not None:
        return chat
    origin = getattr(message, "forward_origin", None)
    return getattr(origin, "chat", None) if origin is not None else None


async def _verify_bot_can_manage_invites(client: Client, channel_id: int):
    """Require the bot to be an admin/owner with invite-user permission."""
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
    """Check the pending-request evidence received from Telegram updates.

    Pyrofork's get_chat_join_requests() is an MTProto user-account method, not
    available to this bot-token client. Bot accounts receive pending requests
    through on_chat_join_request instead, so the persisted pending state from
    that Telegram update is the supported verification source.
    """
    try:
        stats_by_channel = bot.state_store.get("fsub_stats", {})
        stats = stats_by_channel.get(str(int(channel_id)), {}) if isinstance(stats_by_channel, dict) else {}
        pending_ids = {int(value) for value in stats.get("pending", [])}
        accepted_ids = {int(value) for value in stats.get("accepted", [])}
        closed_ids = {int(value) for value in stats.get("closed", [])}

        # A fresh request after a previous acceptance/withdrawal is pending
        # again; pending therefore takes precedence over historical accepted.
        if int(user_id) in pending_ids:
            return True
        if int(user_id) in accepted_ids or int(user_id) in closed_ids:
            return False

        # Compatibility for older snapshots that stored request IDs before
        # pending/accepted/closed statistics were introduced.
        return bool(bot.state_store.has_fsub_join_request(channel_id, user_id))
    except Exception:
        logger.exception(
            "Could not verify recorded FSUB join request (channel=%s, user=%s)",
            channel_id, user_id,
        )
        return False


# Timed FSUB invites are reused while at least half of their lifetime remains.
_TIMED_INVITES: Dict = {}


async def check_fsub(client: Client, user_id: int) -> List[Dict]:
    """Check every FSUB channel concurrently without weakening verification.

    The old implementation awaited each channel membership request serially.
    With four or more required channels, this added one network round trip per
    channel to every Try Again click. Parallel checks reduce this to roughly
    the slowest single request while still failing closed on API errors.
    """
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
                        key = (channel_id, is_request_channel, timer_minutes)
                        cached = _TIMED_INVITES.get(key)
                        if cached and cached[1] - time.time() > timer_minutes * 30:
                            waiting["runtime_link"] = cached[0]
                        else:
                            invite_kwargs = {
                                "chat_id": channel_id,
                                "creates_join_request": is_request_channel,
                                "expire_date": datetime.now(timezone.utc) + timedelta(minutes=timer_minutes),
                            }
                            fresh_invite = await client.create_chat_invite_link(**invite_kwargs)
                            waiting["runtime_link"] = fresh_invite.invite_link
                            _TIMED_INVITES[key] = (
                                fresh_invite.invite_link, invite_kwargs["expire_date"].timestamp()
                            )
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
            await bot.state_store.record_fsub_member(channel_id, user_id, accepted=accepted)
    return unjoined

async def _refresh_fsub_request_stats(client: Client, channel: Dict) -> None:
    """Refresh accepted counts without attempting to approve or list requests.

    Bot-token clients receive join-request updates but cannot use Pyrofork's
    user-account get_chat_join_requests() iterator. A pending request remains
    pending until Telegram later confirms membership; then the normal member
    update (or a fresh membership check) marks it accepted.
    """
    channel_id = int(channel.get("id") or 0)
    if not channel_id:
        return
    saved_requests = bot.state_store.get("fsub_join_requests", {}).get(str(channel_id), [])
    for requested_user_id in saved_requests:
        requested_user_id = int(requested_user_id)
        try:
            member = await client.get_chat_member(channel_id, requested_user_id)
            if _is_joined_member(member):
                await bot.state_store.record_fsub_member(
                    channel_id, requested_user_id, accepted=True
                )
        except UserNotParticipant:
            # The bot cannot enumerate pending requests through MTProto. Keep
            # the recorded Telegram request pending; do not mark it rejected.
            continue
        except Exception as exc:
            logger.debug(
                "Could not refresh FSUB request status for channel=%s user=%s: %s",
                channel_id, requested_user_id, exc
            )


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


def _delivery_protect_content(settings: Optional[Dict] = None) -> bool:
    """Yato-compatible toggle; default remains False to preserve ANIFLIX delivery."""
    try:
        if settings is not None:
            return bool(settings.get("protect_content", False))
        return bool(bot.state_store.database.get_app_setting("delivery", "protect_content", False))
    except Exception:
        return False


def _delivery_hide_caption(settings: Optional[Dict] = None) -> bool:
    try:
        if settings is not None:
            return bool(settings.get("hide_caption", False))
        return bool(bot.state_store.database.get_app_setting("delivery", "hide_caption", False))
    except Exception:
        return False


def _delivery_reply_markup(settings: Optional[Dict] = None):
    try:
        if settings is None:
            settings = bot.state_store.database.get_app_settings("delivery")
        enabled = bool(settings.get("button_enabled", False))
        label = str(settings.get("button_label", "")).strip()[:64]
        url = str(settings.get("button_url", "")).strip()
        if enabled and label and url.startswith(("https://", "http://", "tg://")):
            return InlineKeyboardMarkup([[InlineKeyboardButton(label, url=url)]])
    except Exception:
        logger.exception("Could not load custom file button settings")
    return None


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
    """Delete only source messages in the user's private chat after archival succeeds."""
    ids = sorted({int(item) for item in message_ids if int(item) > 0})
    if not chat_id or not ids:
        return
    for offset in range(0, len(ids), 100):
        try:
            await bot.delete_messages(int(chat_id), ids[offset:offset + 100])
        except Exception:
            logger.exception("Could not delete original private %s messages", label)


def _ensure_auto_delete_worker() -> None:
    global AUTO_DELETE_WORKER_TASK
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return  # In a worker thread; the caller on the event loop handles it.
    if AUTO_DELETE_WORKER_TASK is None or AUTO_DELETE_WORKER_TASK.done():
        AUTO_DELETE_WORKER_TASK = asyncio.create_task(_auto_delete_worker())


def _schedule_delivered_message_deletion(
    delivered_message: Message,
    retrieval_link: Optional[str] = None,
    delete_at: Optional[float] = None,
    settings: Optional[Dict] = None,
) -> None:
    """Queue only the user's delivered copy, never its archive-channel source."""
    if settings is None:
        settings = _auto_delete_settings()
    if not settings["enabled"]:
        return
    chat_id = int(getattr(getattr(delivered_message, "chat", None), "id", 0) or 0)
    message_id = int(getattr(delivered_message, "id", 0) or 0)
    if chat_id == 0 or message_id <= 0:
        return
    deadline = float(delete_at or (time.time() + settings["minutes"] * 60))
    database = bot.state_store.database
    try:
        # MongoStore also persists the retrieval link. The 3-argument fallback
        # keeps the legacy SQLite adapter compatible for offline/test use.
        database.schedule_message_deletion(chat_id, message_id, deadline, retrieval_link)
    except TypeError:
        database.schedule_message_deletion(chat_id, message_id, deadline)

    # The worker normally starts during bot startup. If it ever stopped
    # unexpectedly, ensure a newly scheduled delivery can restart it.
    _ensure_auto_delete_worker()


def _auto_delete_duration_label(minutes: int) -> str:
    if minutes % 60 == 0:
        hours = minutes // 60
        return f"{hours} hour" if hours == 1 else f"{hours} hours"
    return f"{minutes} minute" if minutes == 1 else f"{minutes} minutes"


def _schedule_delivered_messages_deletion(
    delivered_messages: List[Message],
    retrieval_link: str,
    delete_at: float,
    settings: Dict,
) -> None:
    """Persist one delivery's deletion jobs in a single database operation when supported."""
    if not settings["enabled"] or not delivered_messages:
        return

    jobs = []
    for delivered in delivered_messages:
        chat_id = int(getattr(getattr(delivered, "chat", None), "id", 0) or 0)
        message_id = int(getattr(delivered, "id", 0) or 0)
        if chat_id != 0 and message_id > 0:
            jobs.append({
                "chat_id": chat_id,
                "message_id": message_id,
                "delete_at": float(delete_at),
            })

    if not jobs:
        return

    database = bot.state_store.database
    bulk_scheduler = getattr(database, "schedule_message_deletions", None)
    if callable(bulk_scheduler):
        bulk_scheduler(jobs, retrieval_link=retrieval_link)
    else:
        # Keep adapters implementing only the original single-record API working.
        for job in jobs:
            try:
                database.schedule_message_deletion(
                    job["chat_id"], job["message_id"], job["delete_at"], retrieval_link
                )
            except TypeError:
                database.schedule_message_deletion(
                    job["chat_id"], job["message_id"], job["delete_at"]
                )

    # The worker normally starts during bot startup. If it ever stopped
    # unexpectedly, ensure a newly scheduled delivery can restart it.
    _ensure_auto_delete_worker()


async def _finish_delivery_auto_delete(
    client: Client,
    user_id: int,
    delivered_messages: List[Message],
    retrieval_link: str,
    settings: Optional[Dict] = None,
) -> None:
    """Give every delivered copy and its warning one common deletion deadline."""
    if not delivered_messages:
        return
    if settings is None:
        settings = await asyncio.to_thread(_auto_delete_settings)
    if not settings["enabled"]:
        return

    # Start the countdown after the complete batch has been delivered. A bulk
    # upsert avoids one synchronous MongoDB round trip per file.
    deadline = time.time() + settings["minutes"] * 60
    await asyncio.to_thread(
        _schedule_delivered_messages_deletion,
        delivered_messages, retrieval_link, deadline, settings,
    )
    _ensure_auto_delete_worker()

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
        # Warning is removed with the files, but must not trigger a second
        # retrieval notice when the deletion worker processes it.
        await asyncio.to_thread(
            _schedule_delivered_message_deletion,
            warning, retrieval_link=None, delete_at=deadline, settings=settings,
        )
    except Exception:
        logger.exception("Could not send the auto-delete warning to user %s", user_id)


async def _auto_delete_worker() -> None:
    """Delete due user-delivered messages and verify Telegram removed them.

    Jobs are only removed after a follow-up read confirms the message is gone.
    Telegram/API/database failures keep the job in MongoDB and schedule a
    bounded retry. Archive-channel messages are never queued by this worker.
    """
    database = bot.state_store.database
    while True:
        retrieval_notices = {}
        try:
            due = await asyncio.to_thread(
                database.get_due_message_deletions, time.time(), limit=100
            )
            grouped = {}
            for item in due:
                grouped.setdefault(int(item["chat_id"]), []).append(item)

            for chat_id, chat_items in grouped.items():
                for offset in range(0, len(chat_items), 100):
                    chunk = chat_items[offset:offset + 100]
                    message_ids = [int(item["message_id"]) for item in chunk]
                    try:
                        # Telegram accepts batches of message IDs; this is
                        # faster and more reliable for large deliveries.
                        await bot.delete_messages(chat_id, message_ids)
                    except FloodWait as wait:
                        delay = max(5, int(getattr(wait, "value", 1) or 1))
                        logger.warning(
                            "FloodWait while deleting %s messages in %s; retry in %s seconds.",
                            len(message_ids), chat_id, delay,
                        )
                        for item in chunk:
                            await asyncio.to_thread(
                                database.retry_scheduled_message_deletion,
                                chat_id, int(item["message_id"]), delay, "Telegram FloodWait",
                            )
                        continue
                    except Exception as exc:
                        # The API may have partially completed the batch. Verify
                        # each ID below before deciding whether it needs retry.
                        logger.warning(
                            "Bulk auto-delete request failed for chat %s (%s messages): %s",
                            chat_id, len(message_ids), exc,
                        )
                        # One forbidden ID rejects the whole batch, so try the
                        # rest one by one.
                        if "MESSAGE_DELETE_FORBIDDEN" in str(exc):
                            for message_id in message_ids:
                                try:
                                    await bot.delete_messages(chat_id, message_id)
                                except Exception as single_exc:
                                    logger.debug("Could not delete %s in %s: %s",
                                                 message_id, chat_id, single_exc)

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
                            await asyncio.to_thread(
                                database.retry_scheduled_message_deletion,
                                chat_id, int(item["message_id"]), 30, str(exc),
                            )
                        continue

                    for item in chunk:
                        message_id = int(item["message_id"])
                        if message_id in remaining_ids:
                            # Telegram returned normally but the message still
                            # exists. Keep it queued instead of silently losing it.
                            retry_count = int(item.get("retry_count", 0) or 0)
                            if retry_count >= 5:
                                # Give up instead of retrying forever.
                                await asyncio.to_thread(
                                    database.remove_scheduled_message_deletion,
                                    chat_id, message_id,
                                )
                                logger.warning(
                                    "Auto-delete gave up on message %s in %s.",
                                    message_id, chat_id,
                                )
                                continue
                            delay = min(300, 10 * (2 ** min(retry_count, 5)))
                            await asyncio.to_thread(
                                database.retry_scheduled_message_deletion,
                                chat_id, message_id, delay,
                                "Telegram returned but message still exists after deletion",
                            )
                            logger.warning(
                                "Auto-delete verification failed; message %s in %s remains queued.",
                                message_id, chat_id,
                            )
                            continue

                        await asyncio.to_thread(
                            database.remove_scheduled_message_deletion, chat_id, message_id
                        )
                        retrieval_link = item.get("retrieval_link")
                        if retrieval_link:
                            retrieval_notices[(chat_id, retrieval_link)] = True

            for chat_id, retrieval_link in retrieval_notices:
                has_pending = getattr(database, "has_pending_deletions_for_link", None)
                if callable(has_pending) and await asyncio.to_thread(
                    has_pending, chat_id, retrieval_link
                ):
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

async def _deliver_start_payload(client: Client, user_id: int, message: Message, param: str):
    """Deliver a single file, a new ordered manifest, or a legacy bounded range."""
    delivered_messages: List[Message] = []
    auto_delete_finalized = False

    def on_delivered(delivered: Message) -> None:
        # This callback runs between Telegram sends. Keep it memory-only: do not
        # block the batch on synchronous MongoDB writes for each delivered file.
        if delivered:
            delivered_messages.append(delivered)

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
            # An auto-delete database issue must not make a valid saved link
            # appear corrupted after the files have already been delivered.
            logger.exception("Could not finalize delivery auto-delete for user %s", user_id)

    try:
        database = bot.state_store.database
        link_reader = getattr(database, "get_link", None)
        settings_reader = getattr(database, "get_app_settings", None)

        # MongoDB calls are synchronous. Run the independent link lookup and
        # delivery-settings lookup together in worker threads so neither blocks
        # Pyrogram's event loop and the two network round trips overlap.
        link_task = (
            asyncio.to_thread(link_reader, param)
            if callable(link_reader) else asyncio.sleep(0, result=None)
        )
        settings_task = (
            asyncio.to_thread(settings_reader, "delivery")
            if callable(settings_reader) else asyncio.sleep(0, result={})
        )
        link_result, settings_result = await asyncio.gather(
            link_task, settings_task, return_exceptions=True
        )
        if isinstance(link_result, BaseException):
            raise link_result
        if isinstance(settings_result, asyncio.CancelledError):
            raise settings_result
        if isinstance(settings_result, Exception):
            logger.warning("Could not load delivery settings: %s", settings_result)
            delivery_settings = {}
        else:
            delivery_settings = settings_result if isinstance(settings_result, dict) else {}

        link_record = link_result
        archive_channel_id = int((link_record or {}).get("archive_chat_id") or bot.settings.archive_channel_id)
        retrieval_link = _retrieval_link(param)
        delivery_markup = _delivery_reply_markup(delivery_settings)
        hide_caption = _delivery_hide_caption(delivery_settings)
        protect_content = _delivery_protect_content(delivery_settings)
        # Read FileStore-Yato legacy get-<channel*message-id> links in addition
        # to every established ANIFLIX payload format.
        registered_ids = [int(bot.settings.archive_channel_id)]
        registered_ids.extend(int(cid) for cid in getattr(bot, "db_channels", {}).keys())
        # Keep legacy links usable after an admin removes a channel from future
        # storage selection: the indexed link itself still records its source DB.
        if link_record and link_record.get("archive_chat_id"):
            registered_ids.append(int(link_record["archive_chat_id"]))
        yato_reference = decode_yato_message_reference(param, registered_ids)
        if yato_reference:
            yato_channel_id, yato_message_ids = yato_reference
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
            await bot.state_store.update_stats(total_views=1)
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
                await bot.state_store.update_stats(total_views=1)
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
            await bot.state_store.update_stats(total_views=1)
            if sent_count == 0:
                return await message.reply_text("❌ No files in this batch are available.")
            await finalize_delivery()
            if failed_count:
                await message.reply_text(
                    f"⚠️ Legacy batch delivered: `{sent_count}` files; `{failed_count}` unavailable."
                )
            return

        message_id = decode_message_id(param)
        if not await bot.file_storage.deliver_message(
            user_id, message_id, protect_content,
            on_delivered=on_delivered,
            reply_markup=delivery_markup,
            hide_caption=hide_caption,
            archive_channel_id=archive_channel_id,
        ):
            return await message.reply_text("❌ This file is no longer available in the archive.")
        await bot.state_store.update_stats(total_views=1)
        await finalize_delivery()
    except Exception as exc:
        if delivered_messages:
            await finalize_delivery()
        logger.warning("Start payload could not be delivered: %s", exc)
        await message.reply_text("❌ This link is corrupted, invalid, or expired.")


async def _reply_configured_message(
    message: Message,
    content,
    *,
    default_text: str,
    reply_markup=None,
    replacements: Optional[Dict[str, str]] = None,
):
    """Reply with a saved text or photo+caption message (legacy text is supported)."""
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
    """Capture text or a Telegram photo+caption using Pyrogram's Photo shape.

    Pyrogram/Pyrofork exposes ``message.photo`` as one Photo object with a
    ``file_id``. Some compatible wrappers expose a list of PhotoSize objects;
    accept both shapes so the admin flow does not silently lose the image.
    """
    photo = getattr(message, "photo", None)
    if photo:
        # Pyrogram/Pyrofork: one Photo object. Compatibility: list/tuple of sizes.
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
    """Unwrap supported short-link wrappers before recording a click."""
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


def _record_link_click(param: str, user) -> None:
    """Record one first-click event per link and Telegram user in MongoDB."""
    database = bot.state_store.database
    recorder = getattr(database, "record_unique_link_click", None)
    if not callable(recorder):
        return
    payload = _normalise_click_payload(param)
    try:
        recorder(
            payload,
            int(user.id),
            username=getattr(user, "username", "") or "",
            first_name=getattr(user, "first_name", "") or "",
            last_name=getattr(user, "last_name", "") or "",
        )
    except Exception:
        # Analytics must never prevent a valid file link from opening.
        logger.exception("Could not record unique click for link payload %s", payload[:32])


async def start_handler(client: Client, message: Message):
    user_id = message.from_user.id
    async def record_start_user() -> None:
        try:
            await bot.state_store.record_user(
                user_id,
                first_name=getattr(message.from_user, "first_name", "") or "",
                last_name=getattr(message.from_user, "last_name", "") or "",
                username=getattr(message.from_user, "username", "") or "",
            )
        except Exception:
            # User-profile analytics must not prevent an otherwise valid link
            # from delivering its file.
            logger.exception("Could not update user profile for %s", user_id)

    is_banned = await asyncio.to_thread(
        bot.state_store.database.is_user_banned, user_id
    )
    if is_banned:
        await record_start_user()
        return await message.reply_text("⛔ You are blocked from using this bot.")
    args = getattr(message, "command", []) or []
    if len(args) > 1:
        param = args[1]
        try:
            unjoined = await check_fsub(client, user_id)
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
            return await _process_start_payload(client, user_id, message, param)
        finally:
            # These writes are not prerequisites for serving the archive file.
            # Do them after Telegram has accepted the delivery so a slow MongoDB
            # update or legacy state-message edit cannot hold up the file send.
            await asyncio.to_thread(_record_link_click, param, message.from_user)
            await record_start_user()
    await record_start_user()
    return await _reply_welcome(message, message.from_user.first_name)


bot.on_message(filters.command("start") & filters.private)(start_handler)


# ------------------- CHANNEL COMMAND: /GETLINKAUTO ------------------- #

@bot.on_message(filters.command("getlinkauto") & filters.channel)
async def getlinkauto_channel_handler(client: Client, message: Message):
    channel_id = int(message.chat.id)

    # Fail closed when Telegram hides the sender (for example, anonymous
    # channel posting); a channel post alone is not proof of bot-admin identity.
    if not message.from_user or not is_admin(int(message.from_user.id)):
        return

    existing = AUTO_CHANNEL_SESSIONS.get(channel_id)
    if existing and existing.get("status") == "processing":
        return await client.send_message(
            channel_id,
            "⏳ The current collection is being saved and its link is being generated. Please wait.",
            parse_mode=None,
        )
    if existing and existing.get("status") == "collecting":
        existing["status"] = "stopped"
        AUTO_CHANNEL_SESSIONS.pop(channel_id, None)
        return await client.send_message(
            channel_id,
            "🛑 Message collection stopped. No link was generated for the incomplete collection; the messages were left in the channel.",
            parse_mode=None,
        )

    try:
        me = await client.get_me()
        member = await client.get_chat_member(channel_id, me.id)
        status = _member_status_name(member)
        privileges = getattr(member, "privileges", None)
        owner_status = status in {"OWNER", "CREATOR"}
        if status != "ADMINISTRATOR" and not owner_status:
            return await client.send_message(
                channel_id,
                "⛔ Promote me as a channel administrator with **Post Messages** and **Delete Messages** permissions to use /getlinkauto.",
            )
        if not owner_status and (
            not getattr(privileges, "can_delete_messages", False)
            or not getattr(privileges, "can_post_messages", False)
        ):
            return await client.send_message(
                channel_id,
                "⛔ I need both **Post Messages** and **Delete Messages** permissions to use /getlinkauto.",
            )
    except Exception as exc:
        logger.exception("Could not verify channel permissions for /getlinkauto")
        return await client.send_message(
            channel_id, f"❌ Could not verify my channel permissions: {exc}"
        )

    expected_count = _get_auto_collection_count()
    session = {
        "status": "collecting",
        "expected_count": expected_count,
        "source_messages": [],
        "seen_message_ids": set(),
        "completion_lock": asyncio.Lock(),
        "trigger_message_id": int(message.id),
    }
    AUTO_CHANNEL_SESSIONS[channel_id] = session
    prompt = await client.send_message(
        channel_id,
        "📥 Message collection started!\n\n"
        f"Send your next {expected_count} messages/files.\n"
        "I will collect exactly those first messages and create one combined link.\n"
        "Any extra message after the selected count will be left untouched and will not start another link.\n\n"
        "Use /getlinkauto again to stop before the count is reached.",
        parse_mode=None,
    )
    session["prompt_message_id"] = int(prompt.id)


@bot.on_message(filters.channel & ~filters.command(["getlinkauto"]))
async def getlinkauto_collect_channel_messages(client: Client, message: Message):
    channel_id = int(message.chat.id)
    session = AUTO_CHANNEL_SESSIONS.get(channel_id)
    if not session or session.get("status") != "collecting":
        return

    message_id = int(message.id)
    if message_id <= int(session.get("trigger_message_id") or 0):
        return
    if message_id == int(session.get("prompt_message_id") or 0):
        return
    if message.from_user and getattr(message.from_user, "is_bot", False):
        return

    # Do not accidentally count other slash commands as part of the file/message batch.
    body = (getattr(message, "text", None) or getattr(message, "caption", None) or "").strip()
    if body.startswith("/"):
        return

    lock = session.setdefault("completion_lock", asyncio.Lock())
    async with lock:
        # A completed/stopped session is removed, so queued later posts are ignored.
        if AUTO_CHANNEL_SESSIONS.get(channel_id) is not session:
            return
        if session.get("status") != "collecting":
            return
        if message_id in session.setdefault("seen_message_ids", set()):
            return

        session["seen_message_ids"].add(message_id)
        session.setdefault("source_messages", []).append(message)
        expected_count = int(session.get("expected_count") or AUTO_COLLECTION_DEFAULT)
        collected_count = len(session["source_messages"])

        if collected_count < expected_count:
            prompt_id = int(session.get("prompt_message_id") or 0)
            if prompt_id:
                try:
                    await client.edit_message_text(
                        channel_id,
                        prompt_id,
                        "📥 Message collection in progress\n\n"
                        f"Collected: {collected_count} / {expected_count}\n"
                        "Send the remaining messages/files. The next message after the count is reached will be left untouched.",
                        parse_mode=None,
                    )
                except Exception:
                    logger.debug("Could not update /getlinkauto collection progress.", exc_info=True)
            return

        # Mark processing before releasing this handler's lock. Any 4th/later message
        # waiting on the lock will see this session is no longer collecting and be ignored.
        session["status"] = "processing"
        selected_messages = list(session["source_messages"][:expected_count])
        await _finish_auto_collection(client, channel_id, session, selected_messages)
        session["status"] = "completed"
        if AUTO_CHANNEL_SESSIONS.get(channel_id) is session:
            AUTO_CHANNEL_SESSIONS.pop(channel_id, None)


# ------------------- COMMAND: /GETLINK ------------------- #

@bot.on_message(filters.command("getlink") & filters.private)
async def getlink_handler(client: Client, message: Message):
    user_id = message.from_user.id
    if bot.state_store.database.is_user_banned(user_id):
        return await message.reply_text("⛔ You are blocked from using this bot.")
    if not is_admin(user_id):
        return await message.reply_text("⛔ Only the bot owner and configured admins can save files or generate links.")
    if user_id in USER_UPLOAD_SESSIONS:
        return await message.reply_text(
            "⚠️ You already have an upload session. Finish, resume, or cancel it first."
        )
    buttons = [
        [InlineKeyboardButton("✅ GENERATE LINK", callback_data="gen_link_finish")],
        [InlineKeyboardButton("⏸ PAUSE", callback_data="gen_link_pause"),
         InlineKeyboardButton("❌ CANCEL", callback_data="gen_link_cancel")]
    ]
    control_message = await message.reply_text(
        "📥 **Multi-Message Upload Session Started**\n\n"
        "Forward all the messages/files together. I will keep their original order.\n"
        "Queued: **0**\n\n"
        "Tap **GENERATE LINK** after forwarding is complete.",
        reply_markup=InlineKeyboardMarkup(buttons)
    )
    USER_UPLOAD_SESSIONS[user_id] = {
        "status": "recording",
        "source_messages": {},
        "archived": {},
        "message_ids": [],
        "control_message": control_message,
        "status_lock": asyncio.Lock(),
        "finish_lock": asyncio.Lock(),
    }


# ------------------- COMMAND: /BATCH ------------------- #

@bot.on_message(filters.command("batch") & filters.private)
async def batch_cmd_handler(client: Client, message: Message):
    if bot.state_store.database.is_user_banned(message.from_user.id):
        return await message.reply_text("⛔ You are blocked from using this bot.")
    if not is_admin(message.from_user.id):
        return await message.reply_text("⛔ This command is restricted to administrators.")

    USER_BATCH_SESSIONS[message.from_user.id] = {"step": "await_first"}
    await message.reply_text(
        "📦 **Batch File Link Generator**\n\n"
        "1. Forward the **FIRST** message from the source channel or send its Telegram post link.\n"
        "Send /cancel to abort at any time."
    )


# ------------------- COMMAND: /ADMIN & ADMIN FEATURES ------------------- #

@bot.on_message(filters.command("admin") & filters.private)
async def admin_panel(client: Client, message: Message):
    if bot.state_store.database.is_user_banned(message.from_user.id):
        return await message.reply_text("⛔ You are blocked from using this bot.")
    if not is_admin(message.from_user.id):
        return await message.reply_text("⛔ Unauthorized.")

    stats = bot.state_store.get_stats()
    text = (
        "⚙️ **ANIFLIX Admin Dashboard**\n\n"
        f"👥 Total Users: `{stats.get('total_users', 0)}`\n"
        f"🔗 Generated Links: `{stats.get('total_links', 0)}`\n"
        f"📁 Stored Files: `{stats.get('total_files', 0)}`\n"
        f"👁️ Views/Retrievals: `{stats.get('total_views', 0)}`\n"
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("📢 FSUB Settings", callback_data="adm_fsub"),
         InlineKeyboardButton("📊 Bot Status", callback_data="adm_status")],
        [InlineKeyboardButton("📝 Edit Welcome", callback_data="adm_edit_welcome"),
         InlineKeyboardButton("📬 Broadcast", callback_data="adm_broadcast")],
        [InlineKeyboardButton("📥 Epi Collecting", callback_data="adm_epicollect")],
        [InlineKeyboardButton("🔗 URL Shortener", callback_data="adm_shortener")],
        [InlineKeyboardButton("🗑️ Auto Delete", callback_data="adm_autodel")],
        [InlineKeyboardButton("📈 Link Clicks", callback_data="adm_linkstats"),
         InlineKeyboardButton("⏰ Peak Click Time", callback_data="adm_linkstats_peak")],
        [InlineKeyboardButton("✨ Extra Features / DB Channels", callback_data="adm_yato")]
    ])
    await message.reply_text(text, reply_markup=kb)


@bot.on_message(filters.command(["shortner", "shortener"]) & filters.private)
async def url_shortener_command(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return await message.reply_text("⛔ Unauthorized.")
    await message.reply_text(
        _url_shortener_panel_text(),
        reply_markup=_url_shortener_panel_keyboard(),
    )


@bot.on_message(filters.command("status") & filters.private)
async def status_handler(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return
    stats = bot.state_store.get_stats()
    await message.reply_text(
        f"📊 **Bot Status & Health**\n\n"
        f"• Status: `Online & Running`\n"
        f"• Registered Users: `{stats.get('total_users', 0)}`\n"
        f"• Total Links Created: `{stats.get('total_links', 0)}`\n"
        f"• Total Files Copied: `{stats.get('total_files', 0)}`\n"
        f"• Total Link Views: `{stats.get('total_views', 0)}`"
    )


@bot.on_message(filters.command("users") & filters.private)
async def users_count_handler(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return
    users = sorted({int(uid) for uid in bot.state_store.get("users", [])})
    profiles = bot.state_store.get("user_profiles", {})
    if not users:
        return await message.reply_text("👥 No registered users yet.")
    await message.reply_text(f"👥 Registered Users: {len(users)}\nShowing saved user names:", parse_mode=None)
    lines = []
    for number, uid in enumerate(users, start=1):
        profile = profiles.get(str(uid), {}) if isinstance(profiles, dict) else {}
        name = " ".join(part for part in [profile.get("first_name", ""), profile.get("last_name", "")] if part).strip()
        username = profile.get("username", "")
        display = name or "Name unavailable (older registration)"
        if username:
            display += f" (@{username.lstrip('@')})"
        lines.append(f"{number}. {display} — ID: {uid}")
    for start in range(0, len(lines), 35):
        await message.reply_text("\n".join(lines[start:start + 35]), parse_mode=None)


@bot.on_message(filters.command("addadmin") & filters.private)
async def add_admin_handler(client: Client, message: Message):
    if not is_owner(message.from_user.id):
        return await message.reply_text("⛔ Only the configured owner can manage extra administrators.")
    args = getattr(message, "command", []) or []
    if len(args) != 2 or not args[1].isdigit() or int(args[1]) <= 0:
        return await message.reply_text("Usage: `/addadmin <numeric_user_id>`")
    await bot.state_store.add_admin(int(args[1]))
    await message.reply_text("✅ Administrator added.")


@bot.on_message(filters.command("deladmin") & filters.private)
async def remove_admin_handler(client: Client, message: Message):
    if not is_owner(message.from_user.id):
        return await message.reply_text("⛔ Only the configured owner can manage extra administrators.")
    args = getattr(message, "command", []) or []
    if len(args) != 2 or not args[1].isdigit() or int(args[1]) <= 0:
        return await message.reply_text("Usage: `/deladmin <numeric_user_id>`")
    admin_id = int(args[1])
    if admin_id == bot.settings.owner_id or admin_id in bot.settings.admins:
        return await message.reply_text("⚠️ The owner and environment-configured admins cannot be removed here.")
    await bot.state_store.remove_admin(admin_id)
    await message.reply_text("✅ Administrator removed if they were present.")


@bot.on_message(filters.command("broadcast") & filters.private)
async def broadcast_handler(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return

    if not message.reply_to_message:
        return await message.reply_text("⚠️ Reply to a message with `/broadcast` to send it to all users.")

    users = bot.state_store.get("users", [])
    status_msg = await message.reply_text(f"🚀 Broadcasting to `{len(users)}` users...")
    success = 0
    failed = 0

    for uid in users:
        try:
            await message.reply_to_message.copy(chat_id=uid)
            success += 1
            await asyncio.sleep(0.05)
        except FloodWait as f:
            await asyncio.sleep(f.value)
            try:
                await message.reply_to_message.copy(chat_id=uid)
                success += 1
            except Exception:
                failed += 1
        except Exception:
            failed += 1

    await status_msg.edit_text(
        f"✅ **Broadcast Completed**\n\n"
        f"• Successful: `{success}`\n"
        f"• Failed: `{failed}`"
    )


# ------------------- PRIVATE MESSAGE INTERCEPTOR ------------------- #

async def _batch_endpoint(client: Client, message: Message):
    """Resolve a forwarded channel post or Telegram post URL to (chat ID, msg ID)."""
    forwarded_chat = getattr(message, "forward_from_chat", None)
    forwarded_id = getattr(message, "forward_from_message_id", None)
    if forwarded_chat and forwarded_id:
        return int(forwarded_chat.id), int(forwarded_id)

    text = getattr(message, "text", None) or ""
    match = re.search(r"https?://(?:www\.)?(?:t\.me|telegram\.me)/[^\s]+", text)
    if not match:
        return None
    parsed = urlparse(match.group(0).rstrip(".,);]"))
    parts = [part for part in parsed.path.split("/") if part]
    if len(parts) < 2:
        return None
    try:
        message_id = int(parts[-1])
    except ValueError:
        return None

    if parts[0] == "c" and len(parts) >= 3 and parts[1].isdigit():
        channel_id = int(f"-100{parts[1]}")
    else:
        username = parts[0]
        if username in {"s", "share"} or username.startswith("+"):
            return None
        channel_id = username if not username.lstrip("-").isdigit() else int(username)
    try:
        resolver = bot.batch_reader or client
        chat = await resolver.get_chat(channel_id)
        return int(chat.id), message_id
    except Exception as exc:
        logger.info("Could not resolve batch source %s: %s", channel_id, exc)
        return None


def _normalize_messages(result):
    """Normalize Telegram results and preserve original channel message order."""
    if isinstance(result, (list, tuple)):
        messages = [item for item in result if item and not getattr(item, "empty", False)]
    elif result is None or getattr(result, "empty", False):
        messages = []
    else:
        messages = [result]
    return sorted(messages, key=lambda item: int(item.id))

@bot.on_message(filters.private & ~filters.command(["start", "admin", "getlink", "batch", "broadcast", "users", "status", "shortner", "shortener", "ban", "unban", "addpremium", "delpremium", "premiumusers", "profile", "request", "pbroadcast", "stats", "db", "adddb", "removedb", "setprimarydb", "setbutton", "removebutton", "hidecaption", "protect", "setabout", "setreply", "about", "genlink", "nbatch", "dbbatch", "usage", "toggledb", "dbchannels", "add_db", "rm_db", "disablebutton", "setstartphoto", "setwelcomephoto", "setfsubphoto", "removestartphoto", "removewelcomephoto", "removefsubphoto"]))
async def incoming_private_messages(client: Client, message: Message):
    user_id = message.from_user.id
    consumed = getattr(bot, "yato_consumed_private_messages", set())
    message_key = (int(getattr(getattr(message, "chat", None), "id", 0) or 0),
                   int(getattr(message, "id", 0) or 0))
    if message_key in consumed:
        consumed.discard(message_key)
        return
    if bot.state_store.database.is_user_banned(user_id):
        return await message.reply_text("⛔ You are blocked from using this bot.")

    yato_pending = getattr(bot, "yato_pending_text", {})
    pending_key = yato_pending.get(user_id) if isinstance(yato_pending, dict) else None
    if pending_key:
        if (message.text or "").strip().split(maxsplit=1)[0:1] == ["/cancel"]:
            yato_pending.pop(user_id, None)
            return await message.reply_text("❌ Text update cancelled.")
        if not is_admin(user_id):
            yato_pending.pop(user_id, None)
            return await message.reply_text("⛔ Unauthorized.")
        payload = _admin_message_payload(message)
        if not payload:
            return await message.reply_text("Send text or a photo with caption.")
        await bot.state_store.set(pending_key, payload)
        yato_pending.pop(user_id, None)
        return await message.reply_text(f"✅ {pending_key.replace('_', ' ').title()} updated.")

    action = ADMIN_PENDING_ACTIONS.get(user_id)
    if action:
        if message.text and message.text.split(maxsplit=1)[0].split("@")[0] == "/cancel":
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            ADMIN_PENDING_DATA.pop(user_id, None)
            return await message.reply_text("❌ Admin edit cancelled.")
        if not is_admin(user_id):
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            ADMIN_PENDING_DATA.pop(user_id, None)
            return await message.reply_text("⛔ Unauthorized.")
        if action == "fsub_add_forward":
            channel = _forwarded_channel(message)
            if channel is None:
                return await message.reply_text(
                    "⚠️ I couldn't identify a forwarded channel. Please forward a message "
                    "directly from the channel after making me an administrator there."
                )
            channels = list(bot.state_store.get_fsub_channels())
            try:
                await _verify_bot_can_manage_invites(client, int(channel.id))
                chat = await client.get_chat(int(channel.id))
            except Exception as exc:
                logger.warning("FSUB channel validation failed for %s: %s", getattr(channel, "id", "?"), exc)
                return await message.reply_text(
                    f"❌ Channel verification failed: `{exc}`\n\n"
                    "Make sure I am an administrator and have permission to invite users."
                )
            if any(int(item.get("id", 0) or 0) == int(chat.id) for item in channels):
                ADMIN_PENDING_ACTIONS.pop(user_id, None)
                ADMIN_PENDING_DATA.pop(user_id, None)
                return await message.reply_text("⚠️ This channel is already in the FSUB list.")
            ADMIN_PENDING_DATA[user_id] = {
                "id": int(chat.id),
                "name": chat.title or "Channel",
                "username": getattr(chat, "username", None),
            }
            ADMIN_PENDING_ACTIONS[user_id] = "fsub_choose_method"
            return await message.reply_text(
                f"✅ Channel verified: **{chat.title or 'Channel'}**\n"
                f"🆔 `{chat.id}`\n\nChoose the force-subscription method:",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("📨 JOIN REQUEST", callback_data="adm_fsub_method_request")],
                    [InlineKeyboardButton("👥 NORMAL JOIN", callback_data="adm_fsub_method_normal")],
                    [InlineKeyboardButton("❌ CANCEL", callback_data="adm_fsub")]
                ])
            )

        if action == "fsub_choose_method":
            return await message.reply_text(
                "Please choose JOIN REQUEST or NORMAL JOIN using the buttons above, or /cancel."
            )

        if action == "fsub_invite_timer":
            raw_timer = (message.text or "").strip()
            if not raw_timer.isdigit():
                return await message.reply_text("Send `0` for a permanent invite, or a whole number of minutes (1–525600).")
            timer_minutes = int(raw_timer)
            if not 0 <= timer_minutes <= 525600:
                return await message.reply_text("Timer must be 0–525600 minutes. Send `0` for no expiry.")
            pending = ADMIN_PENDING_DATA.get(user_id, {})
            channel_id = int(pending.get("id") or 0)
            join_request = bool(pending.get("join_request"))
            if not channel_id:
                ADMIN_PENDING_ACTIONS.pop(user_id, None)
                ADMIN_PENDING_DATA.pop(user_id, None)
                return await message.reply_text("FSUB setup expired. Start Add Channel again.")
            try:
                invite_kwargs = {"chat_id": channel_id, "creates_join_request": join_request}
                if timer_minutes > 0:
                    invite_kwargs["expire_date"] = datetime.now(timezone.utc) + timedelta(minutes=timer_minutes)
                invite = await client.create_chat_invite_link(**invite_kwargs)
                channels = list(bot.state_store.get_fsub_channels())
                if any(int(item.get("id", 0) or 0) == channel_id for item in channels):
                    raise ValueError("This channel is already in the FSUB list.")
                channels.append({
                    "id": channel_id,
                    "name": pending.get("name") or "Channel",
                    "username": pending.get("username"),
                    "link": invite.invite_link,
                    "type": "join_request" if join_request else "normal",
                    "join_request": join_request,
                    "timer_minutes": timer_minutes,
                })
                await bot.state_store.set_fsub_channels(channels)
            except Exception as exc:
                logger.exception("Could not complete timed FSUB channel setup")
                return await message.reply_text(f"Could not add FSUB channel: `{exc}`. Send a new timer or /cancel.")
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            ADMIN_PENDING_DATA.pop(user_id, None)
            timer_label = f"{timer_minutes} minutes (per-user expiring links)" if timer_minutes else "No expiry (permanent invite)"
            return await message.reply_text(
                f"✅ **FORCE SUBSCRIPTION ADDED**\n\n"
                f"Channel: **{pending.get('name') or 'Channel'}**\n"
                f"Channel ID: `{channel_id}`\n"
                f"Method: **{'JOIN REQUEST' if join_request else 'NORMAL JOIN'}**\n"
                f"Invite timer: **{timer_label}**\n\n"
                "Existing FSUB channels and stored files are unchanged.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("📋 View FSUB Channels", callback_data="adm_fsub")],
                    [InlineKeyboardButton("🔙 Admin Panel", callback_data="adm_back")],
                ])
            )

        if action == "fsub_edit_select":
            if not message.text or not message.text.strip().isdigit():
                return await message.reply_text("Send the channel number from the list, or /cancel.")
            channels = list(bot.state_store.get_fsub_channels())
            index = int(message.text.strip()) - 1
            if index < 0 or index >= len(channels):
                return await message.reply_text("No FSUB channel has that number.")
            selected = channels[index]
            ADMIN_PENDING_DATA[user_id] = {"fsub_edit_channel_id": int(selected.get("id") or 0)}
            ADMIN_PENDING_ACTIONS[user_id] = "fsub_edit_name"
            return await message.reply_text(
                f"Send the new display name for **{selected.get('name', 'Channel')}** "
                "(maximum 100 characters), or /cancel."
            )

        if action == "fsub_edit_name":
            new_name = (message.text or "").strip()
            pending = ADMIN_PENDING_DATA.get(user_id, {})
            channel_id = int(pending.get("fsub_edit_channel_id") or 0)
            if not new_name or len(new_name) > 100:
                return await message.reply_text("Send a display name between 1 and 100 characters.")
            channels = list(bot.state_store.get_fsub_channels())
            selected = next((item for item in channels if int(item.get("id") or 0) == channel_id), None)
            if not selected:
                ADMIN_PENDING_ACTIONS.pop(user_id, None)
                ADMIN_PENDING_DATA.pop(user_id, None)
                return await message.reply_text("That FSUB channel is no longer configured.")
            selected["name"] = new_name
            await bot.state_store.set_fsub_channels(channels)
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            ADMIN_PENDING_DATA.pop(user_id, None)
            return await message.reply_text("✅ FSUB channel display name updated.")

        if action == "delivery_auto_delete_timer":
            raw = (message.text or "").strip().lower()
            match = re.fullmatch(r"(\d+)\s*(m|min|mins|minute|minutes|h|hr|hrs|hour|hours)?", raw)
            if not match:
                return await message.reply_text("Send a timer such as `30m`, `90m`, `2h`, or `24h`, or /cancel.")
            amount = int(match.group(1))
            unit = match.group(2) or "m"
            minutes = amount * 60 if unit in {"h", "hr", "hrs", "hour", "hours"} else amount
            if not 30 <= minutes <= 1440:
                return await message.reply_text("Timer must be between 30 minutes and 24 hours. Try again or /cancel.")
            await _set_auto_delete_setting("minutes", minutes)
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            return await message.reply_text(
                f"✅ Delivery auto-delete timer set to **{minutes} minutes**.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🗑️ Auto Delete Settings", callback_data="adm_autodel")]])
            )

        if action == "delivery_auto_delete_warning_message":
            warning_text = (message.text or message.caption or "").strip()
            if not warning_text or len(warning_text) > 1000 or "{time}" not in warning_text:
                return await message.reply_text(
                    "Send a warning message up to 1000 characters and include `{time}` where the timer should appear.\n\n"
                    "Example: `⚠️ These files will be deleted in {time}.`\n"
                    "Send /cancel to keep the current message."
                )
            await _set_auto_delete_setting("warning_message", warning_text)
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            return await message.reply_text(
                "✅ Auto-delete warning message saved. `{time}` will be replaced with the selected timer.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🗑️ Auto Delete Settings", callback_data="adm_autodel")]
                ]),
            )

        if action == "url_shortener_credentials":
            raw = (message.text or "").strip()
            parts = raw.split(maxsplit=1)
            if len(parts) != 2:
                return await message.reply_text(
                    "Send the domain and API key together, for example:\n`example.com YOUR_API_KEY`"
                )
            try:
                domain = normalize_shortener_domain(parts[0])
                api_key = parts[1].strip()
                if not api_key or len(api_key) > 512:
                    raise ValueError("API key must contain 1–512 characters.")
            except ValueError as exc:
                return await message.reply_text(f"⚠️ {exc}\nPlease try again, or /cancel.")
            await _set_url_shortener_setting("domain", domain)
            await _set_url_shortener_setting("api_key", api_key)
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            return await message.reply_text(
                "✅ Shortener domain and API key saved in MongoDB.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🔗 Open URL Shortener Settings", callback_data="adm_shortener")]
                ]),
            )

        if action == "url_shortener_tutorial":
            tutorial = (message.text or "").strip()
            if tutorial.lower() == "/clear":
                await _set_url_shortener_setting("tutorial_link", "")
            elif not is_http_url(tutorial):
                return await message.reply_text("Send a valid http:// or https:// URL, /clear, or /cancel.")
            else:
                await _set_url_shortener_setting("tutorial_link", tutorial)
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            return await message.reply_text(
                "✅ Tutorial link setting saved.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🔗 Open URL Shortener Settings", callback_data="adm_shortener")]
                ]),
            )

        if action in {"url_shortener_add_bypass", "url_shortener_remove_bypass"}:
            raw_user_id = (message.text or "").strip()
            if not raw_user_id.isdigit() or int(raw_user_id) <= 0:
                return await message.reply_text("Send a positive numeric Telegram user ID, or /cancel.")
            target_user_id = int(raw_user_id)
            settings = _url_shortener_settings()
            bypass_users = set(settings.get("bypass_users", []))
            if action == "url_shortener_add_bypass":
                bypass_users.add(target_user_id)
                result_text = f"✅ User `{target_user_id}` added to shortener bypass."
            else:
                bypass_users.discard(target_user_id)
                result_text = f"✅ User `{target_user_id}` removed from shortener bypass."
            await _set_url_shortener_setting("bypass_users", sorted(bypass_users))
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            return await message.reply_text(
                result_text,
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🔗 Open URL Shortener Settings", callback_data="adm_shortener")]
                ]),
            )

        value = _admin_message_payload(message)
        if value is None:
            return await message.reply_text(
                "⚠️ Send text, or send a photo with its caption, or /cancel."
            )

        if action == "welcome":
            await bot.state_store.set("welcome_message", value)
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            return await message.reply_text("✅ Welcome message updated (photo and caption are supported).")
        if action == "fsub_message":
            await bot.state_store.set("fsub_message", value)
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            return await message.reply_text("✅ Force-subscription message updated (photo and caption are supported).")
        if action == "fsub_clear_counts":
            if not value.isdigit():
                return await message.reply_text("Send the channel number from the list, or /cancel.")
            channels = list(bot.state_store.get_fsub_channels())
            index = int(value) - 1
            if index < 0 or index >= len(channels):
                return await message.reply_text("⚠️ No FSUB channel has that number.")
            channel = channels[index]
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            ADMIN_PENDING_DATA[user_id] = {"fsub_clear_channel_id": int(channel.get("id") or 0)}
            return await message.reply_text(
                f"⚠️ Clear statistics for **{channel.get('name', 'Channel')}**?\n"
                "This clears only the displayed counts. It does NOT remove saved join-request access records.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🧹 YES, CLEAR COUNTS", callback_data="adm_fsub_clear_confirm"),
                     InlineKeyboardButton("❌ CANCEL", callback_data="adm_fsub_clear_cancel")]
                ])
            )

        if action == "fsub_remove":
            if not value.isdigit():
                return await message.reply_text("Send the 1-based channel number to remove, or /cancel.")
            channels = list(bot.state_store.get_fsub_channels())
            index = int(value) - 1
            if index < 0 or index >= len(channels):
                return await message.reply_text("⚠️ No FSUB channel has that number.")
            removed_channel = channels[index]
            await bot.state_store.remove_fsub_channel(int(removed_channel.get("id") or 0))
            ADMIN_PENDING_ACTIONS.pop(user_id, None)
            ADMIN_PENDING_DATA.pop(user_id, None)
            return await message.reply_text("✅ FSUB channel removed.")

    if message.text and message.text.split(maxsplit=1)[0].split("@")[0] == "/cancel":
        if USER_BATCH_SESSIONS.pop(user_id, None) is not None:
            return await message.reply_text("❌ Batch process cancelled.")
        if USER_UPLOAD_SESSIONS.pop(user_id, None) is not None:
            return await message.reply_text("❌ Upload session cancelled.")

    # Handle /batch conversational input
    if user_id in USER_BATCH_SESSIONS:
        if not is_admin(user_id):
            USER_BATCH_SESSIONS.pop(user_id, None)
            return await message.reply_text("⛔ Only the bot owner and configured admins can save files or generate links.")
        step = USER_BATCH_SESSIONS[user_id].get("step")
        if message.text and message.text == "/cancel":
            del USER_BATCH_SESSIONS[user_id]
            return await message.reply_text("❌ Batch process cancelled.")

        if step == "await_first":
            endpoint = await _batch_endpoint(client, message)
            if not endpoint:
                return await message.reply_text("⚠️ Please forward a message from a channel or supply a valid message link.")
            f_chat_id, f_msg_id = endpoint
            USER_BATCH_SESSIONS[user_id]["chat_id"] = f_chat_id
            USER_BATCH_SESSIONS[user_id]["first_id"] = f_msg_id
            USER_BATCH_SESSIONS[user_id]["source_input_ids"] = [int(message.id)]
            USER_BATCH_SESSIONS[user_id]["step"] = "await_last"
            return await message.reply_text(
                f"✅ First message ID: `{f_msg_id}`\n\n"
                "Now forward the **LAST** message from the same channel."
            )

        elif step == "await_last":
            endpoint = await _batch_endpoint(client, message)
            if not endpoint:
                return await message.reply_text("⚠️ Please forward the last message.")
            l_chat_id, l_msg_id = endpoint

            batch_session = USER_BATCH_SESSIONS[user_id]
            first_id = batch_session["first_id"]
            chat_id = batch_session["chat_id"]
            if int(l_chat_id) != int(chat_id):
                return await message.reply_text("⚠️ The last message must come from the same channel as the first.")
            source_input_ids = list(batch_session.get("source_input_ids", [])) + [int(message.id)]
            del USER_BATCH_SESSIONS[user_id]

            start_id = min(first_id, l_msg_id)
            end_id = max(first_id, l_msg_id)
            if end_id - start_id + 1 > MAX_BATCH_MESSAGES:
                return await message.reply_text(
                    f"⚠️ Batch ranges are limited to {MAX_BATCH_MESSAGES} message IDs. Start a new /batch session."
                )

            status_msg = await message.reply_text(f"⏳ Processing `{end_id - start_id + 1}` messages into Archive...")

            archived_ids = []
            stored_count = 0

            all_ids = list(range(start_id, end_id + 1))
            for i in range(0, len(all_ids), MAX_BATCH_MESSAGES):
                chunk = all_ids[i:i + MAX_BATCH_MESSAGES]
                try:
                    source_reader = bot.batch_reader or client
                    msgs = await source_reader.get_messages(chat_id, chunk)
                except Exception as e:
                    logger.error(f"Cannot get messages from {chat_id}: {e}")
                    if "BOT_METHOD_INVALID" in str(e).upper() and not bot.batch_reader:
                        return await status_msg.edit_text(
                            "❌ Telegram rejected source-history access for the bot account. "
                            "Set the optional `BATCH_USER_SESSION_STRING` to an authorized "
                            "MTProto user session that can access this channel, then restart. "
                            "No arbitrary chat-history scan is performed."
                        )
                    return await status_msg.edit_text(
                        f"❌ Failed to fetch messages from source: `{e}`.\n"
                        "Make sure the source channel is public or the bot is an administrator there."
                    )

                normalized_messages = _normalize_messages(msgs)
                for batch_position, src_msg in enumerate(normalized_messages, start=1):
                    if not src_msg or src_msg.empty:
                        continue
                    try:
                        copied = await bot.file_storage.store_message(src_msg)
                        if not copied:
                            continue
                        archived_ids.append(copied.id)
                        stored_count += 1
                        await asyncio.sleep(0.2)
                    except FloodWait as f:
                        await asyncio.sleep(f.value)
                        copied = await bot.file_storage.store_message(src_msg)
                        if not copied:
                            continue
                        archived_ids.append(copied.id)
                        stored_count += 1
                    except Exception as e:
                        logger.error(f"Failed to archive msg {src_msg.id}: {e}")
                    if batch_position % 10 == 0 or batch_position == len(normalized_messages):
                        try:
                            await status_msg.edit_text(
                                f"⏳ Batch progress: **{stored_count}** files archived; "
                                f"checked **{batch_position}/{len(normalized_messages)}** in this segment."
                            )
                        except Exception as exc:
                            logger.debug("Could not update /batch progress: %s", exc)

            if not stored_count or not archived_ids:
                return await status_msg.edit_text("❌ No messages were successfully copied.")

            try:
                manifest_id = await save_batch_manifest(bot, bot.archive_channel_id, archived_ids)
            except Exception as exc:
                logger.exception("Could not save batch manifest")
                return await status_msg.edit_text(
                    f"❌ Files were archived, but the batch link could not be saved: `{exc}`"
                )
            batch_hash = encode_batch_manifest_id(manifest_id)
            try:
                bot.state_store.database.record_link("batch_" + batch_hash, "batch_manifest", manifest_id, bot.archive_channel_id)
            except Exception:
                logger.exception("Could not record /batch link metadata.")
            batch_url = f"https://t.me/{bot.username}?start=batch_{batch_hash}"

            await bot.state_store.update_stats(total_links=1, total_files=stored_count)
            # Delete only the admin's two private batch input messages. The
            # original channel posts and archive copies are never deleted here.
            await _delete_private_source_messages(
                int(message.chat.id), source_input_ids, "batch input"
            )
            return await status_msg.edit_text(
                f"🎉 **Batch Link Generated Successfully!**\n\n"
                f"• Total Files: `{stored_count}`\n"
                f"• Link: {batch_url}"
            )

    # Handle /getlink upload sessions. Buffer first, then archive in source-chat
    # message-ID order when the user generates the link. This prevents parallel
    # Pyrogram handlers from changing the order of a multi-message forward.
    if user_id in USER_UPLOAD_SESSIONS:
        if not is_admin(user_id):
            USER_UPLOAD_SESSIONS.pop(user_id, None)
            return await message.reply_text("⛔ Only the bot owner and configured admins can save files or generate links.")
        session = USER_UPLOAD_SESSIONS[user_id]
        if session.get("status") == "paused":
            return await message.reply_text("⏸ This upload session is paused. Tap RESUME or CANCEL before sending more files.")
        if session.get("status") != "recording":
            return

        source_messages = session.setdefault("source_messages", {})
        source_message_id = int(getattr(message, "id", 0) or 0)
        if source_message_id <= 0:
            return await message.reply_text("❌ I could not identify this message. Please forward it again.")
        if source_message_id not in source_messages and len(source_messages) >= MAX_BATCH_MESSAGES:
            return await message.reply_text(
                f"⚠️ Upload sessions are limited to {MAX_BATCH_MESSAGES} messages. Generate this link or cancel the session."
            )

        source_messages[source_message_id] = message
        count = len(source_messages)
        buttons = [
            [InlineKeyboardButton("✅ GENERATE LINK", callback_data="gen_link_finish")],
            [InlineKeyboardButton("⏸ PAUSE", callback_data="gen_link_pause"),
             InlineKeyboardButton("❌ CANCEL", callback_data="gen_link_cancel")]
        ]
        control_message = session.get("control_message")
        status_lock = session.get("status_lock")
        if control_message and status_lock:
            try:
                async with status_lock:
                    if USER_UPLOAD_SESSIONS.get(user_id) is session and session.get("status") == "recording":
                        current_count = len(session.get("source_messages", {}))
                        await control_message.edit_text(
                            "📥 **Multi-Message Upload Session**\n\n"
                            "✅ Messages queued in original send order.\n"
                            f"Queued: **{current_count}**\n\n"
                            "Tap **GENERATE LINK** after forwarding is complete.",
                            reply_markup=InlineKeyboardMarkup(buttons)
                        )
            except MessageNotModified:
                logger.debug("Upload queue message was already up to date.")
            except Exception as exc:
                logger.warning("Could not update /getlink queue status: %s", exc)
        return

    # Only the bot owner and configured admins may archive new content or
    # generate links. Regular users can still open existing saved-file links.
    if is_admin(user_id):
        copied = await bot.file_storage.store_message(message)
        if not copied:
            return await message.reply_text("❌ Message could not be verified in the archive. Please retry.")
        link_hash = encode_message_id(copied.id)
        try:
            bot.state_store.database.record_link(link_hash, "single", copied.id, bot.archive_channel_id)
        except Exception:
            logger.exception("Could not record individual link metadata.")
        file_url = f"https://t.me/{bot.username}?start={link_hash}"
        await bot.state_store.update_stats(total_links=1, total_files=1)
        result_message = await message.reply_text(
            f"✅ **File Stored Permanently!**\n\n"
            f"🔗 Access Link:\n{file_url}"
        )
        await _delete_private_source_messages(
            int(message.chat.id), [int(message.id)], "single-file upload"
        )
        return result_message

    reply_content = bot.state_store.get("reply_message")
    return await _reply_configured_message(
        message, reply_content,
        default_text="Only the bot owner and configured admins can save files or generate links. Open a saved file link to access its files. Use /about for bot information.",
    )


def _format_click_time(value) -> str:
    if not value:
        return "Unknown"
    try:
        if isinstance(value, (int, float)):
            moment = datetime.fromtimestamp(float(value), timezone.utc)
        else:
            moment = value
            if moment.tzinfo is None:
                moment = moment.replace(tzinfo=timezone.utc)
        local_time = moment.astimezone(ZoneInfo("Asia/Kolkata"))
        hour = local_time.hour
        period = "Morning" if 5 <= hour < 12 else "Afternoon" if 12 <= hour < 17 else "Evening" if 17 <= hour < 21 else "Night"
        return f"{local_time.strftime('%d %b %Y')} · {local_time.strftime('%I:%M %p')} · {period}"
    except Exception:
        return "Unknown"


def _link_click_panel_text() -> str:
    database = bot.state_store.database
    total = database.get_total_unique_link_clicks()
    summaries = database.get_link_click_summaries(limit=10)
    lines = [f"📈 **UNIQUE LINK CLICK STATISTICS**\n\nTotal unique link clicks: **{total}**\n"]
    if not summaries:
        lines.append("No generated-link clicks have been recorded yet.")
    else:
        for index, item in enumerate(summaries, start=1):
            payload = str(item.get("payload", ""))
            clicks = int(item.get("unique_clicks", 0))
            lines.append(
                f"{index}. **{item.get('link_type', 'Generated link')}** — **{clicks}** unique clicks\n"
                f"   First: {_format_click_time(item.get('first_clicked_at'))}\n"
                f"   Link: `https://t.me/{bot.username}?start={payload}`"
            )
    lines.append("\nRepeated clicks by the same user on the same link are not counted.")
    return "\n\n".join(lines)


def _link_click_panel_keyboard():
    rows = []
    for item in bot.state_store.database.get_link_click_summaries(limit=10):
        payload = str(item.get("payload", ""))
        if payload and len(("adm_lc_" + payload).encode("utf-8")) <= 64:
            rows.append([InlineKeyboardButton(
                f"👥 {int(item.get('unique_clicks', 0))} · {payload[:32]}",
                callback_data="adm_lc_" + payload,
            )])
    rows.append([InlineKeyboardButton("⏰ Peak Click Time", callback_data="adm_linkstats_peak")])
    rows.append([InlineKeyboardButton("🔙 Admin Panel", callback_data="adm_back")])
    return InlineKeyboardMarkup(rows)


def _peak_click_panel_text() -> str:
    stats = bot.state_store.database.get_link_click_peak_stats()
    labels = {1: "Sunday", 2: "Monday", 3: "Tuesday", 4: "Wednesday", 5: "Thursday", 6: "Friday", 7: "Saturday"}
    hours = stats.get("hours", [])
    periods = stats.get("periods", [])
    days = stats.get("days", [])
    if not hours:
        return "⏰ **PEAK CLICK TIME**\n\nNo click history is available yet."
    best_hour = hours[0]
    hour = int(best_hour.get("_id", 0))
    hour_label = f"{hour % 12 or 12}:00 {'AM' if hour < 12 else 'PM'} – {(hour + 1) % 12 or 12}:00 {'AM' if (hour + 1) % 24 < 12 else 'PM'}"
    period_lines = [f"• {item.get('_id')}: **{int(item.get('clicks', 0))}**" for item in periods]
    day_lines = [f"• {labels.get(int(item.get('_id', 0)), 'Unknown')}: **{int(item.get('clicks', 0))}**" for item in days]
    return (
        "⏰ **PEAK CLICK TIME (IST)**\n\n"
        f"🔥 Best hour: **{hour_label}**\n"
        f"Unique clicks: **{int(best_hour.get('clicks', 0))}**\n\n"
        "**By time of day**\n" + ("\n".join(period_lines) or "No data") +
        "\n\n**By day of week**\n" + ("\n".join(day_lines) or "No data")
    )


# ------------------- CALLBACK QUERY HANDLERS ------------------- #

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
                # Do not make file delivery wait for this extra Telegram API call.
                try:
                    await query.message.delete()
                except Exception as exc:
                    logger.debug("Could not remove verified FSUB prompt: %s", exc)
        await query.message.delete()
        return await _reply_welcome(query.message, query.from_user.first_name)

    if data == "gen_link_finish":
        session = USER_UPLOAD_SESSIONS.get(user_id)
        if not session or not session.get("source_messages"):
            return await query.answer("No messages received yet!", show_alert=True)

        finish_lock = session.setdefault("finish_lock", asyncio.Lock())
        async with finish_lock:
            if USER_UPLOAD_SESSIONS.get(user_id) is not session:
                return await query.answer("This upload session has already finished.", show_alert=True)

            session["status"] = "processing"
            source_messages = sort_upload_messages(session.get("source_messages", {}).values())
            archived_by_source_id = session.setdefault("archived", {})
            failed_ids = []
            progress_message = query.message

            # Archive sequentially in the original private-chat message order.
            position = 0
            for source_message in source_messages:
                position += 1
                source_id = int(source_message.id)
                if source_id in archived_by_source_id:
                    continue
                try:
                    copied = await bot.file_storage.store_message(source_message)
                    if not copied:
                        raise RuntimeError("Archive copy could not be verified")
                    archived_by_source_id[source_id] = int(copied.id)
                except Exception:
                    logger.exception("Could not archive /getlink source message %s", source_id)
                    failed_ids.append(source_id)
                if position % 10 == 0 or position == len(source_messages):
                    try:
                        await progress_message.edit_text(
                            f"⏳ Saving upload: **{position}/{len(source_messages)}** messages processed.\n"
                            f"Verified: **{len(archived_by_source_id)}** | Failed: **{len(failed_ids)}**"
                        )
                    except Exception as exc:
                        logger.debug("Could not update upload progress: %s", exc)

            if failed_ids:
                session["status"] = "recording"
                return await query.answer(
                    f"{len(failed_ids)} message(s) could not be saved. Please tap GENERATE LINK to retry.",
                    show_alert=True,
                )

            mids = ordered_archive_message_ids(archived_by_source_id)
            if not mids:
                session["status"] = "recording"
                return await query.answer("No files were successfully saved.", show_alert=True)

            try:
                if len(mids) == 1:
                    code = encode_message_id(mids[0])
                    try:
                        bot.state_store.database.record_link(code, "single", mids[0], bot.archive_channel_id)
                    except Exception:
                        logger.exception("Could not record single-message batch link metadata.")
                    url = f"https://t.me/{bot.username}?start={code}"
                else:
                    manifest_id = await save_batch_manifest(bot, bot.archive_channel_id, mids)
                    code = encode_batch_manifest_id(manifest_id)
                    try:
                        bot.state_store.database.record_link("batch_" + code, "batch_manifest", manifest_id, bot.archive_channel_id)
                    except Exception:
                        logger.exception("Could not record batch link metadata.")
                    url = f"https://t.me/{bot.username}?start=batch_{code}"
            except Exception:
                session["status"] = "recording"
                logger.exception("Could not create upload-session link")
                return await query.answer(
                    "Could not save the link manifest. Your queued messages are safe; tap GENERATE LINK to retry.",
                    show_alert=True,
                )

            session["message_ids"] = mids
            del USER_UPLOAD_SESSIONS[user_id]
            await bot.state_store.update_stats(total_links=1, total_files=len(mids))
            await _delete_private_source_messages(
                int(query.message.chat.id),
                [int(item.id) for item in source_messages],
                "getlink upload",
            )
            await query.answer("Ordered batch link generated successfully!")
            await query.message.edit_text(
                f"🎉 **Batch Generated Successfully!**\n\n"
                f"• Count: `{len(mids)}` messages\n"
                f"• Order: **Preserved**\n"
                f"• Shareable Link: {url}"
            )

    elif data == "gen_link_pause":
        session = USER_UPLOAD_SESSIONS.get(user_id)
        if session and session.get("status") == "processing":
            return await query.answer("The batch is being saved. Please wait for it to finish.", show_alert=True)
        if session:
            session["status"] = "paused"
            await query.answer("Upload session paused.")
            buttons = [
                [InlineKeyboardButton("▶️ RESUME", callback_data="gen_link_resume")],
                [InlineKeyboardButton("✅ GENERATE LINK", callback_data="gen_link_finish"),
                 InlineKeyboardButton("❌ CANCEL", callback_data="gen_link_cancel")]
            ]
            await query.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(buttons))

    elif data == "gen_link_resume":
        session = USER_UPLOAD_SESSIONS.get(user_id)
        if session and session.get("status") == "processing":
            return await query.answer("The batch is being saved. Please wait for it to finish.", show_alert=True)
        if session:
            session["status"] = "recording"
            await query.answer("Upload session resumed.")
            buttons = [
                [InlineKeyboardButton("✅ GENERATE LINK", callback_data="gen_link_finish")],
                [InlineKeyboardButton("⏸ PAUSE", callback_data="gen_link_pause"),
                 InlineKeyboardButton("❌ CANCEL", callback_data="gen_link_cancel")]
            ]
            await query.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(buttons))

    elif data == "gen_link_cancel":
        session = USER_UPLOAD_SESSIONS.get(user_id)
        if session and session.get("status") == "processing":
            return await query.answer("The batch is being saved. Please wait for it to finish.", show_alert=True)
        if session:
            del USER_UPLOAD_SESSIONS[user_id]
        await query.answer("Upload session cancelled.")
        await query.message.edit_text("❌ Upload session cancelled.")

    elif data == "adm_epicollect":
        ADMIN_PENDING_ACTIONS.pop(user_id, None)
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        await query.message.edit_text(
            _auto_collection_settings_text(),
            reply_markup=_auto_collection_settings_keyboard(),
        )

    elif data == "adm_epicollect_prev":
        current = _get_auto_collection_count()
        if current <= AUTO_COLLECTION_MIN:
            await query.answer("Minimum collection count is 1.", show_alert=True)
        else:
            await _save_auto_collection_count(current - 1)
            await query.answer(f"Collection count set to {current - 1}.")
        await query.message.edit_text(
            _auto_collection_settings_text(),
            reply_markup=_auto_collection_settings_keyboard(),
        )

    elif data == "adm_epicollect_next":
        current = _get_auto_collection_count()
        if current >= AUTO_COLLECTION_MAX:
            await query.answer("Maximum collection count is 10.", show_alert=True)
        else:
            await _save_auto_collection_count(current + 1)
            await query.answer(f"Collection count set to {current + 1}.")
        await query.message.edit_text(
            _auto_collection_settings_text(),
            reply_markup=_auto_collection_settings_keyboard(),
        )

    elif data == "adm_epicollect_refresh":
        await query.answer(f"Current count: {_get_auto_collection_count()} messages.")
        await query.message.edit_text(
            _auto_collection_settings_text(),
            reply_markup=_auto_collection_settings_keyboard(),
        )

    elif data == "adm_linkstats":
        ADMIN_PENDING_ACTIONS.pop(user_id, None)
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        await query.message.edit_text(
            _link_click_panel_text(), reply_markup=_link_click_panel_keyboard(),
            disable_web_page_preview=True,
        )

    elif data == "adm_linkstats_peak":
        await query.answer()
        await query.message.edit_text(
            _peak_click_panel_text(),
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🔄 Refresh", callback_data="adm_linkstats_peak")],
                [InlineKeyboardButton("🔙 Link Clicks", callback_data="adm_linkstats")],
            ]),
        )

    elif data.startswith("adm_lc_"):
        payload = data[len("adm_lc_"):]
        records = bot.state_store.database.get_link_click_users(payload, limit=50)
        unique_count = bot.state_store.database.get_link_click_count(payload)
        lines = [f"👥 **UNIQUE USERS FOR LINK**\n\nLink: `https://t.me/{bot.username}?start={payload}`\nUnique clicks: **{unique_count}**\n"]
        for index, item in enumerate(records, start=1):
            name = " ".join(part for part in [item.get("first_name", ""), item.get("last_name", "")] if part).strip() or "Name unavailable"
            username = f" (@{item['username']})" if item.get("username") else ""
            lines.append(f"{index}. {name}{username} · ID `{item.get('user_id')}`\n   {_format_click_time(item.get('first_clicked_at'))}")
        await query.answer()
        await query.message.edit_text(
            "\n\n".join(lines),
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Link Clicks", callback_data="adm_linkstats")]]),
            disable_web_page_preview=True,
        )

    elif data == "adm_autodel":
        ADMIN_PENDING_ACTIONS.pop(user_id, None)
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        await query.message.edit_text(_auto_delete_panel_text(), reply_markup=_auto_delete_panel_keyboard())

    elif data == "adm_autodel_toggle":
        settings = _auto_delete_settings()
        new_status = not settings["enabled"]
        await _set_auto_delete_setting("enabled", new_status)
        await query.answer("Delivery auto-delete enabled." if new_status else "Delivery auto-delete disabled.")
        await query.message.edit_text(_auto_delete_panel_text(), reply_markup=_auto_delete_panel_keyboard())

    elif data == "adm_autodel_timer":
        ADMIN_PENDING_ACTIONS[user_id] = "delivery_auto_delete_timer"
        ADMIN_PENDING_DATA.pop(user_id, None)
        current = _auto_delete_settings()["minutes"]
        await query.answer()
        await query.message.edit_text(
            "⏱️ **SET DELIVERY AUTO-DELETE TIMER**\n\n"
            f"Current timer: `{current} minutes`\n\n"
            "Send a duration such as `30m`, `90m`, `2h`, or `24h`.\n"
            "Minimum 30 minutes; maximum 24 hours.\n"
            "The timer starts after the complete delivery. Send /cancel to abort."
        )

    elif data == "adm_autodel_warning_toggle":
        settings = _auto_delete_settings()
        new_status = not settings["warning_enabled"]
        await _set_auto_delete_setting("warning_enabled", new_status)
        await query.answer("Auto-delete warning enabled." if new_status else "Auto-delete warning disabled.")
        await query.message.edit_text(
            _auto_delete_panel_text(), reply_markup=_auto_delete_panel_keyboard()
        )

    elif data == "adm_autodel_warning_message":
        ADMIN_PENDING_ACTIONS[user_id] = "delivery_auto_delete_warning_message"
        ADMIN_PENDING_DATA.pop(user_id, None)
        current_message = _auto_delete_settings()["warning_message"].replace("`", "'").replace("\n", " ")
        await query.answer()
        await query.message.edit_text(
            "✏️ **EDIT AUTO-DELETE WARNING MESSAGE**\n\n"
            f"Current message:\n`{current_message}`\n\n"
            "Send the new message. Include `{time}` exactly where the selected deletion timer should appear.\n"
            "Example: `⚠️ These files will be deleted in {time}.`\n\n"
            "Maximum 1000 characters. Send /cancel to keep the current message."
        )

    elif data == "adm_shortener":
        ADMIN_PENDING_ACTIONS.pop(user_id, None)
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        await query.message.edit_text(
            _url_shortener_panel_text(),
            reply_markup=_url_shortener_panel_keyboard(),
        )

    elif data == "adm_shortener_toggle":
        settings = _url_shortener_settings()
        new_status = not settings["enabled"]
        if new_status and (not settings.get("domain") or not settings.get("api_key")):
            return await query.answer(
                "Set the shortener domain and API key before enabling it.", show_alert=True
            )
        await _set_url_shortener_setting("enabled", new_status)
        await query.answer("URL shortener enabled." if new_status else "URL shortener disabled.")
        await query.message.edit_text(
            _url_shortener_panel_text(),
            reply_markup=_url_shortener_panel_keyboard(),
        )

    elif data == "adm_shortener_credentials":
        ADMIN_PENDING_ACTIONS[user_id] = "url_shortener_credentials"
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        await query.message.edit_text(
            "⚙️ **SET SHORTENER DOMAIN + API KEY**\n\n"
            "Send both values in one message in this format:\n"
            "`domain.com YOUR_API_KEY`\n\n"
            "You may also include `https://` before the domain. Do not include a path.\n"
            "Use /cancel to abort. The API key is stored in SQLite and is not added to the archive state message."
        )

    elif data == "adm_shortener_tutorial":
        ADMIN_PENDING_ACTIONS[user_id] = "url_shortener_tutorial"
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        current_tutorial = _url_shortener_settings().get("tutorial_link") or "Not configured"
        await query.message.edit_text(
            "📚 **SET SHORTENER TUTORIAL LINK**\n\n"
            f"Current link: `{current_tutorial}`\n\n"
            "Send a valid http:// or https:// tutorial URL. Send `/clear` to remove it, or /cancel to abort."
        )

    elif data == "adm_shortener_test":
        settings = _url_shortener_settings()
        if not settings.get("domain") or not settings.get("api_key"):
            return await query.answer("Configure the domain and API key first.", show_alert=True)
        await query.answer("Testing the shortener API...")
        await query.message.edit_text("🧪 **Testing URL shortener...**")
        try:
            test_link = await shorten_url(
                "https://example.com/aniflix-shortener-test",
                settings["domain"], settings["api_key"],
            )
            result_text = (
                "✅ **URL SHORTENER TEST PASSED**\n\n"
                f"Test result: `{test_link}`\n\n"
                "The provider returned a valid shortened URL."
            )
        except Exception as exc:
            logger.warning("Admin URL shortener test failed: %s", exc)
            result_text = f"❌ **URL SHORTENER TEST FAILED**\n\n`{str(exc)[:500]}`"
        await query.message.edit_text(
            result_text,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🔙 URL Shortener Settings", callback_data="adm_shortener")]
            ]),
        )

    elif data == "adm_shortener_add_bypass":
        ADMIN_PENDING_ACTIONS[user_id] = "url_shortener_add_bypass"
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        await query.message.edit_text(
            "➕ **ADD PREMIUM SHORTENER BYPASS**\n\n"
            "Send the user's numeric Telegram ID. This user will receive direct file links without the shortener.\n"
            "Use /cancel to abort."
        )

    elif data == "adm_shortener_remove_bypass":
        ADMIN_PENDING_ACTIONS[user_id] = "url_shortener_remove_bypass"
        ADMIN_PENDING_DATA.pop(user_id, None)
        current_ids = _url_shortener_settings().get("bypass_users", [])
        ids_text = ", ".join(str(item) for item in current_ids) if current_ids else "None"
        await query.answer()
        await query.message.edit_text(
            "➖ **REMOVE PREMIUM SHORTENER BYPASS**\n\n"
            f"Current bypass IDs: `{ids_text}`\n\n"
            "Send the numeric Telegram ID to remove, or /cancel to abort."
        )

    elif data == "adm_status":
        await query.answer()
        stats = bot.state_store.get_stats()
        text = (
            f"📊 **Current Statistics**\n\n"
            f"• Users: `{stats.get('total_users', 0)}`\n"
            f"• Links: `{stats.get('total_links', 0)}`\n"
            f"• Files: `{stats.get('total_files', 0)}`\n"
            f"• Views: `{stats.get('total_views', 0)}`"
        )
        try:
            await query.message.edit_text(
                text,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="adm_back")]])
            )
        except MessageNotModified:
            logger.debug("Admin status message was already up to date.")

    elif data == "adm_edit_welcome":
        ADMIN_PENDING_ACTIONS[user_id] = "welcome"
        await query.answer()
        await query.message.edit_text(
            "📝 Send welcome text, or send a photo with its caption. Use {user} to insert the user's first name. Send /cancel to abort.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="adm_back")]])
        )

    elif data == "adm_broadcast":
        await query.answer()
        await query.message.edit_text(
            "📬 Reply to the message you want to broadcast, then send `/broadcast` in that chat.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="adm_back")]])
        )

    elif data == "adm_back":
        ADMIN_PENDING_ACTIONS.pop(user_id, None)
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        stats = bot.state_store.get_stats()
        text = (
            "⚙️ **ANIFLIX Admin Dashboard**\n\n"
            f"👥 Total Users: `{stats.get('total_users', 0)}`\n"
            f"🔗 Generated Links: `{stats.get('total_links', 0)}`\n"
            f"📁 Stored Files: `{stats.get('total_files', 0)}`\n"
            f"👁️ Views/Retrievals: `{stats.get('total_views', 0)}`\n"
        )
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("📢 FSUB Settings", callback_data="adm_fsub"),
             InlineKeyboardButton("📊 Bot Status", callback_data="adm_status")],
            [InlineKeyboardButton("📝 Edit Welcome", callback_data="adm_edit_welcome"),
             InlineKeyboardButton("📬 Broadcast", callback_data="adm_broadcast")],
            [InlineKeyboardButton("📥 Epi Collecting", callback_data="adm_epicollect")],
            [InlineKeyboardButton("🔗 URL Shortener", callback_data="adm_shortener")],
        [InlineKeyboardButton("🗑️ Auto Delete", callback_data="adm_autodel")],
        [InlineKeyboardButton("📈 Link Clicks", callback_data="adm_linkstats"),
         InlineKeyboardButton("⏰ Peak Click Time", callback_data="adm_linkstats_peak")],
        [InlineKeyboardButton("✨ Extra Features / DB Channels", callback_data="adm_yato")]
        ])
        await query.message.edit_text(text, reply_markup=kb)

    elif data == "adm_fsub":
        ADMIN_PENDING_ACTIONS.pop(user_id, None)
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        # Render immediately. Refreshing every historical join-request user
        # serially here made the Admin button appear unresponsive on busy bots.
        # Current membership/request state is refreshed by normal FSUB checks
        # and Telegram join-request/member updates instead.
        channels = bot.state_store.get_fsub_channels()
        channel_lines = []
        for index, channel in enumerate(channels, start=1):
            channel_id = int(channel.get("id") or 0)
            counts = bot.state_store.get_fsub_counts(channel_id)
            is_request = bool(channel.get("join_request") or channel.get("type") == "join_request")
            if is_request:
                count_text = f"Requests: {counts['requests']} | Accepted: {counts['accepted']} | Pending: {counts['pending']}"
                method = "JOIN REQUEST"
            else:
                count_text = f"Verified joined: {counts['joined']}"
                method = "NORMAL JOIN"
            timer_minutes = int(channel.get("timer_minutes") or 0)
            timer_text = f" | Invite timer: {timer_minutes}m" if timer_minutes else " | Invite timer: ∞"
            channel_lines.append(
                f"{index}. **{channel.get('name', 'Channel')}** (`{channel.get('id') or channel.get('username')}`) — {method}{timer_text}\n   {count_text}"
            )
        ch_list = "\n\n".join(channel_lines) if channel_lines else "No force-subscription channels added yet."
        await query.message.edit_text(
            f"📢 **Force Subscribe Channels (No fixed limit)**:\n\n{ch_list}\n\n"
            "Counts include only unique users confirmed by Telegram updates or membership checks. "
            "Updates missed while the bot is not an admin cannot be reconstructed reliably.",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("➕ Add Channel", callback_data="adm_fsub_add"),
                 InlineKeyboardButton("➖ Remove Channel", callback_data="adm_fsub_remove")],
                [InlineKeyboardButton("✏️ Edit Channel Name", callback_data="adm_fsub_edit")],
                [InlineKeyboardButton("📝 Edit FSUB Message", callback_data="adm_fsub_message")],
                [InlineKeyboardButton("🧹 Clear Channel Counts", callback_data="adm_fsub_clear")],
                [InlineKeyboardButton("🔙 Back", callback_data="adm_back")],
            ])
        )

    elif data == "adm_fsub_edit":
        channels = bot.state_store.get_fsub_channels()
        if not channels:
            return await query.answer("No FSUB channels are configured.", show_alert=True)
        ADMIN_PENDING_ACTIONS[user_id] = "fsub_edit_select"
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        options = [
            f"{index}. {channel.get('name', 'Channel')} — {channel.get('id')}"
            for index, channel in enumerate(channels, start=1)
        ]
        await query.message.reply_text(
            "Send the number of the FSUB channel whose display name you want to edit:\n\n"
            + "\n".join(options) + "\n\nSend /cancel to abort."
        )

    elif data == "adm_fsub_clear":
        channels = bot.state_store.get_fsub_channels()
        if not channels:
            return await query.answer("No FSUB channels are configured.", show_alert=True)
        ADMIN_PENDING_ACTIONS[user_id] = "fsub_clear_counts"
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        options = []
        for index, channel in enumerate(channels, start=1):
            method = "JOIN REQUEST" if channel.get("join_request") or channel.get("type") == "join_request" else "NORMAL JOIN"
            options.append(f"{index}. {channel.get('name', 'Channel')} — {method}")
        await query.message.reply_text(
            "Send the number of the channel whose counts you want to clear:\n\n" + "\n".join(options) + "\n\nSend /cancel to abort."
        )

    elif data == "adm_fsub_clear_confirm":
        pending = ADMIN_PENDING_DATA.pop(user_id, {})
        channel_id = pending.get("fsub_clear_channel_id")
        if not channel_id:
            return await query.answer("Clear action expired. Try again.", show_alert=True)
        await bot.state_store.clear_fsub_counts(int(channel_id))
        await query.answer("Channel counts cleared.", show_alert=True)
        await query.message.edit_text(
            "✅ FSUB statistics cleared. Saved join-request access records were preserved.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 FSUB Settings", callback_data="adm_fsub")]])
        )

    elif data == "adm_fsub_clear_cancel":
        ADMIN_PENDING_DATA.pop(user_id, None)
        ADMIN_PENDING_ACTIONS.pop(user_id, None)
        await query.answer("Cancelled.")
        await query.message.edit_text(
            "❌ Count clearing cancelled.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 FSUB Settings", callback_data="adm_fsub")]])
        )

    elif data == "adm_fsub_add":
        ADMIN_PENDING_ACTIONS[user_id] = "fsub_add_forward"
        ADMIN_PENDING_DATA.pop(user_id, None)
        await query.answer()
        await query.message.edit_text(
            "➕ **ADD FORCE-SUB CHANNEL**\n\n"
            "1. Add me to your channel as an administrator.\n"
            "2. Give me **Invite Users via Link** permission.\n"
            "3. Forward any message from that channel here.\n\n"
            "I will verify my admin permission, then ask you to choose JOIN REQUEST or NORMAL JOIN.\n"
            "Use /cancel to abort.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="adm_fsub")]])
        )

    elif data in {"adm_fsub_method_request", "adm_fsub_method_normal"}:
        pending = ADMIN_PENDING_DATA.get(user_id)
        if ADMIN_PENDING_ACTIONS.get(user_id) != "fsub_choose_method" or not pending:
            return await query.answer("The channel setup expired. Start Add Channel again.", show_alert=True)
        join_request = data == "adm_fsub_method_request"
        channel_id = int(pending["id"])
        try:
            await _verify_bot_can_manage_invites(client, channel_id)
        except Exception as exc:
            return await query.answer(f"Could not verify invite permissions: {exc}", show_alert=True)
        pending["join_request"] = join_request
        ADMIN_PENDING_DATA[user_id] = pending
        ADMIN_PENDING_ACTIONS[user_id] = "fsub_invite_timer"
        await query.answer()
        return await query.message.edit_text(
            f"✅ Channel verified: **{pending.get('name') or 'Channel'}**\n"
            f"Method: **{'JOIN REQUEST' if join_request else 'NORMAL JOIN'}**\n\n"
            "Send invite-link lifetime in minutes. Send `0` for a permanent link. "
            "For example, `5` creates a fresh link valid for five minutes each time a user is shown the FSUB prompt.\n\n"
            "Use /cancel to keep the existing FSUB list unchanged."
        )

    elif data == "adm_fsub_remove":
        ADMIN_PENDING_DATA.pop(user_id, None)
        if not bot.state_store.get_fsub_channels():
            return await query.answer("No FSUB channels are configured.", show_alert=True)
        ADMIN_PENDING_ACTIONS[user_id] = "fsub_remove"
        await query.answer()
        await query.message.edit_text(
            "Send the 1-based number of the channel to remove, or /cancel to abort.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="adm_fsub")]])
        )

    elif data == "adm_fsub_message":
        ADMIN_PENDING_ACTIONS[user_id] = "fsub_message"
        await query.answer()
        await query.message.edit_text(
            "📝 Send the FSUB prompt as text, or send a photo with its caption. Send /cancel to abort.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="adm_fsub")]])
        )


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
