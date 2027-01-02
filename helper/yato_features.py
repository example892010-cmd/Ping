"""Additive FileStore-Yato feature integration for the ANIFLIX bot.

All persistence goes through MongoStore or the existing ANIFLIX state snapshot.
Handlers are registered onto the original bot; no second client or plugin tree is
created. Existing ANIFLIX commands and deep-link formats remain authoritative.
"""
from __future__ import annotations

import asyncio
import logging
import re
import shutil
import time
from datetime import datetime, timedelta, timezone
from typing import Callable

from pyrogram import filters
from pyrogram.handlers import MessageHandler, CallbackQueryHandler
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from pyrogram.errors import FloodWait
from helper.link_codec import encode_yato_message_reference

logger = logging.getLogger("ANIFLIX-YATO-FEATURES")

YATO_COMMANDS = [
    "ban", "unban", "addpremium", "delpremium", "premiumusers", "profile",
    "request", "pbroadcast", "stats", "usage", "db", "adddb", "add_db",
    "removedb", "rm_db", "dbchannels", "toggledb", "setprimarydb",
    "setbutton", "removebutton", "hidecaption", "protect", "disablebutton",
    "about", "setabout", "setreply", "setstartphoto", "setwelcomephoto",
    "setfsubphoto", "removestartphoto", "removewelcomephoto", "removefsubphoto",
    "genlink", "nbatch", "dbbatch",
]

_BOT_SELF_ID: int | None = None


async def _get_bot_user_id(client) -> int:
    global _BOT_SELF_ID
    if _BOT_SELF_ID is not None:
        return _BOT_SELF_ID
    me = getattr(client, "me", None)
    if me and getattr(me, "id", None):
        _BOT_SELF_ID = int(me.id)
        return _BOT_SELF_ID
    fetched = await client.get_me()
    _BOT_SELF_ID = int(fetched.id)
    return _BOT_SELF_ID


def _parse_duration(value: str) -> timedelta | None:
    """Parse durations such as 30d, 12h, 4w, 2m (months as 30 days)."""
    match = re.fullmatch(r"\s*(\d+)\s*([smhdwy])\s*", str(value or ""), re.I)
    if not match:
        return None
    amount = int(match.group(1))
    unit = match.group(2).lower()
    if amount <= 0:
        return None
    seconds = {
        "s": 1, "m": 60, "h": 3600, "d": 86400,
        "w": 604800, "y": 31536000,
    }[unit]
    return timedelta(seconds=amount * seconds)


def _command_user_id(message, args: list[str]) -> int | None:
    if args:
        try:
            value = int(args[0])
            return value if value > 0 else None
        except (TypeError, ValueError):
            return None
    reply = getattr(message, "reply_to_message", None)
    sender = getattr(reply, "from_user", None) if reply else None
    return int(sender.id) if sender and getattr(sender, "id", None) else None


def _db_registry(bot) -> dict[str, dict]:
    registry = getattr(bot, "db_channels", {}) or {}
    return {str(k): dict(v) for k, v in registry.items()}


async def _persist_db_registry_async(bot, registry: dict[str, dict]) -> None:
    await asyncio.to_thread(bot.state_store.database.set_db_channels, registry)
    bot.db_channels = registry


async def _source_reference(client, message, bot):
    """Resolve a forwarded channel post or t.me post URL to a registered DB channel."""
    registry = _db_registry(bot)
    allowed = {int(cid) for cid, item in registry.items() if item.get("is_active", True)}
    origin = getattr(message, "forward_from_chat", None)
    if origin is None:
        forward_origin = getattr(message, "forward_origin", None)
        origin = getattr(forward_origin, "chat", None) if forward_origin else None
    if origin is not None:
        channel_id = int(getattr(origin, "id", 0) or 0)
        forwarded_id = getattr(message, "forward_from_message_id", None)
        if not forwarded_id and getattr(message, "forward_origin", None):
            forwarded_id = getattr(message.forward_origin, "message_id", None)
        if channel_id in allowed and forwarded_id:
            return channel_id, int(forwarded_id)
    raw_text = (getattr(message, "text", None) or getattr(message, "caption", None) or "").strip()
    match = re.search(r"https?://(?:www\.)?(?:t\.me|telegram\.me)/(?:c/)?([^/\s]+)/([0-9]+)", raw_text)
    if not match:
        return 0, 0
    channel_token, message_id_text = match.groups()
    message_id = int(message_id_text)
    if channel_token.isdigit():
        candidate = int(f"-100{channel_token}")
        return (candidate, message_id) if candidate in allowed else (0, 0)
    try:
        chat = await client.get_chat("@" + channel_token)
    except Exception:
        return 0, 0
    channel_id = int(getattr(chat, "id", 0) or 0)
    return (channel_id, message_id) if channel_id in allowed else (0, 0)


async def _parse_archive_message_url(client, raw, bot):
    message_like = type("MessageLike", (), {
        "text": raw, "caption": None, "forward_from_chat": None,
        "forward_from_message_id": None, "forward_origin": None,
    })()
    return await _source_reference(client, message_like, bot)


async def _verify_archive_range(client, channel_id: int, message_ids: list[int]):
    if not 1 <= len(message_ids) <= 200:
        raise ValueError("A direct archive link must contain between 1 and 200 messages.")
    missing = []
    for offset in range(0, len(message_ids), 100):
        chunk = message_ids[offset:offset + 100]
        result = await client.get_messages(chat_id=channel_id, message_ids=chunk)
        if not isinstance(result, (list, tuple)):
            result = [result]
        found = {int(item.id) for item in result if item and not getattr(item, "empty", False)}
        missing.extend(item for item in chunk if item not in found)
    if missing:
        raise LookupError(f"Archive messages not found: {', '.join(str(item) for item in missing[:10])}")


async def _send_yato_link(client, reply_to, channel_id: int, message_ids: list[int], bot):
    await _verify_archive_range(client, channel_id, message_ids)
    payload = encode_yato_message_reference(channel_id, message_ids)
    url = f"https://t.me/{bot.username}?start={payload}"
    try:
        await asyncio.to_thread(
            bot.state_store.database.record_link, payload, "yato_legacy", message_ids[0], channel_id
        )
        await bot.state_store.update_stats(total_links=1)
    except Exception:
        logger.exception("Could not index direct Yato archive link %s", payload)
    markup = InlineKeyboardMarkup([[InlineKeyboardButton("🔁 Share URL", url=f"https://telegram.me/share/url?url={url}")]])
    await reply_to.reply_text(
        ("✅ **Archive Link Generated**\n\n" if len(message_ids) == 1 else f"✅ **Archive Batch Link Generated ({len(message_ids)} messages)**\n\n") + url,
        reply_markup=markup,
    )


async def _attach_archive_share_button(client, message, channel_id: int, bot):
    payload = encode_yato_message_reference(channel_id, [int(message.id)])
    url = f"https://t.me/{bot.username}?start={payload}"
    markup = InlineKeyboardMarkup([[InlineKeyboardButton("🔁 Share URL", url=f"https://telegram.me/share/url?url={url}")]])
    await message.edit_reply_markup(reply_markup=markup)
    try:
        await asyncio.to_thread(
            bot.state_store.database.record_link, payload, "yato_legacy", int(message.id), channel_id
        )
    except Exception:
        logger.exception("Could not index auto-generated archive post link.")


def register_yato_features(bot, *, is_admin: Callable, is_owner: Callable,
                           reply_configured_message: Callable,
                           admin_message_payload: Callable) -> None:
    pending_text: dict[int, str] = {}
    pending_photo: dict[int, str] = {}
    pending_db_add: set[int] = set()
    consumed_messages: set[tuple[int, int]] = set()
    bot.yato_pending_text = pending_text
    bot.yato_pending_photo = pending_photo
    bot.yato_pending_db_add = pending_db_add
    bot.yato_consumed_private_messages = consumed_messages

    def mark_consumed(message) -> None:
        chat = getattr(message, "chat", None)
        message_id = getattr(message, "id", None)
        chat_id = getattr(chat, "id", None)
        if message_id and chat_id:
            consumed_messages.add((int(chat_id), int(message_id)))
    bot.yato_link_sessions = getattr(bot, "yato_link_sessions", {})

    async def ban_user(client, message):
        if not is_admin(message.from_user.id):
            return
        args = (message.text or "").split()[1:]
        target = _command_user_id(message, args)
        if not target:
            return await message.reply_text("Usage: `/ban <user_id>` or reply to a user's message with `/ban`.")
        if target == bot.settings.owner_id:
            return await message.reply_text("The configured owner cannot be banned.")
        if is_admin(target) and not is_owner(message.from_user.id):
            return await message.reply_text("Only the owner can ban another administrator.")
        await asyncio.to_thread(bot.state_store.database.set_user_banned, target, True)
        await message.reply_text(f"✅ User `{target}` has been banned.")

    async def unban_user(client, message):
        if not is_admin(message.from_user.id):
            return
        args = (message.text or "").split()[1:]
        target = _command_user_id(message, args)
        if not target:
            return await message.reply_text("Usage: `/unban <user_id>` or reply to a user's message with `/unban`.")
        await asyncio.to_thread(bot.state_store.database.set_user_banned, target, False)
        await message.reply_text(f"✅ User `{target}` has been unbanned.")

    async def add_premium(client, message):
        if not is_admin(message.from_user.id):
            return await message.reply_text("Only an administrator can manage premium memberships.")
        args = (message.text or "").split()
        if len(args) not in (2, 3) or not args[1].isdigit() or int(args[1]) <= 0:
            return await message.reply_text("Usage: `/addpremium <user_id> [duration]`\nExample: `/addpremium 123456789 30d`\nOmit duration for permanent premium.")
        target = int(args[1])
        expiry = None
        duration_label = "permanently"
        if len(args) == 3:
            duration = _parse_duration(args[2])
            if not duration:
                return await message.reply_text("Invalid duration. Use formats such as `12h`, `30d`, `4w`, or `1y`.")
            expiry = datetime.now(timezone.utc) + duration
            duration_label = f"until `{expiry.strftime('%Y-%m-%d %H:%M UTC')}`"
        await asyncio.to_thread(bot.state_store.database.set_user_premium, target, expiry)
        await message.reply_text(f"✅ Premium activated for `{target}` {duration_label}.")
        try:
            await client.send_message(target, f"🎉 Your ANIFLIX premium membership is active {duration_label}.")
        except Exception:
            pass

    async def del_premium(client, message):
        if not is_admin(message.from_user.id):
            return await message.reply_text("Only an administrator can manage premium memberships.")
        args = (message.text or "").split()[1:]
        target = _command_user_id(message, args)
        if not target:
            return await message.reply_text("Usage: `/delpremium <user_id>`")
        await asyncio.to_thread(bot.state_store.database.remove_user_premium, target)
        await message.reply_text(f"✅ Premium membership removed for `{target}`.")
        try:
            await client.send_message(target, "Your ANIFLIX premium membership has ended.")
        except Exception:
            pass

    async def premium_users(client, message):
        if not is_admin(message.from_user.id):
            return
        ids = sorted(await asyncio.to_thread(bot.state_store.database.list_premium_users))
        if not ids:
            return await message.reply_text("No active premium users.")
        expiries = await asyncio.gather(*(
            asyncio.to_thread(bot.state_store.database.get_user_premium_expiry, uid)
            for uid in ids
        ))
        lines = []
        for uid, expiry in zip(ids, expiries):
            if expiry is None:
                status = "Permanent"
            else:
                if expiry.tzinfo is None:
                    expiry = expiry.replace(tzinfo=timezone.utc)
                status = f"Expires {expiry.strftime('%Y-%m-%d %H:%M UTC')}"
            lines.append(f"`{uid}` — {status}")
        for offset in range(0, len(lines), 35):
            await message.reply_text("💎 **Active Premium Users**\n\n" + "\n".join(lines[offset:offset + 35]))

    async def profile(client, message):
        uid = int(message.from_user.id)
        expiry, premium = await asyncio.gather(
            asyncio.to_thread(bot.state_store.database.get_user_premium_expiry, uid),
            asyncio.to_thread(bot.state_store.database.is_user_premium, uid),
        )
        if premium and expiry:
            if expiry.tzinfo is None:
                expiry = expiry.replace(tzinfo=timezone.utc)
            plan_line = f"Premium (expires {expiry.strftime('%Y-%m-%d %H:%M UTC')})"
        else:
            plan_line = "Premium (permanent)" if premium else "Free"
        stats = bot.state_store.get_stats()
        await message.reply_text(
            "👤 **Your Profile**\n\n"
            f"• User ID: `{uid}`\n• Plan: **{plan_line}**\n"
            f"• Link retrievals (bot-wide): `{stats.get('total_views', 0)}`\n"
            f"• Shortener bypass: **{'Yes' if premium or uid == bot.settings.owner_id else 'No'}**"
        )

    async def request_feature(client, message):
        uid = int(message.from_user.id)
        if is_admin(uid):
            return await message.reply_text("This request command is intended for users.")
        if not await asyncio.to_thread(bot.state_store.database.is_user_premium, uid):
            return await message.reply_text("❌ This feature is available to premium users only.")
        args = (message.text or "").split(maxsplit=1)
        if len(args) < 2 or not args[1].strip():
            return await message.reply_text("Send your request like this: `/request Your request here`.")
        user = message.from_user
        mention = getattr(user, "mention", None) or str(uid)
        await client.send_message(
            bot.settings.owner_id,
            f"📩 **New Premium Request**\n\nFrom: {mention}\nUser ID: `{uid}`\nRequest: {args[1].strip()[:3000]}",
        )
        await message.reply_text("✅ Your request has been sent to the owner for review.")

    async def premium_broadcast(client, message):
        if not is_admin(message.from_user.id):
            return
        if not message.reply_to_message:
            return await message.reply_text("Reply to a message with `/pbroadcast` to send and pin it to active premium users.")
        users = sorted(await asyncio.to_thread(bot.state_store.database.list_premium_users))
        status = await message.reply_text(f"📣 Sending to {len(users)} active premium users...")
        sent = failed = 0
        for uid in users:
            try:
                copied = await message.reply_to_message.copy(chat_id=uid)
                await client.pin_chat_message(uid, copied.id, both_sides=True)
                sent += 1
            except FloodWait as wait:
                await asyncio.sleep(max(1, int(getattr(wait, "value", 1) or 1)))
                try:
                    copied = await message.reply_to_message.copy(chat_id=uid)
                    await client.pin_chat_message(uid, copied.id, both_sides=True)
                    sent += 1
                except Exception:
                    failed += 1
            except Exception:
                failed += 1
            await asyncio.sleep(0.04)
        await status.edit_text(f"✅ **Premium Broadcast Finished**\n\nSent: `{sent}`\nFailed: `{failed}`")

    async def stats(client, message):
        if not is_admin(message.from_user.id):
            return
        data = bot.state_store.get_stats()
        users = len(set(int(x) for x in bot.state_store.get("users", [])))
        premium = len(await asyncio.to_thread(bot.state_store.database.list_premium_users))
        uptime_seconds = max(0, int(time.time() - getattr(bot, "started_at", time.time())))
        days, remainder = divmod(uptime_seconds, 86400)
        hours, remainder = divmod(remainder, 3600)
        minutes, _ = divmod(remainder, 60)
        uptime = f"{days}d {hours}h {minutes}m"
        total, used, free = await asyncio.to_thread(shutil.disk_usage, "/")
        disk_pct = (used / total * 100) if total else 0
        system_lines = [f"Disk: `{used / (1024**3):.2f} / {total / (1024**3):.2f} GB ({disk_pct:.1f}%)`"]
        try:
            import psutil

            def _read_psutil():
                ram = psutil.virtual_memory()
                swap = psutil.swap_memory()
                process = psutil.Process()
                cpu_pct = psutil.cpu_percent(interval=0.1)
                process_cpu = process.cpu_percent(interval=None)
                rss_mb = process.memory_info().rss / (1024**2)
                return ram, swap, cpu_pct, process_cpu, rss_mb

            ram, swap, cpu_pct, process_cpu, rss_mb = await asyncio.to_thread(_read_psutil)
            system_lines.extend([
                f"RAM: `{ram.used / (1024**3):.2f} / {ram.total / (1024**3):.2f} GB ({ram.percent:.1f}%)`",
                f"Swap: `{swap.used / (1024**3):.2f} / {swap.total / (1024**3):.2f} GB ({swap.percent:.1f}%)`",
                f"CPU: `{cpu_pct:.1f}%` (bot process `{process_cpu:.1f}%`)",
                f"Bot memory: `{rss_mb:.1f} MB`",
            ])
        except Exception as exc:
            system_lines.append(f"RAM/CPU details unavailable: `{str(exc)[:120]}`")
        await message.reply_text(
            "📊 **ANIFLIX System Usage**\n\n"
            f"Uptime: `{uptime}`\nUsers: `{users}`\nPremium users: `{premium}`\n"
            f"Links: `{data.get('total_links', 0)}`\nFiles: `{data.get('total_files', 0)}`\n"
            f"Retrievals: `{data.get('total_views', 0)}`\n\n"
            "**Server resources**\n" + "\n".join(system_lines)
        )

    async def db_command(client, message):
        if not is_admin(message.from_user.id):
            return
        registry = _db_registry(bot)
        lines = []
        for cid, info in sorted(registry.items(), key=lambda item: int(item[0])):
            tags = []
            if info.get("is_primary"):
                tags.append("PRIMARY")
            tags.append("ACTIVE" if info.get("is_active", True) else "INACTIVE")
            lines.append(f"• {info.get('name', 'Archive')} — `{cid}` ({' / '.join(tags)})")
        text = "\n".join(lines) if lines else "No archive channels registered."
        await message.reply_text(
            "🗄️ **Archive Channels**\n\n" + text +
            "\n\nCommands:\n`/adddb <channel_id>`\n`/removedb <channel_id>`\n`/setprimarydb <channel_id>`\n\n"
            "The original DB_CHANNEL remains registered as the legacy-link fallback.",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("➕ Add Channel", callback_data="adm_yato_db_add")],
                [InlineKeyboardButton("➖ Remove Channel", callback_data="adm_yato_db_remove")],
                [InlineKeyboardButton("⭐ Set Primary", callback_data="adm_yato_db_primary")],
                [InlineKeyboardButton("🔄 Toggle Status", callback_data="adm_yato_db_toggle_status")],
                [InlineKeyboardButton("ℹ️ View Details", callback_data="adm_yato_db_details")],
                [InlineKeyboardButton("🔙 Extra Features", callback_data="adm_yato")],
            ])
        )

    async def add_db(client, message):
        if not is_admin(message.from_user.id):
            return
        args = (message.text or "").split()
        if len(args) != 2:
            return await message.reply_text("Usage: `/adddb -1001234567890`")
        try:
            channel_id = int(args[1])
        except ValueError:
            return await message.reply_text("Channel ID must be a number.")
        if channel_id >= 0 or not str(channel_id).startswith("-100"):
            return await message.reply_text("Use a channel ID beginning with `-100`.")
        registry = _db_registry(bot)
        if str(channel_id) in registry:
            return await message.reply_text("That archive channel is already registered.")
        try:
            self_id = await _get_bot_user_id(client)
            chat, member = await asyncio.gather(
                client.get_chat(channel_id),
                client.get_chat_member(channel_id, self_id),
            )
            status = str(getattr(member, "status", "")).lower()
            if "administrator" not in status and "owner" not in status and "creator" not in status:
                return await message.reply_text("Promote the bot to administrator in that channel first.")
        except Exception as exc:
            return await message.reply_text(f"Cannot access the channel. Check the ID and bot permissions.\n`{exc}`")
        registry[str(channel_id)] = {
            "name": getattr(chat, "title", None) or "Archive",
            "is_primary": False,
            "is_active": True,
            "added_by": int(message.from_user.id),
        }
        await _persist_db_registry_async(bot, registry)
        await message.reply_text(f"✅ Added archive channel **{chat.title or channel_id}** (`{channel_id}`). It is secondary; existing links are unchanged.")

    async def remove_db(client, message):
        if not is_admin(message.from_user.id):
            return
        args = (message.text or "").split()
        if len(args) != 2:
            return await message.reply_text("Usage: `/removedb <channel_id>`")
        try:
            channel_id = int(args[1])
        except ValueError:
            return await message.reply_text("Channel ID must be a number.")
        base = int(bot.settings.archive_channel_id)
        if channel_id == base:
            return await message.reply_text("The original DB_CHANNEL cannot be removed; old unindexed links use it as their fallback.")
        registry = _db_registry(bot)
        info = registry.get(str(channel_id))
        if not info:
            return await message.reply_text("That archive channel is not registered.")
        was_primary = bool(info.get("is_primary")) or bot.primary_db_channel == channel_id
        info["is_active"] = False
        info["is_primary"] = False
        info["removed_from_rotation"] = True
        if was_primary:
            registry.setdefault(str(base), {
                "name": "Primary Archive (original)", "is_active": True,
                "added_by": bot.settings.owner_id,
            })
            registry[str(base)]["is_active"] = True
            for cid, item in registry.items():
                item["is_primary"] = int(cid) == base
            bot.primary_db_channel = base
            bot.archive_channel_id = base
            bot.file_storage.archive_channel_id = base
        await _persist_db_registry_async(bot, registry)
        await message.reply_text(
            f"✅ Channel `{channel_id}` was removed from future storage selection. "
            "Its registry ID is retained (inactive) so old Yato links can still resolve. "
            "No Telegram messages or link records were deleted."
        )

    async def toggle_db(client, message):
        if not is_admin(message.from_user.id):
            return
        args = (message.text or "").split()
        if len(args) != 3 or args[2].lower() not in {"on", "off", "active", "inactive"}:
            return await message.reply_text("Usage: `/toggledb <channel_id> on|off`\nThe original DB_CHANNEL cannot be disabled.")
        try:
            channel_id = int(args[1])
        except ValueError:
            return await message.reply_text("Channel ID must be a number.")
        base = int(bot.settings.archive_channel_id)
        if channel_id == base and args[2].lower() in {"off", "inactive"}:
            return await message.reply_text("The original DB_CHANNEL cannot be disabled because old ANIFLIX links may need it.")
        registry = _db_registry(bot)
        info = registry.get(str(channel_id))
        if not info:
            return await message.reply_text("Register this archive channel first with `/adddb`.")
        active = args[2].lower() in {"on", "active"}
        if not active and info.get("is_primary"):
            return await message.reply_text("Select another primary archive with `/setprimarydb` before disabling this one.")
        if active:
            try:
                self_id = await _get_bot_user_id(client)
                _, member = await asyncio.gather(
                    client.get_chat(channel_id),
                    client.get_chat_member(channel_id, self_id),
                )
                status = str(getattr(member, "status", "")).lower()
                if not any(token in status for token in ("administrator", "owner", "creator")):
                    return await message.reply_text("Promote the bot to administrator in this channel first.")
            except Exception as exc:
                return await message.reply_text(f"Cannot activate this channel: `{exc}`")
        info["is_active"] = active
        await _persist_db_registry_async(bot, registry)
        await message.reply_text(f"✅ Archive channel `{channel_id}` is now **{'ACTIVE' if active else 'INACTIVE'}**. Existing links remain mapped to their original channel.")

    async def set_primary_db(client, message):
        if not is_admin(message.from_user.id):
            return
        args = (message.text or "").split()
        if len(args) != 2:
            return await message.reply_text("Usage: `/setprimarydb <channel_id>`")
        try:
            channel_id = int(args[1])
        except ValueError:
            return await message.reply_text("Channel ID must be a number.")
        registry = _db_registry(bot)
        info = registry.get(str(channel_id))
        if not info:
            return await message.reply_text("Register this channel first with `/adddb`.")
        if not info.get("is_active", True):
            return await message.reply_text("That archive channel is marked inactive.")
        for cid, data in registry.items():
            data["is_primary"] = int(cid) == channel_id
        bot.primary_db_channel = channel_id
        bot.archive_channel_id = channel_id
        bot.file_storage.archive_channel_id = channel_id
        await _persist_db_registry_async(bot, registry)
        await message.reply_text(f"✅ New files will be stored in **{info.get('name', 'Archive')}** (`{channel_id}`). Old links continue to use their recorded channel.")

    async def set_button(client, message):
        if not is_admin(message.from_user.id):
            return
        raw = (message.text or "").split(maxsplit=1)
        if len(raw) < 2 or "|" not in raw[1]:
            return await message.reply_text("Usage: `/setbutton Button text | https://example.com`\nThis button is added to delivered files; it does not change archive records.")
        label, url = [part.strip() for part in raw[1].split("|", 1)]
        if not label or len(label) > 64 or not url.startswith(("https://", "http://", "tg://")):
            return await message.reply_text("Button text must be 1–64 characters and URL must start with https://, http:// or tg://.")
        db = bot.state_store.database
        await asyncio.gather(
            asyncio.to_thread(db.set_app_setting, "delivery", "button_label", label),
            asyncio.to_thread(db.set_app_setting, "delivery", "button_url", url),
            asyncio.to_thread(db.set_app_setting, "delivery", "button_enabled", True),
        )
        await message.reply_text("✅ Custom content button saved and enabled.")

    async def remove_button(client, message):
        if not is_admin(message.from_user.id):
            return
        db = bot.state_store.database
        await asyncio.to_thread(db.set_app_setting, "delivery", "button_enabled", False)
        await message.reply_text("✅ Custom content button disabled. Saved label and URL were retained.")

    async def hide_caption(client, message):
        if not is_admin(message.from_user.id):
            return
        args = (message.text or "").split()
        if len(args) != 2 or args[1].lower() not in {"on", "off"}:
            current = await asyncio.to_thread(bot.state_store.database.get_app_setting, "delivery", "hide_caption", False)
            return await message.reply_text(f"Hide captions is currently **{'ON' if current else 'OFF'}**. Use `/hidecaption on` or `/hidecaption off`.")
        value = args[1].lower() == "on"
        await asyncio.to_thread(bot.state_store.database.set_app_setting, "delivery", "hide_caption", value)
        await message.reply_text(f"✅ Hide captions: **{'ON' if value else 'OFF'}**.")

    async def protect_content(client, message):
        if not is_admin(message.from_user.id):
            return
        args = (message.text or "").split()
        if len(args) != 2 or args[1].lower() not in {"on", "off"}:
            current = await asyncio.to_thread(bot.state_store.database.get_app_setting, "delivery", "protect_content", False)
            return await message.reply_text(f"Protect content is currently **{'ON' if current else 'OFF'}**. Use `/protect on` or `/protect off`.")
        value = args[1].lower() == "on"
        await asyncio.to_thread(bot.state_store.database.set_app_setting, "delivery", "protect_content", value)
        await message.reply_text(f"✅ Protect content: **{'ON' if value else 'OFF'}**.")

    async def disable_button(client, message):
        if not is_admin(message.from_user.id):
            return
        args = (message.text or "").split()
        db = bot.state_store.database
        current = bool(await asyncio.to_thread(db.get_app_setting, "delivery", "disable_archive_buttons", True))
        if len(args) != 2 or args[1].lower() not in {"on", "off"}:
            return await message.reply_text(
                f"Archive share buttons are currently **{'DISABLED' if current else 'ENABLED'}**.\n"
                "Use `/disablebutton on` to hide or `/disablebutton off` to show buttons on new archive posts."
            )
        disabled = args[1].lower() == "on"
        await asyncio.to_thread(db.set_app_setting, "delivery", "disable_archive_buttons", disabled)
        await message.reply_text(f"✅ Archive share buttons are now **{'DISABLED' if disabled else 'ENABLED'}** for new posts. Existing archive content is not changed.")

    async def about(client, message):
        content = bot.state_store.get("about_message")
        await reply_configured_message(message, content, default_text=(
            f"**{bot.settings.bot_display_name}**\n\n"
            "ANIFLIX file storage and retrieval bot.\n"
            f"Owner: `{bot.settings.owner_id}`"
        ))

    async def set_text_message(client, message):
        if not is_admin(message.from_user.id):
            return
        command = (message.text or "").split(maxsplit=1)[0].split("@", 1)[0].lower()
        if command not in {"/setabout", "/setreply"}:
            return
        key = "about_message" if command == "/setabout" else "reply_message"
        value = (message.text or "").split(maxsplit=1)
        if len(value) > 1 and value[1].strip():
            await bot.state_store.set(key, value[1].strip())
            return await message.reply_text(f"✅ {key.replace('_', ' ').title()} updated.")
        pending_text[int(message.from_user.id)] = key
        await message.reply_text(f"Send the new {key.replace('_', ' ')} as text or a photo with caption. Send /cancel to abort.")

    async def pending_text_handler(client, message):
        if not pending_text and not pending_photo and not pending_db_add:
            return
        if not getattr(message, "from_user", None):
            return
        uid = int(message.from_user.id)
        if uid not in pending_text and uid not in pending_photo and uid not in pending_db_add:
            return
        if not is_admin(uid):
            pending_text.pop(uid, None)
            pending_photo.pop(uid, None)
            pending_db_add.discard(uid)
            return
        raw_text = (message.text or "").strip()
        first_token = raw_text.split(maxsplit=1)[0] if raw_text else ""
        if first_token.split("@", 1)[0].lower() == "/cancel":
            had_pending = bool(pending_text.pop(uid, None) or pending_photo.pop(uid, None) or uid in pending_db_add)
            pending_db_add.discard(uid)
            if had_pending:
                mark_consumed(message)
                return await message.reply_text("❌ Pending update cancelled.")
        if uid in pending_db_add:
            mark_consumed(message)
            if not raw_text.lstrip("-").isdigit():
                return await message.reply_text("Send a numeric channel ID beginning with `-100`, or /cancel.")
            channel_id = int(raw_text)
            if channel_id >= 0 or not str(channel_id).startswith("-100"):
                return await message.reply_text("Use a channel ID beginning with `-100`, or /cancel.")
            registry = _db_registry(bot)
            if str(channel_id) in registry:
                pending_db_add.discard(uid)
                return await message.reply_text("That archive channel is already registered.")
            try:
                self_id = await _get_bot_user_id(client)
                chat, member = await asyncio.gather(
                    client.get_chat(channel_id),
                    client.get_chat_member(channel_id, self_id),
                )
                status = str(getattr(member, "status", "")).lower()
                if not any(token in status for token in ("administrator", "owner", "creator")):
                    return await message.reply_text("Promote the bot to administrator in that channel first.")
            except Exception as exc:
                return await message.reply_text(f"Cannot access this channel. Check ID and permissions: `{str(exc)[:250]}`")
            registry[str(channel_id)] = {
                "name": getattr(chat, "title", None) or "Archive",
                "is_primary": False, "is_active": True, "added_by": uid,
            }
            await _persist_db_registry_async(bot, registry)
            pending_db_add.discard(uid)
            return await message.reply_text(
                f"✅ Added **{getattr(chat, 'title', None) or 'Archive'}** (`{channel_id}`) as a secondary archive. Existing links and messages are unchanged."
            )
        photo_key = pending_photo.get(uid)
        if photo_key:
            mark_consumed(message)
            payload = admin_message_payload(message)
            existing = bot.state_store.get(photo_key)
            existing_caption = existing.get("caption", "") if isinstance(existing, dict) else (existing or "")
            if isinstance(payload, str):
                if not payload.startswith(("https://", "http://")):
                    return await message.reply_text("Send an image URL beginning with https:// or http://, or upload a photo.")
                payload = {"type": "photo_url", "url": payload, "caption": existing_caption}
            if not isinstance(payload, dict) or (payload.get("type") != "photo" and not payload.get("url")):
                return await message.reply_text("Send a photo or a valid http(s) image URL.")
            if payload.get("type") == "photo" and not payload.get("caption"):
                payload["caption"] = existing_caption
            await bot.state_store.set(photo_key, payload)
            pending_photo.pop(uid, None)
            return await message.reply_text(f"✅ {photo_key.replace('_', ' ').title()} photo updated.")
        key = pending_text.get(uid)
        if not key:
            return
        mark_consumed(message)
        payload = admin_message_payload(message)
        if not payload:
            return await message.reply_text("Send text or a photo with caption.")
        await bot.state_store.set(key, payload)
        pending_text.pop(uid, None)
        await message.reply_text(f"✅ {key.replace('_', ' ').title()} updated.")

    async def set_photo_command(client, message):
        if not is_admin(message.from_user.id):
            return
        command = (message.text or "").split(maxsplit=1)[0].split("@", 1)[0].lower()
        key = "welcome_message" if command in {"/setstartphoto", "/setwelcomephoto"} else "fsub_message"
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) > 1 and parts[1].strip().startswith(("https://", "http://")):
            url = parts[1].strip()
            current = bot.state_store.get(key)
            caption = current.get("caption", "") if isinstance(current, dict) else (current or "")
            await bot.state_store.set(key, {"type": "photo_url", "url": url, "caption": caption})
            return await message.reply_text("✅ Photo URL saved. Existing text/photo caption has been retained where available.")
        pending_photo[int(message.from_user.id)] = key
        await message.reply_text("Send an image URL beginning with http(s), or upload a photo. Send /cancel to abort.")

    async def remove_photo_command(client, message):
        if not is_admin(message.from_user.id):
            return
        command = (message.text or "").split(maxsplit=1)[0].split("@", 1)[0].lower()
        key = "welcome_message" if command in {"/removestartphoto", "/removewelcomephoto"} else "fsub_message"
        current = bot.state_store.get(key)
        if isinstance(current, dict) and current.get("type") in {"photo", "photo_url"}:
            await bot.state_store.set(key, str(current.get("caption") or ""))
        await message.reply_text("✅ Photo removed. Saved message text/caption (if any) was retained.")

    async def genlink_command(client, message):
        if not is_admin(message.from_user.id):
            return
        args = (message.text or "").split()
        if message.reply_to_message:
            channel_id, source_id = await _source_reference(client, message.reply_to_message, bot)
            if not source_id:
                return await message.reply_text("Reply to a forwarded post from a registered archive channel, or send a private link with `/genlink`.")
            return await _send_yato_link(client, message, channel_id, [source_id], bot)
        if len(args) > 1:
            channel_id, source_id = await _parse_archive_message_url(client, args[1], bot)
            if source_id:
                return await _send_yato_link(client, message, channel_id, [source_id], bot)
        bot.yato_link_sessions[int(message.from_user.id)] = {"mode": "single"}
        channels = ", ".join(f"`{cid}`" for cid, info in _db_registry(bot).items() if info.get("is_active", True))
        await message.reply_text(
            "Send/forward one post from a registered archive channel, or send its Telegram message link.\n"
            f"Registered active channels: {channels or 'none'}\nUse /cancel to stop."
        )

    async def nbatch_command(client, message):
        if not is_admin(message.from_user.id):
            return
        args = (message.text or "").split()
        if len(args) != 2 or not args[1].isdigit() or not 1 <= int(args[1]) <= 200:
            return await message.reply_text("Usage: `/nbatch <count>` (1–200). Then send/forward the first post from a registered archive channel, or send its Telegram link.")
        bot.yato_link_sessions[int(message.from_user.id)] = {"mode": "count", "count": int(args[1])}
        await message.reply_text("Send/forward the first post from a registered archive channel, or send its Telegram message link. The bot verifies the full consecutive range before creating the link. Use /cancel to stop.")

    async def dbbatch_command(client, message):
        if not is_admin(message.from_user.id):
            return
        bot.yato_link_sessions[int(message.from_user.id)] = {"mode": "range_first"}
        await message.reply_text("Send/forward the first and then the last post from the same registered archive channel, or send the corresponding Telegram links. Use /cancel to stop.")

    async def cancel_yato_command(client, message):
        """Cancel only a Yato interactive flow; leave ANIFLIX /cancel untouched otherwise."""
        user = getattr(message, "from_user", None)
        if not user:
            return
        uid = int(user.id)
        had_link = uid in getattr(bot, "yato_link_sessions", {})
        had_text = uid in pending_text
        had_photo = uid in pending_photo
        had_db_add = uid in pending_db_add
        if not any((had_link, had_text, had_photo, had_db_add)):
            return
        getattr(bot, "yato_link_sessions", {}).pop(uid, None)
        pending_text.pop(uid, None)
        pending_photo.pop(uid, None)
        pending_db_add.discard(uid)
        mark_consumed(message)
        await message.reply_text("❌ Pending Yato operation cancelled.")

    async def link_session_message(client, message):
        if not getattr(bot, "yato_link_sessions", None):
            return
        uid = int(message.from_user.id) if getattr(message, "from_user", None) else 0
        session = bot.yato_link_sessions.get(uid)
        if not session:
            return
        mark_consumed(message)
        if (message.text or "").strip().split(maxsplit=1)[0:1] == ["/cancel"]:
            bot.yato_link_sessions.pop(uid, None)
            return await message.reply_text("❌ Link generation cancelled.")
        if not is_admin(uid):
            bot.yato_link_sessions.pop(uid, None)
            return
        channel_id, message_id = await _source_reference(client, message, bot)
        if not message_id:
            return await message.reply_text("I could not identify a post from a registered archive channel. Try forwarding it or send its t.me message link.")
        mode = session.get("mode")
        if mode == "single":
            bot.yato_link_sessions.pop(uid, None)
            return await _send_yato_link(client, message, channel_id, [message_id], bot)
        if mode == "count":
            ids = list(range(message_id, message_id + int(session["count"])))
            try:
                await _verify_archive_range(client, channel_id, ids)
                bot.yato_link_sessions.pop(uid, None)
                return await _send_yato_link(client, message, channel_id, ids, bot)
            except Exception as exc:
                return await message.reply_text(f"❌ Could not verify the requested batch: `{str(exc)[:300]}`. Send another first post or /cancel.")
        if mode == "range_first":
            session.update({"mode": "range_last", "channel_id": channel_id, "first_id": message_id})
            return await message.reply_text("First post identified. Now send/forward the last post from the same archive channel or send its link.")
        if mode == "range_last":
            if int(session["channel_id"]) != int(channel_id):
                return await message.reply_text("The last post must come from the same archive channel as the first post.")
            first, last = sorted((int(session["first_id"]), int(message_id)))
            if last - first + 1 > 200:
                return await message.reply_text("The range is longer than 200 messages. Start `/dbbatch` again with a smaller range.")
            ids = list(range(first, last + 1))
            try:
                await _verify_archive_range(client, channel_id, ids)
                bot.yato_link_sessions.pop(uid, None)
                return await _send_yato_link(client, message, channel_id, ids, bot)
            except Exception as exc:
                return await message.reply_text(f"❌ Could not verify this archive range: `{str(exc)[:300]}`. Send the last post again or /cancel.")

    async def yato_callback(client, query):
        if query.from_user.id not in bot.settings.admins and query.from_user.id not in bot.state_store.get_admins():
            return await query.answer("Unauthorized.", show_alert=True)
        data = query.data
        db = bot.state_store.database
        if data == "adm_yato":
            settings = await asyncio.to_thread(db.get_app_settings, "delivery")
            btn_on = bool(settings.get("button_enabled", False))
            cap_on = bool(settings.get("hide_caption", False))
            protect_on = bool(settings.get("protect_content", False))
            reg = _db_registry(bot)
            lines = [f"{v.get('name', 'Archive')} — `{k}` {'(PRIMARY)' if v.get('is_primary') else ''}" for k, v in reg.items()]
            text = (
                "✨ **FileStore-Yato Extra Features**\n\n"
                f"• Custom content button: **{'ON' if btn_on else 'OFF'}**\n"
                f"• Hide captions: **{'ON' if cap_on else 'OFF'}**\n"
                f"• Protect content: **{'ON' if protect_on else 'OFF'}**\n"
                f"• Archive share buttons: **{'DISABLED' if settings.get('disable_archive_buttons', True) else 'ENABLED'}**\n\n"
                "**Archive channels**\n" + ("\n".join(lines) if lines else "None") +
                "\n\nUse `/db` to manage channels, `/setbutton label | URL` to configure the button, "
                "`/hidecaption on|off`, and `/protect on|off`.\n"
                "User access commands: `/ban`, `/unban`, `/addpremium`, `/delpremium`, `/premiumusers`, `/profile`, `/request`, `/pbroadcast`."
            )
            markup = InlineKeyboardMarkup([
                [InlineKeyboardButton("Toggle Content Button", callback_data="adm_yato_toggle_button")],
                [InlineKeyboardButton("Toggle Hide Captions", callback_data="adm_yato_toggle_caption")],
                [InlineKeyboardButton("Toggle Protect Content", callback_data="adm_yato_toggle_protect")],
                [InlineKeyboardButton("Toggle Archive Share Buttons", callback_data="adm_yato_toggle_archive_buttons")],
                [InlineKeyboardButton("🗄️ Manage Archive Channels", callback_data="adm_yato_db_help")],
                [InlineKeyboardButton("🖼️ Start / FSUB Photos", callback_data="adm_yato_photos")],
                [InlineKeyboardButton("🔙 Admin Panel", callback_data="adm_back")],
            ])
            await query.answer()
            return await query.message.edit_text(text, reply_markup=markup)
        if data == "adm_yato_db_help":
            registry = _db_registry(bot)
            lines = [f"• {info.get('name', 'Archive')} — `{cid}` | {'PRIMARY' if info.get('is_primary') else 'SECONDARY'} | {'ACTIVE' if info.get('is_active', True) else 'INACTIVE'}" for cid, info in sorted(registry.items(), key=lambda item: int(item[0]))]
            await query.answer()
            return await query.message.edit_text(
                "🗄️ **Archive Channel Management**\n\n" + ("\n".join(lines) if lines else "No archive channels registered.") +
                "\n\nThe original DB_CHANNEL is protected as the legacy fallback. Removing a secondary channel never deletes its archived messages or link records.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("➕ Add Channel", callback_data="adm_yato_db_add")],
                    [InlineKeyboardButton("➖ Remove Channel", callback_data="adm_yato_db_remove")],
                    [InlineKeyboardButton("⭐ Set Primary", callback_data="adm_yato_db_primary")],
                    [InlineKeyboardButton("🔄 Toggle Status", callback_data="adm_yato_db_toggle_status")],
                    [InlineKeyboardButton("ℹ️ View Details", callback_data="adm_yato_db_details")],
                    [InlineKeyboardButton("🔙 Extra Features", callback_data="adm_yato")],
                ])
            )
        if data == "adm_yato_db_add":
            pending_db_add.add(int(query.from_user.id))
            await query.answer()
            return await query.message.reply_text("Send the new archive channel ID beginning with `-100`. The bot must already be an administrator there. Send /cancel to abort.")
        if data == "adm_yato_db_details":
            registry = _db_registry(bot)
            lines = []
            for cid, info in sorted(registry.items(), key=lambda item: int(item[0])):
                lines.append(
                    f"**{info.get('name', 'Archive')}**\nID: `{cid}`\n"
                    f"Primary: `{'yes' if info.get('is_primary') else 'no'}` | "
                    f"Active: `{'yes' if info.get('is_active', True) else 'no'}`\n"
                    f"Added by: `{info.get('added_by', 'unknown')}`"
                )
            await query.answer()
            return await query.message.edit_text(
                "ℹ️ **Archive Channel Details**\n\n" + ("\n\n".join(lines) if lines else "No channels configured."),
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="adm_yato_db_help")]])
            )
        if data in {"adm_yato_db_remove", "adm_yato_db_primary", "adm_yato_db_toggle_status"}:
            registry = _db_registry(bot)
            base = int(bot.settings.archive_channel_id)
            if data == "adm_yato_db_remove":
                options = [(cid, info) for cid, info in registry.items() if int(cid) != base and info.get("is_active", True)]
                label = "Remove"
                prefix = "adm_yato_db_remove_"
            elif data == "adm_yato_db_primary":
                options = [(cid, info) for cid, info in registry.items() if info.get("is_active", True)]
                label = "Make Primary"
                prefix = "adm_yato_db_primary_"
            else:
                options = [(cid, info) for cid, info in registry.items() if int(cid) != base and not info.get("is_primary")]
                label = "Toggle"
                prefix = "adm_yato_db_toggle_"
            if not options:
                return await query.answer("No eligible channels for this action.", show_alert=True)
            rows = [[InlineKeyboardButton(
                f"{label}: {info.get('name', 'Archive')} ({'ON' if info.get('is_active', True) else 'OFF'})",
                callback_data=prefix + str(cid)
            )] for cid, info in options]
            rows.append([InlineKeyboardButton("🔙 Back", callback_data="adm_yato_db_help")])
            await query.answer()
            return await query.message.edit_text("Select an archive channel:", reply_markup=InlineKeyboardMarkup(rows))
        if data.startswith("adm_yato_db_remove_"):
            try:
                channel_id = int(data.rsplit("_", 1)[1])
            except ValueError:
                return await query.answer("Invalid channel ID.", show_alert=True)
            if channel_id == int(bot.settings.archive_channel_id):
                return await query.answer("The original DB_CHANNEL cannot be removed.", show_alert=True)
            registry = _db_registry(bot)
            if str(channel_id) not in registry:
                return await query.answer("Channel is not registered.", show_alert=True)
            info = registry[str(channel_id)]
            was_primary = bool(info.get("is_primary")) or bot.primary_db_channel == channel_id
            info["is_active"] = False
            info["is_primary"] = False
            info["removed_from_rotation"] = True
            if was_primary:
                base = str(int(bot.settings.archive_channel_id))
                registry.setdefault(base, {"name": "Primary Archive (original)", "is_active": True, "added_by": bot.settings.owner_id})
                registry[base]["is_active"] = True
                for cid, entry in registry.items():
                    entry["is_primary"] = int(cid) == int(base)
                bot.primary_db_channel = int(base)
                bot.archive_channel_id = int(base)
                bot.file_storage.archive_channel_id = int(base)
            await _persist_db_registry_async(bot, registry)
            await query.answer("Removed from future storage use; legacy link ID retained.")
            return await query.message.edit_text("✅ Channel removed from future storage selection. Its registry ID remains inactive so old, unindexed Yato links can still decode. Telegram messages and link records were not changed.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Archive Channels", callback_data="adm_yato_db_help")]]))
        if data.startswith("adm_yato_db_primary_"):
            try:
                channel_id = int(data.rsplit("_", 1)[1])
            except ValueError:
                return await query.answer("Invalid channel ID.", show_alert=True)
            registry = _db_registry(bot)
            info = registry.get(str(channel_id))
            if not info or not info.get("is_active", True):
                return await query.answer("Channel is not registered as active.", show_alert=True)
            for cid, entry in registry.items():
                entry["is_primary"] = int(cid) == channel_id
            await _persist_db_registry_async(bot, registry)
            bot.primary_db_channel = channel_id
            bot.archive_channel_id = channel_id
            bot.file_storage.archive_channel_id = channel_id
            await query.answer("Primary archive changed.")
            return await query.message.edit_text(f"✅ New files will be stored in **{info.get('name', 'Archive')}** (`{channel_id}`). Existing links keep their original archive reference.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Archive Channels", callback_data="adm_yato_db_help")]]))
        if data.startswith("adm_yato_db_toggle_"):
            try:
                channel_id = int(data.rsplit("_", 1)[1])
            except ValueError:
                return await query.answer("Invalid channel ID.", show_alert=True)
            registry = _db_registry(bot)
            info = registry.get(str(channel_id))
            if not info:
                return await query.answer("Channel is not registered.", show_alert=True)
            if channel_id == int(bot.settings.archive_channel_id) or info.get("is_primary"):
                return await query.answer("Choose another primary archive first; original DB_CHANNEL cannot be disabled.", show_alert=True)
            new_active = not bool(info.get("is_active", True))
            if new_active:
                try:
                    self_id = await _get_bot_user_id(client)
                    _, member = await asyncio.gather(
                        client.get_chat(channel_id),
                        client.get_chat_member(channel_id, self_id),
                    )
                    status = str(getattr(member, "status", "")).lower()
                    if not any(word in status for word in ("administrator", "owner", "creator")):
                        return await query.answer("Promote the bot to administrator in this channel first.", show_alert=True)
                except Exception as exc:
                    return await query.answer(f"Could not activate channel: {str(exc)[:150]}", show_alert=True)
            info["is_active"] = new_active
            await _persist_db_registry_async(bot, registry)
            await query.answer(f"Channel {'activated' if new_active else 'deactivated'}.")
            return await query.message.edit_text("✅ Archive channel status updated. Existing links remain mapped to their original channel.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Archive Channels", callback_data="adm_yato_db_help")]]))
        if data == "adm_yato_photos":
            welcome = bot.state_store.get("welcome_message")
            fsub = bot.state_store.get("fsub_message")
            def photo_status(value):
                if isinstance(value, dict) and value.get("type") in {"photo", "photo_url"}:
                    return "Configured"
                return "Not configured"
            await query.answer()
            return await query.message.edit_text(
                "🖼️ **Welcome / FSUB Photos**\n\n"
                f"Start photo: **{photo_status(welcome)}**\n"
                f"FSUB photo: **{photo_status(fsub)}**\n\n"
                "Set a URL or upload a photo. Existing captions are retained when replacing a photo URL.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("Set Start Photo", callback_data="adm_yato_set_start_photo")],
                    [InlineKeyboardButton("Remove Start Photo", callback_data="adm_yato_remove_start_photo")],
                    [InlineKeyboardButton("Set FSUB Photo", callback_data="adm_yato_set_fsub_photo")],
                    [InlineKeyboardButton("Remove FSUB Photo", callback_data="adm_yato_remove_fsub_photo")],
                    [InlineKeyboardButton("🔙 Extra Features", callback_data="adm_yato")],
                ])
            )
        if data in {"adm_yato_set_start_photo", "adm_yato_set_fsub_photo"}:
            pending_photo[int(query.from_user.id)] = "welcome_message" if data.endswith("start_photo") else "fsub_message"
            await query.answer()
            return await query.message.reply_text("Send a photo URL (http/https) or upload a photo. Send /cancel to abort.")
        if data in {"adm_yato_remove_start_photo", "adm_yato_remove_fsub_photo"}:
            key = "welcome_message" if data.endswith("start_photo") else "fsub_message"
            current = bot.state_store.get(key)
            if isinstance(current, dict) and current.get("type") in {"photo", "photo_url"}:
                await bot.state_store.set(key, str(current.get("caption") or ""))
            await query.answer("Photo removed; text was retained.")
            return await query.message.edit_text("✅ Photo removed. Any saved caption/text remains.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Photos", callback_data="adm_yato_photos")]]))
        if data == "adm_yato_toggle_button":
            value = not bool(await asyncio.to_thread(db.get_app_setting, "delivery", "button_enabled", False))
            await asyncio.to_thread(db.set_app_setting, "delivery", "button_enabled", value)
        elif data == "adm_yato_toggle_caption":
            value = not bool(await asyncio.to_thread(db.get_app_setting, "delivery", "hide_caption", False))
            await asyncio.to_thread(db.set_app_setting, "delivery", "hide_caption", value)
        elif data == "adm_yato_toggle_protect":
            value = not bool(await asyncio.to_thread(db.get_app_setting, "delivery", "protect_content", False))
            await asyncio.to_thread(db.set_app_setting, "delivery", "protect_content", value)
        elif data == "adm_yato_toggle_archive_buttons":
            value = not bool(await asyncio.to_thread(db.get_app_setting, "delivery", "disable_archive_buttons", True))
            await asyncio.to_thread(db.set_app_setting, "delivery", "disable_archive_buttons", value)
        elif data == "adm_yato_db_help":
            await query.answer()
            return await query.message.edit_text(
                "🗄️ **Archive Channel Management**\n\n"
                "`/db` — list channels\n`/adddb -1001234567890` — add channel\n"
                "`/setprimarydb -1001234567890` — choose storage for new files\n"
                "`/toggledb -1001234567890 on|off` — activate/deactivate a channel\n"
                "`/removedb -1001234567890` — remove from future storage use\n"
                "`/genlink` — create a direct link for an existing archive post\n"
                "`/nbatch 10` — create a fixed-count link from an archive post\n"
                "`/dbbatch` — create a direct inclusive archive range link\n\n"
                "The original DB_CHANNEL remains as the fallback for old links. Removing a channel does not delete Telegram messages or MongoDB link mappings.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Extra Features", callback_data="adm_yato")]]),
            )
        await query.answer("Setting updated.")
        settings = await asyncio.to_thread(db.get_app_settings, "delivery")
        reg = _db_registry(bot)
        lines = [f"{v.get('name', 'Archive')} — `{k}` {'(PRIMARY)' if v.get('is_primary') else ''}" for k, v in reg.items()]
        text = (
            "✨ **FileStore-Yato Extra Features**\n\n"
            f"• Custom content button: **{'ON' if settings.get('button_enabled') else 'OFF'}**\n"
            f"• Hide captions: **{'ON' if settings.get('hide_caption') else 'OFF'}**\n"
            f"• Protect content: **{'ON' if settings.get('protect_content') else 'OFF'}**\n"
            f"• Archive share buttons: **{'DISABLED' if settings.get('disable_archive_buttons', True) else 'ENABLED'}**\n\n"
            "**Archive channels**\n" + ("\n".join(lines) if lines else "None") +
            "\n\nUse `/db` to manage channels, `/setbutton label | URL` to configure the button, "
            "`/hidecaption on|off`, and `/protect on|off`.\n"
            "User access commands: `/ban`, `/unban`, `/addpremium`, `/delpremium`, `/premiumusers`, `/profile`, `/request`, `/pbroadcast`."
        )
        return await query.message.edit_text(text, reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("Toggle Content Button", callback_data="adm_yato_toggle_button")],
            [InlineKeyboardButton("Toggle Hide Captions", callback_data="adm_yato_toggle_caption")],
            [InlineKeyboardButton("Toggle Protect Content", callback_data="adm_yato_toggle_protect")],
            [InlineKeyboardButton("Toggle Archive Share Buttons", callback_data="adm_yato_toggle_archive_buttons")],
            [InlineKeyboardButton("🗄️ Manage Archive Channels", callback_data="adm_yato_db_help")],
            [InlineKeyboardButton("🖼️ Start / FSUB Photos", callback_data="adm_yato_photos")],
            [InlineKeyboardButton("🔙 Admin Panel", callback_data="adm_back")],
        ]))

    command_handlers = [
        (ban_user, ["ban"]), (unban_user, ["unban"]),
        (add_premium, ["addpremium"]), (del_premium, ["delpremium"]),
        (premium_users, ["premiumusers"]), (profile, ["profile"]),
        (request_feature, ["request"]), (premium_broadcast, ["pbroadcast"]),
        (stats, ["stats", "usage"]), (db_command, ["db", "dbchannels"]),
        (add_db, ["adddb", "add_db"]), (remove_db, ["removedb", "rm_db"]),
        (toggle_db, ["toggledb"]), (set_primary_db, ["setprimarydb"]),
        (set_button, ["setbutton"]), (remove_button, ["removebutton"]),
        (hide_caption, ["hidecaption"]), (protect_content, ["protect"]),
        (disable_button, ["disablebutton"]), (about, ["about"]),
        (set_text_message, ["setabout"]), (set_text_message, ["setreply"]),
        (set_photo_command, ["setstartphoto", "setwelcomephoto"]),
        (set_photo_command, ["setfsubphoto"]),
        (remove_photo_command, ["removestartphoto", "removewelcomephoto"]),
        (remove_photo_command, ["removefsubphoto"]),
        (genlink_command, ["genlink"]), (nbatch_command, ["nbatch"]),
        (dbbatch_command, ["dbbatch"]),
        (cancel_yato_command, ["cancel"]),
    ]
    for callback, commands in command_handlers:
        bot.add_handler(MessageHandler(callback, filters.private & filters.command(commands)), group=-1)
    bot.add_handler(MessageHandler(pending_text_handler, filters.private & filters.incoming), group=-2)
    excluded = YATO_COMMANDS + ["cancel", "start", "getlink", "batch", "admin", "status", "users", "broadcast", "shortner", "shortener", "addadmin", "deladmin"]
    bot.add_handler(MessageHandler(link_session_message, filters.private & filters.incoming & ~filters.command(excluded)), group=-1)
    bot.add_handler(CallbackQueryHandler(yato_callback, filters.regex(r"^adm_yato(?:_|$)")), group=-1)

    async def archive_channel_post(client, message):
        channel_id = int(message.chat.id)
        registry = _db_registry(bot)
        info = registry.get(str(channel_id))
        if not info or not info.get("is_active", True):
            return
        if bool(await asyncio.to_thread(bot.state_store.database.get_app_setting, "delivery", "disable_archive_buttons", True)):
            return
        text_value = getattr(message, "text", None) or ""
        if text_value.startswith(("#ANIFLIX_STATE_STORE_V1#", "ANIFLIX_BATCH_V1:", "ANIFLIX_AUTO_BATCH_V1:")):
            return
        try:
            await _attach_archive_share_button(client, message, channel_id, bot)
        except Exception:
            logger.exception("Could not attach Yato share button to archive post %s/%s", channel_id, message.id)

    bot.add_handler(MessageHandler(archive_channel_post, filters.channel & filters.incoming), group=-1)
