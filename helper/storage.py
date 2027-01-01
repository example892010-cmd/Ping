"""Archive-channel storage helpers and ordered batch manifests.

No helper in this module scans Telegram chat history. Retrieval uses explicit
message IDs only; this avoids the bot-forbidden ``messages.GetHistory`` API.
"""

import asyncio
import json
import logging
from typing import List, Optional, Sequence

from pyrogram import Client
from pyrogram.errors import FloodWait, RPCError
from pyrogram.types import Message, InlineKeyboardButton, InlineKeyboardMarkup
from helper.link_codec import encode_yato_message_reference

logger = logging.getLogger(__name__)

BATCH_MANIFEST_PREFIX = "ANIFLIX_BATCH_V1:"
AUTO_BATCH_MANIFEST_PREFIX = "ANIFLIX_AUTO_BATCH_V1:"
AUTO_MANIFEST_FANOUT = 150
MAX_BATCH_MESSAGES = 200
MAX_TELEGRAM_RETRIES = 4


def _message_from_result(result):
    if isinstance(result, (list, tuple)):
        return next((item for item in result if item and not getattr(item, "empty", False)), None)
    if result and not getattr(result, "empty", False):
        return result
    return None


async def _get_by_id(client, chat_id: int, message_id: int):
    try:
        result = await client.get_messages(chat_id=chat_id, message_ids=message_id)
    except TypeError:
        result = await client.get_messages(chat_id, message_id)
    return _message_from_result(result)


async def archive_and_verify(
    client: Client, source_message: Message, archive_channel_id: int, *,
    return_message: bool = False,
):
    """Copy a message to the archive and verify that its exact ID is readable."""
    copied = None
    for attempt in range(MAX_TELEGRAM_RETRIES):
        try:
            copied = await source_message.copy(
                chat_id=archive_channel_id, disable_notification=True
            )
            break
        except FloodWait as wait:
            delay = max(1, int(getattr(wait, "value", 1) or 1))
            logger.warning("Telegram FloodWait while archiving; sleeping %s seconds.", delay)
            await asyncio.sleep(delay)
        except (TimeoutError, ConnectionError, OSError):
            if attempt + 1 >= MAX_TELEGRAM_RETRIES:
                raise
            await asyncio.sleep(min(2 ** attempt, 8))
    if copied is None:
        raise RuntimeError("Archive copy did not return a message after retries")
    if not copied or not getattr(copied, "id", None):
        raise RuntimeError("Archive copy returned no message ID")
    verified = await _get_by_id(client, archive_channel_id, copied.id)
    if not verified or int(getattr(verified, "id", 0)) != int(copied.id):
        raise RuntimeError(f"Archive message {copied.id} could not be verified")
    return verified if return_message else int(copied.id)


async def deliver_archived_message(
    client: Client,
    archive_channel_id: int,
    message_id: int,
    destination_chat_id: int,
    protect_content: bool = False,
    on_delivered=None,
    reply_markup=None,
    hide_caption: bool = False,
):
    """Copy one archive message with a single Telegram request when supported."""
    kwargs = {
        "chat_id": destination_chat_id,
        "from_chat_id": archive_channel_id,
        "message_id": int(message_id),
    }
    if protect_content:
        kwargs["protect_content"] = True
    if reply_markup is not None:
        kwargs["reply_markup"] = reply_markup
    if hide_caption:
        kwargs["caption"] = ""
        kwargs["caption_entities"] = []

    copy_method = getattr(client, "copy_message", None)
    use_direct_copy = callable(copy_method)
    delivered_message = None

    if use_direct_copy:
        for attempt in range(MAX_TELEGRAM_RETRIES):
            try:
                delivered_message = await copy_method(**kwargs)
                break
            except TypeError:
                use_direct_copy = False
                break
            except FloodWait as wait:
                delay = max(1, int(getattr(wait, "value", 1) or 1))
                logger.warning(
                    "Telegram FloodWait while delivering archive message %s; sleeping %s seconds.",
                    message_id, delay,
                )
                await asyncio.sleep(delay)
            except (TimeoutError, ConnectionError, OSError):
                if attempt + 1 >= MAX_TELEGRAM_RETRIES:
                    raise
                await asyncio.sleep(min(2 ** attempt, 8))

    if not use_direct_copy:
        archived = await _get_by_id(client, archive_channel_id, message_id)
        if not archived or int(getattr(archived, "id", 0)) != int(message_id):
            raise LookupError(f"Archive message {message_id} is no longer available")
        fallback_kwargs = {"chat_id": destination_chat_id}
        if protect_content:
            fallback_kwargs["protect_content"] = True
        if reply_markup is not None:
            fallback_kwargs["reply_markup"] = reply_markup
        if hide_caption:
            fallback_kwargs["caption"] = ""
            fallback_kwargs["caption_entities"] = []
        for attempt in range(MAX_TELEGRAM_RETRIES):
            try:
                delivered_message = await archived.copy(**fallback_kwargs)
                break
            except FloodWait as wait:
                delay = max(1, int(getattr(wait, "value", 1) or 1))
                logger.warning(
                    "Telegram FloodWait while delivering archive message %s; sleeping %s seconds.",
                    message_id, delay,
                )
                await asyncio.sleep(delay)
            except (TimeoutError, ConnectionError, OSError):
                if attempt + 1 >= MAX_TELEGRAM_RETRIES:
                    raise
                await asyncio.sleep(min(2 ** attempt, 8))

    if not delivered_message:
        raise RuntimeError(f"Could not deliver archive message {message_id} after retries")
    if on_delivered:
        try:
            on_delivered(delivered_message)
        except Exception:
            logger.exception("Could not schedule auto-delete for delivered message %s", message_id)
    return delivered_message


def encode_batch_manifest(message_ids: Sequence[int]) -> str:
    """Serialize an ordered list of archive message IDs for a private archive record."""
    if not message_ids:
        raise ValueError("Batch manifest must contain at least one message ID")
    if len(message_ids) > MAX_BATCH_MESSAGES:
        raise ValueError(f"Batch manifest cannot exceed {MAX_BATCH_MESSAGES} messages")
    ids = [int(message_id) for message_id in message_ids]
    if any(message_id <= 0 for message_id in ids):
        raise ValueError("Batch manifest message IDs must be positive")
    if len(set(ids)) != len(ids):
        raise ValueError("Batch manifest message IDs must be unique")
    return BATCH_MANIFEST_PREFIX + json.dumps(ids, separators=(",", ":"))


def decode_batch_manifest(text: str) -> List[int]:
    """Validate and parse a batch manifest record."""
    if not isinstance(text, str) or not text.startswith(BATCH_MANIFEST_PREFIX):
        raise ValueError("Invalid batch manifest")
    try:
        ids = json.loads(text[len(BATCH_MANIFEST_PREFIX):])
    except (TypeError, json.JSONDecodeError) as exc:
        raise ValueError("Invalid batch manifest") from exc
    if not isinstance(ids, list) or not 1 <= len(ids) <= MAX_BATCH_MESSAGES:
        raise ValueError("Invalid batch manifest size")
    if any(type(item) is not int or item <= 0 for item in ids) or len(set(ids)) != len(ids):
        raise ValueError("Invalid batch manifest message IDs")
    return ids


async def save_batch_manifest(client: Client, archive_channel_id: int, message_ids: Sequence[int]) -> int:
    """Store and verify a manifest record, returning its archive message ID."""
    text = encode_batch_manifest(message_ids)
    try:
        manifest = await client.send_message(
            archive_channel_id, text, disable_notification=True, parse_mode=None
        )
    except TypeError:
        manifest = await client.send_message(archive_channel_id, text)
    if not manifest or not getattr(manifest, "id", None):
        raise RuntimeError("Batch manifest was not saved to the archive")
    verified = await _get_by_id(client, archive_channel_id, manifest.id)
    if (
        not verified
        or int(getattr(verified, "id", 0)) != int(manifest.id)
        or getattr(verified, "text", None) != text
    ):
        raise RuntimeError("Batch manifest could not be verified in the archive")
    return int(manifest.id)


async def save_auto_batch_manifest(
    client: Client, archive_channel_id: int, message_ids: Sequence[int]
) -> int:
    """Save a large ordered batch as a tree of compact, verified archive manifests."""
    ids = [int(item) for item in message_ids]
    if not ids or any(item <= 0 for item in ids) or len(set(ids)) != len(ids):
        raise ValueError("Auto batch requires unique positive archive message IDs")
    level = []
    for offset in range(0, len(ids), AUTO_MANIFEST_FANOUT):
        level.append(
