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
        # Accommodate simple Pyrogram-compatible adapters using positional args.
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
    """Copy one archive message with a single Telegram request when supported.

    ``Message.copy()`` required fetching the archive message first and then
    copying it, which added an avoidable network round trip to every single-file
    link. Pyrogram/Pyrofork's ``Client.copy_message`` accepts the source chat and
    message ID directly, while retaining the same copy semantics and options.
    A compatibility fallback remains for lightweight adapters that only expose
    ``get_messages`` and ``Message.copy``.
    """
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
                # Some Pyrogram-compatible test adapters expose a reduced API.
                # Use the original path rather than weakening delivery options.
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
    # Leaf manifests retain the existing, backwards-compatible delivery format.
    level = []
    for offset in range(0, len(ids), AUTO_MANIFEST_FANOUT):
        level.append(await save_batch_manifest(
            client, archive_channel_id, ids[offset:offset + AUTO_MANIFEST_FANOUT]
        ))
    # Build a fanout tree so a single deep-link can represent very large batches.
    while len(level) > 1:
        next_level = []
        for offset in range(0, len(level), AUTO_MANIFEST_FANOUT):
            children = level[offset:offset + AUTO_MANIFEST_FANOUT]
            text = AUTO_BATCH_MANIFEST_PREFIX + json.dumps(children, separators=(",", ":"))
            try:
                node = await client.send_message(
                    archive_channel_id, text, disable_notification=True, parse_mode=None
                )
            except TypeError:
                node = await client.send_message(archive_channel_id, text)
            if not node or not getattr(node, "id", None):
                raise RuntimeError("Auto batch index was not saved to the archive")
            verified = await _get_by_id(client, archive_channel_id, node.id)
            if not verified or getattr(verified, "text", None) != text:
                raise RuntimeError("Auto batch index could not be verified in the archive")
            next_level.append(int(node.id))
        level = next_level
    return level[0]


async def _get_many_by_id(client: Client, chat_id: int, message_ids: Sequence[int]):
    """Fetch an ordered set of explicit IDs in one Telegram request when possible."""
    ids = [int(item) for item in message_ids]
    if not ids:
        return {}
    try:
        result = await client.get_messages(chat_id=chat_id, message_ids=ids)
    except TypeError:
        try:
            result = await client.get_messages(chat_id, ids)
        except TypeError:
            # Compatibility path for adapters that only accept one ID at a time.
            results = await asyncio.gather(*(_get_by_id(client, chat_id, item) for item in ids))
            return {
                int(getattr(item, "id", 0)): item
                for item in results
                if item and not getattr(item, "empty", False)
            }
    if not isinstance(result, (list, tuple)):
        result = [result]
    return {
        int(getattr(item, "id", 0)): item
        for item in result
        if item and not getattr(item, "empty", False) and int(getattr(item, "id", 0) or 0) > 0
    }


async def _expand_auto_manifest(
    client: Client,
    archive_channel_id: int,
    manifest_id: int,
    depth: int = 0,
    manifest=None,
    fetch_semaphore=None,
):
    """Expand an auto-batch tree without re-fetching its root or serial reads."""
    if depth > 12:
        raise ValueError("Auto batch manifest nesting is invalid")
    if manifest is None:
        manifest = await _get_by_id(client, archive_channel_id, manifest_id)
    if not manifest or int(getattr(manifest, "id", 0)) != int(manifest_id):
        raise LookupError(f"Batch manifest {manifest_id} is no longer available")

    text = getattr(manifest, "text", None) or ""
    if not text.startswith(AUTO_BATCH_MANIFEST_PREFIX):
        return decode_batch_manifest(text)

    try:
        children = json.loads(text[len(AUTO_BATCH_MANIFEST_PREFIX):])
    except (TypeError, json.JSONDecodeError) as exc:
        raise ValueError("Invalid auto batch index") from exc
    if not isinstance(children, list) or not children or len(children) > AUTO_MANIFEST_FANOUT:
        raise ValueError("Invalid auto batch index")
    if any(type(child) is not int or child <= 0 for child in children):
        raise ValueError("Invalid auto batch child reference")

    # Each node has at most AUTO_MANIFEST_FANOUT children. Fetch all children
    # together instead of making one serial GetMessages request per manifest.
    if fetch_semaphore is None:
        fetch_semaphore = asyncio.Semaphore(8)
    async with fetch_semaphore:
        child_messages = await _get_many_by_id(client, archive_channel_id, children)
    missing = [child for child in children if child not in child_messages]
    if missing:
        raise LookupError(f"Auto batch manifest children are unavailable: {missing[:5]}")

    expanded_children = await asyncio.gather(*(
        _expand_auto_manifest(
            client,
            archive_channel_id,
            child,
            depth + 1,
            manifest=child_messages[child],
            fetch_semaphore=fetch_semaphore,
        )
        for child in children
    ))
    return [message_id for child_ids in expanded_children for message_id in child_ids]



async def deliver_archived_messages(
    client: Client,
    archive_channel_id: int,
    message_ids: Sequence[int],
    destination_chat_id: int,
    protect_content: bool = False,
    on_delivered=None,
    reply_markup=None,
    hide_caption: bool = False,
):
    """Deliver an ordered batch with one Telegram bulk-forward request per 100 files.

    Pyrofork's forward_messages accepts multiple message IDs in one Telegram
    request. drop_author=True makes the result a copy-like delivery; noforwards
    is carried by protect_content. For non-monotonic archive IDs, fall back to
    sequential copies so a deliberately selected upload order is never changed.
    """
    ids = [int(message_id) for message_id in message_ids]
    if not ids:
        return 0, 0

    async def sequential(items):
        delivered_count = failed_count = 0
        for message_id in items:
            try:
                result = await deliver_archived_message(
                    client, archive_channel_id, message_id, destination_chat_id,
                    protect_content, on_delivered=on_delivered,
                    reply_markup=reply_markup, hide_caption=hide_caption,
                )
                if result:
                    delivered_count += 1
                else:
                    failed_count += 1
            except Exception as exc:
                logger.warning("Could not deliver archive message %s: %s", message_id, exc)
                failed_count += 1
        return delivered_count, failed_count

    # Telegram bulk forwarding expects archive IDs in ascending order. Preserve
    # custom manifest order by using the existing copy path when IDs are not.
    if ids != sorted(ids) or len(set(ids)) != len(ids):
        return await sequential(ids)

    total_delivered = total_failed = 0
    for offset in range(0, len(ids), 100):
        chunk = ids[offset:offset + 100]

        # Forward the explicit IDs directly. The previous implementation first
        # fetched every source message only to inspect its keyboard, adding a
        # full Telegram round trip before every delivery. Telegram forwarding
        # already preserves the source keyboard when no replacement is set.
        # If a custom delivery keyboard is configured, it is applied below.
        valid_ids = chunk
        sent_result = None
        for attempt in range(MAX_TELEGRAM_RETRIES):
            try:
                sent_result = await client.forward_messages(
                    chat_id=destination_chat_id,
                    from_chat_id=archive_channel_id,
                    message_ids=valid_ids,
                    protect_content=protect_content,
                    drop_author=True,
                    remove_caption=hide_caption,
                )
                break
            except FloodWait as wait:
                delay = max(1, int(getattr(wait, "value", 1) or 1))
                logger.warning("FloodWait during bulk delivery; sleeping %s seconds.", delay)
                await asyncio.sleep(delay)
            except (TimeoutError, ConnectionError, OSError):
                if attempt + 1 >= MAX_TELEGRAM_RETRIES:
                    logger.exception("Bulk delivery failed after retries; falling back to per-file copies.")
                    sent_result = None
                    break
                await asyncio.sleep(min(2 ** attempt, 8))
            except (TypeError, AttributeError):
                # Older Pyrogram-compatible clients may not expose this API
                # signature. The original copy implementation remains a safe fallback.
                sent_result = None
                break
            except Exception as exc:
                logger.warning("Bulk delivery failed; falling back to per-file copies: %s", exc)
                sent_result = None
                break

        if sent_result is None:
            delivered_count, failed_count = await sequential(valid_ids)
            total_delivered += delivered_count
            total_failed += failed_count
            continue

        if not isinstance(sent_result, (list, tuple)):
            sent_result = [sent_result]
        delivered_messages = [
            item for item in sent_result
            if item and not getattr(item, "empty", False)
            and int(getattr(item, "id", 0) or 0) > 0
        ]

        # A bulk result preserves input order. Schedule each delivered copy
        # independently so the existing persistent auto-delete queue handles
        # every file, including large batches.
        for delivered in delivered_messages:
            if on_delivered:
                try:
                    on_delivered(delivered)
                except Exception:
                    logger.exception(
                        "Could not schedule auto-delete for bulk-delivered message %s",
                        getattr(delivered, "id", "?"),
                    )

        # Keep the same button behavior as the old copy path. Forwarding can
        # retain an archive keyboard, so explicitly replace/remove it when
        # either a delivery button is configured or an archive keyboard exists.
        if reply_markup is not None:
            semaphore = asyncio.Semaphore(8)

            async def apply_markup(delivered):
                async with semaphore:
                    try:
                        await client.edit_message_reply_markup(
                            chat_id=destination_chat_id,
                            message_id=int(delivered.id),
                            reply_markup=reply_markup,
                        )
                    except Exception as exc:
                        logger.warning(
                            "Could not apply delivery keyboard to message %s: %s",
                            getattr(delivered, "id", "?"), exc,
                        )

            await asyncio.gather(
                *(apply_markup(item) for item in delivered_messages),
                return_exceptions=True,
            )

        total_delivered += len(delivered_messages)
        total_failed += max(0, len(valid_ids) - len(delivered_messages))

    return total_delivered, total_failed


async def deliver_archived_batch(
    client: Client,
    archive_channel_id: int,
    manifest_message_id: int,
    destination_chat_id: int,
    protect_content: bool = False,
    on_delivered=None,
    reply_markup=None,
    hide_caption: bool = False,
):
    """Deliver ordered IDs from legacy, current, or tree-based auto manifests."""
    root = await _get_by_id(client, archive_channel_id, manifest_message_id)
    if not root or int(getattr(root, "id", 0)) != int(manifest_message_id):
        raise LookupError(f"Batch manifest {manifest_message_id} is no longer available")
    root_text = getattr(root, "text", None) or ""
    if root_text.startswith(AUTO_BATCH_MANIFEST_PREFIX):
        # The root was already read above; pass it through to avoid a second
        # Telegram round trip before expanding the children.
        ids = await _expand_auto_manifest(
            client, archive_channel_id, manifest_message_id, manifest=root
        )
    else:
        ids = decode_batch_manifest(root_text)
    return await deliver_archived_messages(
        client, archive_channel_id, ids, destination_chat_id,
        protect_content, on_delivered=on_delivered,
        reply_markup=reply_markup, hide_caption=hide_caption,
    )


class Storage:
    """Bounded Telegram archive operations with database metadata and retry-safe deduplication."""

    MEDIA_FIELDS = (
        "document", "video", "audio", "photo", "animation",
        "voice", "video_note", "sticker",
    )

    def __init__(self, client: Client, archive_channel_id: int, database=None,
                 max_concurrent_archives: int = 2):
        self.client = client
        self.archive_channel_id = archive_channel_id
        self.database = database
        self._archive_semaphore = asyncio.Semaphore(max(1, min(4, int(max_concurrent_archives))))

    def _file_metadata(self, message: Message) -> dict:
        media = None
        media_type = ""
        for field in self.MEDIA_FIELDS:
            candidate = getattr(message, field, None)
            if candidate:
                media = candidate
                media_type = field
                break
        return {
            "media_type": media_type or str(getattr(message, "media", "") or ""),
            "file_unique_id": getattr(media, "file_unique_id", "") if media else "",
            "file_name": getattr(media, "file_name", "") if media else "",
            "file_size": getattr(media, "file_size", 0) if media else 0,
            "caption": getattr(message, "caption", None) or "",
            "uploader_id": getattr(getattr(message, "from_user", None), "id", None),
        }

    async def _maybe_add_yato_share_button(self, archived: Message, archive_channel_id: int) -> None:
        """Attach Yato-style share button only when explicitly enabled by admin."""
        if not self.database:
            return
        try:
            disabled = self.database.get_app_setting("delivery", "disable_archive_buttons", True)
            if bool(disabled):
                return
            payload = encode_yato_message_reference(archive_channel_id, [int(archived.id)])
            username = getattr(self.client, "username", None)
            if not username:
                return
            url = f"https://t.me/{username}?start={payload}"
            markup = InlineKeyboardMarkup([[
                InlineKeyboardButton("🔁 Share URL", url=f"https://telegram.me/share/url?url={url}")
            ]])
            await archived.edit_reply_markup(reply_markup=markup)
            self.database.record_link(payload, "yato_legacy", int(archived.id), int(archive_channel_id))
        except Exception:
            logger.exception("Could not attach Yato share URL button to archive message %s", getattr(archived, "id", "?"))

    async def store_message(self, message: Message) -> Optional[Message]:
        async with self._archive_semaphore:
            source_chat = getattr(message, "chat", None)
            source_chat_id = getattr(source_chat, "id", None)
            if source_chat_id is None:
                source_chat_id = getattr(getattr(message, "from_user", None), "id", None)
            source_message_id = int(getattr(message, "id", 0) or 0)

            # A retry of the same source update reuses its already verified archive copy.
            if self.database and source_chat_id is not None and source_message_id > 0:
                try:
                    existing = self.database.find_file(source_chat_id, source_message_id)
                    if existing:
                        existing_channel_id = int(existing.get("archive_chat_id") or self.archive_channel_id)
                        archived = await self.get_message(
                            int(existing["archive_message_id"]), chat_id=existing_channel_id
                        )
                        if archived:
                            await self._maybe_add_yato_share_button(archived, existing_channel_id)
                            return archived
                except Exception:
                    logger.exception("Could not check prior archive record; continuing safely.")

            try:
                archived = await archive_and_verify(
                    self.client, message, self.archive_channel_id, return_message=True
                )
                archive_message_id = int(archived.id)
            except Exception as exc:
                logger.error("Failed to store message in archive: %s", exc)
                return None

            # Metadata indexing is secondary to the verified Telegram archive copy.
            # A metadata-store failure must not discard a valid shareable file.
            if self.database and source_chat_id is not None and source_message_id > 0:
                try:
                    metadata = self._file_metadata(message)
                    self.database.record_file(
                        source_chat_id=source_chat_id,
                        source_message_id=source_message_id,
                        archive_chat_id=self.archive_channel_id,
                        archive_message_id=archive_message_id,
                        **metadata,
                    )
                except Exception:
                    logger.exception("Archived file %s but could not index its metadata.",
                                     archive_message_id)
            await self._maybe_add_yato_share_button(archived, self.archive_channel_id)
            return archived

    async def get_message(self, message_id: int, chat_id: Optional[int] = None) -> Optional[Message]:
        try:
            return await _get_by_id(self.client, int(chat_id or self.archive_channel_id), message_id)
        except RPCError as exc:
            logger.error("Failed to fetch message %s from archive: %s", message_id, exc)
            return None

    async def get_messages_range(self, start_id: int, end_id: int) -> List[Message]:
        first, last = sorted((int(start_id), int(end_id)))
        if first <= 0 or last - first + 1 > MAX_BATCH_MESSAGES:
            raise ValueError(f"Message range must contain at most {MAX_BATCH_MESSAGES} positive IDs")
        all_messages: List[Message] = []
        for message_id in range(first, last + 1):
            message = await self.get_message(message_id)
            if message:
                all_messages.append(message)
        return all_messages

    async def deliver_message(self, to_chat_id: int, message_id: int,
                              protect_content: bool = False, on_delivered=None,
                              reply_markup=None, hide_caption: bool = False,
                              archive_channel_id: Optional[int] = None) -> bool:
        try:
            await deliver_archived_message(
                self.client, int(archive_channel_id or self.archive_channel_id), message_id, to_chat_id,
                protect_content, on_delivered=on_delivered,
                reply_markup=reply_markup, hide_caption=hide_caption,
            )
            return True
        except Exception as exc:
            logger.error("Failed to deliver message %s to %s: %s", message_id, to_chat_id, exc)
            return False
