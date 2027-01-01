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
    """Deliver an ordered batch with Telegram bulk-forward when supported and safe."""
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

    # Preserve custom or non-monotonic archive ID order sequentially.
    if ids != sorted(ids) or len(set(ids)) != len(ids):
        return await sequential(ids)

    total_delivered = total_failed = 0
    for offset in range(0, len(ids), 100):
        chunk = ids[offset:offset + 100]
        sent_result = None
        for attempt in range(MAX_TELEGRAM_RETRIES):
            try:
                sent_result = await client.forward_messages(
                    chat_id=destination_chat_id,
                    from_chat_id=archive_channel_id,
                    message_ids=chunk,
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
            except TypeError:
                # Older Pyrogram/Pyrofork signatures may not accept drop_author/remove_caption.
                sent_result = None
                break
            except Exception as exc:
                logger.warning("Bulk delivery failed; falling back to per-file copies: %s", exc)
                sent_result = None
                break

        if sent_result is None:
            delivered_count, failed_count = await sequential(chunk)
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

        for delivered in delivered_messages:
            if on_delivered:
                try:
                    on_delivered(delivered)
                except Exception:
                    logger.exception(
                        "Could not schedule auto-delete for bulk-delivered message %s",
                        getattr(delivered, "id", "?"),
                    )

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
        total_failed += max(0, len(chunk) - len(delivered_messages))

    return total_delivered, total_failed
