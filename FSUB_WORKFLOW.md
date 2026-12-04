# ANIFLIX FSUB behavior

The Admin Panel owns the Force Subscribe channel list. The bot supports multiple channels without the former ten-channel cap, Normal Join and Join Request modes, channel display-name editing, message/photo+caption customization and per-channel statistics.

## Normal Join

1. The bot displays the configured channel invitation.
2. The user joins the channel.
3. Telegram membership is checked by the bot.
4. The user can retrieve the requested content once membership is confirmed.

## Join Request

1. The bot displays a join-request invitation.
2. Telegram reports the request to the bot through `chat_join_request` when the bot has the required channel permissions.
3. ANIFLIX records the request and treats a recorded pending request as satisfying the FSUB check, so the user can continue without waiting for manual approval.
4. Membership updates and periodic read-only reconciliation update pending/accepted/closed statistics. The bot does not approve or decline requests.

This pending-request access behavior is intentional and preserves the existing ANIFLIX behavior.

## Invite expiration timer

When adding a new FSUB channel, the Admin Panel asks for the invite lifetime in minutes. `0` creates a permanent invite. A positive value causes the bot to create a fresh invite with that lifetime when it displays the channel to a user. Existing channels without `timer_minutes` continue to use their saved invite URL.

The bot must be an administrator in each channel with permission to create invite links. A membership or invite API failure is handled as unverified access; the bot does not assume that the user joined.
