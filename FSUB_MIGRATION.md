# FSUB state compatibility

FSUB channel configuration and request statistics live inside the versioned ANIFLIX state snapshot. The MongoDB migration/importer copies the complete state object without rewriting existing channel IDs, invitation URLs, request evidence or statistics. Older channel objects that do not have `timer_minutes` remain valid and continue using their stored `link` field.

Do not delete `fsub_join_requests` or `fsub_stats` during a migration. A channel removal action removes only that channel's own active configuration and channel-specific records through the existing Admin Panel operation. It does not modify archive files, link records or user data.

The original pinned `#ANIFLIX_STATE_STORE_V1#` Telegram message remains a compatibility/recovery source on the original `DB_CHANNEL`.
