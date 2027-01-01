ANIFLIX FILE STORE - DELIVERY SPEED FIX

Files in this ZIP are the edited files only. Extract this ZIP into the root of
your existing repository and allow it to overwrite the matching paths.

Runtime change:
- helper/storage.py
  - Single-file delivery now uses Pyrogram/Pyrofork Client.copy_message()
    directly, avoiding the previous archive-message fetch followed by copy.
  - Existing fallback remains for compatible clients without copy_message().
  - Large auto-batch manifests reuse the already-loaded root and fetch child
    manifests in grouped requests, while preserving manifest/file order.
  - Existing protection, caption hiding, custom reply markup, retry handling,
    delivery callback and Auto Delete scheduling are retained.

Test changes:
- tests/test_storage.py
- tests/test_new_features.py

No database, archive messages, stored links, environment variables, or other
project files are changed by this patch.

After extracting, redeploy/restart the bot. Telegram/network latency varies;
this patch removes avoidable API round trips but cannot guarantee a fixed
number of seconds for delivery.
