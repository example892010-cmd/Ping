# ANIFLIX + FileStore-Yato integration report

## Source repositories

- Primary project: the uploaded `aniflix-file-store-bot-main` repository.
- Feature reference: the uploaded `FileStore-Yato` repository.
- Yato's separate Pyrogram plugin bot was not copied wholesale. Its compatible features were integrated into the original ANIFLIX client and handler architecture to avoid duplicate clients and conflicting command registrations.

## Preservation boundaries

The supplied ANIFLIX source ZIP did not contain `aniflix.sqlite3` or `bot_state_data.json`. No live production records could therefore be migrated or independently verified during this build. The included migration utility reads those backups read-only and refuses to delete or rewrite them. It imports source-to-archive file metadata, link mappings, app settings, scheduled delivery deletions and the newest unambiguous state snapshot into MongoDB.

The Telegram archive channel remains the actual file store. The integration does not delete, recreate, move or renumber archive messages. Existing ANIFLIX payload encodings remain available. Newly indexed links record the archive channel so a later primary-channel change does not redirect their files. Legacy Yato `get-...` deep links are also decoded only against known or indexed archive channels; ambiguous channel matches are rejected rather than guessed.

## MongoDB runtime

- Runtime persistence is MongoDB through `helper/mongo_store.py`.
- Exactly eight deployment variables are required: `API_ID`, `API_HASH`, `BOT_TOKEN`, `OWNER_ID`, `ADMIN_ID`, `MONGO_URI`, `MONGO_DB_NAME`, and `DB_CHANNEL`.
- MongoDB collections hold state snapshots, file/link metadata, application settings, scheduled delivered-copy deletions, user ban/premium settings and archive-channel registry.
- The SQLite store module remains in the repository for backwards compatibility and migration tests, but is not selected when the required MongoDB settings are present.
- The pinned ANIFLIX state message and `bot_state_data.json` compatibility cache remain recovery paths.

## Added Yato capabilities

- Legacy Yato single and bounded batch link decoding.
- `/genlink`, `/nbatch`, and `/dbbatch` for links to posts already in registered archive channels. `/dbbatch` is used because ANIFLIX already has its own `/batch` flow.
- Multi-archive channel listing, adding, removing, activation/deactivation and primary selection through commands and the Admin Panel.
- Persistent `/ban` and `/unban` controls.
- Permanent and expiring `/addpremium`, `/delpremium`, `/premiumusers`, `/profile`, premium-only `/request`, and `/pbroadcast`.
- `/stats` and `/usage` resource reporting.
- Configurable delivered-file button, hide-caption and protect-content settings.
- Optional archive-post share buttons for new posts only; pre-existing archive posts are not bulk-edited.
- `/about`, `/setabout`, `/setreply`, and start/FSUB image URL or uploaded-photo controls.
- Per-user expiring FSUB invitation links. The previous ANIFLIX join-request verification behavior is preserved.

## Original ANIFLIX features retained

The original `/start`, `/getlink`, `/batch`, `/getlinkauto`, ordered archive manifests, filename metadata detection, welcome/FSUB editing, FSUB statistics, signed shortener continuation, auto-delete timer and retrieval notice, owner/admin controls, user list, broadcast, and existing link formats remain in the original codebase. No Yato command replaces the existing ANIFLIX `/batch` or `/getlink` workflow.

## Verification performed for this build

- Python source compilation (`python -m compileall -q .`).
- 62 offline/source-level regression tests passed, covering link codecs, configuration/deployment, SQLite compatibility, FSUB workflow checks, upload ordering, metadata and Yato feature registration.
- Python compilation passed, and a temporary-SQLite migration snapshot-normalization smoke test passed without modifying its source files.
- Full test discovery found 89 tests: 4 import errors and 4 runtime-test failures are due to this environment missing Pyrogram/Pyrofork; PyMongo is also unavailable here. A full real Pyrogram/MongoDB integration could not be executed because package-index access was unavailable.
- No live Telegram bot token, MongoDB URI, Render deployment or production archive channel was used. Therefore no live upload, delivery, membership, join-request, invite expiry or Mongo persistence claim is made.

## Production migration requirement

Before deploying against an empty/new MongoDB database, place the real production files beside the migration script and run:

```bash
python migrate_sqlite_to_mongo.py --sqlite aniflix.sqlite3 --state-json bot_state_data.json
```

Set `MONGO_URI` and `MONGO_DB_NAME` in the environment. Review the summary and resolve all conflicts before starting the bot. The source files must remain backed up. The uploaded ZIP lacked both source data files, so this integration ZIP includes the migration utility but no imported production records.
