# ANIFLIX File Store Bot — MongoDB integrated build

ANIFLIX remains the primary bot and workflow. This build integrates the missing FileStore-Yato capabilities as an additive feature layer while keeping the original ANIFLIX commands, Telegram archive, ordered batch manifests, FSUB handling, auto-collection and delivery auto-delete behavior.

The public FileStore-Yato source is integrated as a feature reference, not run as a second bot or a second Pyrogram client. Upstream attribution and the GPL license are retained in `NOTICE.md` and `LICENSE`.

## Important storage model

- **Telegram archive channels hold the actual files.** MongoDB stores settings, state, indexes and link metadata; it is not a replacement media store.
- The original `DB_CHANNEL` remains registered as the legacy archive fallback. Old ANIFLIX single-file and batch links retain their existing payload formats.
- New files are stored in the currently selected active archive channel. Each newly generated indexed link records its archive channel ID, so later primary-channel changes do not redirect old links.
- Additional archive channels can be managed from the extra-features panel or with `/adddb`, `/removedb`, `/toggledb` and `/setprimarydb`.
- Removing a secondary channel marks it inactive for future storage selection; its registry entry is retained so unindexed legacy `get-…` links can still resolve. It does not delete Telegram messages, channel IDs or MongoDB link mappings.
- The bot never bulk-deletes, migrates, renumbers or recreates existing archive messages.

## Existing ANIFLIX workflows retained

- `/start` — welcome message, FSUB verification and deep-link delivery.
- `/getlink` — collect user-forwarded messages, archive them in order and create one link.
- `/batch` — original ANIFLIX source-channel range workflow; this command is intentionally not replaced by Yato's similarly named direct-DB workflow.
- `/getlinkauto` — channel-based fixed-count collection, metadata detection and combined link generation.
- `/admin` — original administration dashboard.
- `/status`, `/users`, `/broadcast`, `/addadmin`, `/deladmin` — existing status and user/admin controls.
- Existing welcome and FSUB custom text/photo+caption settings, FSUB channel administration and join-request statistics; start/FSUB photo settings accept an uploaded photo or URL and can be removed without losing the saved caption.
- Existing shortener flow, signed continuation payloads and manual bypass controls.
- Existing delivered-file auto-delete timer, retrieval notice and persistent deletion queue.
- Existing SQLite codecs, archive manifests and old links remain readable; runtime persistence is now MongoDB-backed.

## Added FileStore-Yato features

The following capabilities are added without overriding existing ANIFLIX commands:

| Command / feature | Purpose |
|---|---|
| `/genlink` | Create a direct link to one existing post in a registered archive channel |
| `/nbatch <count>` | Create a consecutive direct archive link after verifying the requested number of messages |
| `/dbbatch` | Yato-style direct link for an inclusive first-to-last range; used because ANIFLIX already owns `/batch` |
| `/db` / `/dbchannels` | List registered archive channels and their status |
| `/adddb` / `/add_db` | Register an additional archive channel |
| `/removedb` / `/rm_db` | Remove a secondary channel from future use, without deleting its contents |
| `/setprimarydb` | Select the destination channel for new stored files |
| `/toggledb` | Activate or deactivate a registered secondary archive channel |
| `/ban` / `/unban` | Persistently block or restore a user |
| `/addpremium` / `/delpremium` / `/premiumusers` | Permanent or time-limited premium management |
| `/profile` / `/request` | User plan/profile and premium request to owner |
| `/pbroadcast` | Broadcast a replied-to message to active premium users and pin it |
| `/stats` / `/usage` | Usage counts, uptime and server resource information |
| `/setbutton` / `/removebutton` | Configure a custom button on delivered files |
| `/hidecaption on|off` | Toggle delivered captions |
| `/protect on|off` | Toggle Telegram content protection; default is OFF to preserve ANIFLIX behavior |
| `/disablebutton on|off` | Control automatic Yato-style share buttons on newly archived posts |
| `/about`, `/setabout`, `/setreply` | About page and fallback reply text |
| `/setstartphoto`, `/setfsubphoto` | Set a start/FSUB image by URL or by uploading a photo when prompted |
| `/removestartphoto`, `/removefsubphoto` | Remove only the relevant image and retain its message caption/text |

The Admin Panel includes **Extra Features / DB Channels** for the corresponding settings. Yato's direct archive-link generation is intentionally separate from the original ANIFLIX `/getlink` and `/batch` upload/archive flows.

## FSUB behavior

- The existing ANIFLIX Normal Join and Join Request checks remain. The previous ten-channel cap is removed to match Yato's multi-channel FSUB capability.
- A recorded pending Join Request is accepted by the existing ANIFLIX verification path, matching the previous behavior expected for request-based FSUB.
- Channel setup now offers an optional per-user invite-link expiration timer: `0` means permanent; a positive value is minutes. The bot creates a fresh time-limited link when showing that FSUB requirement.
- Existing channels without a `timer_minutes` setting continue to use their existing stored invite URL.
- FSUB channels are managed in the existing Admin Panel. The bot must have invite-link permission in each configured channel.

## MongoDB configuration

Exactly these eight variables are required by the deployment template:

```env
API_ID=
API_HASH=
BOT_TOKEN=
OWNER_ID=
ADMIN_ID=
MONGO_URI=
MONGO_DB_NAME=FileStore
DB_CHANNEL=
```

Force Subscribe channels and additional archive channels are managed in the Admin Panel; they do not require extra deployment variables.

Optional variables include `ADMINS`, `PORT`, `SESSION_NAME`, display/credit URLs and `BATCH_USER_SESSION_STRING`. The optional batch reader is used only for the original ANIFLIX `/batch` source-message read flow. Keep any session string secret.

### MongoDB collections

- `state_snapshot` — versioned ANIFLIX state and recovery revision.
- `file_records` — verified source-to-archive message metadata.
- `link_records` — deep-link payload, link type and archive-channel mapping.
- `app_settings` — shortener, delivery and other feature settings.
- `scheduled_message_deletions` — user-delivered copy deletion jobs.
- `user_controls` — ban and premium access.
- `db_channels` — multi-archive registry.

PyMongo uses connection timeouts and required indexes. Startup verifies MongoDB connectivity before loading persistent state. The pinned `#ANIFLIX_STATE_STORE_V1#` Telegram message is retained as a recovery/compatibility snapshot on the original `DB_CHANNEL`.

## Existing SQLite to MongoDB migration

The migration script is included:

```bash
python migrate_sqlite_to_mongo.py \
  --sqlite aniflix.sqlite3 \
  --state-json bot_state_data.json
```

Set `MONGO_URI` and `MONGO_DB_NAME` in the environment before running it. The script opens SQLite read-only, checks integrity, imports file records, old link payloads, app settings, scheduled deletions and the newest valid state snapshot. It is idempotent: destination records are inserted only when their natural keys are absent. It never deletes or changes the source SQLite/JSON backups. Equal-revision or archive-mapping conflicts are reported and the destination is preserved for manual review.

**The two database files were not present in the supplied ANIFLIX source ZIP.** Therefore no production SQLite records could be imported as part of this ZIP build. The importer is ready, but it must be run against your actual `aniflix.sqlite3` and `bot_state_data.json` backups before switching a live deployment to a fresh MongoDB database. Do not start a fresh MongoDB database with no imported state unless the existing pinned Telegram state snapshot is confirmed recoverable.

## Render deployment

- Build command: `pip install --no-cache-dir -r requirements.txt`
- Start command: `python main.py`
- Health endpoint: `/health`
- Docker base: `python:3.11-slim`

Set the eight required environment variables in Render. MongoDB Atlas or another reachable MongoDB deployment must accept the Render service's connection. Give the bot administrator rights in the original archive channel (including the ability to edit/pin the state snapshot) and any additional archive channels. `main.py` creates the event loop before importing Pyrogram, avoiding the Python 3.14 no-current-event-loop failure seen in some deployments.

## Local checks and limitations

```bash
pip install --no-cache-dir -r requirements.txt
python -m compileall -q .
python -m unittest discover -s tests -v
```

Compilation and source-level checks can run without Telegram credentials. Live MongoDB, bot token, permissions, FSUB membership updates and real archive retrieval require a configured environment; they are not simulated by the local test suite. Render Free storage behavior is not relied on for persistence because MongoDB is the runtime store.
