# Source and modification notice

This repository retains the ANIFLIX-specific implementation and adds features based on the public FileStore-Yato / Codeflix-Bots FileStore project. The public project incorporates work from the FileStoreBot base repository by ArihantSharma.

Upstream references:

- https://github.com/Codeflix-Bots/FileStore
- https://github.com/ArihantSharma/FileStoreBot

The upstream `LICENSE` is retained. This notice preserves attribution and does not imply endorsement by the upstream authors.

The integration is implemented as an additive feature layer on the original ANIFLIX Pyrogram client. It does not run Yato's separate plugin tree. Telegram archive messages remain the actual media store. MongoDB is used for the runtime state, metadata, link map, user controls, archive-channel registry and scheduled delivery deletions. The SQLite-to-Mongo migration utility reads old backups read-only and does not delete or rewrite them.
