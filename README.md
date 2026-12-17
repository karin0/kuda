# Kuda

A Telegram bot that saves the files its owner forwards to it. Forward a video, a file,
a photo, music, a voice message, a video note or a sticker to the bot, and it has a
local Bot API server download the file and moves the file into a download directory.

A batch of forwarded files shares one status message, which shows the file being
downloaded with its progress and speed, and for a batch of several files, the bytes of
the whole batch done so far. A file whose size Telegram did not give is left out of
that total, which then starts with `>` and shows no bar. The message ends as the number and total size
of the saved files. While files of the batch wait, the bot keeps the message at the
bottom of the chat, sending it again below newer messages and deleting the old one. A
file that failed is listed there with its reason. The Retry button under the message
queues the failed files again, and so does forwarding a failed file once more.

A file is saved as `<name> [<file_unique_id>].<extension>`, where the name is the one
its sender gave it. A file without one is named after the time its message was sent,
which for a forwarded message is the time of the original. Telegram
gives a file the same `file_unique_id` every time it is sent, so the bot answers a file
whose id is already in a name of the download directory with that name and does not
download it again. Renaming a saved file keeps this working as long as the bracketed
id stays at the end of its name, before the extension, and deleting the file lets the
bot download it again. The bot replies to each forwarded file with the name it saves
the file under, so searching the chat for the id in a saved file's name finds the
message the file came from. The reply leaves out the extension of a file without a
name of its own, which only the download decides.

## Requirements

Kuda needs a [local Bot API server](https://core.telegram.org/bots/api#using-a-local-bot-api-server)
started with `--local`, which downloads files of any size that Telegram allows. The
directory where the server keeps this bot's files, named after the bot's token, has to
be visible to Kuda on the filesystem of the download directory, since Kuda moves each
file with a rename. Kuda needs write access to the subdirectories that the server
stores completed files in (`videos`, `animations`, `documents`, `photos`, `music`,
`voice`, `video_notes` and `stickers`) and read access to `temp`.

The server deletes downloaded files that stay in its directory, so a file Kuda failed
to move has to be retried before the server removes it, or it is downloaded again.

## Configuration

Kuda reads its environment:

- `TELEGRAM_BOT_TOKEN`, required.
- `TELEGRAM_API_BASE_URL`, required, the address of the local Bot API server, such as
  `http://127.0.0.1:8081`.
- `OWNER_ID`, required, the id of the one Telegram user the bot serves. The bot reads
  only its private chat with that user.
- `SERVER_DIR`, required, the server's directory for this bot as Kuda sees it.
- `DOWNLOAD_DIR`, required, where the files are saved.
- `DB_PATH`, defaulting to `kuda.db` in the working directory, the SQLite database of
  the files still to download.

## Running

```sh
cargo build --release
target/release/kuda
```

Kuda logs to the journal when it runs as a systemd service, and to stderr elsewhere.
`RUST_LOG` sets the level. At the info level, Kuda logs each queued file with the id of
the message it arrived in and, for a forward, the sender of the original: a user's id,
a hidden user's name, a group's chat id, or a channel's chat id with the message id of
the post. Searching the log for the `file_unique_id` in a file's name finds that line,
which tells where the file came from. Kuda also logs the size of each saved file, how
long its download took and its average speed. The files that are waiting or failed are
in the database, so a restarted bot continues with them, and it also receives what was
forwarded while it was down.

## Checks

See `./check.sh`.
