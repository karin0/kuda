# Design

## Contract with the Bot API server

The Bot API server does the downloading. Kuda calls `getFile`, and a server started
with `--local` answers once the whole file is on its disk, with the absolute path of
the file on the server's own filesystem. That path contains the bot's token as one directory, and the
part after it is the same under `SERVER_DIR`, so Kuda works when the server runs in a
container that mounts the directory elsewhere.

As read from the source of the server and not measured, the server closes an HTTP
connection that has waited 500 seconds for its answer, and goes on downloading. Kuda
therefore calls `getFile` again after a connection ends without an answer, for up to
two hours per file, and each call waits for the download that is already running.

While the server downloads a file, the file grows in `temp` of the bot's directory.
Kuda reads the size of the file written last in `temp` as the progress, which is exact
because Kuda asks for one file at a time. As read from the source of TDLib and not measured, the server gives all files of one
Telegram data center a shared download budget and serves them one after another, so
asking for several at once would finish a batch no sooner.

The server treats its directory as a cache and deletes files from it on its own, so
Kuda moves each file out with a rename that keeps an existing target, which needs both
directories on one filesystem.

## Files of a message

Each message gives Kuda one file. A live photo holds a still and a short video, and its
message also carries the still as `photo` for clients that predate live photos, so Kuda
saves the still alone. Saving the video too would make one message queue several files,
which every reply about a forwarded file would then have to cover.

## State

The main thread owns the database and every decision. One thread polls for updates,
and one thread per download waits for `getFile`, and both only hand their results to
the main thread over a channel. The poller asks for the next updates only after the
main thread sent it the next offset, which the main thread does once the tasks of the
updates before are in the database. Telegram therefore forgets an update only when
its file is queued, and a file forwarded right before a crash arrives again.

A task is deleted when its file is saved, and the download directory is the only
record of saved files: the `file_unique_id` in each name. Before a download starts,
Kuda looks for that id in the directory. This check also completes a task whose file
was moved right before a crash, and it is why the database has no table of saved
files that could disagree with the directory.

A batch is one status message and the tasks that report to it. A task joins the newest
batch of its chat and topic that still has a task waiting, or starts a new one. The
batch counts its saved files and their bytes, since their tasks are gone. A failed
task stays with its reason until the owner presses Retry on its batch or forwards the
file again.

While a task of a batch waits, its status message stays below every other message of
its chat and topic, where the owner sees it. Once a message lands below it, such as a
forwarded file or a reply of the bot, Kuda sends the text as a new message by the end
of the poll and then deletes the old one. A new batch gets its first status message
the same way, so files forwarded together show their replies first and one status
message below them. A bot cannot read the history of a chat, so Kuda knows only the
messages it received and sent since it started, and compares their ids, which grow
in the order the messages are sent.

The text of a download is replaced every few seconds, so one that Telegram refuses is
only logged. A summary or a queue notice stays until the batch changes, so a batch
whose text Telegram refused is marked `stale` and shown again after each poll until
Telegram takes it.
