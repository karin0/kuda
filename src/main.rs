//! A Telegram bot that saves the files its owner forwards to it. A local Bot API server
//! downloads each file, and the bot moves it from the server's directory into the
//! download directory.

mod db;
mod name;
mod status;

use std::collections::HashMap;
use std::env;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use jiff::tz::TimeZone;
use rusqlite::Connection;
use rustix::fs::{CWD, RenameFlags, renameat_with};
use telegrafo::{
    AnswerCallbackQuery, Button, CallbackQuery, Client, Content, DeleteMessage, EditMessageText,
    Error, File, GetFile, Keyboard, Message, Method, ReplyMarkup, ReplyParameters, SendMessage,
    Update,
};

/// How long the server may take to download one file, which covers the largest file of
/// 4 GB at 0.6 MB/s.
const FETCH: Duration = Duration::from_hours(2);
/// How often the status message of a download is rewritten.
const TICK: Duration = Duration::from_secs(3);
/// How long Telegram holds a poll open while nothing arrives.
const POLL: u64 = 30;
const BACKOFF: Duration = Duration::from_secs(2);
const LONGEST_BACKOFF: Duration = Duration::from_mins(5);

const RETRY: &str = "retry";
const HINT: &str = "Forward me a video, a file, a photo, music, a voice message, a video note or a sticker, and I save it.";

enum Event {
    Updates(Vec<Update>),
    Fetched(Result<File, Error>),
}

struct App {
    conn: Connection,
    client: Arc<Client>,
    events: Sender<Event>,
    owner: i64,
    /// The directory the Bot API server keeps this bot's files in, as this host sees
    /// it. It is on the filesystem of `saved`, so a file moves between them as a rename.
    served: PathBuf,
    saved: PathBuf,
    /// The component of a `file_path` that ends the server's own path to `served`.
    token: String,
    zone: TimeZone,
    fetching: Option<Fetch>,
    /// The newest message at each chat and topic other than a status message, of those
    /// the bot saw since it started, since a bot cannot read the history of a chat.
    newest: HashMap<(i64, Option<i64>), i64>,
}

/// The one download in progress, and the last measurement of it.
struct Fetch {
    task: db::Task,
    started: Instant,
    last: Measurement,
    due: Instant,
}

struct Measurement {
    /// The bytes on disk.
    got: u64,
    at: Instant,
    /// Bytes per second since the measurement before.
    speed: Option<u64>,
}

impl Fetch {
    /// A download that starts with `got` bytes on disk, which the server may have
    /// downloaded while the bot was down.
    fn new(task: db::Task, got: u64) -> Self {
        let now = Instant::now();
        Self {
            task,
            started: now,
            last: Measurement {
                got,
                at: now,
                speed: None,
            },
            due: now + TICK,
        }
    }

    /// Records that `got` bytes are on disk now.
    fn measure(&mut self, got: u64) {
        let now = Instant::now();
        let speed = (got.checked_sub(self.last.got))
            .map(|grown| per_second(grown, now.duration_since(self.last.at)));
        (self.last, self.due) = (
            Measurement {
                got,
                at: now,
                speed,
            },
            now + TICK,
        );
    }

    fn progress(&self) -> status::Progress<'_> {
        status::Progress {
            label: &self.task.label,
            got: self.last.got,
            size: self.task.size,
            speed: self.last.speed,
        }
    }
}

fn per_second(bytes: u64, time: Duration) -> u64 {
    let millis = time.as_millis().max(1);
    u64::try_from(u128::from(bytes) * 1000 / millis).unwrap_or(u64::MAX)
}

/// The file a message carries.
struct Media<'a> {
    file: &'a str,
    unique: &'a str,
    name: Option<&'a str>,
    size: Option<u64>,
}

impl<'a> Media<'a> {
    fn of(message: &'a Message) -> Option<Self> {
        let named = |file: &'a String, unique: &'a String, name: &'a Option<String>, size| Self {
            file,
            unique,
            name: name.as_deref(),
            size,
        };
        // A message with an animation carries it as a document as well.
        let media = (message.document.as_ref())
            .map(|f| named(&f.file_id, &f.file_unique_id, &f.file_name, f.file_size))
            .or_else(|| {
                (message.video.as_ref())
                    .map(|f| named(&f.file_id, &f.file_unique_id, &f.file_name, f.file_size))
            })
            .or_else(|| {
                (message.audio.as_ref())
                    .map(|f| named(&f.file_id, &f.file_unique_id, &f.file_name, f.file_size))
            })
            .or_else(|| {
                (message.voice.as_ref())
                    .map(|f| named(&f.file_id, &f.file_unique_id, &None, f.file_size))
            })
            .or_else(|| {
                (message.video_note.as_ref())
                    .map(|f| named(&f.file_id, &f.file_unique_id, &None, f.file_size))
            })
            .or_else(|| {
                (message.sticker.as_ref())
                    .map(|f| named(&f.file_id, &f.file_unique_id, &None, f.file_size))
            })
            .or_else(|| {
                // The largest size of a photo is the last.
                (message.photo.last())
                    .map(|f| named(&f.file_id, &f.file_unique_id, &None, f.file_size))
            })?;
        if name::is_unique_id(media.unique) {
            Some(media)
        } else {
            log::warn!("message {}: unreadable file_unique_id", message.id);
            None
        }
    }
}

impl App {
    fn update(&mut self, update: &Update) -> Result<()> {
        if let Some(message) = &update.message
            && message.chat.id == self.owner
        {
            self.message(message)?;
        }
        if let Some(query) = &update.callback_query
            && query.from.id == self.owner
        {
            self.press(query)?;
        }
        Ok(())
    }

    fn message(&mut self, message: &Message) -> Result<()> {
        self.landed(message.chat.id, message.topic(), message.id);
        let Some(media) = Media::of(message) else {
            self.reply(message, HINT);
            return Ok(());
        };
        if let Some(path) = name::saved(&self.saved, media.unique)? {
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            self.reply(message, &format!("Already saved as {name}"));
            return Ok(());
        }
        if let Some(task) = db::retry_file(&self.conn, media.unique, media.file)? {
            let name = name::tagged(&task.label, task.named, &task.unique, None);
            self.reply(message, &format!("Retrying: {name}"));
            return self.resume(task.batch);
        }
        if db::queued(&self.conn, media.unique)? {
            self.reply(message, "Already queued");
            return Ok(());
        }
        // The date of a forwarded message is the time of the forwarding.
        let sent = (message.origin.as_ref()).map_or(message.date, |origin| origin.date);
        let (label, named) = match media.name.and_then(name::clean) {
            Some(name) => (name, true),
            None => (name::moment(sent, &self.zone)?, false),
        };
        let (chat, topic) = (message.chat.id, message.topic());
        let queued = format!(
            "Queued: {}",
            name::tagged(&label, named, media.unique, None)
        );
        // The reply is what the owner finds by searching the chat for a saved file's
        // name, so a file is queued only once its reply is sent. A chat that takes no
        // message from the bot cannot be told so either. Any other failure ends the
        // process with the update unconfirmed, so the file arrives again.
        match self.answer(message, &queued) {
            Ok(()) => {}
            Err(
                error @ Error::Rejected {
                    code: 400 | 403, ..
                },
            ) => {
                log::error!("{label} dropped, no reply in {chat}: {error}");
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
        let tx = self.conn.unchecked_transaction()?;
        let batch = match db::open_batch(&tx, chat, topic)? {
            Some(batch) => batch,
            // `refresh` sends its status message below the replies of the poll.
            None => db::new_batch(&tx, chat, topic)?,
        };
        db::add_task(
            &tx,
            batch,
            &db::Arrival {
                unique: media.unique,
                file: media.file,
                label: &label,
                named,
                size: media.size,
            },
        )?;
        tx.commit()?;
        let forwarded = (message.origin.as_ref())
            .map_or_default(|origin| format!(", forwarded from {}", sender(&origin.sender)));
        log::info!(
            "queued [{}] from message {}{forwarded}",
            media.unique,
            message.id
        );
        if self.fetching.is_none() {
            self.advance()?;
        }
        Ok(())
    }

    /// A press on the button under a batch's status message.
    fn press(&mut self, query: &CallbackQuery) -> Result<()> {
        if query.data.as_deref() == Some(RETRY)
            && let Some(message) = &query.message
            && let Some(batch) = db::batch_at(&self.conn, message.chat.id, message.id)?
            && db::retry(&self.conn, batch)? > 0
        {
            self.resume(batch)?;
        }
        if let Err(error) = self.client.send(&AnswerCallbackQuery {
            callback_query_id: &query.id,
        }) {
            log::warn!("answerCallbackQuery: {error}");
        }
        Ok(())
    }

    /// Shows that tasks of `batch` wait again, and starts on them when nothing is
    /// being downloaded.
    fn resume(&mut self, batch: i64) -> Result<()> {
        if self.fetching.is_none() {
            self.advance()?;
            if self.fetching.is_none() {
                // Each file of the batch was in the download directory already, and
                // the batch's summary shows that.
                return Ok(());
            }
        }
        self.show(batch, &db::tally(&self.conn, batch)?)
    }

    /// Shows again each text other than a download's that Telegram did not take, and
    /// moves the status message of each batch with files waiting below the messages
    /// that came after it, which sends the first status message of a new batch.
    fn refresh(&self) -> Result<()> {
        for batch in db::stale(&self.conn)? {
            self.show(batch, &db::tally(&self.conn, batch)?)?;
            db::close(&self.conn, batch)?;
        }
        for batch in db::open_batches(&self.conn)? {
            if !self.at_bottom(&db::place(&self.conn, batch)?) {
                self.show(batch, &db::tally(&self.conn, batch)?)?;
            }
        }
        Ok(())
    }

    /// Records that `message` is at `chat` and `topic`, and is not a status message.
    fn landed(&mut self, chat: i64, topic: Option<i64>, message: i64) {
        let newest = self.newest.entry((chat, topic)).or_insert(message);
        *newest = message.max(*newest);
    }

    /// Whether the status message at `place` is below every other message there that
    /// the bot knows of. Message ids grow in the order the messages are sent.
    fn at_bottom(&self, place: &db::Place) -> bool {
        place.message.is_some_and(|message| {
            (self.newest.get(&(place.chat, place.topic))).is_none_or(|newest| *newest < message)
        })
    }

    /// Starts the download of the first waiting task.
    fn advance(&mut self) -> Result<()> {
        while let Some(task) = db::next(&self.conn)? {
            // The process stopped between moving the file and recording it.
            if let Some(path) = name::saved(&self.saved, &task.unique)? {
                self.settle(&task, Ok(path.metadata()?.len()))?;
                continue;
            }
            let (client, events, file) = (
                Arc::clone(&self.client),
                self.events.clone(),
                task.file.clone(),
            );
            thread::spawn(move || {
                let deadline = Instant::now() + FETCH;
                let fetched = loop {
                    match client.request(GetFile::NAME, FETCH, |request| {
                        request.send_json(GetFile { file_id: &file })
                    }) {
                        // The server closes a connection that has waited 500 seconds
                        // for its answer and goes on downloading, and the next call
                        // waits for the same download.
                        Err(Error::Transport(_)) if Instant::now() < deadline => {}
                        fetched => break fetched,
                    }
                };
                // The receiver lives until the process exits.
                let _ = events.send(Event::Fetched(fetched));
            });
            self.fetching = Some(Fetch::new(task, self.on_disk()));
            break;
        }
        Ok(())
    }

    /// The server answered for the download in progress.
    fn fetched(&mut self, fetched: Result<File, Error>) -> Result<()> {
        let Fetch { task, started, .. } = self.fetching.take().expect("a download in progress");
        let outcome = fetched
            .map_err(anyhow::Error::from)
            .and_then(|file| self.keep(&task, &file, started.elapsed()))
            // A path under the server's directory can hold the token.
            .map_err(|error| format!("{error:#}").replace(&self.token, "***"));
        self.settle(&task, outcome)?;
        self.advance()
    }

    /// Moves the file the server downloaded for `task` in `took` into the download
    /// directory and returns its size.
    fn keep(&self, task: &db::Task, file: &File, took: Duration) -> Result<u64> {
        let path = file.file_path.as_deref().context("no file_path")?;
        let relative = path
            .split_once(&format!("/{}/", self.token))
            .map(|(_, relative)| Path::new(relative))
            .filter(|relative| {
                (relative.components()).all(|component| matches!(component, Component::Normal(_)))
            })
            .with_context(|| {
                format!(
                    "file_path {} is outside the bot's directory",
                    path.replace(&self.token, "***")
                )
            })?;
        let served = relative.file_name().unwrap_or_default().to_string_lossy();
        let from = self.served.join(relative);
        let name = name::tagged(&task.label, task.named, &task.unique, Some(&served));
        let to = self.saved.join(&name);
        // A hard link would keep an existing file as well, but the kernel refuses one to
        // a file of another user that the linker cannot write, which the server's can be.
        renameat_with(CWD, &from, CWD, &to, RenameFlags::NOREPLACE)
            .with_context(|| format!("{} to {}", from.display(), to.display()))?;
        let bytes = to.metadata()?.len();
        log::info!(
            "saved {name}: {} in {took:.1?}, {}/s",
            status::bytes(bytes),
            status::bytes(per_second(bytes, took))
        );
        Ok(bytes)
    }

    /// Records how `task` ended, and once its batch has no task waiting, rewrites the
    /// status message as the batch's summary.
    fn settle(&self, task: &db::Task, outcome: Result<u64, String>) -> Result<()> {
        match outcome {
            Ok(bytes) => db::save(&self.conn, task, bytes)?,
            Err(reason) => {
                log::warn!("{}: {reason}", task.label);
                db::fail(&self.conn, task, &reason)?;
            }
        }
        let tally = db::tally(&self.conn, task.batch)?;
        if tally.waiting == 0 {
            self.show(task.batch, &tally)?;
            db::close(&self.conn, task.batch)?;
        }
        Ok(())
    }

    /// Measures the download in progress and rewrites its status message.
    fn tick(&mut self) -> Result<()> {
        let got = self.on_disk();
        let fetch = self.fetching.as_mut().expect("a download in progress");
        fetch.measure(got);
        let batch = fetch.task.batch;
        self.show(batch, &db::tally(&self.conn, batch)?)
    }

    /// The bytes of the download in progress that are on disk.
    fn on_disk(&self) -> u64 {
        growing(&self.served.join("temp"))
            .inspect_err(|error| log::warn!("progress: {error}"))
            .unwrap_or_default()
    }

    /// Shows `batch` with its tally and the progress of its file being downloaded. The
    /// status message of a batch with files waiting stays below the other messages of
    /// its place, where the owner sees it, so the text replaces it with a new message
    /// once another message came after it. Otherwise the text is edited into it, or
    /// sent as a new message where Telegram no longer takes the old one, as after the
    /// owner deleted it.
    fn show(&self, batch: i64, tally: &db::Tally) -> Result<()> {
        let place = db::place(&self.conn, batch)?;
        let progress = (self.fetching.as_ref())
            .filter(|fetch| fetch.task.batch == batch)
            .map(Fetch::progress);
        let text = status::render(tally, progress.as_ref());
        let button = || {
            status::retryable(tally).then(|| {
                ReplyMarkup::Keyboard(Keyboard {
                    inline_keyboard: vec![vec![Button {
                        text: "Retry".to_owned(),
                        callback_data: Some(RETRY.to_owned()),
                    }]],
                })
            })
        };
        let kept = (place.message).filter(|_| tally.waiting == 0 || self.at_bottom(&place));
        let shown = match kept {
            Some(message) => match self.client.send(&EditMessageText {
                chat_id: place.chat,
                message_id: message,
                content: Content::Text(&text),
                reply_markup: button(),
            }) {
                Ok(_) => true,
                Err(Error::Rejected { description, .. })
                    if description.contains("message is not modified") =>
                {
                    true
                }
                Err(error @ Error::Rejected { code: 400, .. }) => {
                    log::warn!("status of batch {batch}: {error}, sending a new one");
                    self.post(batch, &place, None, &text, button())?
                }
                Err(error) => {
                    log::warn!("status of batch {batch}: {error}");
                    false
                }
            },
            None => self.post(batch, &place, place.message, &text, button())?,
        };
        // The text of a download is replaced within seconds. Any other text stays, so
        // one that did not arrive is shown again by `refresh`.
        if progress.is_none() {
            db::set_stale(&self.conn, batch, !shown)?;
        }
        Ok(())
    }

    /// Sends `text` as the status message of `batch` at `place`, deletes `replaced`,
    /// the message it replaces, and returns whether Telegram took the text.
    fn post(
        &self,
        batch: i64,
        place: &db::Place,
        replaced: Option<i64>,
        text: &str,
        markup: Option<ReplyMarkup<'_>>,
    ) -> Result<bool> {
        let sent = match self.client.send(&SendMessage {
            reply_markup: markup,
            ..SendMessage::new(place.chat, place.topic, text)
        }) {
            Ok(sent) => sent,
            Err(error) => {
                log::warn!("status of batch {batch}: {error}");
                return Ok(false);
            }
        };
        db::move_batch(&self.conn, batch, sent.id)?;
        // Telegram refuses to delete a message sent more than 48 hours ago, which then
        // stays with its last text.
        if let Some(replaced) = replaced
            && let Err(error) = self.client.send(&DeleteMessage {
                chat_id: place.chat,
                message_id: replaced,
            })
        {
            log::warn!("status of batch {batch}: deleting {replaced}: {error}");
        }
        Ok(true)
    }

    /// Replies to `to` with `text`.
    fn answer(&mut self, to: &Message, text: &str) -> Result<(), Error> {
        let sent = self.client.send(&SendMessage {
            reply_parameters: Some(replying(to)),
            ..SendMessage::new(to.chat.id, to.topic(), text)
        })?;
        self.landed(to.chat.id, to.topic(), sent.id);
        Ok(())
    }

    fn reply(&mut self, to: &Message, text: &str) {
        if let Err(error) = self.answer(to, text) {
            log::warn!("reply to {}: {error}", to.id);
        }
    }
}

/// The sender of the original of a forwarded message, as the log names it.
fn sender(sender: &telegrafo::Sender) -> String {
    use telegrafo::Sender;
    match sender {
        Sender::User { user } => format!("user {}", user.id),
        Sender::HiddenUser { name } => format!("{name:?}"),
        Sender::Chat { chat } => format!("chat {}", chat.id),
        Sender::Channel { chat, message_id } => {
            format!("message {message_id} of chat {}", chat.id)
        }
        Sender::Other => "an unknown sender".to_owned(),
    }
}

fn replying(to: &Message) -> ReplyParameters {
    ReplyParameters {
        message_id: to.id,
        allow_sending_without_reply: true,
    }
}

/// The size of the file that was written last in `temp`, where the server keeps a
/// download until it is complete.
fn growing(temp: &Path) -> io::Result<u64> {
    let Some(entries) = present(fs::read_dir(temp))? else {
        return Ok(0);
    };
    let mut newest = None;
    for entry in entries {
        let Some(file) = present(entry?.metadata())? else {
            continue;
        };
        let written = (file.modified()?, file.len());
        if file.is_file() && newest.is_none_or(|newest| newest < written) {
            newest = Some(written);
        }
    }
    Ok(newest.map_or(0, |(_, size)| size))
}

/// What a look into `temp` found, or `None` where it is gone: the server creates the
/// directory at its first download, and moves a file out of it once it is complete.
fn present<T>(found: io::Result<T>) -> io::Result<Option<T>> {
    match found {
        Ok(found) => Ok(Some(found)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Polls for updates from each offset the main thread sends, which it sends once the
/// updates before that offset are stored, so Telegram forgets only stored updates.
fn poll(client: &Client, offsets: &Receiver<i64>, events: &Sender<Event>) {
    let mut wait = BACKOFF;
    for offset in offsets {
        let updates = loop {
            match client.get_updates(offset, POLL) {
                Ok(updates) => break updates,
                Err(error) => {
                    log::warn!("getUpdates: {error}, retrying in {wait:?}");
                    thread::sleep(wait);
                    wait = LONGEST_BACKOFF.min(wait * 2);
                }
            }
        };
        wait = BACKOFF;
        if events.send(Event::Updates(updates)).is_err() {
            return;
        }
    }
}

fn var(name: &'static str) -> Result<String> {
    env::var(name).context(name)
}

/// The owner, whose private chat with the bot has the owner's id. A group or a channel
/// has a negative id.
fn owner() -> Result<i64> {
    let owner = var("OWNER_ID")?.parse().context("OWNER_ID")?;
    ensure!(owner > 0, "OWNER_ID: {owner} is not the id of a user");
    Ok(owner)
}

fn directory(name: &'static str) -> Result<PathBuf> {
    let path = PathBuf::from(var(name)?);
    ensure!(
        path.is_dir(),
        "{name}: {} is not a directory",
        path.display()
    );
    Ok(path)
}

fn main() -> Result<()> {
    krr_logger::init!()?;
    let token = var("TELEGRAM_BOT_TOKEN")?;
    let client = Arc::new(Client::new(&var("TELEGRAM_API_BASE_URL")?, &token));
    let (events, inbox) = mpsc::channel();
    let (offsets, confirmed) = mpsc::channel();
    let mut app = App {
        conn: db::open(Path::new(
            env::var("DB_PATH").as_deref().unwrap_or("kuda.db"),
        ))?,
        client: Arc::clone(&client),
        events: events.clone(),
        owner: owner()?,
        served: directory("SERVER_DIR")?,
        saved: directory("DOWNLOAD_DIR")?,
        token,
        zone: TimeZone::system(),
        fetching: None,
        newest: HashMap::new(),
    };
    log::info!("{} files waiting", db::waiting(&app.conn)?);
    app.advance()?;
    app.refresh()?;

    thread::spawn(move || poll(&client, &confirmed, &events));
    let mut offset = 0;
    offsets.send(offset)?;
    loop {
        let event = match app.fetching.as_ref().map(|fetch| fetch.due) {
            Some(due) => match inbox.recv_timeout(due.saturating_duration_since(Instant::now())) {
                Ok(event) => Some(event),
                Err(RecvTimeoutError::Timeout) => None,
                Err(error) => return Err(error.into()),
            },
            None => Some(inbox.recv()?),
        };
        match event {
            Some(Event::Updates(updates)) => {
                for update in &updates {
                    app.update(update)?;
                    offset = update.id + 1;
                }
                // A poll ends at least every `POLL` seconds.
                app.refresh()?;
                offsets.send(offset)?;
            }
            Some(Event::Fetched(fetched)) => app.fetched(fetched)?,
            None => app.tick()?,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    #[test]
    fn the_log_names_the_sender_of_the_original_of_each_kind_of_forward() {
        let named = |origin: Value| {
            let origin: telegrafo::Origin = serde_json::from_value(origin).expect("an origin");
            sender(&origin.sender)
        };
        assert_eq!(
            named(json!({"type": "user", "date": 0, "sender_user": {"id": 5, "first_name": "A"}})),
            "user 5"
        );
        assert_eq!(
            named(json!({"type": "hidden_user", "date": 0, "sender_user_name": "B \"C\""})),
            r#""B \"C\"""#
        );
        assert_eq!(
            named(json!({"type": "chat", "date": 0, "sender_chat": {"id": -6}})),
            "chat -6"
        );
        assert_eq!(
            named(json!({"type": "channel", "date": 0, "chat": {"id": -1007}, "message_id": 8})),
            "message 8 of chat -1007"
        );
        assert_eq!(
            named(json!({"type": "bot", "date": 0})),
            "an unknown sender"
        );
    }
}
