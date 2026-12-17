//! The bot run against a stand-in for a local Bot API server, which keeps the bot's
//! files in a directory of the test and answers `getFile` when the test says so.

use std::collections::VecDeque;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::TempDir;

const PATIENCE: Duration = Duration::from_secs(20);
const STEP: Duration = Duration::from_millis(10);
/// How long the server holds a poll open with nothing to report.
const HOLD: Duration = Duration::from_secs(1);
const TOKEN: &str = "123:secret";
const OWNER: i64 = 7;
const STRANGER: i64 = 8;
const CLOSED: u16 = 0;
/// The status of a batch whose one file, `clip.mp4` of 9 bytes, starts downloading.
const STARTING: &str = "clip.mp4\n░░░░░░░░░░ 0% · 0 B / 9 B";

/// One call the bot made, as the server saw it.
#[derive(Clone)]
struct Call {
    method: String,
    /// The request, with the id the server gave the message that `sendMessage` sent.
    body: Value,
}

#[derive(Default)]
struct State {
    calls: Vec<Call>,
    /// The updates Telegram still holds, which a poll past them confirms.
    updates: Vec<Value>,
    last_update: i64,
    /// The id of the newest message of any chat, which the server numbers in the
    /// order they are sent.
    last_message: i64,
    /// The status and the answer of each coming `getFile`, which waits for one. The
    /// status `CLOSED` closes the connection with no answer.
    fetches: VecDeque<(u16, Value)>,
    /// What the coming calls of `sendMessage` and `editMessageText` get before the
    /// server takes each again: a refusal, or `None` for a call it takes.
    refusals: VecDeque<Option<(u16, Value)>>,
    /// Messages deleted by the owner or the bot, which take no edit or deletion.
    deleted: Vec<i64>,
}

struct World {
    root: TempDir,
    base: String,
    state: Arc<Mutex<State>>,
}

/// The running bot, stopped when the test lets go of it.
struct Bot(Child);

impl Bot {
    /// Whether the bot ended by itself in success.
    #[track_caller]
    fn ended(&mut self) -> bool {
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Some(status) = self.0.try_wait().expect("the bot's state") {
                return status.success();
            }
            assert!(Instant::now() < deadline, "the bot never ended");
            thread::sleep(STEP);
        }
    }
}

impl Drop for Bot {
    fn drop(&mut self) {
        self.0.kill().expect("the bot killed");
        self.0.wait().expect("the bot reaped");
    }
}

impl World {
    fn new() -> Self {
        let root = tempfile::tempdir().expect("a directory");
        fs::create_dir_all(root.path().join("bot-api").join(TOKEN).join("videos"))
            .expect("the server's directory");
        fs::create_dir(root.path().join("saved")).expect("the download directory");
        let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
        let base = format!("http://{}", listener.local_addr().expect("an address"));
        let state = Arc::new(Mutex::new(State::default()));
        let shared = Arc::clone(&state);
        thread::spawn(move || {
            for stream in listener.incoming() {
                let (stream, state) = (stream.expect("a connection"), Arc::clone(&shared));
                thread::spawn(move || answer(stream, &state));
            }
        });
        Self { root, base, state }
    }

    fn bot(&self) -> Bot {
        Bot(self.command().spawn().expect("the bot"))
    }

    /// The bot as the tests run it, with its environment.
    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_kuda"));
        command
            .env("TELEGRAM_BOT_TOKEN", TOKEN)
            .env("TELEGRAM_API_BASE_URL", &self.base)
            .env("OWNER_ID", OWNER.to_string())
            .env("SERVER_DIR", self.served(""))
            .env("DOWNLOAD_DIR", self.root.path().join("saved"))
            .env("DB_PATH", self.root.path().join("kuda.db"))
            .env("TZ", "UTC")
            .env("RUST_LOG", "error")
            .stdin(Stdio::null())
            .stdout(Stdio::null());
        command
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("the state")
    }

    fn deliver(&self, update: Value) {
        let mut state = self.state();
        state.last_update += 1;
        let mut update = update;
        update["update_id"] = json!(state.last_update);
        state.updates.push(update);
    }

    /// The messages `from` sends the bot in their private chat with it, all of which
    /// the next poll takes, and their ids.
    fn messages(&self, from: i64, contents: &[Value]) -> Vec<i64> {
        let mut state = self.state();
        (contents.iter())
            .map(|content| {
                state.last_message += 1;
                let id = state.last_message;
                let mut message = json!({
                    "message_id": id, "date": 0,
                    "chat": {"id": from}, "from": {"id": from, "first_name": "A"},
                });
                (message.as_object_mut().expect("an object"))
                    .extend(content.as_object().expect("an object").clone());
                state.last_update += 1;
                let update_id = state.last_update;
                (state.updates).push(json!({"update_id": update_id, "message": message}));
                id
            })
            .collect()
    }

    /// A message `from` sends the bot in their private chat with it, and its id.
    fn message(&self, from: i64, content: &Value) -> i64 {
        self.messages(from, std::slice::from_ref(content))[0]
    }

    /// A video the owner forwards, and the id of its message.
    fn video(&self, unique: &str, name: &str, size: u64) -> i64 {
        self.message(OWNER, &video(unique, name, size))
    }

    /// The owner presses the button under `message_id`.
    fn press(&self, message_id: i64) {
        self.deliver(json!({"callback_query": {
            "id": "a press", "data": "retry",
            "from": {"id": OWNER, "first_name": "A"},
            "message": {"message_id": message_id, "date": 0, "chat": {"id": OWNER}},
        }}));
    }

    fn served(&self, relative: &str) -> PathBuf {
        (self.root.path().join("bot-api").join(TOKEN)).join(relative)
    }

    fn saved(&self, name: &str) -> PathBuf {
        self.root.path().join("saved").join(name)
    }

    /// The server completes a download as `relative` of the bot's directory, holding
    /// `content`, and answers the waiting `getFile` with its own path to the file.
    fn complete(&self, relative: &str, content: &str) {
        fs::write(self.served(relative), content).expect("the downloaded file");
        self.fetched(
            200,
            json!({"ok": true, "result": {
                "file_path": format!("/var/lib/telegram-bot-api/{TOKEN}/{relative}"),
            }}),
        );
    }

    /// Telegram refuses the bot's next message or edit with `status`.
    fn refuse(&self, status: u16, description: &str, retry_after: Option<u64>) {
        self.state().refusals.push_back(Some((
            status,
            json!({"ok": false, "error_code": status, "description": description,
                "parameters": {"retry_after": retry_after}}),
        )));
    }

    /// Telegram takes the bot's next message or edit, before the refusals that follow.
    fn take(&self) {
        self.state().refusals.push_back(None);
    }

    fn fetched(&self, status: u16, answer: Value) {
        self.state().fetches.push_back((status, answer));
    }

    /// What `find` makes of the calls so far, once it makes something of them.
    #[track_caller]
    fn wait<T>(&self, what: &str, find: impl Fn(&[Call]) -> Option<T>) -> T {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let calls = self.state().calls.clone();
            if let Some(found) = find(&calls) {
                return found;
            }
            assert!(Instant::now() < deadline, "{what} never came");
            thread::sleep(STEP);
        }
    }

    /// The call of a killed bot takes this answer, which leaves the next one for the
    /// bot started after it.
    fn answer_the_killed(&self) {
        self.fetched(
            400,
            json!({"ok": false, "error_code": 400, "description": "Bad Request"}),
        );
        self.wait("the answer taken", |_| {
            self.state().fetches.is_empty().then_some(())
        });
    }

    /// The body of the `nth` call of `method`, counted from 0.
    #[track_caller]
    fn nth(&self, method: &str, nth: usize) -> Value {
        self.wait(&format!("{method} #{nth}"), |calls| {
            (calls.iter().filter(|call| call.method == method))
                .nth(nth)
                .map(|call| call.body.clone())
        })
    }

    /// The body of the `nth` call, counted from 0, that sends or edits a message to
    /// `text`.
    #[track_caller]
    fn nth_shown(&self, text: &str, nth: usize) -> Value {
        self.wait(text, |calls| {
            (calls.iter())
                .filter(|call| call.body["text"] == text)
                .nth(nth)
                .map(|call| call.body.clone())
        })
    }

    /// The body of the first call that sends or edits a message to `text`.
    #[track_caller]
    fn shown(&self, text: &str) -> Value {
        self.nth_shown(text, 0)
    }

    /// How many calls the bot has made so far.
    fn mark(&self) -> usize {
        self.state().calls.len()
    }

    /// The body of the first edit the bot made after the first `mark` calls.
    #[track_caller]
    fn edited_since(&self, mark: usize) -> Value {
        self.wait("an edit", |calls| {
            (calls[mark..].iter())
                .find(|call| call.method == "editMessageText")
                .map(|call| call.body.clone())
        })
    }

    fn count(&self, method: &str) -> usize {
        (self.state().calls.iter())
            .filter(|call| call.method == method)
            .count()
    }
}

/// The content of a message with a video.
fn video(unique: &str, name: &str, size: u64) -> Value {
    json!({"video": {
        "file_id": format!("id of {unique}"), "file_unique_id": unique,
        "file_name": name, "file_size": size,
    }})
}

/// Reads one request and answers it as the Bot API server would.
fn answer(mut stream: TcpStream, state: &Mutex<State>) {
    let mut request = Vec::new();
    let mut chunk = [0; 4096];
    let (head, body) = loop {
        let read = stream.read(&mut chunk).expect("a request");
        if read == 0 {
            // The bot was killed with the request half sent.
            return;
        }
        request.extend_from_slice(&chunk[..read]);
        let text = String::from_utf8_lossy(&request);
        if let Some((head, body)) = text.split_once("\r\n\r\n")
            && body.len() >= length(head)
        {
            break (head.to_owned(), body.to_owned());
        }
    };
    let path = head.split(' ').nth(1).expect("a path");
    let method = path
        .strip_prefix(&format!("/bot{TOKEN}/"))
        .expect("a call with the token");
    let mut body: Value = serde_json::from_str(&body).expect("a JSON body");
    let recorded = |body: &Value| {
        (state.lock().expect("the state").calls).push(Call {
            method: method.to_owned(),
            body: body.clone(),
        });
    };
    let refusal = if matches!(method, "sendMessage" | "editMessageText") {
        (state.lock().expect("the state").refusals)
            .pop_front()
            .flatten()
    } else {
        None
    };
    if method != "sendMessage" || refusal.is_some() {
        recorded(&body);
    }
    let (status, answer) = match method {
        "getUpdates" => (200, json!({"ok": true, "result": poll(state, &body)})),
        "getFile" => fetch(state),
        _ if let Some(refusal) = refusal => refusal,
        "sendMessage" => {
            let id = {
                let mut state = state.lock().expect("the state");
                state.last_message += 1;
                state.last_message
            };
            body["message_id"] = json!(id);
            recorded(&body);
            (200, json!({"ok": true, "result": {"message_id": id}}))
        }
        "editMessageText" | "deleteMessage" => {
            let id = body["message_id"].as_i64().expect("a message id");
            let mut state = state.lock().expect("the state");
            if state.deleted.contains(&id) {
                let action = if method == "deleteMessage" {
                    "delete"
                } else {
                    "edit"
                };
                (
                    400,
                    json!({"ok": false, "error_code": 400,
                        "description": format!("Bad Request: message to {action} not found")}),
                )
            } else if method == "deleteMessage" {
                state.deleted.push(id);
                (200, json!({"ok": true, "result": true}))
            } else {
                (200, json!({"ok": true, "result": {"message_id": id}}))
            }
        }
        "answerCallbackQuery" => (200, json!({"ok": true, "result": true})),
        other => panic!("an unexpected call of {other}"),
    };
    if status == CLOSED {
        return;
    }
    let answer = answer.to_string();
    // The bot may have been killed while the call waited.
    let _ = write!(
        stream,
        "HTTP/1.1 {status} Answer\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{answer}",
        answer.len()
    );
}

fn length(head: &str) -> usize {
    head.lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse().expect("a length"))
        })
        .unwrap_or_default()
}

/// Forgets the updates before the offset of the poll, and answers with the rest once
/// there are some or the poll has been held long enough.
fn poll(state: &Mutex<State>, body: &Value) -> Value {
    let offset = body["offset"].as_i64().expect("an offset");
    let deadline = Instant::now() + HOLD;
    loop {
        {
            let mut state = state.lock().expect("the state");
            (state.updates).retain(|update| update["update_id"].as_i64() >= Some(offset));
            if !state.updates.is_empty() || Instant::now() >= deadline {
                return json!(state.updates);
            }
        }
        thread::sleep(STEP);
    }
}

/// Waits for the test to say how the download ended.
fn fetch(state: &Mutex<State>) -> (u16, Value) {
    let deadline = Instant::now() + PATIENCE * 2;
    loop {
        if let Some(fetched) = state.lock().expect("the state").fetches.pop_front() {
            return fetched;
        }
        assert!(Instant::now() < deadline, "a getFile was never answered");
        thread::sleep(STEP);
    }
}

#[test]
fn a_forwarded_video_is_moved_into_the_download_directory_under_its_tagged_name() {
    let world = World::new();
    let _bot = world.bot();
    let forwarded = world.video("U1", "clip.mp4", 9);

    let queued = world.nth("sendMessage", 0);
    assert_eq!(queued["text"], "Queued: clip [U1].mp4");
    assert_eq!(queued["chat_id"], OWNER);
    assert_eq!(queued["reply_parameters"]["message_id"], forwarded);
    // Nothing else is being downloaded, so the status shows the download at once.
    let status = world.nth("sendMessage", 1);
    assert_eq!(status["text"], STARTING);
    assert!(status.get("reply_parameters").is_none(), "{status}");
    assert_eq!(world.nth("getFile", 0)["file_id"], "id of U1");

    world.complete("videos/file_0.mp4", "the video");
    assert_eq!(
        world.shown("Saved 1 file, 9 B")["message_id"],
        status["message_id"]
    );
    assert_eq!(
        fs::read_to_string(world.saved("clip [U1].mp4")).expect("the saved file"),
        "the video"
    );
    assert!(!world.served("videos/file_0.mp4").exists());
}

#[test]
fn an_update_is_confirmed_once_its_file_is_queued() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "clip.mp4", 9);
    let (queued, confirmed) = world.wait("the poll past the update", |calls| {
        let position = |found: &dyn Fn(&Call) -> bool| calls.iter().position(found);
        Some((
            position(&|call| call.body["text"] == STARTING)?,
            position(&|call| call.method == "getUpdates" && call.body["offset"] == 2)?,
        ))
    });
    assert!(queued < confirmed);
}

#[test]
fn a_photo_is_saved_in_its_largest_size_under_the_time_it_was_sent() {
    let world = World::new();
    let _bot = world.bot();
    fs::create_dir(world.served("photos")).expect("the server's directory");
    world.message(
        OWNER,
        &json!({"date": 86_400 + 3723, "photo": [
            {"file_id": "small", "file_unique_id": "S1", "file_size": 1},
            {"file_id": "large", "file_unique_id": "L1", "file_size": 5},
        ]}),
    );
    assert_eq!(
        world.nth("sendMessage", 0)["text"],
        "Queued: 1970-01-02 01-02-03 [L1]"
    );
    assert_eq!(world.nth("getFile", 0)["file_id"], "large");
    world.complete("photos/file_0.jpg", "photo");
    world.shown("Saved 1 file, 5 B");
    assert!(world.saved("1970-01-02 01-02-03 [L1].jpg").exists());
}

#[test]
fn a_forwarded_file_without_a_name_is_saved_under_the_time_its_original_was_sent() {
    let world = World::new();
    let _bot = world.bot();
    fs::create_dir(world.served("voice")).expect("the server's directory");
    world.message(
        OWNER,
        &json!({
            "date": 86_400 * 400,
            "forward_origin": {"type": "hidden_user", "date": 86_400 + 3723, "sender_user_name": "A"},
            "voice": {"file_id": "note", "file_unique_id": "V1", "file_size": 5},
        }),
    );
    world.nth("getFile", 0);
    world.complete("voice/file_0.oga", "voice");
    world.shown("Saved 1 file, 5 B");
    assert!(world.saved("1970-01-02 01-02-03 [V1].oga").exists());
}

#[test]
fn a_sticker_is_saved_under_the_time_it_was_sent() {
    let world = World::new();
    let _bot = world.bot();
    fs::create_dir(world.served("stickers")).expect("the server's directory");
    world.message(
        OWNER,
        &json!({
            "date": 86_400 + 3723,
            "sticker": {"file_id": "cat", "file_unique_id": "S1", "file_size": 5, "emoji": "😺"},
        }),
    );
    world.nth("getFile", 0);
    world.complete("stickers/file_0.webp", "cat");
    world.shown("Saved 1 file, 3 B");
    assert!(world.saved("1970-01-02 01-02-03 [S1].webp").exists());
}

#[test]
fn a_download_shows_how_much_of_the_file_is_in_the_servers_temp_directory() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "clip.mp4", 1000);
    world.nth("getFile", 0);
    fs::create_dir(world.served("temp")).expect("the server's directory");
    fs::write(world.served("temp/AbCdEf"), [0; 500]).expect("half of the file");

    world.wait("half of the file shown", |calls| {
        calls.iter().find_map(|call| {
            (call.body["text"].as_str()?)
                .starts_with("clip.mp4\n▓▓▓▓▓░░░░░ 50% · 500 B / 1000 B")
                .then_some(())
        })
    });

    fs::rename(
        world.served("temp/AbCdEf"),
        world.served("videos/file_0.mp4"),
    )
    .expect("the download completed");
    world.complete("videos/file_0.mp4", "the whole video");
    world.shown("Saved 1 file, 15 B");
}

#[test]
fn files_forwarded_at_once_get_their_replies_above_one_status_message() {
    let world = World::new();
    let _bot = world.bot();
    world.messages(
        OWNER,
        &[video("U1", "one.mp4", 3), video("U2", "two.mp4", 3)],
    );
    assert_eq!(world.nth("sendMessage", 0)["text"], "Queued: one [U1].mp4");
    assert_eq!(world.nth("sendMessage", 1)["text"], "Queued: two [U2].mp4");
    let status = world.nth("sendMessage", 2);
    assert_eq!(
        status["text"],
        "one.mp4\n░░░░░░░░░░ 0% · 0 B / 3 B\n1/2 · ░░░░░░░░░░ 0% · 0 B / 6 B"
    );

    world.nth("getFile", 0);
    world.complete("videos/file_0.mp4", "one");
    world.nth("getFile", 1);
    world.complete("videos/file_1.mp4", "two");
    let summary = world.shown("Saved 2 files, 6 B");
    assert_eq!(summary["message_id"], status["message_id"]);

    // A summary stays where it is.
    world.message(OWNER, &json!({"text": "hi"}));
    world.wait("the poll past the message", |calls| {
        (calls.iter())
            .find(|call| call.method == "getUpdates" && call.body["offset"] == 4)
            .map(drop)
    });
    assert_eq!(world.count("sendMessage"), 4);
    assert_eq!(world.count("deleteMessage"), 0);
}

#[test]
fn a_batch_with_a_file_of_unknown_size_shows_the_total_it_knows_as_a_lower_bound_without_a_bar() {
    let world = World::new();
    let _bot = world.bot();
    world.messages(
        OWNER,
        &[
            video("U1", "one.mp4", 3),
            json!({"video": {"file_id": "id of U2", "file_unique_id": "U2"}}),
        ],
    );
    assert_eq!(
        world.nth("sendMessage", 2)["text"],
        "one.mp4\n░░░░░░░░░░ 0% · 0 B / 3 B\n1/2 · 0 B / >3 B"
    );
}

#[test]
fn files_forwarded_during_a_download_join_its_status_message_which_moves_below_them() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "one.mp4", 3);
    let first = world.nth("sendMessage", 1)["message_id"].clone();
    world.nth("getFile", 0);
    world.messages(
        OWNER,
        &[video("U2", "two.mp4", 3), video("U1", "one again.mp4", 3)],
    );
    assert_eq!(world.nth("sendMessage", 2)["text"], "Queued: two [U2].mp4");
    assert_eq!(world.nth("sendMessage", 3)["text"], "Already queued");
    let moved = world.nth("sendMessage", 4);
    let text = moved["text"].as_str().expect("a text");
    assert!(
        text.starts_with("one.mp4\n") && text.ends_with("\n1/2 · ░░░░░░░░░░ 0% · 0 B / 6 B"),
        "{text}"
    );
    assert_eq!(world.nth("deleteMessage", 0)["message_id"], first);

    world.complete("videos/file_0.mp4", "one");
    world.nth("getFile", 1);
    world.complete("videos/file_1.mp4", "two");
    let summary = world.shown("Saved 2 files, 6 B");
    assert_eq!(summary["message_id"], moved["message_id"]);
    assert!(world.saved("one [U1].mp4").exists());
    assert!(world.saved("two [U2].mp4").exists());
    assert_eq!(world.count("deleteMessage"), 1);
}

#[test]
fn a_status_message_the_owner_deleted_during_a_download_comes_back_below_the_next_file() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "one.mp4", 3);
    let first = world.nth("sendMessage", 1)["message_id"].clone();
    world.state().deleted.push(first.as_i64().expect("an id"));
    world.nth("getFile", 0);
    world.video("U2", "two.mp4", 3);
    let moved = world.nth("sendMessage", 3);
    assert_eq!(world.nth("deleteMessage", 0)["message_id"], first);

    world.complete("videos/file_0.mp4", "one");
    world.nth("getFile", 1);
    world.complete("videos/file_1.mp4", "two");
    let summary = world.shown("Saved 2 files, 6 B");
    assert_eq!(summary["message_id"], moved["message_id"]);
}

#[test]
fn downloads_shorter_than_a_tick_leave_their_status_message_to_the_summary() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "one.mp4", 3);
    world.nth("getFile", 0);
    world.video("U2", "two.mp4", 3);
    world.wait("the poll past the second file", |calls| {
        (calls.iter())
            .find(|call| call.method == "getUpdates" && call.body["offset"] == 3)
            .map(drop)
    });

    world.complete("videos/file_0.mp4", "one");
    world.nth("getFile", 1);
    world.complete("videos/file_1.mp4", "two");
    world.shown("Saved 2 files, 6 B");
    assert_eq!(world.count("editMessageText"), 1);
}

#[test]
fn a_file_already_in_the_download_directory_is_not_fetched_again() {
    let world = World::new();
    fs::write(world.saved("renamed [U1].mkv"), "").expect("a saved file");
    let _bot = world.bot();
    world.video("U1", "clip.mp4", 9);
    assert_eq!(
        world.nth("sendMessage", 0)["text"],
        "Already saved as renamed [U1].mkv"
    );
    // The bot answers in order, so it has decided on the video by now.
    world.message(OWNER, &json!({"text": "hi"}));
    world.nth("sendMessage", 1);
    assert_eq!(world.count("getFile"), 0);
}

#[test]
fn only_the_private_chat_with_the_owner_is_served_and_a_message_without_a_file_gets_a_hint() {
    let world = World::new();
    let _bot = world.bot();
    world.message(
        STRANGER,
        &json!({"video": {"file_id": "F", "file_unique_id": "U0"}}),
    );
    world.message(
        OWNER,
        &json!({
            "chat": {"id": -100},
            "video": {"file_id": "G", "file_unique_id": "U1"},
        }),
    );
    let text = world.message(OWNER, &json!({"text": "hi"}));
    let hint = world.nth("sendMessage", 0);
    assert_eq!(hint["reply_parameters"]["message_id"], text);
    assert!(
        hint["text"]
            .as_str()
            .expect("a text")
            .starts_with("Forward me"),
        "{hint}"
    );
    assert_eq!(world.count("getFile"), 0);
}

#[test]
fn an_owner_that_is_no_user_stops_the_bot() {
    let world = World::new();
    let mut bot = Bot((world.command().env("OWNER_ID", "-100"))
        .spawn()
        .expect("the bot"));
    assert!(!bot.ended());
}

#[test]
fn a_failed_file_is_listed_with_a_button_that_fetches_it_again() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "clip.mp4", 9);
    world.nth("getFile", 0);
    world.fetched(
        400,
        json!({"ok": false, "error_code": 400, "description": "Bad Request: wrong file_id"}),
    );
    let failed = world.shown("Failed:\n• clip.mp4: 400 Bad Request: wrong file_id");
    assert_eq!(
        failed["reply_markup"]["inline_keyboard"][0][0]["callback_data"],
        "retry"
    );
    let status = failed["message_id"].as_i64().expect("an id");

    let mark = world.mark();
    world.press(status);
    let restarted = world.edited_since(mark);
    assert_eq!(restarted["text"], STARTING);
    assert_eq!(restarted["message_id"], status);
    assert!(restarted.get("reply_markup").is_none(), "{restarted}");
    world.nth("answerCallbackQuery", 0);
    world.nth("getFile", 1);
    world.fetched(
        200,
        json!({"ok": true, "result": {"file_path": "/elsewhere/videos/file_0.mp4"}}),
    );
    world.shown(
        "Failed:\n• clip.mp4: file_path /elsewhere/videos/file_0.mp4 is outside the bot's directory",
    );

    world.press(status);
    world.nth("getFile", 2);
    world.complete("videos/file_0.mp4", "the video");
    world.shown("Saved 1 file, 9 B");
    assert!(world.saved("clip [U1].mp4").exists());
}

#[test]
fn a_file_the_server_did_not_leave_where_it_said_fails_with_both_paths() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "clip.mp4", 9);
    world.nth("getFile", 0);
    world.fetched(
        200,
        json!({"ok": true, "result": {
            "file_path": format!("/var/lib/telegram-bot-api/{TOKEN}/videos/gone.mp4"),
        }}),
    );
    let failed = world.wait("the failure", |calls| {
        calls.iter().find_map(|call| {
            let text = call.body["text"].as_str()?;
            text.starts_with("Failed:").then(|| text.to_owned())
        })
    });
    assert!(failed.contains("videos/gone.mp4 to "), "{failed}");
    assert!(failed.contains("clip [U1].mp4"), "{failed}");
    assert!(!failed.contains(TOKEN), "{failed}");
}

#[test]
fn a_waiting_file_is_fetched_again_after_a_restart() {
    let world = World::new();
    let bot = world.bot();
    world.video("U1", "clip.mp4", 9);
    world.nth("getFile", 0);
    world.wait("the poll past the update", |calls| {
        (calls.iter())
            .find(|call| call.method == "getUpdates" && call.body["offset"] == 2)
            .map(drop)
    });
    drop(bot);
    world.answer_the_killed();

    let _bot = world.bot();
    world.nth("getFile", 1);
    world.complete("videos/file_0.mp4", "the video");
    world.shown("Saved 1 file, 9 B");
    assert!(world.saved("clip [U1].mp4").exists());
    assert_eq!(world.count("sendMessage"), 2);
}

#[test]
fn a_download_the_server_went_on_with_during_a_restart_counts_its_speed_from_the_restart() {
    let world = World::new();
    let bot = world.bot();
    world.video("U1", "clip.mp4", 1000);
    world.nth("getFile", 0);
    world.nth("sendMessage", 1);
    drop(bot);
    world.answer_the_killed();
    fs::create_dir(world.served("temp")).expect("the server's directory");
    fs::write(world.served("temp/AbCdEf"), [0; 500]).expect("half of the file");

    let _bot = world.bot();
    assert_eq!(
        world.nth("editMessageText", 0)["text"],
        "clip.mp4\n▓▓▓▓▓░░░░░ 50% · 500 B / 1000 B · 0 B/s"
    );
}

#[test]
fn a_file_moved_before_a_stop_is_counted_after_the_restart() {
    let world = World::new();
    let bot = world.bot();
    world.video("U1", "clip.mp4", 9);
    world.nth("getFile", 0);
    world.nth("sendMessage", 1);
    drop(bot);
    world.answer_the_killed();
    fs::write(world.saved("clip [U1].mp4"), "the video").expect("the moved file");

    let _bot = world.bot();
    world.shown("Saved 1 file, 9 B");
    assert_eq!(world.count("getFile"), 1);
}

#[test]
fn a_summary_for_a_deleted_status_message_is_sent_as_a_new_message() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "clip.mp4", 9);
    let status = world.nth("sendMessage", 1)["message_id"].clone();
    world.state().deleted.push(status.as_i64().expect("an id"));
    world.nth("getFile", 0);
    world.complete("videos/file_0.mp4", "the video");
    assert_eq!(world.nth("sendMessage", 2)["text"], "Saved 1 file, 9 B");
}

#[test]
fn a_download_that_outlasts_the_servers_connection_is_waited_for_again() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "clip.mp4", 9);
    // The client gives up on a call after three connections, and the bot calls again.
    for _ in 0..3 {
        world.fetched(CLOSED, Value::Null);
    }
    world.nth("getFile", 3);
    world.complete("videos/file_0.mp4", "the video");
    world.shown("Saved 1 file, 9 B");
}

#[test]
fn a_failed_file_forwarded_again_is_fetched_again_by_its_new_file_id() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "clip.mp4", 9);
    world.nth("getFile", 0);
    world.fetched(
        400,
        json!({"ok": false, "error_code": 400, "description": "Bad Request: wrong file_id"}),
    );
    let failed = world.shown("Failed:\n• clip.mp4: 400 Bad Request: wrong file_id");

    let forwarded = world.message(
        OWNER,
        &json!({"video": {
            "file_id": "new id of U1", "file_unique_id": "U1",
            "file_name": "clip.mp4", "file_size": 9,
        }}),
    );
    let retrying = world.nth("sendMessage", 2);
    assert_eq!(retrying["text"], "Retrying: clip [U1].mp4");
    assert_eq!(retrying["reply_parameters"]["message_id"], forwarded);
    // The reply came after the status message, which moves below it.
    let moved = world.nth("sendMessage", 3);
    assert_eq!(moved["text"], STARTING);
    assert_eq!(
        world.nth("deleteMessage", 0)["message_id"],
        failed["message_id"]
    );
    assert_eq!(world.nth("getFile", 1)["file_id"], "new id of U1");
    world.complete("videos/file_0.mp4", "the video");
    let summary = world.shown("Saved 1 file, 9 B");
    assert_eq!(summary["message_id"], moved["message_id"]);
}

#[test]
fn a_file_of_another_topic_during_a_download_waits_in_a_status_message_of_its_own() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "clip.mp4", 9);
    world.nth("getFile", 0);
    world.shown(STARTING);
    world.message(
        OWNER,
        &json!({
            "message_thread_id": 3, "is_topic_message": true,
            "video": {"file_id": "id of U2", "file_unique_id": "U2", "file_size": 3},
        }),
    );
    let queued = world.shown("Queued: 1 file");
    assert_eq!(queued["message_thread_id"], 3);
    // A message in another topic leaves the status message of the first where it is.
    assert_eq!(world.count("sendMessage"), 4);
    assert_eq!(world.count("deleteMessage"), 0);
}

#[test]
fn a_summary_telegram_refuses_for_a_while_is_shown_at_the_next_poll() {
    let world = World::new();
    let _bot = world.bot();
    world.video("U1", "clip.mp4", 9);
    world.nth("getFile", 0);
    world.shown(STARTING);
    world.refuse(429, "Too Many Requests: retry after 60", Some(60));
    world.complete("videos/file_0.mp4", "the video");
    world.nth_shown("Saved 1 file, 9 B", 1);
}

#[test]
fn a_status_message_telegram_refuses_for_a_while_is_sent_at_the_next_poll() {
    let world = World::new();
    let _bot = world.bot();
    world.take();
    world.refuse(429, "Too Many Requests: retry after 60", Some(60));
    world.video("U1", "clip.mp4", 9);
    world.nth("getFile", 0);
    let status = world.nth_shown(STARTING, 1);
    world.complete("videos/file_0.mp4", "the video");
    let summary = world.shown("Saved 1 file, 9 B");
    assert_eq!(summary["message_id"], status["message_id"]);
}

#[test]
fn a_file_whose_reply_fails_for_a_while_arrives_again() {
    let world = World::new();
    let mut bot = world.bot();
    for _ in 0..3 {
        world.refuse(502, "Bad Gateway", None);
    }
    world.video("U1", "clip.mp4", 9);
    assert!(!bot.ended());
    drop(bot);

    let _bot = world.bot();
    assert_eq!(world.nth("sendMessage", 3)["text"], "Queued: clip [U1].mp4");
    world.nth("getFile", 0);
}

#[test]
fn a_file_in_a_chat_that_takes_no_message_is_dropped() {
    let world = World::new();
    let _bot = world.bot();
    world.refuse(403, "Forbidden: bot was blocked by the user", None);
    world.video("U1", "clip.mp4", 9);
    world.wait("the poll past the update", |calls| {
        (calls.iter())
            .find(|call| call.method == "getUpdates" && call.body["offset"] == 2)
            .map(drop)
    });
    assert_eq!(world.count("getFile"), 0);
}
