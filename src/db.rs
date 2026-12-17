//! The files still to save, which outlive the process, and the status message each
//! batch of them reports to.

use std::path::Path;

use rusqlite::{Connection, OptionalExtension, Result, Row, params};

/// A file to save.
pub struct Task {
    pub id: i64,
    pub batch: i64,
    /// The `file_unique_id`, which is the same every time the file is sent.
    pub unique: String,
    /// The `file_id` that `getFile` takes.
    pub file: String,
    /// The name its sender gave it, or the time it was sent.
    pub label: String,
    /// Whether `label` is a name its sender gave it.
    pub named: bool,
    pub size: Option<u64>,
}

/// A task as it arrives, before it has an id.
pub struct Arrival<'a> {
    pub unique: &'a str,
    pub file: &'a str,
    pub label: &'a str,
    pub named: bool,
    pub size: Option<u64>,
}

/// Where a batch's status message stands.
pub struct Place {
    pub chat: i64,
    pub topic: Option<i64>,
    /// The status message, which a new batch lacks until the end of the poll that
    /// made it.
    pub message: Option<i64>,
}

/// How far a batch has come.
#[derive(Default)]
pub struct Tally {
    pub saved: u64,
    pub bytes: u64,
    pub waiting: u64,
    /// The bytes of the waiting files whose size Telegram gave.
    pub expected: u64,
    /// Whether `expected` leaves out a waiting file that has no size from Telegram.
    pub partial: bool,
    /// The label and the reason of each failed task.
    pub failed: Vec<(String, String)>,
}

pub fn open(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS batch (
            id      INTEGER PRIMARY KEY,
            chat    INTEGER NOT NULL,
            topic   INTEGER,
            message INTEGER,
            saved   INTEGER NOT NULL DEFAULT 0,
            bytes   INTEGER NOT NULL DEFAULT 0,
            stale   INTEGER NOT NULL DEFAULT 0
        ) STRICT;
        CREATE TABLE IF NOT EXISTS task (
            id      INTEGER PRIMARY KEY,
            batch   INTEGER NOT NULL REFERENCES batch (id),
            uniq    TEXT NOT NULL UNIQUE,
            file    TEXT NOT NULL,
            label   TEXT NOT NULL,
            named   INTEGER NOT NULL,
            size    INTEGER,
            error   TEXT
        ) STRICT;",
    )?;
    Ok(conn)
}

/// Whether the file `unique` has a task.
pub fn queued(conn: &Connection, unique: &str) -> Result<bool> {
    conn.query_one(
        "SELECT EXISTS (SELECT 1 FROM task WHERE uniq = ?1)",
        [unique],
        |row| row.get(0),
    )
}

/// The newest batch at a place that still has a task waiting, which a new task joins.
pub fn open_batch(conn: &Connection, chat: i64, topic: Option<i64>) -> Result<Option<i64>> {
    conn.query_one(
        "SELECT max(batch.id) FROM batch JOIN task ON task.batch = batch.id
            WHERE chat = ?1 AND topic IS ?2 AND error IS NULL",
        params![chat, topic],
        |row| row.get(0),
    )
}

pub fn new_batch(conn: &Connection, chat: i64, topic: Option<i64>) -> Result<i64> {
    conn.execute(
        "INSERT INTO batch (chat, topic) VALUES (?1, ?2)",
        params![chat, topic],
    )?;
    Ok(conn.last_insert_rowid())
}

pub fn add_task(conn: &Connection, batch: i64, task: &Arrival<'_>) -> Result<()> {
    conn.execute(
        "INSERT INTO task (batch, uniq, file, label, named, size) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            batch,
            task.unique,
            task.file,
            task.label,
            task.named,
            task.size
        ],
    )?;
    Ok(())
}

/// The waiting task that arrived first.
pub fn next(conn: &Connection) -> Result<Option<Task>> {
    conn.query_one(
        "SELECT id, batch, uniq, file, label, named, size FROM task
            WHERE error IS NULL ORDER BY id LIMIT 1",
        [],
        task,
    )
    .optional()
}

fn task(row: &Row<'_>) -> Result<Task> {
    Ok(Task {
        id: row.get(0)?,
        batch: row.get(1)?,
        unique: row.get(2)?,
        file: row.get(3)?,
        label: row.get(4)?,
        named: row.get(5)?,
        size: row.get(6)?,
    })
}

/// Counts a task's file of `bytes` as saved and forgets the task.
pub fn save(conn: &Connection, task: &Task, bytes: u64) -> Result<()> {
    let tx = conn.unchecked_transaction()?;
    tx.execute("DELETE FROM task WHERE id = ?1", [task.id])?;
    tx.execute(
        "UPDATE batch SET saved = saved + 1, bytes = bytes + ?2 WHERE id = ?1",
        params![task.batch, bytes],
    )?;
    tx.commit()
}

pub fn fail(conn: &Connection, task: &Task, reason: &str) -> Result<()> {
    conn.execute(
        "UPDATE task SET error = ?2 WHERE id = ?1",
        params![task.id, reason],
    )?;
    Ok(())
}

/// Puts the failed tasks of a batch back in the queue and returns how many they were.
pub fn retry(conn: &Connection, batch: i64) -> Result<usize> {
    conn.execute(
        "UPDATE task SET error = NULL WHERE batch = ?1 AND error IS NOT NULL",
        [batch],
    )
}

/// Puts the failed task of the file `unique` back in the queue with `file`, the
/// `file_id` it arrived with again, and returns it. A `file_id` belongs to one bot, so
/// the stored one may be of a bot that has been replaced since.
pub fn retry_file(conn: &Connection, unique: &str, file: &str) -> Result<Option<Task>> {
    conn.query_one(
        "UPDATE task SET error = NULL, file = ?2 WHERE uniq = ?1 AND error IS NOT NULL
            RETURNING id, batch, uniq, file, label, named, size",
        [unique, file],
        task,
    )
    .optional()
}

pub fn place(conn: &Connection, batch: i64) -> Result<Place> {
    conn.query_one(
        "SELECT chat, topic, message FROM batch WHERE id = ?1",
        [batch],
        |row| {
            Ok(Place {
                chat: row.get(0)?,
                topic: row.get(1)?,
                message: row.get(2)?,
            })
        },
    )
}

/// The batch whose status message is `message` of `chat`.
pub fn batch_at(conn: &Connection, chat: i64, message: i64) -> Result<Option<i64>> {
    conn.query_one(
        "SELECT id FROM batch WHERE chat = ?1 AND message = ?2",
        [chat, message],
        |row| row.get(0),
    )
    .optional()
}

/// Records the message a batch reports to from now on.
pub fn move_batch(conn: &Connection, batch: i64, message: i64) -> Result<()> {
    conn.execute(
        "UPDATE batch SET message = ?2 WHERE id = ?1",
        [batch, message],
    )?;
    Ok(())
}

pub fn tally(conn: &Connection, batch: i64) -> Result<Tally> {
    let (saved, bytes) = conn.query_one(
        "SELECT saved, bytes FROM batch WHERE id = ?1",
        [batch],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let (waiting, expected, sized): (u64, u64, u64) = conn.query_one(
        "SELECT count(*), coalesce(sum(size), 0), count(size) FROM task
            WHERE batch = ?1 AND error IS NULL",
        [batch],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let failed = conn
        .prepare(
            "SELECT label, error FROM task WHERE batch = ?1 AND error IS NOT NULL ORDER BY id",
        )?
        .query_map([batch], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_>>()?;
    Ok(Tally {
        saved,
        bytes,
        waiting,
        expected,
        partial: sized < waiting,
        failed,
    })
}

/// Records whether the status message of a batch lacks the batch's current text.
pub fn set_stale(conn: &Connection, batch: i64, stale: bool) -> Result<()> {
    conn.execute(
        "UPDATE batch SET stale = ?2 WHERE id = ?1",
        params![batch, stale],
    )?;
    Ok(())
}

/// The batches whose status message lacks their current text.
pub fn stale(conn: &Connection) -> Result<Vec<i64>> {
    conn.prepare("SELECT id FROM batch WHERE stale ORDER BY id")?
        .query_map([], |row| row.get(0))?
        .collect()
}

/// The batches that have a task waiting.
pub fn open_batches(conn: &Connection) -> Result<Vec<i64>> {
    conn.prepare("SELECT DISTINCT batch FROM task WHERE error IS NULL ORDER BY batch")?
        .query_map([], |row| row.get(0))?
        .collect()
}

/// Forgets a batch that has no task left and whose status message shows its summary.
pub fn close(conn: &Connection, batch: i64) -> Result<()> {
    conn.execute(
        "DELETE FROM batch WHERE id = ?1 AND NOT stale
            AND NOT EXISTS (SELECT 1 FROM task WHERE batch = ?1)",
        [batch],
    )?;
    Ok(())
}

/// How many tasks wait.
pub fn waiting(conn: &Connection) -> Result<u64> {
    conn.query_one("SELECT count(*) FROM task WHERE error IS NULL", [], |row| {
        row.get(0)
    })
}
