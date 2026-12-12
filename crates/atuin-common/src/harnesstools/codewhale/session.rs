//! Codewhale sessions: one saved JSON per session, `sessions/<uuid>.json`, under
//! `$CODEWHALE_HOME` (`~/.codewhale`).
//!
//! Codewhale writes a session's snapshot when it publishes or checkpoints it (its
//! `codewhale_paths` layout): `{schema_version, metadata, messages, journal, ...}`. The fields
//! the reader takes:
//!
//! - `metadata`: the session's `id`, `title`, `model`, `model_provider`, `workspace`,
//!   `created_at` and `updated_at` (RFC 3339), and `total_tokens`, the call totals.
//! - `messages`: the transcript flat, `{role, content}` with blocks of type `text`, `thinking`,
//!   `tool_use` and `tool_result` (an Anthropic-like shape). `messages` is the branch the
//!   session resumes; `journal` holds the tree behind it (`entries[].id`/`parent_id`), which the
//!   reader skips — sync sees a fork of a Codewhale session as a session of its own anyway.
//! - `turn_outcomes` (checkpoints only): a turn that failed, as an error row.
//!
//! Everything else is bookkeeping, skipped: `schema_version`, `journal` (the rows `messages`
//! covers, with no timestamps of their own), `leaf_id`, `artifacts`, `work_state` and the
//! `cost` accounting inside `metadata`.
//!
//! **Timestamps.** No message carries one. The reader stamps every row with the session's
//! `updated_at`: capture stores each row as soon as it has a timestamp, and a snapshot is one
//! write, so all of a snapshot's rows arriving with the session's latest update is the closest
//! the file says. The `title` row, and a failed turn's error row, are stamped with the file's
//! modification time, when they name their own moment.
//!
//! **Checkpoint.** A checkpoint's position is the message's index in `messages` (0-based), and
//! its digest is the row's id. Messages the file gains are appended (an index past a checkpoint
//! the file still holds is the same message it was taken after), and Codewhale rewriting a
//! snapshot drops nothing behind the resume point, so a read resumes in place; a snapshot whose
//! message at the checkpoint's index no longer is that row reads from the start, as the
//! contract says. A row of the reader's own (see the title below) sits past the last message.
//!
//! **Following.** The daemon hands a snapshot written again to a new read. That read goes on from
//! the message it last yielded, which the file still holds at its index, and yields only what
//! the file gained; one whose row at that position is no longer the one it read stores nothing
//! past it, and starts over instead.
//!
//! **Titles.** `metadata.title` is the session's name ("New Session" until Codewhale generates
//! one). The reader yields it as a synthetic row of its own whenever it changed — a
//! [`TitleSource::Generated`] title when the file was written, and the same content-addressed
//! row on every re-read, as the reader template does. It closes the read, past the messages it
//! names, so a checkpoint taken at it leaves no message behind it.
//!
//! **No usage per call.** The file records no per-message token counts; `metadata.total_tokens`
//! is the session's aggregate, which the reader leaves out (a per-row `Usage` would count the
//! session's every row at its total).
//!
//! [`TitleSource::Generated`]: crate::harnesstools::session::model::TitleSource::Generated

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use async_stream::stream;
use futures::{Stream, StreamExt};
use jiff::Timestamp;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::watch;
use typed_builder::TypedBuilder;

use crate::fs::tree_watcher::{FileStat, TreeWatcher};
use crate::harnesstools::codewhale::Codewhale;
use crate::harnesstools::resume;
use crate::harnesstools::session::model::{
    Content, MessageId, Role, StopReason, TitleChange, TitleSource, ToolCallId, ToolResult, ToolUse,
};
use crate::harnesstools::session::synthetic::SYNTHETIC;
use crate::harnesstools::session::{
    Checkpoint, Listener, Message, MessageError, Observable, RuntimeError, Session, SessionId,
    Sessions, WatchError, modified_after, scan_sessions,
};
use crate::path::PathBufExt as _;
use crate::sync::BlockingPool;

/// The saved snapshot of a session, in the sessions directory.
pub(crate) const SESSION_FILE_EXT: &str = "json";

/// Codewhale's sessions directory: `<home>/sessions`.
pub(crate) fn sessions_dir() -> PathBuf {
    super::home().joined("sessions")
}

#[derive(Debug, Clone, TypedBuilder)]
pub struct CodewhaleSessions {
    #[builder(default, setter(strip_option, into))]
    root: Option<PathBuf>,
    /// Runs every file read of the sessions this finds.
    pool: BlockingPool,
}

impl CodewhaleSessions {
    fn resolve_root(&self) -> PathBuf {
        self.root.clone().unwrap_or_else(sessions_dir)
    }
}

/// The snapshot of session `id` under `root`, when it is there.
pub(crate) fn locate(root: &Path, id: &str) -> Option<PathBuf> {
    resume::is_plain_name(id).then(|| {
        let path = root.join(id).with_extension(SESSION_FILE_EXT);
        path.is_file().then_some(path)
    })?
}

impl Sessions for CodewhaleSessions {
    type Listener = CodewhaleListener;

    fn last_active(&self) -> Option<SystemTime> {
        crate::fs::newest_modified(self.resolve_root())
    }

    fn listener(&self) -> Result<CodewhaleListener, RuntimeError> {
        let root = self.resolve_root();
        if !root.is_dir() {
            return Err(RuntimeError::NotFound(root));
        }
        Ok(CodewhaleListener { root })
    }

    fn existing(
        &self,
    ) -> Result<
        impl Stream<Item = Result<CodewhaleSession, RuntimeError>> + Send + 'static,
        RuntimeError,
    > {
        let root = self.resolve_root();
        if !root.is_dir() {
            return Err(RuntimeError::NotFound(root));
        }
        let pool = self.pool.clone();
        Ok(stream! {
            let root_ref = root.clone();
            let scan = pool
                .run(move || {
                    scan_sessions(root, |path, is_file| {
                        is_snapshot(&root_ref, path)
                            .then(|| CodewhaleListener::open_session(path, is_file))
                            .flatten()
                    })
                })
                .await;
            match scan {
                Ok(sessions) => {
                    for session in sessions {
                        yield session;
                    }
                }
                Err(cancelled) => {
                    yield Err(RuntimeError::Io(std::io::Error::other(cancelled)));
                }
            }
        })
    }
}

impl Observable for Codewhale {
    type Sessions = CodewhaleSessions;

    fn sessions(&self, pool: BlockingPool) -> CodewhaleSessions {
        CodewhaleSessions::builder().pool(pool).build()
    }
}

#[derive(Debug, Clone)]
pub struct CodewhaleListener {
    root: PathBuf,
}

/// Whether `path` under the sessions directory `root` is a session's snapshot:
/// `<root>/<session>.json`. The runtime directories beside the files are Codewhale's own store
/// (`<id>/`), and so are the dot-named bookkeeping ones (`.journal-archive`, `.late-usage`,
/// `.reconcile`, `.set-aside`), and `checkpoints/<id>.json` is read as the same session through
/// its snapshot when Codewhale made one (see `open_session`).
fn is_snapshot(root: &Path, path: &Path) -> bool {
    let Ok(relative) = path.strip_prefix(root) else {
        return false;
    };
    let mut parts = relative.components();
    matches!(
        (parts.next(), parts.next()),
        (Some(first), None) if first.as_os_str().to_string_lossy().ends_with(".json")
    )
}

impl CodewhaleListener {
    /// The session id a snapshot is named with: the file's stem.
    fn session_id(path: &Path) -> Option<SessionId> {
        let stem = path.file_stem()?;
        Some(SessionId::from(stem.to_string_lossy().into_owned()))
    }

    /// Build a session for a snapshot at `path`, or `None`: not a snapshot, or its stem is not
    /// the plain name a session id has to be.
    fn open_session(path: &Path, is_file: bool) -> Option<CodewhaleSession> {
        if !is_file {
            return None;
        }
        let id = Self::session_id(path)?;
        Some(CodewhaleSession::open(id, path.to_path_buf()))
    }
}

impl Listener for CodewhaleListener {
    type Session = CodewhaleSession;

    /// Every snapshot as the watcher reports it. A snapshot written again is reported again,
    /// which replaces its session's old stream (see [`Listener::events`]): the new read starts
    /// from the stored checkpoint, and a snapshot Codewhale rewrites whole reads on correctly
    /// from it.
    fn watch(self) -> impl Stream<Item = Result<CodewhaleSession, WatchError>> + Send + 'static {
        let root = self.root;
        async_stream::stream! {
            // The watcher reports paths under the canonical root.
            let sessions = crate::path::AbsPathBuf::canonicalize(&root)
                .map_or_else(|_| root.clone(), PathBuf::from);
            let files = TreeWatcher::builder()
                .filter(move |path| is_snapshot(&sessions, path))
                .watch(&root);
            let mut files = match files {
                Ok(files) => files,
                Err(err) => {
                    yield Err(WatchError::from(err));
                    return;
                }
            };
            while let Some(file) = files.next().await {
                let (path, stat) = file.into_parts();
                let Some(id) = Self::session_id(&path) else { continue };
                yield Ok(CodewhaleSession {
                    id,
                    path: path.to_path_buf(),
                    changes: Some(stat),
                });
            }
        }
    }
}

/// A Codewhale session: its snapshot, as it stands, or following the file when the watcher gave
/// a change signal.
#[derive(Debug, Clone)]
pub struct CodewhaleSession {
    id: SessionId,
    path: PathBuf,
    /// Wakes the session's read when the snapshot changes; `None` reads it once.
    changes: Option<watch::Receiver<FileStat>>,
}

/// One parsed snapshot: what the reader reads before walking its messages.
#[derive(Debug, Default)]
struct Snapshot {
    /// The rows to yield, in file order, each with its id and the index it sits at.
    rows: Vec<CodewhaleMessage>,
    /// How many messages the file's `messages` array held: the position a reader-named row's
    /// checkpoint sits past.
    messages_len: usize,
}

/// One conversation row of a snapshot: a message, or a row of the reader's own (the title).
#[derive(Debug, Clone)]
pub struct CodewhaleMessage {
    /// The row's id: a journal entry's id where the file gives one, else content-addressed.
    id: Option<MessageId>,
    /// The index of this message in the file's `messages` array; `None` for a row of the
    /// reader's own (a title), which sits beside the tree (see the module docs).
    index: Option<usize>,
    /// The row before this one in `messages` (the branch the snapshot holds), under its own
    /// id, and `None` on a title or error row.
    parent_row: Option<MessageId>,
    role: Role,
    content: Vec<Content>,
    model: Option<String>,
    provider: Option<String>,
    /// The turn a model call's rows belong to, as the file's `turn_outcomes` name none: the
    /// reader keys one on the run of assistant rows before it, which capture counts once per
    /// call. `None` on user rows.
    turn_id: Option<String>,
    stop_reason: Option<StopReason>,
    title: Option<TitleChange>,
    /// The moment this row was written: the session's `updated_at` on a conversation row, the
    /// snapshot's modification time on a title or error row.
    at: Option<Timestamp>,
    cwd: Option<PathBuf>,
}

impl Message for CodewhaleMessage {
    fn id(&self) -> Option<MessageId> {
        self.id.clone()
    }

    fn role(&self) -> Role {
        self.role.clone()
    }

    fn timestamp(&self) -> Option<Timestamp> {
        self.at
    }

    fn content(&self) -> Vec<Content> {
        self.content.clone()
    }

    fn model(&self) -> Option<String> {
        self.model.clone()
    }

    fn provider(&self) -> Option<String> {
        self.provider.clone()
    }

    fn stop_reason(&self) -> Option<StopReason> {
        self.stop_reason.clone()
    }

    fn cwd(&self) -> Option<PathBuf> {
        self.cwd.clone()
    }

    fn parent_id(&self) -> Option<MessageId> {
        self.parent_row.clone()
    }

    fn turn_id(&self) -> Option<String> {
        self.turn_id.clone()
    }

    fn title(&self) -> Option<TitleChange> {
        self.title.clone()
    }
}

impl CodewhaleMessage {}

/// The message id of the message at `index` of a snapshot: the journal's id when the entry is
/// there, else a position-based one the reader makes.
///
/// A position-based id survives a re-read of the same file (the same index, the same message),
/// and a snapshot that only appends keeps it; a rewritten snapshot that moves rows mints ids
/// again, and the checkpoint's digest says whether a resume is in place anyway.
fn message_id(entries: &[Value], index: usize) -> MessageId {
    // The journal holds one entry per message of the branch, in order, where the writer kept
    // them (see the module docs): its `id` is the row's own.
    let id = entries
        .get(index)
        .filter(|entry| entry.get("kind").and_then(Value::as_str) == Some("message"))
        .and_then(|entry| entry.get("id"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty());
    match id {
        Some(id) => MessageId::from(id.to_owned()),
        None => MessageId::from(format!("{SYNTHETIC}idx-{index:08x}")),
    }
}

/// `{role, content}` message block types the reader reads. The rest (`Other`) passes through.
fn blocks(content: &Value) -> Vec<Content> {
    let Some(blocks) = content.as_array() else {
        return vec![Content::Other(content.clone())];
    };
    blocks
        .iter()
        .filter_map(|block| match block.get("type").and_then(Value::as_str) {
            Some("text") => block
                .get("text")
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
                .map(|text| Content::Text(text.to_owned())),
            Some("thinking") => block
                .get("thinking")
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
                .map(|text| Content::Reasoning(text.to_owned())),
            Some("tool_use") => Some(Content::ToolUse(ToolUse {
                id: ToolCallId::from(
                    block.get("id").and_then(Value::as_str).unwrap_or_default().to_owned(),
                ),
                name: block.get("name").and_then(Value::as_str).unwrap_or_default().to_owned(),
                input: block.get("input").cloned().unwrap_or(Value::Null),
            })),
            Some("tool_result") => Some(Content::ToolResult(ToolResult {
                call: ToolCallId::from(
                    block.get("tool_use_id").and_then(Value::as_str).unwrap_or_default().to_owned(),
                ),
                output: block.get("content").cloned().unwrap_or(Value::Null),
                error: block.get("is_error").and_then(Value::as_bool).unwrap_or(false),
            })),
            _ => Some(Content::Other(block.clone())),
        })
        .collect()
}

/// A snapshot that fails to read as one is an error, not a gap: the reader reports it rather
/// than skipping rows that may be there.
fn parse_error(path: &Path, reason: &str) -> MessageError {
    MessageError::Json(serde_json::Error::io(std::io::Error::other(format!(
        "{}: {reason}",
        path.display()
    ))))
}

impl CodewhaleSession {
    /// A session over the snapshot as it stands: its read ends at the file's end.
    #[must_use]
    pub fn open(id: SessionId, path: PathBuf) -> Self {
        Self {
            id,
            path,
            changes: None,
        }
    }

    /// The snapshot's rows and stamps, as the file says it now. The whole file is read at once:
    /// Codewhale writes a snapshot whole, and an index-based checkpoint only makes sense of
    /// `messages` as it now stands.
    fn read_snapshot(&self) -> Result<Snapshot, MessageError> {
        let bytes = std::fs::read(&self.path)
            .map_err(|e| parse_error(&self.path, &format!("could not be read: {e}")))?;
        #[derive(Deserialize)]
        struct Envelope {
            #[serde(default)]
            metadata: Value,
            #[serde(default)]
            messages: Value,
            #[serde(default)]
            journal: Value,
            #[serde(default)]
            turn_outcomes: Option<Value>,
        }
        let file: Envelope = serde_json::from_slice(&bytes)
            .map_err(|e| parse_error(&self.path, &format!("invalid session JSON: {e}")))?;

        let metadata = file.metadata.as_object().cloned().unwrap_or_default();
        let messages = file.messages.as_array().cloned().unwrap_or_default();
        let entries =
            file.journal.get("entries").and_then(Value::as_array).cloned().unwrap_or_default();
        let model = metadata.get("model").and_then(Value::as_str).map(str::to_owned);
        let provider = metadata.get("model_provider").and_then(Value::as_str).map(str::to_owned);
        let cwd = metadata.get("workspace").and_then(Value::as_str).map(PathBuf::from);
        // Every conversation row is stamped with the session's `updated_at` (see the module
        // docs); the fallback, for an unnamed field, is the file's modification time.
        let stamped_at = metadata
            .get("updated_at")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Timestamp>().ok())
            .or_else(|| {
                Timestamp::try_from(std::fs::metadata(&self.path).ok()?.modified().ok()?).ok()
            });
        let title = metadata.get("title").and_then(Value::as_str).filter(|title| !title.is_empty());

        let mut rows = Vec::with_capacity(messages.len() + 1);

        // A turn's rows belong to one model call; the file names no turn, so the reader keys
        // one on the run of assistant rows it sits in.
        let mut turn = 0usize;
        let mut last_was_assistant = false;
        let mut previous: Option<MessageId> = None;
        for (index, message) in messages.iter().enumerate() {
            let role = match message.get("role").and_then(Value::as_str) {
                Some("user") => Role::User,
                Some("assistant") => Role::Assistant,
                Some("system") => Role::System,
                Some(other) => Role::Other(other.to_owned()),
                None => continue,
            };
            if last_was_assistant && role != Role::Assistant {
                turn += 1;
            }
            last_was_assistant = role == Role::Assistant;
            let content = blocks(message.get("content").unwrap_or(&Value::Null));
            let stop_reason = (role == Role::Assistant && !content.is_empty()).then(|| {
                // A reply holding calls stops to run them; a failed turn's error row says so
                // below. The rest ended the turn.
                if content.iter().any(|b| matches!(b, Content::ToolUse(_))) {
                    StopReason::ToolUse
                } else {
                    StopReason::EndTurn
                }
            });
            let turn_id = (role == Role::Assistant).then(|| format!("turn-{turn}"));
            let id = message_id(&entries, index);
            rows.push(CodewhaleMessage {
                id: Some(id.clone()),
                index: Some(index),
                parent_row: previous.clone(),
                role,
                content,
                model: model.clone(),
                provider: provider.clone(),
                turn_id,
                stop_reason,
                title: None,
                at: stamped_at,
                cwd: cwd.clone(),
            });
            previous = Some(id);
        }

        // A checkpoint's failed turn: the file names it in `turn_outcomes`, which checkpoints
        // write and publications may leave out.
        if let Some(outcomes) = file.turn_outcomes.and_then(|o| o.as_array().cloned()) {
            for outcome in outcomes {
                let Some(error) =
                    outcome.get("error").and_then(Value::as_str).filter(|e| !e.is_empty())
                else {
                    continue;
                };
                let at = outcome
                    .get("ended_at")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<Timestamp>().ok())
                    .or(stamped_at);
                rows.push(CodewhaleMessage {
                    id: None,
                    index: None,
                    parent_row: None,
                    role: Role::System,
                    content: vec![Content::Error(error.to_owned())],
                    model: model.clone(),
                    provider: provider.clone(),
                    turn_id: None,
                    stop_reason: Some(StopReason::Error),
                    title: None,
                    at,
                    cwd: cwd.clone(),
                });
            }
        }

        // The title row closes the read, under a content-addressed id so every re-read resolves
        // to the row already stored. It sits past every message: a checkpoint taken at it then
        // names a position no message is behind, so a read resumed from it skips none.
        if let Some(title) = title {
            let change = TitleChange::new(TitleSource::Generated, title);
            let id = format!(
                "{SYNTHETIC}title-{:016x}",
                xxhash_rust::xxh3::xxh3_64(change.text.as_deref().unwrap_or_default().as_bytes())
            );
            rows.push(CodewhaleMessage {
                id: Some(MessageId::from(id)),
                index: None,
                parent_row: None,
                role: Role::System,
                content: Vec::new(),
                model: model.clone(),
                provider: provider.clone(),
                turn_id: None,
                stop_reason: None,
                title: Some(change),
                at: stamped_at,
                cwd: cwd.clone(),
            });
        }

        Ok(Snapshot {
            rows,
            messages_len: messages.len(),
        })
    }

    /// The messages of the snapshot from index `start`, each with the checkpoint just past it,
    /// following the file when `changes` is given. `over` says a read that was handed a
    /// checkpoint whose message the file no longer holds started over instead; `digest` is that
    /// checkpoint's, checked against the row it names before the read goes on from it.
    fn messages_at(
        self,
        start: usize,
        mut over: bool,
        mut digest: Option<u64>,
    ) -> impl Stream<Item = Result<(Checkpoint, CodewhaleMessage), MessageError>> + Send + 'static
    {
        async_stream::stream! {
            let mut changes = self.changes.clone();
            let mut start = start;
            // The message row this read stopped at: a snapshot written again reads on from it
            // only while it still holds that row at that index.
            let mut reached: Option<(usize, String)> = None;
            loop {
                let snapshot = match self.read_snapshot() {
                    Ok(snapshot) => snapshot,
                    Err(err) => {
                        yield Err(err);
                        // A snapshot the daemon caught mid-write reads again on its next
                        // change; a one-shot read ends here.
                        let Some(watch) = changes.as_mut() else {
                            return;
                        };
                        if watch.changed().await.is_err() {
                            return;
                        }
                        continue;
                    }
                };

                // Where this read may go on from: past a checkpoint's row while the file still
                // holds it there, and past what a previous read of the file yielded while the
                // row it stopped at is still the one at its index. What the file dropped, moved
                // or rewrote is read again from its start, as the checkpoint contract says.
                let messages_len = snapshot.messages_len;
                let held = match (&reached, start) {
                    (_, 0) => true,
                    (Some((index, id)), _) => {
                        snapshot.rows.iter().find(|row| row.index == Some(*index)).and_then(|row| {
                            row.id().map(|id| id.to_string())
                        }).as_deref() == Some(id.as_str())
                    }
                    (None, at) => digest.is_some_and(|digest| {
                        // A message row's checkpoint names its index; a reader-named row's (the
                        // title, a failed turn) sits past the last message, and names one of
                        // those rows instead.
                        let named = if at < messages_len {
                            snapshot.rows.iter().find(|row| row.index == Some(at))
                        } else {
                            snapshot.rows.iter().find(|row| row.index.is_none())
                        };
                        named
                            .and_then(|row| row.id().map(|id| id.to_string()))
                            .is_some_and(|id| xxhash_rust::xxh3::xxh3_64(id.as_bytes()) == digest)
                    }),
                };
                if !held {
                    start = 0;
                    over = true;
                    reached = None;
                }
                digest = None;

                for row in snapshot
                    .rows
                    .into_iter()
                    .filter(|row| {
                        // A resume from `start` (a message index) starts at the message there.
                        // Rows of the reader's own (a title, a failed turn) are not messages;
                        // they come again on every read, a resume's included.
                        row.index.is_none_or(|index| index >= start)
                    })
                {
                    // A conversation row's checkpoint sits at its index, and names its id; a
                    // reader-named row's sits past the last message, keyed on the row itself.
                    let id = row
                        .id()
                        .map(|id| id.to_string())
                        .unwrap_or_default();
                    let checkpoint = match row.index {
                        Some(index) => Checkpoint::new(index as u64, id.as_bytes()),
                        None => Checkpoint::new(messages_len as u64, id.as_bytes()),
                    };
                    if let Some(index) = row.index {
                        reached = Some((index, id));
                    }
                    yield Ok((checkpoint.started_over(over), row));
                }
                // A one-shot read ends here; a followed one waits for the next write and reads
                // on from the file's end, as the messages it held are stored. A snapshot
                // rewritten so that it no longer holds the row this read stopped at starts
                // over above, on the read that follows.
                let Some(watch) = changes.as_mut() else {
                    return;
                };
                if watch.changed().await.is_err() {
                    return;
                }
                start = messages_len;
                over = false;
            }
        }
    }
}

impl Session for CodewhaleSession {
    type Message = CodewhaleMessage;

    fn id(&self) -> SessionId {
        self.id.clone()
    }

    fn messages_from(
        self,
        from: Option<Checkpoint>,
    ) -> impl Stream<Item = Result<(Checkpoint, CodewhaleMessage), MessageError>> + Send + 'static
    {
        // A checkpoint's position is a message index (see the module docs). Its digest says
        // which row that is: one the file no longer holds there reads from the start, as the
        // contract says.
        let start = from.map(|from| usize::try_from(from.at).unwrap_or(usize::MAX)).unwrap_or(0);
        let over = from.is_some() && start == 0;
        let digest = from.filter(|_| start > 0).map(|from| from.digest);
        self.messages_at(start, over, digest)
    }

    fn read(&self) -> impl Stream<Item = Result<CodewhaleMessage, MessageError>> + Send + 'static {
        // Same read, without the checkpoint, and once.
        let clone = Self {
            id: self.id.clone(),
            path: self.path.clone(),
            changes: None,
        };
        clone.messages_at(0, false, None).map(|item| item.map(|(_, message)| message))
    }

    /// Once the snapshot changes after `since`; `None` once the watch has ended.
    async fn changed_after(mut self, since: SystemTime) -> Option<Self> {
        modified_after(self.changes.as_mut(), since).await?;
        Some(self)
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use futures::TryStreamExt;
    use rstest::rstest;
    use serde_json::json;

    use super::*;

    const PING: &str = include_str!("../../../tests/fixtures/codewhale/ping.json");
    const CHECKPOINT: &str = include_str!("../../../tests/fixtures/codewhale/checkpoint.json");

    fn pool() -> BlockingPool {
        BlockingPool::new(NonZeroUsize::MIN)
    }

    /// A sessions directory holding one session named `id`, whose snapshot is `file`.
    fn root_with(id: &str, file: &str) -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join(format!("{id}.json")), file).unwrap();
        root
    }

    async fn read_all(root: &Path, id: &str) -> Vec<CodewhaleMessage> {
        let path = locate(root, id).unwrap();
        CodewhaleSession::open(SessionId::from(id.to_owned()), path)
            .messages()
            .try_collect()
            .await
            .unwrap()
    }

    fn texts(messages: &[CodewhaleMessage]) -> Vec<String> {
        messages
            .iter()
            .filter(|m| m.role() == Role::User || m.role() == Role::Assistant)
            .flat_map(|m| {
                m.content().into_iter().filter_map(|c| match c {
                    Content::Text(text) => Some(text),
                    _ => None,
                })
            })
            .collect()
    }

    #[rstest]
    #[case::snapshot("s.json", true)]
    #[case::no_extension("s", false)]
    #[case::runtime_dir("s/runtime/state.json", false)]
    #[case::dot_dir(".journal-archive/s.json", false)]
    #[case::nested("checkpoints/s.json", false)]
    fn snapshots_are_the_sessions(#[case] relative: &str, #[case] expected: bool) {
        let root = Path::new("/sessions");
        assert_eq!(is_snapshot(root, &root.join(relative)), expected);
        assert!(!is_snapshot(root, Path::new("/elsewhere/s.json")));
    }

    #[rstest]
    fn session_id_is_the_file_stem() {
        let path = Path::new("/sessions/1a7db9b1-6a28-49a6-ac1e-cc083f1765df.json");
        assert_eq!(
            CodewhaleListener::session_id(path).unwrap().as_ref(),
            "1a7db9b1-6a28-49a6-ac1e-cc083f1765df"
        );
    }

    #[rstest]
    fn locate_finds_the_snapshot_by_id() {
        let root = root_with("1a7db9b1", PING);
        assert!(locate(root.path(), "1a7db9b1").is_some());
        assert!(locate(root.path(), "1a7db9b1-6a28").is_none(), "no prefix");
        assert!(locate(root.path(), "other").is_none());
    }

    #[rstest]
    #[case::plain("sess_01a19e1c")]
    #[case::uuid("1a7db9b1-6a28-49a6-ac1e-cc083f1765df")]
    #[case::slash("a/b")]
    #[case::dot(".hidden")]
    #[case::empty("")]
    fn locate_refuses_names_a_snapshot_cannot_have(#[case] id: &str) {
        let root = root_with("1a7db9b1", PING);
        // Whatever the name's own merits, a snapshot for it is absent.
        assert!(locate(root.path(), id).is_none());
    }

    #[rstest]
    #[tokio::test]
    async fn reads_the_transcript_in_file_order() {
        let root = root_with("1a7db9b1", PING);
        let messages = read_all(root.path(), "1a7db9b1").await;
        assert_eq!(texts(&messages), [
            "ping",
            "<turn_meta>\nInput provenance: runtime (non-authoritative)\n</turn_meta>",
            "Pong !",
            "README lu, tout est en ordre.",
        ]);
    }

    #[rstest]
    #[tokio::test]
    async fn reads_calls_and_results() {
        let root = root_with("1a7db9b1", PING);
        let messages = read_all(root.path(), "1a7db9b1").await;
        let assistant = messages
            .iter()
            .find(|m| m.role() == Role::Assistant)
            .expect("the fixture has an assistant row");
        let mut blocks = assistant.content();
        assert!(matches!(blocks[0], Content::Reasoning(_)));
        match blocks.remove(2) {
            Content::ToolUse(use_) => {
                assert_eq!(use_.id.as_ref(), "read_2vg6fad5zens");
                assert_eq!(use_.name, "read");
                assert_eq!(use_.input["path"], "/home/user/Hack/key-rot/README.md");
            }
            other => panic!("expected a tool call, got {other:?}"),
        }
        assert_eq!(assistant.stop_reason(), Some(StopReason::ToolUse));

        let result = messages
            .iter()
            .find_map(|m| match m.content().first() {
                Some(Content::ToolResult(result)) => Some(result.clone()),
                _ => None,
            })
            .expect("the fixture holds a tool result");
        assert_eq!(result.call.as_ref(), "read_2vg6fad5zens");
        assert_eq!(result.output, json!("# key-rot"));
        assert!(!result.error);
    }

    #[rstest]
    #[tokio::test]
    async fn reads_reasoning() {
        let root = root_with("1a7db9b1", PING);
        let messages = read_all(root.path(), "1a7db9b1").await;
        let reasoning = messages
            .iter()
            .flat_map(|m| m.content())
            .find_map(|c| match c {
                Content::Reasoning(text) => Some(text),
                _ => None,
            })
            .expect("the fixture holds reasoning");
        assert_eq!(reasoning, "The user pinged; answer briefly.");
    }

    #[rstest]
    #[tokio::test]
    async fn rows_are_chained_and_stamped() {
        let root = root_with("1a7db9b1", PING);
        let messages = read_all(root.path(), "1a7db9b1").await;
        let ids: Vec<String> = messages.iter().map(|m| m.id().unwrap().to_string()).collect();
        assert_eq!(&ids[0..4], ["e0", "e1", "e2", "e3"], "the journal's own ids");
        // The conversation rows chain among themselves; the title row beside them names none.
        for pair in messages.windows(2) {
            let (earlier, later) = (&pair[0], &pair[1]);
            if later.title().is_some() {
                assert_eq!(later.parent_id(), None, "the title row sits beside the tree");
                continue;
            }
            assert_eq!(
                later.parent_id().map(|id| id.to_string()),
                earlier.id().map(|id| id.to_string()),
            );
        }
        // Every row is stamped with the session's `updated_at`, the closest the file says.
        for message in &messages {
            let at = message.timestamp().unwrap();
            assert_eq!(at.as_second(), 1_794_636_319, "2026-11-14T06:05:19Z");
        }
        // The workspace is every row's cwd.
        for message in &messages {
            assert_eq!(message.cwd().as_deref(), Some(Path::new("/home/user/Hack/key-rot")));
        }
    }

    #[rstest]
    #[tokio::test]
    async fn model_and_provider_stamped_on_every_row() {
        let root = root_with("1a7db9b1", PING);
        let messages = read_all(root.path(), "1a7db9b1").await;
        for message in &messages {
            assert_eq!(message.model().as_deref(), Some("openrouter/free"));
            assert_eq!(message.provider().as_deref(), Some("openrouter"));
        }
    }

    #[rstest]
    #[tokio::test]
    async fn the_title_is_a_row_of_its_own() {
        let root = root_with("1a7db9b1", PING);
        let messages = read_all(root.path(), "1a7db9b1").await;
        let titled: Vec<TitleChange> = messages.iter().filter_map(|m| m.title()).collect();
        assert_eq!(titled.len(), 1);
        assert_eq!(titled[0].text.as_deref(), Some("ping"));
        // A content-addressed id: reading again resolves to the same row.
        let again = read_all(root.path(), "1a7db9b1").await;
        let (before, after) = (messages.last().unwrap(), again.last().unwrap());
        assert_eq!(after.id(), before.id());
        assert!(after.id().unwrap().as_ref().starts_with(SYNTHETIC));
        // The title row sits beside the tree: it names no parent.
        assert_eq!(after.parent_id(), None);
    }

    #[rstest]
    #[tokio::test]
    async fn checkpoints_resume_in_place() {
        let root = root_with("1a7db9b1", PING);
        let path = locate(root.path(), "1a7db9b1").unwrap();
        let session = CodewhaleSession::open(SessionId::from("1a7db9b1".to_owned()), path);
        let stream = session.messages_from(None);
        futures::pin_mut!(stream);
        // Read through the third row (index 2: the second user message, the title row being
        // last).
        let mut third = None;
        for _ in 0..3 {
            third = Some(stream.next().await.unwrap().unwrap().0);
        }
        let checkpoint = third.unwrap();
        assert_eq!(checkpoint.at, 2, "a message index");

        // The same file, resumed from it: the rows it names and the ones after, no earlier ones.
        let path = locate(root.path(), "1a7db9b1").unwrap();
        let resumed: Vec<(Checkpoint, CodewhaleMessage)> =
            CodewhaleSession::open(SessionId::from("1a7db9b1".to_owned()), path)
                .messages_from(Some(checkpoint))
                .try_collect()
                .await
                .unwrap();
        let read_on: Vec<String> = resumed.iter().map(|(_, m)| format!("{m:?}")).collect();
        assert!(!read_on.is_empty(), "the rest of the transcript, from the checkpoint");
        let full = read_all(root.path(), "1a7db9b1").await;
        let expected: Vec<String> = full
            .iter()
            .filter(|m| m.index.is_none_or(|index| index >= 2))
            .map(|m| format!("{m:?}"))
            .collect();
        assert_eq!(read_on, expected);
    }

    /// A snapshot written again reads on: only what it gained is yielded, never the transcript
    /// already stored.
    #[rstest]
    #[tokio::test]
    async fn a_followed_read_yields_only_what_the_snapshot_gained() {
        let root = root_with("1a7db9b1", PING);
        let sessions =
            CodewhaleSessions::builder().root(root.path()).pool(pool()).build().listener().unwrap();
        let followed = sessions.watch();
        futures::pin_mut!(followed);
        let session = followed.next().await.unwrap().unwrap();
        let stream = session.messages();
        futures::pin_mut!(stream);

        // The snapshot as it stands: its messages, then the title row.
        let mut first = Vec::new();
        for _ in 0..5 {
            let message = tokio::time::timeout(std::time::Duration::from_secs(10), stream.next())
                .await
                .expect("the read of the snapshot as it stands")
                .unwrap()
                .unwrap();
            first.push(message.index);
        }
        assert_eq!(first, [Some(0), Some(1), Some(2), Some(3), None]);

        // A message the file gained: the read yields it, then the title row beside it, and
        // nothing it read before.
        let mut file: serde_json::Value = serde_json::from_str(PING).unwrap();
        file["messages"]
            .as_array_mut()
            .unwrap()
            .push(json!({"role": "user", "content": [{"type": "text", "text": "again"}]}));
        std::fs::write(root.path().join("1a7db9b1.json"), file.to_string()).unwrap();

        let mut gained = Vec::new();
        for _ in 0..2 {
            let message = tokio::time::timeout(std::time::Duration::from_secs(10), stream.next())
                .await
                .expect("the read of the snapshot written again")
                .unwrap()
                .unwrap();
            gained.push(message.index);
        }
        assert_eq!(gained, [Some(4), None], "the new message, then the title");
    }

    #[rstest]
    #[tokio::test]
    async fn a_checkpoint_past_the_rows_reads_from_the_start() {
        let root = root_with("1a7db9b1", PING);
        let path = locate(root.path(), "1a7db9b1").unwrap();
        let past = Checkpoint::new(99, b"nowhere");
        let resumed: Vec<(Checkpoint, CodewhaleMessage)> =
            CodewhaleSession::open(SessionId::from("1a7db9b1".to_owned()), path)
                .messages_from(Some(past))
                .try_collect()
                .await
                .unwrap();
        assert!(!resumed.is_empty(), "the whole transcript, again");
    }

    #[rstest]
    #[tokio::test]
    async fn a_failed_turn_is_an_error_row() {
        let root = root_with("1a7db9b1", CHECKPOINT);
        let messages = read_all(root.path(), "1a7db9b1").await;
        let errors: Vec<Content> = messages
            .iter()
            .flat_map(|m| m.content())
            .filter(|c| matches!(c, Content::Error(_)))
            .collect();
        assert_eq!(errors.len(), 1);
        let error = match &errors[0] {
            Content::Error(error) => error.clone(),
            _ => unreachable!(),
        };
        assert!(error.contains("Rate limit exceeded"));
        // The failure's own moment, not the session's.
        let error_row = messages
            .iter()
            .find(|m| matches!(m.content().first(), Some(Content::Error(_))))
            .unwrap();
        assert_eq!(error_row.stop_reason(), Some(StopReason::Error), "an error row carries one");
    }

    #[rstest]
    #[tokio::test]
    async fn turns_group_assistant_runs() {
        let root = root_with("1a7db9b1", PING);
        let messages = read_all(root.path(), "1a7db9b1").await;
        // user, assistant (turn 0), user, assistant (turn 1): the two assistant rows are two
        // calls, and user rows name none.
        let turns: Vec<Option<String>> = messages.iter().map(|m| m.turn_id()).collect();
        assert_eq!(
            turns,
            [None, Some("turn-0".to_owned()), None, Some("turn-1".to_owned()), None,]
        );
    }

    #[rstest]
    #[tokio::test]
    async fn a_scan_lists_the_snapshots() {
        let root = root_with("1a7db9b1", PING);
        std::fs::create_dir(root.path().join("1a7db9b1-runtime")).unwrap();
        std::fs::write(root.path().join("1a7db9b1-runtime/state.json"), "{}").unwrap();
        std::fs::create_dir(root.path().join(".late-usage")).unwrap();
        let sessions: Vec<CodewhaleSession> = CodewhaleSessions::builder()
            .root(root.path())
            .pool(pool())
            .build()
            .existing()
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].id().as_ref(), "1a7db9b1");
    }

    #[rstest]
    #[tokio::test]
    async fn a_scan_yields_a_read_error_for_a_bad_snapshot() {
        let root = root_with("1a7db9b1", "{not json");
        let stream =
            CodewhaleSessions::builder().root(root.path()).pool(pool()).build().existing().unwrap();
        futures::pin_mut!(stream);
        let first = stream.next().await.unwrap();
        assert!(first.is_ok(), "the scan lists it; reading it is what fails");
    }

    #[rstest]
    #[tokio::test]
    async fn a_bad_snapshot_read_reports_a_parse_error() {
        let root = root_with("1a7db9b1", "{not json");
        let path = locate(root.path(), "1a7db9b1").unwrap();
        let stream =
            CodewhaleSession::open(SessionId::from("1a7db9b1".to_owned()), path).messages();
        futures::pin_mut!(stream);
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(error.to_string().contains("invalid session JSON"));
    }

    #[rstest]
    #[tokio::test]
    async fn no_sessions_directory_is_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let sessions =
            CodewhaleSessions::builder().root(dir.path().join("sessions")).pool(pool()).build();
        assert!(matches!(sessions.listener(), Err(RuntimeError::NotFound(_))));
    }

    #[rstest]
    #[tokio::test]
    async fn the_listener_watches_a_snapshot_being_written() {
        let root = root_with("1a7db9b1", PING);
        let sessions =
            CodewhaleSessions::builder().root(root.path()).pool(pool()).build().listener().unwrap();
        // The watcher reports the snapshot it scanned, and then a new one.
        let stream = sessions.watch();
        futures::pin_mut!(stream);
        let first = tokio::time::timeout(std::time::Duration::from_secs(10), stream.next())
            .await
            .expect("the watcher reports the existing snapshot")
            .unwrap()
            .unwrap();
        assert_eq!(first.id().as_ref(), "1a7db9b1");

        std::fs::write(root.path().join("other.json"), CHECKPOINT).unwrap();
        let second = tokio::time::timeout(std::time::Duration::from_secs(10), stream.next())
            .await
            .expect("the watcher reports the new snapshot")
            .unwrap()
            .unwrap();
        assert_eq!(second.id().as_ref(), "other");
    }
}
