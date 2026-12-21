//! Codewhale's snapshots under `$CODEWHALE_HOME/sessions/<id>.json`: reading what this machine's
//! copy holds, fast-forwarding it with rows synced from another copy, and switching it to another
//! branch in place.
//!
//! A snapshot holds the conversation twice: `messages` is the active projection, and `journal`
//! keeps the tree behind it. Atuin reads both, and a write keeps them aligned. Appending messages
//! adds entries to the journal after the active leaf and appends the matching projection rows;
//! switching branches keeps the shared `messages` prefix and the existing journal entries, adds
//! the branch's rows past the shared point, and points `leaf_id` at the new head. The old branch's
//! entries stay in the journal as dead entries, as Codewhale keeps them.
//!
//! A Codewhale process holds an exclusive lock on `.late-usage/<id>.live` for as long as it owns
//! the session. A write refuses while that lock is held, and compares the snapshot bytes against
//! the stamp read before writing.
//!
//! Rows a Codewhale message cannot carry are skipped and recorded in the snapshot's
//! `atuin_merged` map; [`LocalTip`] reads that map back so capture and sync know the transcript
//! holds them.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use futures::TryStreamExt as _;
use jiff::Timestamp;
use serde_json::{Value, json};

use super::liveness::flock_holder;
use super::{
    AppendOptions, AppendOutcome, Links, Liveness, LocalTip, Processes, ReplaceOutcome,
    SessionSync, Stamp, SyncError, blocking, blocking_liveness, branch_point, check_segment,
    continuing_from, past, replace_jsonl, require_idle, resumes_from, switched_to,
};
use crate::harnesstools::codewhale::Codewhale;
use crate::harnesstools::codewhale::rehydrate::{self, Prepared};
use crate::harnesstools::codewhale::session::{self, CodewhaleSession};
use crate::harnesstools::rehydrate::RehydrateMessage;
use crate::harnesstools::session::{Message as _, Session as _, SessionId};
use crate::path::PathBufExt as _;

impl SessionSync for Codewhale {
    async fn local_tip(&self, id: &str) -> Result<Option<LocalTip>, SyncError> {
        let root = session::sessions_dir();
        let Some(path) = session::locate(&root, id) else {
            return Ok(None);
        };
        let bytes = tokio::fs::read(&path).await?;
        let modified = tokio::fs::metadata(&path).await.ok().and_then(|m| m.modified().ok());
        let session = CodewhaleSession::open(SessionId::from(id.to_owned()), path.clone());
        let rows: Vec<_> =
            session.read().try_collect().await.map_err(|e| SyncError::Other(e.to_string()))?;
        let mut known = HashSet::new();
        let mut tip = None;
        let mut cwd = None;
        for row in &rows {
            cwd = row.cwd().or(cwd);
            if let Some(row_id) = row.id() {
                let value = row_id.to_string();
                if row.is_conversation_message() {
                    tip = Some(value.clone());
                }
                known.insert(value);
            }
        }
        let mut merged = merged_map(&bytes);
        merged.retain(|row, into| !known.contains(row) && known.contains(into));
        known.extend(merged.keys().cloned());
        Ok(Some(LocalTip {
            native_path: path,
            known_source_ids: known,
            merged,
            tip_source_id: tip,
            stamp: Stamp::of(&bytes),
            modified,
            cwd,
            unswitchable: None,
        }))
    }

    /// Whether a Codewhale process holds the session's live lease.
    async fn is_live(&self, id: &str, _cwd: Option<&Path>) -> Liveness {
        let lock = session::sessions_dir().joined(".late-usage").joined(format!("{id}.live"));
        blocking_liveness(move || flock_holder(&lock, &Processes::here())).await
    }

    async fn append(
        &self,
        id: &str,
        base: &LocalTip,
        lines: &[RehydrateMessage],
        options: &AppendOptions<'_>,
    ) -> Result<AppendOutcome, SyncError> {
        require_idle(self.is_live(id, options.cwd).await)?;
        let (id, base, lines) = (id.to_owned(), base.clone(), lines.to_vec());
        let taken = options.taken_ids.cloned();
        blocking(move || append_to(&id, &base, &lines, taken.as_ref())).await
    }

    async fn replace(
        &self,
        id: &str,
        base: &LocalTip,
        branch: &[RehydrateMessage],
        options: &AppendOptions<'_>,
        backups: &Path,
    ) -> Result<ReplaceOutcome, SyncError> {
        require_idle(self.is_live(id, options.cwd).await)?;
        let (id, base, branch) = (id.to_owned(), base.clone(), branch.to_vec());
        let (taken, backups) = (options.taken_ids.cloned(), backups.to_path_buf());
        blocking(move || replace_to(&id, &base, &branch, taken.as_ref(), &backups)).await
    }
}

fn snapshot_id(path: &Path) -> Option<String> {
    path.file_stem().map(|stem| stem.to_string_lossy().into_owned())
}

fn parse_snapshot(bytes: &[u8]) -> Result<Value, SyncError> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|e| SyncError::Other(format!("invalid Codewhale snapshot: {e}")))?;
    if !value.is_object() {
        return Err(SyncError::Other("the Codewhale snapshot is not a JSON object".to_owned()));
    }
    Ok(value)
}

fn merged_map(bytes: &[u8]) -> HashMap<String, String> {
    let Ok(doc) = parse_snapshot(bytes) else {
        return HashMap::new();
    };
    merged_from(&doc)
}

fn merged_from(doc: &Value) -> HashMap<String, String> {
    doc.get(rehydrate::MERGED_FIELD)
        .and_then(Value::as_object)
        .map(|obj| {
            obj.iter()
                .filter_map(|(row, into)| Some((row.clone(), into.as_str()?.to_owned())))
                .collect()
        })
        .unwrap_or_default()
}

fn record_merged(doc: &mut Value, merged: &HashMap<String, String>) {
    if merged.is_empty() {
        return;
    }
    let Some(root) = doc.as_object_mut() else {
        return;
    };
    let field = root.entry(rehydrate::MERGED_FIELD.to_owned()).or_insert_with(|| json!({}));
    if !field.is_object() {
        *field = json!({});
    }
    if let Some(obj) = field.as_object_mut() {
        for (row, into) in merged {
            obj.insert(row.clone(), json!(into));
        }
    }
}

struct Parts {
    messages: Vec<Value>,
    entries: Vec<Value>,
    active: Vec<String>,
    leaf: Option<String>,
    spawn_depth: u64,
}

fn parts(doc: &Value) -> Result<Parts, SyncError> {
    let messages = doc.get("messages").and_then(Value::as_array).cloned().ok_or_else(|| {
        SyncError::Other("the Codewhale snapshot has no messages array".to_owned())
    })?;
    let journal = doc
        .get("journal")
        .and_then(Value::as_object)
        .ok_or_else(|| SyncError::Other("the Codewhale snapshot has no journal".to_owned()))?;
    let entries = journal
        .get("entries")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| SyncError::Other("the Codewhale journal has no entries".to_owned()))?;
    let leaf = doc
        .get("leaf_id")
        .and_then(Value::as_str)
        .or_else(|| journal.get("leaf_id").and_then(Value::as_str))
        .map(str::to_owned);
    let active_entries = session::entries_for_messages(&entries, leaf.as_deref(), messages.len())
        .ok_or(SyncError::Unsupported(
        "the Codewhale snapshot has no aligned active journal",
    ))?;
    let active = active_entries
        .into_iter()
        .filter_map(|entry| entry.get("id").and_then(Value::as_str).map(str::to_owned))
        .collect();
    let spawn_depth = journal.get("spawn_depth").and_then(Value::as_u64).unwrap_or(0);
    Ok(Parts {
        messages,
        entries,
        active,
        leaf,
        spawn_depth,
    })
}

fn write_fields(doc: &mut Value, messages: Vec<Value>, entries: Vec<Value>, leaf: Option<&str>) {
    let Some(root) = doc.as_object_mut() else {
        return;
    };
    root.insert("messages".to_owned(), Value::Array(messages));
    if !root.contains_key("journal") {
        root.insert("journal".to_owned(), json!({}));
    }
    if let Some(journal) = root.get_mut("journal").and_then(Value::as_object_mut) {
        journal.insert("entries".to_owned(), Value::Array(entries));
        journal.insert("leaf_id".to_owned(), json!(leaf));
    }
    root.insert("leaf_id".to_owned(), json!(leaf));
}

fn update_metadata(
    doc: &mut Value,
    message_count: usize,
    updated: Option<Timestamp>,
    add_tokens: u64,
) {
    let Some(metadata) = doc.get_mut("metadata").and_then(Value::as_object_mut) else {
        return;
    };
    metadata.insert("message_count".to_owned(), json!(message_count));
    if let Some(at) = updated {
        metadata.insert("updated_at".to_owned(), json!(rehydrate::timestamp(at)));
    }
    if add_tokens > 0 {
        let total = metadata.get("total_tokens").and_then(Value::as_u64).unwrap_or(0);
        metadata.insert("total_tokens".to_owned(), json!(total.saturating_add(add_tokens)));
    }
}

fn existing_entry_ids(entries: &[Value]) -> HashSet<String> {
    entries
        .iter()
        .filter_map(|entry| entry.get("id").and_then(Value::as_str).map(str::to_owned))
        .collect()
}

fn append_entries(
    entries: &mut Vec<Value>,
    messages: &mut Vec<Value>,
    prepared: &Prepared,
    mut parent: Option<String>,
    spawn_depth: u64,
    entry_ids: &mut HashSet<String>,
) -> Result<Vec<String>, SyncError> {
    let mut appended = Vec::new();
    for row in &prepared.rows {
        if !entry_ids.insert(row.source_id.clone()) {
            return Err(SyncError::IdTaken(row.source_id.clone()));
        }
        messages.push(row.message.clone());
        entries.push(json!({
            "id": row.source_id,
            "parent_id": parent,
            "kind": "message",
            "message": row.message,
            "created_at": rehydrate::timestamp(row.timestamp),
            "spawn_depth": spawn_depth,
        }));
        appended.push(row.source_id.clone());
        parent = Some(row.source_id.clone());
    }
    Ok(appended)
}

fn append_to(
    id: &str,
    base: &LocalTip,
    lines: &[RehydrateMessage],
    taken: Option<&HashSet<String>>,
) -> Result<AppendOutcome, SyncError> {
    let path = &base.native_path;
    if snapshot_id(path).as_deref() != Some(id) {
        return Err(SyncError::Other(format!("{} is not session {id}", path.display())));
    }
    let current = std::fs::read(path)?;
    if Stamp::of(&current) != base.stamp {
        return Err(SyncError::Changed);
    }
    check_segment(lines, base, taken, Links::Linear)?;
    let mut doc = parse_snapshot(&current)?;
    let Parts {
        mut messages,
        mut entries,
        active,
        leaf,
        spawn_depth,
    } = parts(&doc)?;
    let mut prepared = rehydrate::prepare(lines);
    if prepared.rows.is_empty()
        && let Some(tip) = &base.tip_source_id
    {
        for row in lines {
            prepared.merged.entry(row.source_id.clone()).or_insert_with(|| tip.clone());
        }
    }
    let mut entry_ids = existing_entry_ids(&entries);
    let parent = active.last().cloned().or_else(|| leaf.clone());
    let appended = append_entries(
        &mut entries,
        &mut messages,
        &prepared,
        parent.clone(),
        spawn_depth,
        &mut entry_ids,
    )?;
    let new_leaf = appended.last().cloned().or(parent).or(leaf);
    let updated = prepared.rows.last().map(|row| row.timestamp);
    let merged_from_existing = merged_from(&doc);
    let mut merged = merged_from_existing;
    merged.extend(prepared.merged.clone());
    write_fields(&mut doc, messages, entries, new_leaf.as_deref());
    let count = prepared_count(&doc);
    update_metadata(&mut doc, count, updated, prepared.total_tokens);
    record_merged(&mut doc, &merged);
    let bytes = serde_json::to_vec(&doc).map_err(std::io::Error::other)?;
    if bytes != current {
        replace_snapshot(path, base.stamp, &bytes)?;
    }
    Ok(AppendOutcome {
        native_path: path.clone(),
        appended,
        tip_source_id: new_leaf,
    })
}

fn prepared_count(doc: &Value) -> usize {
    doc.get("messages").and_then(Value::as_array).map_or(0, Vec::len)
}

fn replace_snapshot(path: &Path, stamp: Stamp, bytes: &[u8]) -> Result<(), SyncError> {
    match crate::fs::replace(path, bytes, |now| Stamp::of(now) == stamp) {
        Ok(()) => Ok(()),
        Err(crate::fs::ReplaceError::Unsynced(err)) => {
            tracing::warn!(path = %path.display(), %err, "replaced a Codewhale snapshot, but couldn't sync its directory");
            Ok(())
        }
        Err(crate::fs::ReplaceError::NotReplaced(err))
            if err.kind() == std::io::ErrorKind::Interrupted =>
        {
            Err(SyncError::Changed)
        }
        Err(crate::fs::ReplaceError::NotReplaced(err)) => Err(err.into()),
    }
}

fn replace_to(
    id: &str,
    base: &LocalTip,
    branch: &[RehydrateMessage],
    taken: Option<&HashSet<String>>,
    backups: &Path,
) -> Result<ReplaceOutcome, SyncError> {
    let path = &base.native_path;
    if snapshot_id(path).as_deref() != Some(id) {
        return Err(SyncError::Other(format!("{} is not session {id}", path.display())));
    }
    if branch.is_empty() {
        return Err(SyncError::Unsupported("the branch has no rows"));
    }
    let current = std::fs::read(path)?;
    if Stamp::of(&current) != base.stamp {
        return Err(SyncError::Changed);
    }
    let mut doc = parse_snapshot(&current)?;
    let Parts {
        messages,
        mut entries,
        active,
        leaf: _,
        spawn_depth,
    } = parts(&doc)?;
    let (shared, from) = branch_point(base, branch, Links::Linear)?;
    let _ = continuing_from(base.clone(), &from)?;
    let keep_len = active.iter().position(|entry_id| entry_id == &from).map(|pos| pos + 1).ok_or(
        SyncError::Unsupported("the snapshot doesn't hold the row the branch leaves it at"),
    )?;
    let rest = past(branch, shared, base, Links::Linear);
    if let Some(taken) = taken
        && let Some(row) = rest.iter().find(|row| taken.contains(&row.source_id))
    {
        return Err(SyncError::IdTaken(row.source_id.clone()));
    }
    let prepared = rehydrate::prepare(&rest);
    if !rest.is_empty() && prepared.rows.is_empty() {
        return Err(SyncError::Unsupported("the branch's rows have nothing Codewhale can write"));
    }
    let mut kept_messages = messages[..keep_len].to_vec();
    let mut entry_ids = existing_entry_ids(&entries);
    let appended = append_entries(
        &mut entries,
        &mut kept_messages,
        &prepared,
        Some(from.clone()),
        spawn_depth,
        &mut entry_ids,
    )?;
    let new_leaf = appended.last().cloned().unwrap_or_else(|| from.clone());
    let updated = prepared.rows.last().map(|row| row.timestamp);
    let mut merged = merged_from(&doc);
    merged.extend(prepared.merged.clone());
    let head = switched_to(&rest, &from).to_owned();
    resumes_from(Some(&new_leaf), &merged, &head)?;
    write_fields(&mut doc, kept_messages, entries, Some(&new_leaf));
    let count = prepared_count(&doc);
    update_metadata(&mut doc, count, updated, 0);
    record_merged(&mut doc, &merged);
    let bytes = serde_json::to_vec(&doc).map_err(std::io::Error::other)?;
    let (backup, warning) = replace_jsonl(path, base.stamp, &current, &bytes, backups)?;
    Ok(ReplaceOutcome {
        native_path: path.clone(),
        appended,
        tip_source_id: Some(new_leaf),
        backup,
        warning,
    })
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use rstest::rstest;
    use tempfile::TempDir;

    use super::*;
    use crate::env::MockEnv;
    use crate::harnesstools::codewhale::rehydrate;
    use crate::harnesstools::rehydrate::RehydrateSession;
    use crate::harnesstools::session::{Content, Role, StopReason};

    fn message(id: &str, role: Role, text: &str, at: i64) -> RehydrateMessage {
        RehydrateMessage {
            source_id: id.to_owned(),
            parent_source_id: None,
            timestamp: Timestamp::from_second(at).unwrap(),
            role,
            content: vec![Content::Text(text.to_owned())],
            model: None,
            provider: None,
            usage: None,
            stop_reason: Some(StopReason::EndTurn),
            turn_id: None,
            cwd: None,
            git_branch: None,
        }
    }

    fn session(messages: Vec<RehydrateMessage>) -> RehydrateSession {
        RehydrateSession {
            id: "1a7db9b1-6a28-49a6-ac1e-cc083f1765df".to_owned(),
            title: Some("sync test".to_owned()),
            cwd: std::env::temp_dir(),
            original_cwd: None,
            git_branch: None,
            model: None,
            started_at: messages.first().map_or(Timestamp::UNIX_EPOCH, |m| m.timestamp),
            messages,
            fork_of: None,
        }
    }

    struct Fixture {
        dir: TempDir,
        _env: MockEnv,
        config: PathBuf,
    }

    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let env = MockEnv::install();
        env.set("HOME", dir.path());
        env.set("CODEWHALE_HOME", dir.path());
        let config = dir.path().join("config.toml");
        std::fs::write(&config, "provider = \"deepseek\"\n").unwrap();
        Fixture {
            dir,
            _env: env,
            config,
        }
    }

    fn write(fixture: &Fixture, session: &RehydrateSession) -> PathBuf {
        rehydrate::rehydrate_into(&fixture.dir.path().join("sessions"), &fixture.config, session)
            .unwrap()
            .path
    }

    async fn read_ids(path: &Path, id: &str) -> Vec<String> {
        CodewhaleSession::open(SessionId::from(id.to_owned()), path.to_path_buf())
            .read()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|row| row.id().map(|id| id.to_string()))
            .filter(|id| !id.starts_with("syn-"))
            .collect()
    }

    #[rstest]
    #[tokio::test]
    async fn append_advances_the_snapshot_and_local_tip() {
        let fx = fixture();
        let original = session(vec![
            message("u1", Role::User, "one", 100),
            message("a1", Role::Assistant, "answer", 101),
        ]);
        let path = write(&fx, &original);
        let base = Codewhale.local_tip(&original.id).await.unwrap().unwrap();
        assert_eq!(base.native_path, path);
        assert_eq!(base.tip_source_id.as_deref(), Some("a1"));

        let lines = vec![
            message("u2", Role::User, "two", 102),
            message("a2", Role::Assistant, "answer two", 103),
        ];
        let outcome =
            Codewhale.append(&original.id, &base, &lines, &AppendOptions::default()).await.unwrap();
        assert_eq!(outcome.appended, ["u2", "a2"]);
        assert_eq!(outcome.tip_source_id.as_deref(), Some("a2"));
        assert_eq!(read_ids(&path, &original.id).await, ["u1", "a1", "u2", "a2"]);

        let tip = Codewhale.local_tip(&original.id).await.unwrap().unwrap();
        assert_eq!(tip.tip_source_id.as_deref(), Some("a2"));
        assert!(tip.known_source_ids.contains("u2"));
        assert!(tip.known_source_ids.contains("a2"));
    }

    #[rstest]
    #[tokio::test]
    async fn append_refuses_a_stale_stamp() {
        let fx = fixture();
        let original = session(vec![message("u1", Role::User, "one", 100)]);
        let path = write(&fx, &original);
        let base = Codewhale.local_tip(&original.id).await.unwrap().unwrap();
        std::fs::write(&path, "{}\n").unwrap();
        let lines = vec![message("u2", Role::User, "two", 102)];
        let err = Codewhale
            .append(&original.id, &base, &lines, &AppendOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(err, SyncError::Changed));
    }

    #[rstest]
    #[tokio::test]
    async fn replace_switches_branches_and_keeps_a_backup() {
        let fx = fixture();
        let original = session(vec![
            message("u1", Role::User, "one", 100),
            message("a1", Role::Assistant, "answer", 101),
            message("u2", Role::User, "old branch", 102),
        ]);
        let path = write(&fx, &original);
        let base = Codewhale.local_tip(&original.id).await.unwrap().unwrap();
        let branch = vec![
            message("u1", Role::User, "one", 100),
            message("a1", Role::Assistant, "answer", 101),
            message("u3", Role::User, "new branch", 103),
        ];
        let backups = fx.dir.path().join("backups");
        let outcome = Codewhale
            .replace(&original.id, &base, &branch, &AppendOptions::default(), &backups)
            .await
            .unwrap();
        assert_eq!(outcome.appended, ["u3"]);
        assert_eq!(outcome.tip_source_id.as_deref(), Some("u3"));
        assert!(outcome.backup.is_file());
        assert_eq!(read_ids(&path, &original.id).await, ["u1", "a1", "u3"]);
        let tip = Codewhale.local_tip(&original.id).await.unwrap().unwrap();
        assert_eq!(tip.tip_source_id.as_deref(), Some("u3"));
        assert!(!tip.known_source_ids.contains("u2"));
    }

    #[rstest]
    #[tokio::test]
    async fn local_tip_reads_merged_rows() {
        let fx = fixture();
        let mut skipped = message("skip", Role::System, "", 100);
        skipped.content = vec![Content::ReasoningSummary { tokens: Some(1) }];
        let original = session(vec![skipped, message("u1", Role::User, "one", 101)]);
        let path = write(&fx, &original);
        assert_eq!(read_ids(&path, &original.id).await, ["u1"]);
        let tip = Codewhale.local_tip(&original.id).await.unwrap().unwrap();
        assert_eq!(tip.merged.get("skip").map(String::as_str), Some("u1"));
        assert!(tip.known_source_ids.contains("skip"));
    }
}
