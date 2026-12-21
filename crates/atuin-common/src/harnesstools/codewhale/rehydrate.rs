//! Writing a Codewhale session back out from captured messages.
//!
//! Codewhale resumes a session from `<home>/sessions/<id>.json`, the snapshot [`session`]
//! reads. The writer builds a valid snapshot with the active conversation projection and a linear
//! journal whose entry ids are the captured rows' source ids. Re-capturing the snapshot therefore
//! reads the same rows back under the ids capture already holds.
//!
//! The metadata names Codewhale's configured provider and model, because Codewhale resolves the
//! saved route from its live config on resume and refuses a route it does not know. The title is
//! written as the session's title when one is known. The `messages` projection and `journal`
//! entries stay aligned, and Codewhale can continue from the last entry.
//!
//! Rows with nothing a Codewhale message can carry (an empty row, reasoning, an unknown block) are
//! skipped and recorded in the top-level `atuin_merged` map, so sync knows the transcript holds
//! them. Calls captured without their input are flattened into assistant text notes first.
//! Patch records are dropped because Codewhale messages have no patch block; text, tool calls,
//! results and errors are written.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use jiff::Timestamp;
use serde_json::{Map, Value, json};

use super::session;
use crate::harnesstools::note::tool_note;
use crate::harnesstools::rehydrate::{
    RehydrateError, RehydrateMessage, RehydrateSession, Rehydrated, UNCAPTURED_OUTPUT,
    merge_uncaptured_runs,
};
use crate::harnesstools::resume::is_plain_name;
use crate::harnesstools::session::{Content, Role, Usage};

/// How Codewhale names a captured row when it reads the snapshot back.
const MESSAGE_FIELD: &str = "messages";
/// The journal schema version Codewhale writes.
const JOURNAL_SCHEMA_VERSION: u32 = 1;
/// The saved session schema version this writer targets.
const SESSION_SCHEMA_VERSION: u32 = 2;
/// The top-level field recording rows written into another row, ignored by Codewhale.
pub(crate) const MERGED_FIELD: &str = "atuin_merged";

/// Codewhale's configured route, so a resumed session resolves against its live config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Route {
    pub provider: String,
    pub model: String,
}

impl Default for Route {
    fn default() -> Self {
        Self {
            provider: "deepseek".to_owned(),
            model: "deepseek-flash".to_owned(),
        }
    }
}

impl Route {
    /// Read the active provider and model from Codewhale config at `path`.
    ///
    /// The provider table's model wins, as it does in Codewhale's own config resolution; the root
    /// defaults are the fallback. With no configured model, use Codewhale's default for DeepSeek,
    /// and `auto` for another route so Codewhale can choose its current model.
    pub(crate) fn from_config(path: &Path) -> Self {
        let Ok(text) = std::fs::read_to_string(path) else {
            return Self::default();
        };
        let Ok(doc) = text.parse::<toml_edit::DocumentMut>() else {
            return Self::default();
        };
        let provider = doc
            .get("provider")
            .and_then(|item| item.as_str())
            .or_else(|| doc.get("default_provider").and_then(|item| item.as_str()))
            .map(str::trim)
            .filter(|provider| !provider.is_empty())
            .unwrap_or("deepseek")
            .to_owned();
        let provider_model = doc
            .get("providers")
            .and_then(|item| item.as_table_like())
            .and_then(|providers| providers.get(&provider))
            .and_then(|item| item.as_table_like())
            .and_then(|table| table.get("model"))
            .and_then(|item| item.as_str())
            .map(str::trim)
            .filter(|model| !model.is_empty())
            .map(str::to_owned);
        let root_default = doc
            .get("default_text_model")
            .and_then(|item| item.as_str())
            .map(str::trim)
            .filter(|model| !model.is_empty())
            .map(str::to_owned);
        let root_model = doc
            .get("model")
            .and_then(|item| item.as_str())
            .map(str::trim)
            .filter(|model| !model.is_empty())
            .map(str::to_owned);
        let model = provider_model.or(root_default).or(root_model).unwrap_or_else(|| {
            if provider == "deepseek" {
                "deepseek-flash".to_owned()
            } else {
                "auto".to_owned()
            }
        });
        Self { provider, model }
    }
}

/// One row written as a Codewhale message.
#[derive(Debug, Clone)]
pub(crate) struct PreparedRow {
    pub source_id: String,
    pub message: Value,
    pub timestamp: Timestamp,
}

/// The messages and journal mappings prepared from captured rows.
#[derive(Debug, Clone, Default)]
pub(crate) struct Prepared {
    pub rows: Vec<PreparedRow>,
    /// The captured rows without a message of their own, mapped to the written row holding them.
    pub merged: HashMap<String, String>,
    /// The aggregate token total of the captured rows.
    pub total_tokens: u64,
}

/// Prepare `rows` as Codewhale messages, flattening uncaptured calls into notes first.
pub(crate) fn prepare(rows: &[RehydrateMessage]) -> Prepared {
    let (rows, hosts) = merge_uncaptured_runs(rows);
    let mut prepared = Prepared::default();
    // Rows skipped before any message can map to the first message written after them.
    let mut before_first: Vec<String> = Vec::new();
    let mut last_written: Option<String> = None;
    let mut written: HashSet<String> = HashSet::new();
    for row in &rows {
        prepared.total_tokens = prepared.total_tokens.saturating_add(usage_tokens(row.usage));
        let blocks = blocks(&row.content);
        if blocks.is_empty() {
            if let Some(last) = &last_written {
                prepared.merged.insert(row.source_id.clone(), last.clone());
            } else {
                before_first.push(row.source_id.clone());
            }
            continue;
        }
        let id = row.source_id.clone();
        for pending in std::mem::take(&mut before_first) {
            prepared.merged.insert(pending, id.clone());
        }
        let message = json!({ "role": role(&row.role), "content": blocks });
        prepared.rows.push(PreparedRow {
            source_id: id.clone(),
            message,
            timestamp: row.timestamp,
        });
        written.insert(id.clone());
        last_written = Some(id);
    }
    for (row, host) in hosts {
        if !written.contains(&row) && written.contains(&host) {
            prepared.merged.insert(row, host);
        }
    }
    prepared
}

/// Write `session` under Codewhale's sessions directory, returning its snapshot path.
pub(crate) async fn rehydrate(session: &RehydrateSession) -> Result<Rehydrated, RehydrateError> {
    let root = super::session::sessions_dir();
    let config = super::resolved_config_path();
    let session = session.clone();
    tokio::task::spawn_blocking(move || rehydrate_into(&root, &config, &session))
        .await
        .map_err(|err| RehydrateError::Other(err.to_string()))?
}

/// Write `session` under sessions directory `root`, resolving the route from `config`.
pub(crate) fn rehydrate_into(
    root: &Path,
    config: &Path,
    session: &RehydrateSession,
) -> Result<Rehydrated, RehydrateError> {
    let id = &session.id;
    if !is_plain_name(id) {
        return Err(RehydrateError::Other(format!("{id:?} is not a Codewhale session id")));
    }
    let existing = session::locate(root, id);
    if let Some(existing) = existing {
        return Err(RehydrateError::AlreadyExists(existing));
    }
    let route = Route::from_config(config);
    let prepared = prepare(&session.messages);
    if prepared.rows.is_empty() {
        return Err(RehydrateError::Other("there's nothing to write".to_owned()));
    }
    let snapshot = snapshot(session, &route, &prepared);
    let bytes = serde_json::to_vec(&snapshot).map_err(std::io::Error::other)?;
    std::fs::create_dir_all(root)?;
    let path = root.join(format!("{id}.json"));
    crate::fs::write_new(&path, &bytes).map_err(|err| {
        if err.kind() == std::io::ErrorKind::AlreadyExists {
            RehydrateError::AlreadyExists(path.clone())
        } else {
            err.into()
        }
    })?;
    Ok(Rehydrated::at(path))
}

/// The snapshot JSON for `session` with `route` and its prepared `rows`.
pub(crate) fn snapshot(session: &RehydrateSession, route: &Route, prepared: &Prepared) -> Value {
    let started = timestamp(session.started_at);
    let updated = prepared
        .rows
        .last()
        .map(|row| row.timestamp)
        .map_or(session.started_at, |at| session.started_at.max(at));
    let updated = timestamp(updated);
    let title = session
        .title
        .as_deref()
        .map(str::trim)
        .filter(|title| !title.is_empty())
        .unwrap_or("New Session");
    let titled = title != "New Session";

    let mut metadata = Map::new();
    metadata.insert("id".to_owned(), json!(session.id));
    metadata.insert("title".to_owned(), json!(title));
    if titled {
        metadata.insert("title_is_custom".to_owned(), json!(true));
    }
    metadata.insert("created_at".to_owned(), json!(started));
    metadata.insert("updated_at".to_owned(), json!(updated));
    metadata.insert("message_count".to_owned(), json!(prepared.rows.len()));
    metadata.insert("total_tokens".to_owned(), json!(prepared.total_tokens));
    metadata.insert("model".to_owned(), json!(route.model));
    metadata.insert("model_provider".to_owned(), json!(route.provider));
    metadata.insert("model_provider_id".to_owned(), json!(route.provider));
    metadata.insert("workspace".to_owned(), json!(session.cwd.to_string_lossy()));
    metadata.insert("mode".to_owned(), json!("agent"));
    metadata.insert("cumulative_turn_secs".to_owned(), json!(0));
    metadata.insert("spawn_depth".to_owned(), json!(0));
    if let Some(fork) = &session.fork_of {
        metadata.insert("parent_session_id".to_owned(), json!(fork.id));
    }

    let messages: Vec<Value> = prepared.rows.iter().map(|row| row.message.clone()).collect();
    let mut entries = Vec::with_capacity(prepared.rows.len());
    let mut parent: Option<String> = None;
    for row in &prepared.rows {
        entries.push(json!({
            "id": row.source_id,
            "parent_id": parent,
            "kind": "message",
            "message": row.message,
            "created_at": timestamp(row.timestamp),
            "spawn_depth": 0,
        }));
        parent = Some(row.source_id.clone());
    }
    let leaf = parent;
    let journal = json!({
        "entries": entries,
        "leaf_id": leaf,
        "schema_version": JOURNAL_SCHEMA_VERSION,
        "spawn_depth": 0,
    });

    let mut root = Map::new();
    root.insert("schema_version".to_owned(), json!(SESSION_SCHEMA_VERSION));
    root.insert("metadata".to_owned(), Value::Object(metadata));
    root.insert(MESSAGE_FIELD.to_owned(), Value::Array(messages));
    root.insert("journal".to_owned(), journal);
    root.insert("leaf_id".to_owned(), json!(leaf));
    root.insert("system_prompt".to_owned(), Value::Null);
    if !prepared.merged.is_empty() {
        root.insert(MERGED_FIELD.to_owned(), json!(prepared.merged));
    }
    Value::Object(root)
}

/// A timestamp as Codewhale's chrono type reads it.
pub(crate) fn timestamp(at: Timestamp) -> String {
    jiff::fmt::strtime::format("%Y-%m-%dT%H:%M:%S%.9fZ", at).unwrap_or_else(|_| at.to_string())
}

fn role(role: &Role) -> &'static str {
    match role {
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::System => "system",
        Role::Tool => "user",
        Role::Other(other) if other == "developer" => "developer",
        Role::Other(_) => "system",
    }
}

fn blocks(content: &[Content]) -> Vec<Value> {
    content
        .iter()
        .filter_map(|block| match block {
            Content::Text(text) | Content::Summary(text) if !text.trim().is_empty() => {
                Some(json!({"type": "text", "text": text}))
            }
            Content::Error(error) if !error.trim().is_empty() => {
                Some(json!({"type": "text", "text": format!("[error: {error}]")}))
            }
            Content::ToolUse(call) if !call.input.is_null() => Some(json!({
                "type": "tool_use",
                "id": call.id.to_string(),
                "name": call.name,
                "input": call.input,
            })),
            Content::ToolUse(call) => {
                Some(json!({"type": "text", "text": tool_note(&call.name, &call.input)}))
            }
            Content::ToolResult(result) => {
                let content = result
                    .output_text()
                    .map_or_else(|| UNCAPTURED_OUTPUT.to_owned(), |text| text.into_owned());
                let mut block = Map::new();
                block.insert("type".to_owned(), json!("tool_result"));
                block.insert("tool_use_id".to_owned(), json!(result.call.to_string()));
                block.insert("content".to_owned(), json!(content));
                if result.error {
                    block.insert("is_error".to_owned(), json!(true));
                }
                Some(Value::Object(block))
            }
            Content::Reasoning(_)
            | Content::ReasoningSummary { .. }
            | Content::Patch(_)
            | Content::Other(_)
            | Content::Unknown(_)
            | Content::Text(_)
            | Content::Summary(_)
            | Content::Error(_) => None,
        })
        .collect()
}

fn usage_tokens(usage: Option<Usage>) -> u64 {
    let Some(usage) = usage else {
        return 0;
    };
    usage.total_input().unwrap_or(0).saturating_add(usage.output.unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::json;

    use super::*;
    use crate::harnesstools::session::{StopReason, ToolCallId, ToolResult, ToolUse};

    fn row(id: &str, role: Role, content: Vec<Content>) -> RehydrateMessage {
        RehydrateMessage {
            source_id: id.to_owned(),
            parent_source_id: None,
            timestamp: Timestamp::from_second(1_794_636_319).unwrap(),
            role,
            content,
            model: Some("gemini".to_owned()),
            provider: Some("google".to_owned()),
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
            title: Some("Branch test".to_owned()),
            cwd: std::env::temp_dir(),
            original_cwd: None,
            git_branch: Some("main".to_owned()),
            model: Some("gemini".to_owned()),
            started_at: Timestamp::from_second(1_794_636_319).unwrap(),
            messages,
            fork_of: None,
        }
    }

    #[rstest]
    fn route_uses_provider_model_then_root_default() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config.toml");
        std::fs::write(
            &config,
            "provider = \"zenmux\"\nmodel = \"root-model\"\ndefault_text_model = \
             \"default-model\"\n[providers.zenmux]\nmodel = \"provider-model\"\n",
        )
        .unwrap();
        assert_eq!(Route::from_config(&config), Route {
            provider: "zenmux".to_owned(),
            model: "provider-model".to_owned()
        });
        std::fs::write(&config, "provider = \"zenmux\"\n").unwrap();
        assert_eq!(Route::from_config(&config), Route {
            provider: "zenmux".to_owned(),
            model: "auto".to_owned()
        });
        std::fs::write(&config, "default_text_model = \"root-default\"\n").unwrap();
        assert_eq!(Route::from_config(&config), Route {
            provider: "deepseek".to_owned(),
            model: "root-default".to_owned()
        });
    }

    #[rstest]
    fn writes_a_snapshot_with_aligned_journal_and_messages() {
        let session = session(vec![
            row("u1", Role::User, vec![Content::Text("ping".to_owned())]),
            row("a1", Role::Assistant, vec![
                Content::Reasoning("private thinking".to_owned()),
                Content::ToolUse(ToolUse {
                    id: ToolCallId::from("call-1".to_owned()),
                    name: "read".to_owned(),
                    input: json!({"path": "/tmp/README.md"}),
                }),
            ]),
            row("r1", Role::Tool, vec![Content::ToolResult(ToolResult {
                call: ToolCallId::from("call-1".to_owned()),
                output: json!("hello"),
                error: false,
            })]),
        ]);
        let prepared = prepare(&session.messages);
        let snapshot = snapshot(&session, &Route::default(), &prepared);
        assert_eq!(snapshot["schema_version"], 2);
        assert_eq!(snapshot["metadata"]["title"], "Branch test");
        assert_eq!(snapshot["metadata"]["title_is_custom"], true);
        assert_eq!(snapshot["metadata"]["message_count"], 3);
        assert_eq!(snapshot["metadata"]["model"], "deepseek-flash");
        assert_eq!(snapshot["metadata"]["model_provider"], "deepseek");
        assert_eq!(snapshot["messages"].as_array().unwrap().len(), 3);
        let entries = snapshot["journal"]["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0]["id"], "u1");
        assert_eq!(entries[1]["parent_id"], "u1");
        assert_eq!(entries[1]["id"], "a1");
        assert_eq!(entries[2]["parent_id"], "a1");
        assert_eq!(snapshot["leaf_id"], "r1");
        let assistant = &snapshot["messages"][1]["content"].as_array().unwrap();
        assert_eq!(assistant.len(), 1, "reasoning dropped");
        assert_eq!(assistant[0]["type"], "tool_use");
        let result = &snapshot["messages"][2]["content"][0];
        assert_eq!(result["type"], "tool_result");
        assert_eq!(result["content"], "hello");
    }

    #[rstest]
    fn skipped_rows_are_recorded_in_the_merged_map() {
        let session = session(vec![
            row("empty", Role::System, vec![Content::ReasoningSummary { tokens: Some(2) }]),
            row("u1", Role::User, vec![Content::Text("hello".to_owned())]),
        ]);
        let prepared = prepare(&session.messages);
        assert_eq!(prepared.rows.len(), 1);
        assert_eq!(prepared.merged.get("empty").map(String::as_str), Some("u1"));
    }

    #[rstest]
    fn a_second_write_refuses_to_replace_the_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("sessions");
        let config = dir.path().join("config.toml");
        std::fs::write(&config, "provider = \"deepseek\"\n").unwrap();
        let session = session(vec![row("u1", Role::User, vec![Content::Text("hi".to_owned())])]);
        let written = rehydrate_into(&root, &config, &session).unwrap();
        assert!(written.path.ends_with("1a7db9b1-6a28-49a6-ac1e-cc083f1765df.json"));
        let err = rehydrate_into(&root, &config, &session).unwrap_err();
        assert!(matches!(err, RehydrateError::AlreadyExists(_)));
    }

    #[rstest]
    fn fork_writes_the_parent_session_id() {
        let mut session =
            session(vec![row("u1", Role::User, vec![Content::Text("hi".to_owned())])]);
        session.fork_of = Some(crate::harnesstools::rehydrate::ForkOf {
            id: "parent-session".to_owned(),
            atuin_id: None,
            path: None,
        });
        let snapshot = snapshot(&session, &Route::default(), &prepare(&session.messages));
        assert_eq!(snapshot["metadata"]["parent_session_id"], "parent-session");
    }
}
