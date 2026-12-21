//! Atuin's hooks in Codewhale's `config.toml`.
//!
//! Codewhale runs a hook's command through `sh -c` (`cmd /C` on Windows) with the workspace as the
//! current directory, and hands it the event's context in `DEEPSEEK_*` environment variables. So
//! atuin's command is plain `atuin hook codewhale`, which says from those variables whether a
//! shell call is starting or finishing (see `atuin::command::client::hook::event`).
//!
//! Atuin's two entries share the user's `config.toml` with every other hook, so an install
//! rewrites its own entries alone: they are the ones whose command runs `atuin hook codewhale`.

use std::path::{Path, PathBuf};

use toml_edit::{DocumentMut, InlineTable, Item, Table, Value};

use super::super::{InstallHookError, json_hooks};

/// The harness name atuin's hook command is given, which is also the author its commands are
/// recorded as.
const HARNESS: &str = "codewhale";

/// Codewhale's shell tool. A `tool_name` condition on it matches `Bash` and `exec_shell` too, its
/// other spellings.
const SHELL_TOOL: &str = "bash";

/// Which half of a shell call each entry runs atuin for, and the name `/hooks` lists it under.
const ENTRIES: [(&str, &str); 2] =
    [("atuin-before", "tool_call_before"), ("atuin-after", "tool_call_after")];

const NOT_TOML: InstallHookError =
    InstallHookError::Malformed("Codewhale's config.toml is not TOML");

const HOOKS_NOT_A_TABLE: InstallHookError =
    InstallHookError::Malformed("`hooks` in Codewhale's config.toml is not a table");

/// `hooks.hooks` as the list of entries Codewhale loads, made where there is none.
const ENTRIES_NOT_A_LIST: InstallHookError =
    InstallHookError::Malformed("`hooks.hooks` in Codewhale's config.toml is not a list of tables");

/// Install atuin's hooks in the Codewhale config at `config`, running `executable` (atuin, by
/// absolute path: Codewhale does not run hooks with the user's shell `PATH`), and return that
/// path. A config that already carries exactly these entries is left untouched, so a rerun after
/// an upgrade or a moved binary rewrites them and nothing else does.
pub async fn install(config: &Path, executable: &Path) -> Result<PathBuf, InstallHookError> {
    let command = json_hooks::hook_command(executable, HARNESS)?;
    let text = match tokio::fs::read_to_string(config).await {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(err) => return Err(err.into()),
    };
    let mut doc: DocumentMut = text.parse().map_err(|_| NOT_TOML)?;

    if install_into(&mut doc, &command)? {
        if let Some(parent) = config.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        tokio::fs::write(config, doc.to_string()).await?;
    }

    Ok(config.to_path_buf())
}

/// Whether the config at `config` holds atuin's entries: those whose command runs
/// `atuin hook codewhale`. A config that is not there yet holds none.
pub async fn has(config: &Path) -> Result<bool, InstallHookError> {
    let Some(mut doc) = read(config).await? else {
        return Ok(false);
    };
    let (entries, _) = read_entries(&mut doc)?;
    Ok(entries.iter().any(is_atuins))
}

/// Remove atuin's entries from the config at `config`, keeping every other entry as it was, and
/// say whether that changed it.
pub async fn uninstall(config: &Path) -> Result<bool, InstallHookError> {
    let Some(mut doc) = read(config).await? else {
        return Ok(false);
    };
    let (current, style) = read_entries(&mut doc)?;
    let kept: Vec<Table> = current.iter().filter(|hook| !is_atuins(hook)).cloned().collect();
    if kept.len() == current.len() {
        return Ok(false);
    }

    write_entries(&mut doc, style, kept)?;
    tokio::fs::write(config, doc.to_string()).await?;

    Ok(true)
}

/// The config at `config`, parsed; `None` where it is not there yet. One that is not TOML is an
/// error, as [`install`] makes it.
async fn read(config: &Path) -> Result<Option<DocumentMut>, InstallHookError> {
    let text = match tokio::fs::read_to_string(config).await {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    Ok(Some(text.parse().map_err(|_| NOT_TOML)?))
}

/// Add atuin's entries to `doc`, replacing whichever it holds, and say whether that changed it.
fn install_into(doc: &mut DocumentMut, command: &str) -> Result<bool, InstallHookError> {
    let before = doc.to_string();
    let (current, style) = read_entries(doc)?;
    let installed = with_atuins(current, command);

    write_entries(doc, style, installed)?;

    Ok(doc.to_string() != before)
}

/// How a config writes `hooks.hooks`: as `[[hooks.hooks]]` sections, as one inline array, or not
/// at all (the first, when atuin adds it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Style {
    Sections,
    Inline,
    Absent,
}

/// The `hooks.hooks` entries of `doc`, and how the file writes them.
fn read_entries(doc: &mut DocumentMut) -> Result<(Vec<Table>, Style), InstallHookError> {
    let Some(hooks) = doc.get_mut("hooks") else {
        return Ok((Vec::new(), Style::Absent));
    };
    let hooks = hooks.as_table_like_mut().ok_or(HOOKS_NOT_A_TABLE)?;
    let Some(entries) = hooks.get_mut("hooks") else {
        return Ok((Vec::new(), Style::Absent));
    };
    if let Some(tables) = entries.as_array_of_tables() {
        return Ok((tables.iter().cloned().collect(), Style::Sections));
    }
    let Item::Value(Value::Array(array)) = entries else {
        return Err(ENTRIES_NOT_A_LIST);
    };
    let mut tables = Vec::with_capacity(array.len());
    for value in array.iter() {
        let Some(inline) = value.as_inline_table() else {
            return Err(ENTRIES_NOT_A_LIST);
        };
        tables.push(inline.clone().into_table());
    }
    Ok((tables, Style::Inline))
}

/// Write `entries` into `doc`'s `hooks.hooks`, in the style the file already wrote them in.
fn write_entries(
    doc: &mut DocumentMut,
    style: Style,
    entries: Vec<Table>,
) -> Result<(), InstallHookError> {
    let item = match style {
        Style::Inline => {
            let mut array = toml_edit::Array::new();
            for table in entries {
                array.push(Value::InlineTable(table.into_inline_table()));
            }
            Item::Value(Value::Array(array))
        }
        // The reader template's shape, which atuin adds where the file named no entries.
        Style::Sections | Style::Absent => {
            let mut tables = toml_edit::ArrayOfTables::new();
            for table in entries {
                tables.push(table);
            }
            Item::ArrayOfTables(tables)
        }
    };
    *entries_item(doc)? = item;

    Ok(())
}

/// The `hooks.hooks` item of `doc`, made empty where there is none.
fn entries_item(doc: &mut DocumentMut) -> Result<&mut Item, InstallHookError> {
    let hooks =
        doc.entry("hooks").or_insert_with(implicit).as_table_like_mut().ok_or(HOOKS_NOT_A_TABLE)?;
    let entries = hooks
        .entry("hooks")
        .or_insert_with(|| Item::ArrayOfTables(toml_edit::ArrayOfTables::new()));
    Ok(entries)
}

/// A table of `doc`'s parent, kept implicit so that it takes no header of its own.
fn implicit() -> Item {
    let mut table = Table::new();
    table.set_implicit(true);
    Item::Table(table)
}

/// `hooks` with every entry atuin installed replaced by the ones `command` installs, at the place
/// the first of atuin's was, or after the user's when there was none. The user's entries keep
/// their order and their content.
fn with_atuins(hooks: Vec<Table>, command: &str) -> Vec<Table> {
    let mut kept = Vec::with_capacity(hooks.len() + ENTRIES.len());
    let mut at = None;
    for hook in hooks {
        if is_atuins(&hook) {
            at.get_or_insert(kept.len());
            continue;
        }
        kept.push(hook);
    }

    let at = at.unwrap_or(kept.len());
    let installed = ENTRIES.map(|(name, event)| entry(name, event, command));
    kept.splice(at..at, installed);
    kept
}

/// Whether `hook` is one atuin installed: its command runs `atuin hook codewhale`, or this
/// executable's own hook command.
fn is_atuins(hook: &Table) -> bool {
    hook.get("command").and_then(Item::as_str).is_some_and(|command| {
        json_hooks::invokes_atuin_hook(command, HARNESS)
            || crate::os::process::current_exe()
                .ok()
                .and_then(|exe| json_hooks::hook_command(&exe, HARNESS).ok())
                .is_some_and(|ours| command == ours)
    })
}

/// Atuin's hook for `event`, run as `command`.
fn entry(name: &str, event: &str, command: &str) -> Table {
    let mut condition = InlineTable::new();
    condition.insert("type", Value::from("tool_name"));
    condition.insert("name", Value::from(SHELL_TOOL));

    let mut table = Table::new();
    table.insert("name", toml_edit::value(name));
    table.insert("event", toml_edit::value(event));
    table.insert("command", toml_edit::value(command));
    table.insert("condition", Item::Value(Value::InlineTable(condition)));
    table
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    fn read(path: &Path) -> DocumentMut {
        std::fs::read_to_string(path).unwrap().parse().unwrap()
    }

    /// The command atuin installs is `atuin hook codewhale`, whatever else it adds.
    fn command() -> String {
        json_hooks::hook_command(Path::new("/opt/atuin/bin/atuin"), HARNESS).unwrap()
    }

    #[rstest]
    #[tokio::test]
    async fn writes_an_entry_for_each_half_of_a_shell_call() {
        let home = tempfile::tempdir().unwrap();
        let config = super::super::config_path(home.path());

        let installed = install(&config, Path::new("/opt/atuin/bin/atuin")).await.unwrap();

        assert_eq!(installed, config);
        let doc = read(&config);
        let hooks = doc["hooks"]["hooks"].as_array_of_tables().unwrap();
        assert_eq!(hooks.len(), 2);
        let command = command();
        for (hook, (name, event)) in hooks.iter().zip(ENTRIES) {
            assert_eq!(hook["name"].as_str(), Some(name));
            assert_eq!(hook["event"].as_str(), Some(event));
            assert_eq!(hook["command"].as_str(), Some(command.as_str()));
            assert_eq!(hook["condition"]["type"].as_str(), Some("tool_name"));
            assert_eq!(hook["condition"]["name"].as_str(), Some(SHELL_TOOL));
        }
    }

    #[rstest]
    #[tokio::test]
    async fn a_second_install_changes_nothing() {
        let home = tempfile::tempdir().unwrap();
        let config = super::super::config_path(home.path());
        let atuin = Path::new("/opt/atuin/bin/atuin");
        install(&config, atuin).await.unwrap();
        let written = std::fs::read_to_string(&config).unwrap();

        assert_eq!(install(&config, atuin).await.unwrap(), config);
        assert_eq!(std::fs::read_to_string(&config).unwrap(), written);
    }

    /// The rest of the user's config is theirs: their own hooks, their providers, their comments.
    #[rstest]
    #[tokio::test]
    async fn keeps_the_users_own_hooks_and_settings() {
        let home = tempfile::tempdir().unwrap();
        let config = super::super::config_path(home.path());
        std::fs::write(
            &config,
            r#"provider = "google"

# Rewrites commands for the model.
[[hooks.hooks]]
name = "rtk-rewrite"
event = "tool_call_before"
command = "rtk hook codewhale"
condition = { type = "tool_name", name = "bash" }
"#,
        )
        .unwrap();

        install(&config, Path::new("/opt/atuin/bin/atuin")).await.unwrap();

        let text = std::fs::read_to_string(&config).unwrap();
        assert!(text.contains("# Rewrites commands for the model."), "{text}");
        assert!(text.contains("provider = \"google\""), "{text}");
        let doc: DocumentMut = text.parse().unwrap();
        let names: Vec<_> = doc["hooks"]["hooks"]
            .as_array_of_tables()
            .unwrap()
            .iter()
            .filter_map(|hook| hook["name"].as_str())
            .collect();
        assert_eq!(names, ["rtk-rewrite", "atuin-before", "atuin-after"]);
    }

    /// A moved binary, or an entry edited by hand, is rewritten: atuin's entries are its own.
    #[rstest]
    #[case::moved_binary(
        r#"[[hooks.hooks]]
name = "atuin-before"
event = "tool_call_before"
command = "/old/atuin hook codewhale"
"#
    )]
    #[case::duplicated(
        r#"[[hooks.hooks]]
name = "atuin-before"
event = "tool_call_before"
command = "atuin hook codewhale"

[[hooks.hooks]]
name = "atuin-after"
event = "tool_call_after"
command = "atuin hook codewhale"

[[hooks.hooks]]
name = "atuin-before"
event = "tool_call_before"
command = "atuin hook codewhale"
"#
    )]
    #[tokio::test]
    async fn an_outdated_install_is_rewritten(#[case] existing: &str) {
        let home = tempfile::tempdir().unwrap();
        let config = super::super::config_path(home.path());
        std::fs::write(&config, existing).unwrap();

        install(&config, Path::new("/opt/atuin/bin/atuin")).await.unwrap();

        let doc = read(&config);
        let hooks = doc["hooks"]["hooks"].as_array_of_tables().unwrap();
        let installed: Vec<_> = hooks
            .iter()
            .filter(|hook| is_atuins(hook))
            .map(|hook| hook["event"].as_str().unwrap())
            .collect();
        assert_eq!(installed, ["tool_call_before", "tool_call_after"]);
        let command = command();
        for hook in hooks.iter().filter(|hook| is_atuins(hook)) {
            assert_eq!(hook["command"].as_str(), Some(command.as_str()));
        }
    }

    /// A config atuin can't read as TOML, or one whose hooks are not the list Codewhale loads, is
    /// left as it is.
    #[rstest]
    #[case::not_toml("provider = ", "is not TOML")]
    #[case::hooks_not_a_table("hooks = 3", "`hooks`")]
    #[case::entries_not_a_list(
        "[hooks]\nhooks = { event = \"tool_call_before\" }",
        "`hooks.hooks`"
    )]
    #[tokio::test]
    async fn a_config_it_cannot_read_is_refused(#[case] existing: &str, #[case] message: &str) {
        let home = tempfile::tempdir().unwrap();
        let config = super::super::config_path(home.path());
        std::fs::write(&config, existing).unwrap();

        let err = install(&config, Path::new("/opt/atuin/bin/atuin")).await.unwrap_err();

        assert!(err.to_string().contains(message), "{err}");
        assert_eq!(std::fs::read_to_string(&config).unwrap(), existing);
    }

    #[cfg(not(windows))]
    #[rstest]
    #[tokio::test]
    async fn quotes_the_executable_path() {
        let home = tempfile::tempdir().unwrap();
        let config = super::super::config_path(home.path());

        install(&config, Path::new("/opt/Atuin's bin/atuin")).await.unwrap();

        let doc = read(&config);
        let hooks = doc["hooks"]["hooks"].as_array_of_tables().unwrap();
        let command = hooks.get(0).unwrap()["command"].as_str();
        assert_eq!(command, Some(r#""/opt/Atuin's bin/atuin" hook codewhale"#));
    }

    /// Codewhale writes its hooks as one inline array in some configs. Atuin adds its own in
    /// that style rather than turning the file into sections.
    #[rstest]
    #[tokio::test]
    async fn an_inline_list_keeps_its_style() {
        let home = tempfile::tempdir().unwrap();
        let config = super::super::config_path(home.path());
        std::fs::write(
            &config,
            "hooks = { hooks = [ { name = \"mine\", event = \"turn_end\", command = \"say done\" \
             } ] }\n",
        )
        .unwrap();

        install(&config, Path::new("/opt/atuin/bin/atuin")).await.unwrap();

        let doc = read(&config);
        let hooks = doc["hooks"]["hooks"].as_array().expect("still one inline array");
        assert_eq!(hooks.len(), 3);
        assert_eq!(
            hooks
                .get(0)
                .and_then(|hook| hook.as_inline_table())
                .and_then(|table| table.get("name"))
                .and_then(|value| value.as_str()),
            Some("mine")
        );
        let events: Vec<_> = hooks
            .iter()
            .skip(1)
            .map(|hook| {
                hook.as_inline_table()
                    .and_then(|table| table.get("event"))
                    .and_then(|value| value.as_str())
                    .unwrap()
            })
            .collect();
        assert_eq!(events, ["tool_call_before", "tool_call_after"]);
        assert!(has(&config).await.unwrap());
    }

    /// `has` reads what `install` wrote; `uninstall` takes atuin's entries back out and leaves
    /// the user's.
    #[rstest]
    #[tokio::test]
    async fn has_reads_what_install_wrote_and_uninstall_takes_it_back() {
        let home = tempfile::tempdir().unwrap();
        let config = super::super::config_path(home.path());
        std::fs::write(
            &config,
            "hooks = { hooks = [ { name = \"mine\", event = \"turn_end\", command = \"say done\" \
             } ] }\n",
        )
        .unwrap();

        assert!(!has(&config).await.unwrap(), "the user's entry is not atuin's");
        install(&config, Path::new("/opt/atuin/bin/atuin")).await.unwrap();
        assert!(has(&config).await.unwrap());

        assert!(uninstall(&config).await.unwrap());
        assert!(!has(&config).await.unwrap());
        assert!(!uninstall(&config).await.unwrap(), "nothing left to take out");
        let doc = read(&config);
        let hooks = doc["hooks"]["hooks"].as_array().unwrap();
        assert_eq!(hooks.len(), 1, "the user's entry stays");
        assert_eq!(
            hooks
                .get(0)
                .and_then(|hook| hook.as_inline_table())
                .and_then(|table| table.get("name"))
                .and_then(|value| value.as_str()),
            Some("mine")
        );
    }
}
