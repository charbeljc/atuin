//! Codewhale (`codewhale`): installing its hooks, and where it keeps its state.
//!
//! Codewhale runs a hook as a shell command with the event's context in `DEEPSEEK_*` environment
//! variables rather than in a payload of its own shape, so its hook command is plain
//! `atuin hook codewhale` (see [`hooks`]). It keeps that configuration, and everything else, under
//! `$CODEWHALE_HOME`, else `~/.codewhale` (Codewhale's `codewhale_paths::codewhale_home`).

use std::path::{Path, PathBuf};

use super::rehydrate::{RehydrateError, RehydrateSession, Rehydrated};
use super::resume::{self, CwdRequirement, ResumeError, ResumePlan, ResumeTarget};
use super::{Harness, HookChange, HookChanges, HookSet, InstallHookError};
use crate::dirs::home_dir;
use crate::path::PathBufExt as _;

pub mod hooks;
pub mod session;

/// Codewhale's home: `$CODEWHALE_HOME`, else `~/.codewhale`.
///
/// Follows Codewhale's path rules: Unicode values are trimmed, a leading `~` is expanded, and a
/// relative override is ignored rather than turning global state into a repo-local path.
pub(crate) fn home() -> PathBuf {
    absolute_env_path("CODEWHALE_HOME").unwrap_or_else(|| home_dir().joined(".codewhale"))
}

/// The legacy DeepSeek home Codewhale still reads as a compatibility fallback.
fn legacy_home() -> PathBuf {
    home_dir().joined(".deepseek")
}

fn home_is_explicit() -> bool {
    absolute_env_path("CODEWHALE_HOME").is_some()
}

fn env_path(name: &str) -> Option<PathBuf> {
    let value = crate::env::var_os(name)?;
    if value.is_empty() {
        return None;
    }
    let path = match value.into_string() {
        Ok(value) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                return None;
            }
            PathBuf::from(trimmed)
        }
        Err(value) => PathBuf::from(value),
    };
    Some(expand_tilde(path))
}

fn expand_tilde(path: PathBuf) -> PathBuf {
    let Some(value) = path.to_str() else {
        return path;
    };
    if value == "~" {
        return home_dir();
    }
    if let Some(suffix) = value.strip_prefix("~/").or_else(|| value.strip_prefix("~\\")) {
        let suffix = suffix.trim_start_matches(['/', '\\']);
        let mut expanded = home_dir();
        if !suffix.is_empty() {
            expanded.push(suffix);
        }
        return expanded;
    }
    path
}

fn absolute_env_path(name: &str) -> Option<PathBuf> {
    env_path(name).filter(|path| path.is_absolute())
}

/// The `config.toml` of Codewhale home `home`, where it reads its hooks from.
pub(crate) fn config_path(home: &Path) -> PathBuf {
    home.join("config.toml")
}

/// The config file Codewhale actually reads.
///
/// Mirrors Codewhale's precedence: `CODEWHALE_CONFIG_PATH`, then legacy `DEEPSEEK_CONFIG_PATH`,
/// then `$CODEWHALE_HOME/config.toml`; otherwise the legacy `~/.deepseek/config.toml` when only
/// that exists.
pub(crate) fn resolved_config_path() -> PathBuf {
    if let Some(path) = absolute_env_path("CODEWHALE_CONFIG_PATH")
        .or_else(|| absolute_env_path("DEEPSEEK_CONFIG_PATH"))
    {
        return path;
    }
    let primary = config_path(&home());
    if home_is_explicit() || primary.exists() {
        return primary;
    }
    let legacy = config_path(&legacy_home());
    if legacy.exists() {
        return legacy;
    }
    primary
}

/// Codewhale's MCP config file: the `mcp_config_path` setting, else `$CODEWHALE_HOME/mcp.json`,
/// with the same legacy DeepSeek fallback as its default state paths.
pub(crate) fn mcp_config_path() -> PathBuf {
    if let Some(path) = configured_mcp_path(&resolved_config_path()) {
        return path;
    }
    let primary = home().joined("mcp.json");
    if home_is_explicit() || primary.exists() {
        return primary;
    }
    let legacy = legacy_home().joined("mcp.json");
    if legacy.exists() {
        return legacy;
    }
    primary
}

fn configured_mcp_path(config: &Path) -> Option<PathBuf> {
    let text = std::fs::read_to_string(config).ok()?;
    let doc: toml_edit::DocumentMut = text.parse().ok()?;
    let value = doc.get("mcp_config_path")?.as_str()?.trim();
    if value.is_empty() {
        return None;
    }
    let path = expand_tilde(PathBuf::from(value));
    path.is_absolute().then_some(path)
}

/// Why atuin can't write a Codewhale session back: it reads the snapshots the harness saves (see
/// [`session`]), but writes none of them, so a continuation or a fork has nowhere to land.
pub(crate) const NO_WRITER: &str = "atuin does not write Codewhale's sessions yet";

#[derive(Debug, Clone, Copy, Default)]
pub struct Codewhale;

impl Harness for Codewhale {
    fn name(&self) -> &'static str {
        "codewhale"
    }

    fn display_name(&self) -> &'static str {
        "Codewhale"
    }

    fn program(&self) -> &'static str {
        "codewhale"
    }

    fn home_vars(&self) -> &'static [&'static str] {
        &["CODEWHALE_HOME", "CODEWHALE_CONFIG_PATH", "DEEPSEEK_CONFIG_PATH"]
    }

    /// Codewhale reads every `[[hooks.hooks]]` entry of its `config.toml` (see [`hooks`]).
    async fn change_hooks(&self, changes: HookChanges) -> Result<HookSet, InstallHookError> {
        let config = resolved_config_path();
        match changes.history {
            HookChange::Install => {
                let executable = crate::atuin_exe::launch_path().await?;
                hooks::install(&config, executable).await?;
            }
            HookChange::Remove => {
                hooks::uninstall(&config).await?;
            }
            HookChange::Keep => {}
        }
        self.hooks().await
    }

    async fn hooks(&self) -> Result<HookSet, InstallHookError> {
        Ok(HookSet {
            history: hooks::has(&resolved_config_path()).await?,
            prompt: false,
        })
    }

    /// `codewhale --resume <id>`, which resumes a session by its id, or a prefix of it, from
    /// anywhere. The session's own directory is the right one to be in.
    fn resume_plan(&self, target: &ResumeTarget) -> Result<ResumePlan, ResumeError> {
        let args = ["--resume".to_owned(), target.id.clone()];
        Ok(resume::plan(target, CwdRequirement::Preferred, self.program(), args))
    }

    /// The saved snapshot of `id`: `sessions/<id>.json` under the home, when it is there.
    async fn locate(&self, id: &str) -> Option<PathBuf> {
        session::locate(&session::sessions_dir(), id)
    }

    /// Not, yet: atuin writes no Codewhale snapshot.
    async fn rehydrate(&self, _session: &RehydrateSession) -> Result<Rehydrated, RehydrateError> {
        Err(RehydrateError::Unsupported("Codewhale"))
    }

    fn writes_sessions(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn resumes_by_id() {
        let target = ResumeTarget::new("sess_01a19e1c").with_cwd("/work");
        let plan = Codewhale.resume_plan(&target).unwrap();
        assert_eq!(plan.program, "codewhale");
        assert_eq!(plan.args, ["--resume", "sess_01a19e1c"]);
        assert_eq!(plan.cwd_requirement, CwdRequirement::Preferred);
    }

    /// Codewhale's home is the variable it reads, else `~/.codewhale`, and its hooks live in the
    /// `config.toml` there.
    #[rstest]
    #[case::default(None, ".codewhale/config.toml")]
    #[case::explicit(Some("codewhale-home"), "codewhale-home/config.toml")]
    fn config_lives_in_codewhale_home(#[case] var: Option<&str>, #[case] relative: &str) {
        let home = tempfile::tempdir().unwrap();
        let env = crate::env::MockEnv::install();
        env.set("HOME", home.path());
        if let Some(var) = var {
            env.set("CODEWHALE_HOME", home.path().join(var));
        }

        assert_eq!(config_path(&super::home()), home.path().join(relative));
    }

    #[rstest]
    fn home_follows_codewhale_environment_rules() {
        let home = tempfile::tempdir().unwrap();
        let env = crate::env::MockEnv::install();
        env.set("HOME", home.path());

        env.set("CODEWHALE_HOME", "~/custom");
        assert_eq!(super::home(), home.path().join("custom"));

        env.set("CODEWHALE_HOME", "   ");
        assert_eq!(super::home(), home.path().join(".codewhale"));

        env.set("CODEWHALE_HOME", "relative-home");
        assert_eq!(super::home(), home.path().join(".codewhale"));
    }

    #[rstest]
    fn config_path_follows_codewhale_precedence() {
        let home = tempfile::tempdir().unwrap();
        let env = crate::env::MockEnv::install();
        env.set("HOME", home.path());
        let primary = home.path().join(".codewhale/config.toml");
        let legacy = home.path().join(".deepseek/config.toml");
        std::fs::create_dir_all(legacy.parent().unwrap()).unwrap();
        std::fs::write(&legacy, "provider = \"deepseek\"\n").unwrap();
        assert_eq!(resolved_config_path(), legacy);

        std::fs::create_dir_all(primary.parent().unwrap()).unwrap();
        std::fs::write(&primary, "provider = \"openai\"\n").unwrap();
        assert_eq!(resolved_config_path(), primary);

        let custom = home.path().join("custom.toml");
        env.set("CODEWHALE_CONFIG_PATH", &custom);
        assert_eq!(resolved_config_path(), custom);

        env.set("CODEWHALE_CONFIG_PATH", "relative.toml");
        assert_eq!(resolved_config_path(), primary);
    }

    #[rstest]
    fn mcp_config_path_follows_codewhale_config_and_legacy() {
        let home = tempfile::tempdir().unwrap();
        let env = crate::env::MockEnv::install();
        env.set("HOME", home.path());
        let primary = home.path().join(".codewhale/mcp.json");
        let legacy = home.path().join(".deepseek/mcp.json");
        std::fs::create_dir_all(legacy.parent().unwrap()).unwrap();
        std::fs::write(&legacy, "{}\n").unwrap();
        assert_eq!(mcp_config_path(), legacy);

        std::fs::create_dir_all(primary.parent().unwrap()).unwrap();
        std::fs::write(&primary, "{}\n").unwrap();
        assert_eq!(mcp_config_path(), primary);

        let config = home.path().join(".codewhale/config.toml");
        std::fs::write(&config, "mcp_config_path = \"~/custom-mcp.json\"\n").unwrap();
        assert_eq!(mcp_config_path(), home.path().join("custom-mcp.json"));

        std::fs::write(&config, "mcp_config_path = \"relative-mcp.json\"\n").unwrap();
        assert_eq!(mcp_config_path(), primary);
    }
}
