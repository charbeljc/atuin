//! Codewhale (`codewhale`): installing its hooks, and where it keeps its state.
//!
//! Codewhale runs a hook as a shell command with the event's context in `DEEPSEEK_*` environment
//! variables rather than in a payload of its own shape, so its hook command is plain
//! `atuin hook codewhale` (see [`hooks`]). It keeps that configuration, and everything else, under
//! `$CODEWHALE_HOME`, else `~/.codewhale` (Codewhale's `codewhale_paths::codewhale_home`).

use std::path::{Path, PathBuf};

use super::rehydrate::{RehydrateError, RehydrateSession, Rehydrated};
use super::resume::{self, CwdRequirement, ResumeError, ResumePlan, ResumeTarget};
use super::{Harness, InstallHookError};
use crate::dirs::home_dir;
use crate::env::var_nonempty;
use crate::path::PathBufExt as _;

pub mod hooks;
pub mod session;

/// Codewhale's home: `$CODEWHALE_HOME`, else `~/.codewhale`.
pub(crate) fn home() -> PathBuf {
    var_nonempty("CODEWHALE_HOME").map_or_else(|| home_dir().joined(".codewhale"), PathBuf::from)
}

/// The `config.toml` of Codewhale home `home`, where it reads its hooks from.
pub(crate) fn config_path(home: &Path) -> PathBuf {
    home.join("config.toml")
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
        &["CODEWHALE_HOME"]
    }

    /// Codewhale reads every `[[hooks.hooks]]` entry of its `config.toml` (see [`hooks`]).
    async fn install_hooks(&self) -> Result<PathBuf, InstallHookError> {
        hooks::install(&config_path(&home()), &std::env::current_exe()?).await
    }

    async fn has_hooks(&self) -> Result<bool, InstallHookError> {
        hooks::has(&config_path(&home())).await
    }

    async fn uninstall_hooks(&self) -> Result<bool, InstallHookError> {
        hooks::uninstall(&config_path(&home())).await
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
}
