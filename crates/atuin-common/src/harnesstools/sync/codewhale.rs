//! Codewhale keeps its transcripts to itself: atuin reads none of them yet, so there is nothing
//! to fast-forward. Its commands still reach atuin's history through its hooks.

use std::path::Path;

use super::{
    AppendOptions, AppendOutcome, Liveness, LocalTip, ReplaceOutcome, SessionSync, SyncError,
};
use crate::harnesstools::codewhale::{Codewhale, NO_SESSIONS};
use crate::harnesstools::rehydrate::RehydrateMessage;

impl SessionSync for Codewhale {
    async fn local_tip(&self, _id: &str) -> Result<Option<LocalTip>, SyncError> {
        Err(SyncError::Unsupported(NO_SESSIONS))
    }

    async fn is_live(&self, _id: &str, _cwd: Option<&Path>) -> Liveness {
        Liveness::Unknown
    }

    async fn append(
        &self,
        _id: &str,
        _base: &LocalTip,
        _lines: &[RehydrateMessage],
        _options: &AppendOptions<'_>,
    ) -> Result<AppendOutcome, SyncError> {
        Err(SyncError::Unsupported(NO_SESSIONS))
    }

    async fn replace(
        &self,
        _id: &str,
        _base: &LocalTip,
        _branch: &[RehydrateMessage],
        _options: &AppendOptions<'_>,
        _backups: &Path,
    ) -> Result<ReplaceOutcome, SyncError> {
        Err(SyncError::Unsupported(NO_SESSIONS))
    }
}
