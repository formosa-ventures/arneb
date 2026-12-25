//! Recording agent statements in an audit log.
//!
//! The service knows when a statement starts and ends; where the record goes
//! is behind [`StatementAudit`]. The record is written before the statement
//! runs, and a statement whose record cannot be written does not run. The
//! outcome follows once the statement has ended, however it ends: finished,
//! failed, cancelled by its user, killed, or abandoned.

use std::str::FromStr;
use std::sync::{Arc, Mutex};

use arneb_scheduler::QueryTags;

use super::error::AgentErrorCode;
use super::statement::Phase;

/// Which agent statements are audited (`[agent_api] audit_statements`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AuditStatements {
    /// None.
    #[default]
    Off,
    /// Those that do not only read, including SQL that does not parse.
    Writes,
    /// Every statement, table samples and profiles included.
    All,
}

impl AuditStatements {
    /// Whether a statement is audited; `reads` tells whether it only reads.
    pub fn covers(self, reads: impl FnOnce() -> bool) -> bool {
        match self {
            Self::Off => false,
            Self::Writes => !reads(),
            Self::All => true,
        }
    }

    /// The configured name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Writes => "writes",
            Self::All => "all",
        }
    }
}

impl FromStr for AuditStatements {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        [Self::Off, Self::Writes, Self::All]
            .into_iter()
            .find(|v| s.eq_ignore_ascii_case(v.as_str()))
            .ok_or_else(|| format!("'{s}' is not one of off, writes, all"))
    }
}

/// A statement about to run.
#[derive(Debug, Clone)]
pub struct AuditedStatement {
    /// Statement id (the query tracker's query id).
    pub id: String,
    /// The SQL text.
    pub sql: String,
    /// The default catalog and schema the request named.
    pub catalog: Option<String>,
    /// See `catalog`.
    pub schema: Option<String>,
    /// The client's query tags.
    pub tags: QueryTags,
}

/// How an audited statement ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditedOutcome {
    /// It finished.
    Finished {
        /// The rows it produced (for a truncated result, those up to where
        /// it stopped).
        rows: u64,
    },
    /// It failed or was cancelled ([`AgentErrorCode::Cancelled`]).
    Error(AgentErrorCode),
}

/// Records how a statement ended. Blocking.
pub type AuditEnd = Box<dyn FnOnce(AuditedOutcome) + Send>;

/// Where one caller's audited statements are recorded.
pub trait StatementAudit: Send + Sync {
    /// Record that `statement` is about to run, durably; it runs only on
    /// `Ok`. Blocking.
    fn begin(&self, statement: &AuditedStatement) -> Result<AuditEnd, String>;
}

/// An audited statement's record while it runs.
pub(crate) struct AuditSlot {
    audit: Arc<dyn StatementAudit>,
    statement: AuditedStatement,
    /// Set once the record is written, taken by whoever records the end.
    end: Mutex<Option<AuditEnd>>,
}

impl AuditSlot {
    pub(crate) fn new(audit: Arc<dyn StatementAudit>, statement: AuditedStatement) -> Self {
        Self {
            audit,
            statement,
            end: Mutex::new(None),
        }
    }

    /// Writes the record. Blocking.
    pub(crate) fn begin(&self) -> Result<(), String> {
        let end = self.audit.begin(&self.statement)?;
        *self.end.lock().unwrap_or_else(|e| e.into_inner()) = Some(end);
        Ok(())
    }

    /// Records the end of a statement now in terminal `phase`, off the async
    /// threads. Does nothing when no record was written (yet) or the end is
    /// recorded already, so both the end of the statement and the end of
    /// [`Self::begin`] call it, and the later one records.
    pub(crate) fn finish(&self, phase: &Phase) {
        let outcome = match phase {
            Phase::Queued(_) | Phase::Running => return,
            Phase::Finished(output) => AuditedOutcome::Finished {
                rows: output.retained.produced,
            },
            Phase::Failed(e) | Phase::Cancelled(e) => AuditedOutcome::Error(e.code),
        };
        let end = self.end.lock().unwrap_or_else(|e| e.into_inner()).take();
        let Some(end) = end else { return };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn_blocking(move || end(outcome));
            }
            Err(_) => end(outcome),
        }
    }
}
