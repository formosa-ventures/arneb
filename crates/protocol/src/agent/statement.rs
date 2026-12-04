//! One agent-API statement: the request and status documents, and the
//! per-statement state the service keeps between requests.

use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tokio::time::Instant;

use arneb_common::identifiers::QueryId;
use arneb_scheduler::QueueTicket;

use super::error::{AgentError, AgentErrorCode};
use super::limits::AgentLimits;
use super::results::{page, ResultPage, Retained, TruncatedBy};

/// Body of a statement submission.
#[derive(Debug, Clone, Deserialize)]
pub struct SubmitRequest {
    /// The SQL statement.
    pub sql: String,
    /// Default catalog for unqualified names.
    #[serde(default)]
    pub catalog: Option<String>,
    /// Default schema for unqualified names.
    #[serde(default)]
    pub schema: Option<String>,
    /// Rows to retain for the client.
    #[serde(default)]
    pub max_rows: Option<usize>,
}

/// Lifecycle state of a statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum StatementState {
    /// Waiting for admission.
    Queued,
    /// Executing.
    Running,
    /// Completed successfully.
    Finished,
    /// Completed with an error.
    Failed,
    /// Cancelled by the client or as abandoned.
    Cancelled,
}

impl StatementState {
    /// Whether the statement has stopped executing.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Finished | Self::Failed | Self::Cancelled)
    }
}

/// A result column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Column {
    /// Column name.
    pub name: String,
    /// SQL type, as Trino spells it (`bigint`, `varchar`, `decimal(12,2)`, …).
    #[serde(rename = "type")]
    pub type_name: String,
}

/// What `submit`, `status` and `cancel` report about a statement.
#[derive(Debug, Clone, Serialize)]
pub struct StatementStatus {
    /// Statement id (the query tracker's query id).
    pub id: String,
    /// Lifecycle state.
    pub state: StatementState,
    /// Current position in the admission queue (1 = next), read live at
    /// status time; `None` unless the statement is waiting for admission.
    pub queue_position: Option<usize>,
    /// Time since submission (until completion, once terminal).
    pub elapsed_ms: u64,
    /// Kind of a statement without a result set (e.g. `CREATE TABLE`).
    pub update_type: Option<String>,
    /// Result columns, once finished.
    pub columns: Option<Vec<Column>>,
    /// Rows in the result, once finished, kept or not; `None` while running
    /// and when the query produced more than `max_rows` rows, since
    /// execution stops after `max_rows + 1` and never learns the full count.
    pub total_rows: Option<u64>,
    /// Whether rows beyond the retained ones were dropped.
    pub truncated: bool,
    /// Why rows were dropped, when `truncated`: `max_rows`,
    /// `max_retained_bytes`, `user_budget` or `server_budget`.
    pub truncated_by: Option<TruncatedBy>,
    /// What to do when not even the first row could be kept.
    pub truncated_hint: Option<String>,
    /// When `truncated`: NULLs and smallest / largest value per column of
    /// the first rows produced (kept or not, at most `max_rows + 1`).
    /// `complete` says whether those are the whole result.
    pub truncated_summary: Option<super::results::ResultSummary>,
    /// Rows kept for the client at most (the request's `max_rows`).
    pub max_rows: usize,
    /// The first page of rows, once finished.
    pub first_page: Option<ResultPage>,
    /// Why the statement failed or was cancelled.
    pub error: Option<AgentError>,
}

/// What a finished statement keeps: its shape and the retained rows.
pub(crate) struct FinishedOutput {
    pub(crate) columns: Option<Vec<Column>>,
    pub(crate) update_type: Option<String>,
    pub(crate) retained: Retained,
}

pub(crate) enum Phase {
    /// Waiting for admission; its queue ticket once it has been queued.
    Queued(Option<QueueTicket>),
    Running,
    Finished(FinishedOutput),
    Failed(AgentError),
    Cancelled(AgentError),
}

impl Phase {
    pub(crate) fn state(&self) -> StatementState {
        match self {
            Self::Queued(_) => StatementState::Queued,
            Self::Running => StatementState::Running,
            Self::Finished(_) => StatementState::Finished,
            Self::Failed(_) => StatementState::Failed,
            Self::Cancelled(_) => StatementState::Cancelled,
        }
    }
}

pub(crate) struct Inner {
    pub(crate) phase: Phase,
    pub(crate) last_access: Instant,
    pub(crate) ended: Option<Instant>,
    /// Requests currently long-polling the statement.
    pub(crate) waiters: usize,
    /// Whether a page reaching the last retained row has been served;
    /// such statements are evicted first when the retained budget is short.
    pub(crate) read_to_end: bool,
}

/// A statement the service tracks between requests.
pub(crate) struct Statement {
    pub(crate) id: String,
    pub(crate) tracker_id: QueryId,
    pub(crate) user: String,
    pub(crate) sql: String,
    /// Rows kept after completion (validated against the ceiling).
    pub(crate) max_rows: usize,
    pub(crate) created: Instant,
    pub(crate) inner: Mutex<Inner>,
    /// Flipped to `true` once the statement is terminal.
    pub(crate) done: watch::Sender<bool>,
    pub(crate) abort: Mutex<Option<AbortHandle>>,
    /// Runs the statement's work; kills and client cancels go through it,
    /// so neither relabels work that already returned.
    pub(crate) switch: arneb_scheduler::KillSwitch,
    /// A reaper cancel is in flight, so later reaper passes do not start
    /// another one while it waits on a poll of the work.
    pub(crate) reaping: std::sync::atomic::AtomicBool,
}

impl Statement {
    pub(crate) fn new(tracker_id: QueryId, user: &str, sql: String, max_rows: usize) -> Self {
        let now = Instant::now();
        Self {
            id: tracker_id.to_string(),
            tracker_id,
            user: user.to_string(),
            sql,
            max_rows,
            created: now,
            inner: Mutex::new(Inner {
                phase: Phase::Queued(None),
                last_access: now,
                ended: None,
                waiters: 0,
                read_to_end: false,
            }),
            done: watch::channel(false).0,
            abort: Mutex::new(None),
            switch: arneb_scheduler::KillSwitch::new(),
            reaping: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub(crate) fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn is_terminal(&self) -> bool {
        self.lock().phase.state().is_terminal()
    }

    /// Time since the last client request; zero while a request is
    /// waiting on the statement.
    pub(crate) fn idle(&self) -> std::time::Duration {
        let inner = self.lock();
        if inner.waiters > 0 {
            return std::time::Duration::ZERO;
        }
        inner.last_access.elapsed()
    }

    /// Marks a request as waiting on the statement until the guard drops,
    /// which also touches it. The reaper never sees a waited-on statement
    /// as idle.
    pub(crate) fn attach_waiter(&self) -> WaiterGuard<'_> {
        self.lock().waiters += 1;
        WaiterGuard { statement: self }
    }

    /// Records a client request against the statement.
    pub(crate) fn touch(&self) {
        self.lock().last_access = Instant::now();
    }

    /// [`Self::touch`], returning the access time it replaced and the one
    /// it set, for [`Self::untouch`].
    pub(crate) fn touch_from(&self) -> (Instant, Instant) {
        let mut inner = self.lock();
        let now = Instant::now();
        (std::mem::replace(&mut inner.last_access, now), now)
    }

    /// Puts back the access time `before` that a [`Self::touch_from`]
    /// replaced with `touched`, unless the statement was accessed since.
    pub(crate) fn untouch(&self, before: Instant, touched: Instant) {
        let mut inner = self.lock();
        if inner.last_access == touched {
            inner.last_access = before;
        }
    }

    /// Moves a statement that is still executing to `phase` (terminal).
    /// Returns `false` when it had already ended.
    pub(crate) fn end(&self, phase: Phase) -> bool {
        self.end_with(|| phase)
    }

    /// As [`Self::end`], with the phase decided by `phase` under the
    /// statement's lock, and only when it has not ended yet, so that
    /// recording the outcome in the tracker and choosing the phase are one
    /// step against a concurrent cancel.
    pub(crate) fn end_with(&self, phase: impl FnOnce() -> Phase) -> bool {
        {
            let mut inner = self.lock();
            if inner.phase.state().is_terminal() {
                return false;
            }
            inner.phase = phase();
            inner.ended = Some(Instant::now());
        }
        let _ = self.done.send(true);
        true
    }

    /// The status document, with a first page of at most `page_bytes` of
    /// rows once finished. The page is encoded after the lock is released,
    /// from a cheap clone of the retained rows.
    pub(crate) fn status(&self, limits: &AgentLimits, page_bytes: usize) -> StatementStatus {
        self.status_with(limits, Some(page_bytes))
    }

    /// [`status`](Self::status), with `first_page` left `None` unless a
    /// `page_bytes` budget is given.
    pub(crate) fn status_with(
        &self,
        limits: &AgentLimits,
        page_bytes: Option<usize>,
    ) -> StatementStatus {
        let (mut status, retained) = {
            let inner = self.lock();
            let elapsed = inner
                .ended
                .unwrap_or_else(Instant::now)
                .duration_since(self.created);
            let mut status = StatementStatus {
                id: self.id.clone(),
                state: inner.phase.state(),
                queue_position: None,
                elapsed_ms: elapsed.as_millis() as u64,
                update_type: None,
                columns: None,
                total_rows: None,
                truncated: false,
                truncated_by: None,
                truncated_hint: None,
                truncated_summary: None,
                max_rows: self.max_rows,
                first_page: None,
                error: None,
            };
            let mut retained = None;
            match &inner.phase {
                Phase::Queued(ticket) => {
                    status.queue_position = ticket.as_ref().and_then(QueueTicket::position)
                }
                Phase::Running => {}
                Phase::Finished(output) => {
                    status.update_type = output.update_type.clone();
                    status.columns = output.columns.clone();
                    status.total_rows = output.retained.total_rows;
                    status.truncated = output.retained.truncated();
                    status.truncated_by = output.retained.truncated_by;
                    status.truncated_hint = output.retained.hint.clone();
                    status.truncated_summary = output.retained.summary.clone();
                    retained = Some(output.retained.clone());
                }
                Phase::Failed(err) | Phase::Cancelled(err) => status.error = Some(err.clone()),
            }
            (status, retained.zip(page_bytes))
        };
        status.first_page =
            retained.map(|(r, page_bytes)| page(&r, 0, page_bytes, limits.max_cell_bytes));
        if status
            .first_page
            .as_ref()
            .is_some_and(|p| p.next_cursor.is_none())
        {
            self.lock().read_to_end = true;
        }
        status
    }
}

/// A request waiting on a statement; see [`Statement::attach_waiter`].
pub(crate) struct WaiterGuard<'a> {
    statement: &'a Statement,
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.statement.lock();
        inner.waiters = inner.waiters.saturating_sub(1);
        inner.last_access = Instant::now();
    }
}

impl Statement {
    /// The page of retained rows starting at row `cursor`. The rows are
    /// encoded after the lock is released.
    pub(crate) fn page(
        &self,
        cursor: u64,
        max_bytes: usize,
        max_cell_bytes: usize,
    ) -> Result<ResultPage, AgentError> {
        let retained = {
            let inner = self.lock();
            let Phase::Finished(output) = &inner.phase else {
                return Err(AgentError::new(
                    AgentErrorCode::InvalidArgument,
                    format!("statement is {:?}, not finished", inner.phase.state()),
                )
                .with_hint("poll the statement until its state is finished"));
            };
            output.retained.clone()
        };
        let kept = retained.kept_rows();
        if cursor > kept {
            return Err(AgentError::new(
                AgentErrorCode::InvalidArgument,
                format!("cursor {cursor} is past the end of the {kept} retained rows"),
            )
            .with_hint(format!("cursor must be in 0..={kept}")));
        }
        let page = page(&retained, cursor, max_bytes, max_cell_bytes);
        if page.next_cursor.is_none() {
            self.lock().read_to_end = true;
        }
        Ok(page)
    }
}
