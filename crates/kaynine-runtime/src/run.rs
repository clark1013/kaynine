//! start_run flow and the authoritative-event persistence bridge.
//!
//! Design note (SPEC §5.3): the run task does NOT broadcast committed
//! authoritative events on the session feed. The loop's realtime events
//! (TurnStarted, deltas, TurnCompleted, RunCompleted, ...) already cover the
//! same information, so broadcasting both would double-emit. Instead the
//! forwarder stamps each realtime envelope with the latest committed revision
//! at forward time ("实时事件的 revision 取发出时最近一次已提交的
//! Revision"). `RunHooksImpl` below is persistence-only.

use crate::actor::ActorState;
use crate::service::{CancelOutcome, CancelRequest, RunAccepted, SessionSnapshot, StartRunRequest};
use kaynine_core::error::KaynineError;
use kaynine_core::ids::SessionId;
use kaynine_core::store::{SessionStore, SteerState};
use std::collections::HashMap;
use tokio::sync::oneshot;

pub(crate) async fn build_snapshot(
    store: &dyn SessionStore,
    session_id: &SessionId,
    active_run: Option<crate::service::ActiveRunInfo>,
    current_revision_override: Option<u64>,
    last_run_seq: Option<u64>,
) -> Result<SessionSnapshot, KaynineError> {
    let session = store
        .get_session(session_id)
        .await?
        .ok_or(KaynineError::SessionNotFound)?;
    let branches = store.list_branches(session_id).await?;
    let mut chains = HashMap::new();
    for branch in &branches {
        if let Some(head) = &branch.head_entry_id {
            chains.insert(branch.branch_id.clone(), store.load_chain(head).await?);
        }
    }
    let unapplied_steers = store
        .list_steers(session_id)
        .await?
        .into_iter()
        .filter(|steer| steer.state == SteerState::Unapplied)
        .collect();
    Ok(SessionSnapshot {
        current_revision: current_revision_override.unwrap_or(session.current_revision),
        session,
        branches,
        chains,
        active_run,
        last_run_seq,
        unapplied_steers,
    })
}

pub(crate) async fn handle_start_run(
    state: &mut ActorState,
    request: Box<StartRunRequest>,
    reply: oneshot::Sender<Result<RunAccepted, KaynineError>>,
) {
    let _ = (state, request);
    // The full start_run flow (user message + run_started commit, run task,
    // hook persistence bridge) arrives with the next commit.
    let _ = reply.send(Err(KaynineError::Internal));
}

pub(crate) async fn handle_cancel(
    state: &mut ActorState,
    request: CancelRequest,
    reply: oneshot::Sender<Result<CancelOutcome, KaynineError>>,
) {
    let _ = (state, request);
    let _ = reply.send(Err(KaynineError::Internal));
}
