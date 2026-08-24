mod append;
mod connection;
mod recovery;
mod schema;

#[cfg(test)]
mod tests;

use kaynine_core::error::{KaynineError, StoreError};
use kaynine_core::ids::{EntryId, RunId, SessionId};
use kaynine_core::message::BinaryRef;
use kaynine_core::store::{
    AppendOutcome, AuthoritativeEvent, CommandOutcome, CommandRecord, CreateSessionRequest,
    EntryRecord, ForkOutcome, ForkRequest, LeaseOwner, RecoveryReport, SessionRecord, SessionStore,
    SteerRecord, SummaryRecord, ToolCallRecord,
};
use rusqlite::Connection;
use std::path::Path;
use std::sync::{Arc, Mutex};

pub struct SqliteStore {
    inner: Arc<Mutex<Connection>>,
}

impl SqliteStore {
    pub fn open(path: &Path) -> Result<Self, KaynineError> {
        let conn = connection::open(path)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(conn)),
        })
    }

    /// Product-side management of persisted policy grants (SPEC §8.3): there
    /// is no authoritative session event for grants, so the product writes
    /// them directly. Payload contract (see runtime::GrantPolicy):
    /// `{"grant_id", "namespace", "capability": <Capability serde>}`.
    pub async fn insert_grant(
        &self,
        grant_id: &str,
        namespace: &str,
        payload: serde_json::Value,
    ) -> Result<(), KaynineError> {
        let inner = self.inner.clone();
        let grant_id = grant_id.to_string();
        let namespace = namespace.to_string();
        run_blocking(inner, move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO policy_grants (grant_id, namespace, payload) \
                 VALUES (?1, ?2, ?3)",
                rusqlite::params![grant_id, namespace, payload.to_string()],
            )
            .map_err(connection::store_err)?;
            Ok(())
        })
        .await
    }

    #[cfg(test)]
    pub(crate) fn raw_exec(&self, sql: &str) {
        let conn = self.inner.lock().expect("connection mutex poisoned");
        conn.execute_batch(sql).expect("raw_exec failed");
    }

    #[cfg(test)]
    pub(crate) fn raw_scalar(&self, sql: &str) -> i64 {
        let conn = self.inner.lock().expect("connection mutex poisoned");
        conn.query_row(sql, [], |row| row.get(0))
            .expect("raw_scalar failed")
    }

    #[cfg(test)]
    pub(crate) fn raw_string(&self, sql: &str) -> String {
        let conn = self.inner.lock().expect("connection mutex poisoned");
        conn.query_row(sql, [], |row| row.get(0))
            .expect("raw_string failed")
    }

    #[cfg(test)]
    pub(crate) fn raw_strings(&self, sql: &str) -> Vec<String> {
        let conn = self.inner.lock().expect("connection mutex poisoned");
        let mut stmt = conn.prepare(sql).expect("raw_strings prepare failed");
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .expect("raw_strings query failed");
        rows.collect::<Result<Vec<_>, _>>()
            .expect("raw_strings read failed")
    }
}

fn lock(
    inner: &Arc<Mutex<Connection>>,
) -> Result<std::sync::MutexGuard<'_, Connection>, KaynineError> {
    inner
        .lock()
        .map_err(|_| KaynineError::Store(StoreError::Internal("connection mutex poisoned".into())))
}

async fn run_blocking<T, F>(inner: Arc<Mutex<Connection>>, f: F) -> Result<T, KaynineError>
where
    T: Send + 'static,
    F: FnOnce(&mut Connection) -> Result<T, KaynineError> + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let mut conn = lock(&inner)?;
        f(&mut conn)
    })
    .await
    .map_err(|_| KaynineError::Internal)?
}

#[async_trait::async_trait]
impl SessionStore for SqliteStore {
    async fn migrate(&self) -> Result<(), KaynineError> {
        let inner = self.inner.clone();
        run_blocking(inner, schema::migrate).await
    }

    async fn create_session(
        &self,
        request: CreateSessionRequest,
    ) -> Result<SessionRecord, KaynineError> {
        let inner = self.inner.clone();
        run_blocking(inner, move |conn| append::create_session(conn, &request)).await
    }

    async fn list_sessions(&self) -> Result<Vec<SessionRecord>, KaynineError> {
        let inner = self.inner.clone();
        run_blocking(inner, |conn| connection::list_sessions(conn)).await
    }

    async fn get_session(
        &self,
        session_id: &SessionId,
    ) -> Result<Option<SessionRecord>, KaynineError> {
        let inner = self.inner.clone();
        let session_id = session_id.clone();
        run_blocking(inner, move |conn| {
            connection::get_session(conn, &session_id)
        })
        .await
    }

    async fn list_branches(
        &self,
        session_id: &SessionId,
    ) -> Result<Vec<kaynine_core::store::BranchRecord>, KaynineError> {
        let inner = self.inner.clone();
        let session_id = session_id.clone();
        run_blocking(inner, move |conn| {
            connection::list_branches(conn, &session_id)
        })
        .await
    }

    async fn load_chain(&self, head_entry_id: &EntryId) -> Result<Vec<EntryRecord>, KaynineError> {
        let inner = self.inner.clone();
        let head_entry_id = head_entry_id.clone();
        run_blocking(inner, move |conn| {
            connection::load_chain(conn, &head_entry_id)
        })
        .await
    }

    async fn list_tool_calls(&self, run_id: &RunId) -> Result<Vec<ToolCallRecord>, KaynineError> {
        let inner = self.inner.clone();
        let run_id = run_id.clone();
        run_blocking(inner, move |conn| {
            connection::list_tool_calls(conn, &run_id)
        })
        .await
    }

    async fn get_run(
        &self,
        run_id: &RunId,
    ) -> Result<Option<kaynine_core::store::RunRecord>, KaynineError> {
        let inner = self.inner.clone();
        let run_id = run_id.clone();
        run_blocking(inner, move |conn| connection::get_run(conn, &run_id)).await
    }

    async fn list_steers(&self, session_id: &SessionId) -> Result<Vec<SteerRecord>, KaynineError> {
        let inner = self.inner.clone();
        let session_id = session_id.clone();
        run_blocking(inner, move |conn| {
            connection::list_steers(conn, &session_id)
        })
        .await
    }

    async fn list_summaries(
        &self,
        branch_id: &kaynine_core::ids::BranchId,
    ) -> Result<Vec<SummaryRecord>, KaynineError> {
        let inner = self.inner.clone();
        let branch_id = branch_id.clone();
        run_blocking(inner, move |conn| {
            let mut stmt = conn
                .prepare("SELECT payload FROM summaries WHERE branch_id = ?1 ORDER BY rowid")
                .map_err(connection::store_err)?;
            let rows = stmt
                .query_map([&branch_id.0], |row| row.get::<_, String>(0))
                .map_err(connection::store_err)?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(connection::store_err)?
                .into_iter()
                .map(|payload| {
                    serde_json::from_str(&payload).map_err(|e| {
                        kaynine_core::error::KaynineError::Store(
                            kaynine_core::error::StoreError::Internal(e.to_string()),
                        )
                    })
                })
                .collect()
        })
        .await
    }

    async fn list_grants(&self, namespace: &str) -> Result<Vec<serde_json::Value>, KaynineError> {
        let inner = self.inner.clone();
        let namespace = namespace.to_string();
        run_blocking(inner, move |conn| {
            let mut stmt = conn
                .prepare("SELECT payload FROM policy_grants WHERE namespace = ?1")
                .map_err(connection::store_err)?;
            let rows = stmt
                .query_map([&namespace], |row| row.get::<_, String>(0))
                .map_err(connection::store_err)?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(connection::store_err)?
                .into_iter()
                .map(|payload| {
                    serde_json::from_str(&payload).map_err(|e| {
                        kaynine_core::error::KaynineError::Store(
                            kaynine_core::error::StoreError::Internal(e.to_string()),
                        )
                    })
                })
                .collect()
        })
        .await
    }

    async fn append_events(
        &self,
        session_id: &SessionId,
        expected_revision: u64,
        owner: &LeaseOwner,
        events: Vec<AuthoritativeEvent>,
        blobs: Vec<(BinaryRef, Vec<u8>)>,
    ) -> Result<AppendOutcome, KaynineError> {
        let inner = self.inner.clone();
        let session_id = session_id.clone();
        let owner = owner.clone();
        run_blocking(inner, move |conn| {
            append::append_events(
                conn,
                &session_id,
                expected_revision,
                &owner,
                &events,
                &blobs,
            )
        })
        .await
    }

    async fn fork_branch(&self, request: ForkRequest) -> Result<ForkOutcome, KaynineError> {
        let inner = self.inner.clone();
        run_blocking(inner, move |conn| append::fork_branch(conn, &request)).await
    }

    async fn record_command(&self, command: CommandRecord) -> Result<CommandOutcome, KaynineError> {
        let inner = self.inner.clone();
        run_blocking(inner, move |conn| append::record_command(conn, &command)).await
    }

    async fn complete_command(
        &self,
        command_id: &str,
        result: serde_json::Value,
    ) -> Result<(), KaynineError> {
        let inner = self.inner.clone();
        let command_id = command_id.to_string();
        run_blocking(inner, move |conn| {
            append::complete_command(conn, &command_id, result)
        })
        .await
    }

    async fn load_blob(&self, sha256: &str) -> Result<Option<Vec<u8>>, KaynineError> {
        let inner = self.inner.clone();
        let sha256 = sha256.to_string();
        run_blocking(inner, move |conn| append::load_blob(conn, &sha256)).await
    }

    async fn acquire_lease(
        &self,
        session_id: &SessionId,
        owner_id: &str,
        ttl_secs: i64,
    ) -> Result<LeaseOwner, KaynineError> {
        let inner = self.inner.clone();
        let session_id = session_id.clone();
        let owner_id = owner_id.to_string();
        run_blocking(inner, move |conn| {
            connection::acquire_lease(conn, &session_id, &owner_id, ttl_secs)
        })
        .await
    }

    async fn renew_lease(
        &self,
        session_id: &SessionId,
        owner: &LeaseOwner,
        ttl_secs: i64,
    ) -> Result<bool, KaynineError> {
        let inner = self.inner.clone();
        let session_id = session_id.clone();
        let owner = owner.clone();
        run_blocking(inner, move |conn| {
            connection::renew_lease(conn, &session_id, &owner, ttl_secs)
        })
        .await
    }

    async fn release_lease(
        &self,
        session_id: &SessionId,
        owner: &LeaseOwner,
    ) -> Result<(), KaynineError> {
        let inner = self.inner.clone();
        let session_id = session_id.clone();
        let owner = owner.clone();
        run_blocking(inner, move |conn| {
            connection::release_lease(conn, &session_id, &owner)
        })
        .await
    }

    async fn recover_session(
        &self,
        session_id: &SessionId,
        owner: &LeaseOwner,
    ) -> Result<RecoveryReport, KaynineError> {
        let inner = self.inner.clone();
        let session_id = session_id.clone();
        let owner = owner.clone();
        run_blocking(inner, move |conn| {
            recovery::recover_session(conn, &session_id, &owner)
        })
        .await
    }
}
