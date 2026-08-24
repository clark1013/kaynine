mod connection;
mod schema;

#[cfg(test)]
mod tests;

use kaynine_core::error::KaynineError;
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

    pub async fn migrate(&self) -> Result<(), KaynineError> {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = inner.lock().expect("connection mutex poisoned");
            schema::migrate(&mut conn)
        })
        .await
        .map_err(|_| KaynineError::Internal)?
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
}
