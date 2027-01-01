pub mod queries;
pub mod schema;

use rusqlite::{Connection, Result};
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;

/// Why an async database call failed.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    /// The blocking task panicked or was cancelled; not a SQL problem.
    #[error("database worker failed: {0}")]
    Worker(#[from] tokio::task::JoinError),
}

#[derive(Clone)]
pub struct DbManager {
    conn: Arc<Mutex<Connection>>,
    /// One slot for [`DbManager::call`]: there is one connection, so further callers
    /// wait as cheap async tasks instead of each parking a blocking-pool thread.
    slot: Arc<Semaphore>,
}

impl DbManager {
    pub fn new(path: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        schema::init_schema(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            slot: Arc::new(Semaphore::new(1)),
        })
    }

    #[allow(dead_code)]
    pub fn in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        schema::init_schema(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            slot: Arc::new(Semaphore::new(1)),
        })
    }

    /// Runs `f` on the calling thread, holding the connection lock. Blocks:
    /// use it from plain threads, startup code and the CLI, never from an async
    /// task (use [`DbManager::call`] there).
    pub fn with_conn<F, R>(&self, f: F) -> Result<R>
    where
        F: FnOnce(&Connection) -> Result<R>,
    {
        let conn = self.conn.lock().unwrap_or_else(|p| p.into_inner());
        f(&conn)
    }

    /// Async form of [`DbManager::with_conn`]: waits for the lock and runs the
    /// query on Tokio's blocking-thread pool, so a slow query or a long rollup
    /// never stalls the async workers serving requests and feeds.
    pub async fn call<F, R>(&self, f: F) -> std::result::Result<R, DbError>
    where
        F: FnOnce(&Connection) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let db = self.clone();
        let permit = self.slot.clone().acquire_owned().await.expect("semaphore is never closed");
        let res = tokio::task::spawn_blocking(move || {
            // Held until the query ends, even if the caller stops waiting
            let _permit = permit;
            db.with_conn(f)
        })
        .await?;
        Ok(res?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_call_admits_one_blocking_job_at_a_time() {
        let db = DbManager::in_memory().unwrap();
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let (started, has_started) = tokio::sync::oneshot::channel();
        let first = tokio::spawn({
            let db = db.clone();
            async move {
                db.call(move |_| {
                    started.send(()).unwrap();
                    wait.recv().unwrap();
                    Ok(())
                })
                .await
            }
        });
        has_started.await.unwrap();
        assert_eq!(db.slot.available_permits(), 0, "later callers wait before spawning");
        release.send(()).unwrap();
        first.await.unwrap().unwrap();
        db.call(|_| Ok(())).await.unwrap();
    }

    #[tokio::test]
    async fn test_panicked_worker_is_not_reported_as_a_sql_error() {
        let db = DbManager::in_memory().unwrap();
        let err = db.call(|_| -> Result<()> { panic!("boom") }).await.unwrap_err();
        assert!(matches!(err, DbError::Worker(_)), "{err}");
        db.call(|_| Ok(())).await.expect("the slot is released after a panic");
    }
}
