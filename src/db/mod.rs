pub mod queries;
pub mod schema;
pub mod writer;

use rusqlite::{Connection, Result};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;

/// How long a statement waits for another connection's write lock (e.g. the
/// `mso key` CLI writing to the same file) before failing with SQLITE_BUSY.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Why an async database call failed.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    /// The blocking task panicked or was cancelled; not a SQL problem.
    #[error("database worker failed: {0}")]
    Worker(#[from] tokio::task::JoinError),
}

/// One connection, with a single slot for async callers: further callers wait as
/// cheap tasks instead of each parking a blocking-pool thread.
#[derive(Clone)]
struct Lane {
    conn: Arc<Mutex<Connection>>,
    slot: Arc<Semaphore>,
}

impl Lane {
    fn new(conn: Connection) -> Self {
        Self {
            conn: Arc::new(Mutex::new(conn)),
            slot: Arc::new(Semaphore::new(1)),
        }
    }

    fn with_conn<F, R>(&self, f: F) -> Result<R>
    where
        F: FnOnce(&Connection) -> Result<R>,
    {
        let conn = self.conn.lock().unwrap_or_else(|p| p.into_inner());
        f(&conn)
    }

    async fn call<F, R>(&self, f: F) -> std::result::Result<R, DbError>
    where
        F: FnOnce(&Connection) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let lane = self.clone();
        let permit = self.slot.clone().acquire_owned().await.expect("semaphore is never closed");
        let res = tokio::task::spawn_blocking(move || {
            // Held until the query ends, even if the caller stops waiting
            let _permit = permit;
            lane.with_conn(f)
        })
        .await?;
        Ok(res?)
    }
}

#[derive(Clone)]
pub struct DbManager {
    main: Lane,
    /// Read-only lane for key lookups, so requests and streams are not queued
    /// behind feed writes and rollups (WAL lets it read while they run). An
    /// in-memory database has only one connection, so it is the main lane.
    auth: Lane,
}

impl DbManager {
    pub fn new(path: &str) -> Result<Self> {
        if path == ":memory:" {
            return Self::in_memory();
        }
        let conn = Connection::open(path)?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        schema::init_schema(&conn)?;
        let reader = Connection::open(path)?;
        reader.busy_timeout(BUSY_TIMEOUT)?;
        reader.execute_batch("PRAGMA query_only = ON;")?;
        Ok(Self {
            main: Lane::new(conn),
            auth: Lane::new(reader),
        })
    }

    pub fn in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        schema::init_schema(&conn)?;
        let main = Lane::new(conn);
        Ok(Self {
            auth: main.clone(),
            main,
        })
    }

    /// Runs `f` on the calling thread, holding the connection lock. Blocks:
    /// use it from plain threads, startup code and the CLI, never from an async
    /// task (use [`DbManager::call`] there).
    pub fn with_conn<F, R>(&self, f: F) -> Result<R>
    where
        F: FnOnce(&Connection) -> Result<R>,
    {
        self.main.with_conn(f)
    }

    /// Async form of [`DbManager::with_conn`]: waits for the lock and runs the
    /// query on Tokio's blocking-thread pool, so a slow query or a long rollup
    /// never stalls the async workers serving requests and feeds.
    pub async fn call<F, R>(&self, f: F) -> std::result::Result<R, DbError>
    where
        F: FnOnce(&Connection) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        self.main.call(f).await
    }

    /// [`DbManager::call`] on the read-only key-lookup lane.
    pub async fn call_auth<F, R>(&self, f: F) -> std::result::Result<R, DbError>
    where
        F: FnOnce(&Connection) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        self.auth.call(f).await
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
        assert_eq!(db.main.slot.available_permits(), 0, "later callers wait before spawning");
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

    #[tokio::test]
    async fn test_auth_lookups_do_not_wait_for_the_main_connection() {
        let path = std::env::temp_dir().join(format!("mso-lane-{}.db", uuid::Uuid::new_v4().simple()));
        let db = DbManager::new(path.to_str().unwrap()).unwrap();
        let busy = db.main.conn.lock().unwrap();
        let count: i64 = tokio::time::timeout(
            Duration::from_secs(1),
            db.call_auth(|c| c.query_row("SELECT COUNT(*) FROM api_keys", [], |r| r.get(0))),
        )
        .await
        .expect("lookup must not queue behind the main connection")
        .unwrap();
        assert_eq!(count, 0);
        drop(busy);
        for ext in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{}", path.display(), ext));
        }
    }
}
