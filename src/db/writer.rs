//! Batched tick persistence.
//!
//! Ticks are queued in memory and written by one dedicated thread, in a single
//! transaction per batch. A batch is committed when it holds [`MAX_BATCH`] ticks
//! or [`FLUSH_EVERY`] after its first tick arrived, whichever comes first, and
//! on [`TickWriter::flush`] (called at shutdown).
//!
//! Crash behaviour: a committed batch survives a process crash (SQLite WAL).
//! What a hard crash (SIGKILL, panic=abort, OOM kill) can lose is the batch still
//! queued in memory: at most `FLUSH_EVERY` worth of ticks. A clean stop
//! (Ctrl-C, SIGTERM from `docker stop` / `systemctl stop`) flushes first and
//! loses nothing. With `synchronous = NORMAL`, a *power* loss can also roll back
//! the last few committed transactions, but never corrupts the database.

use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};
use tracing::{error, warn};

use super::queries::{self, TickRecord};
use super::DbManager;

/// Longest a tick waits in memory before it is committed.
pub const FLUSH_EVERY: Duration = Duration::from_secs(1);
/// Commit early once this many ticks are queued.
pub const MAX_BATCH: usize = 1_000;

enum Msg {
    Tick(TickRecord),
    Flush(mpsc::Sender<()>),
}

#[derive(Clone)]
pub struct TickWriter {
    tx: mpsc::Sender<Msg>,
}

impl TickWriter {
    /// Starts the writer thread. It exits once every `TickWriter` clone is
    /// dropped, after writing whatever is still queued.
    pub fn start(db: DbManager) -> Self {
        let (tx, rx) = mpsc::channel();
        std::thread::Builder::new()
            .name("mso-tick-writer".into())
            .spawn(move || run(db, rx))
            .expect("spawn tick writer thread");
        Self { tx }
    }

    /// Queues a tick. Never blocks.
    pub fn push(&self, tick: TickRecord) {
        if self.tx.send(Msg::Tick(tick)).is_err() {
            error!("[db] tick writer has stopped; tick dropped");
        }
    }

    /// Commits everything queued so far and waits until it is on disk.
    pub async fn flush(&self) {
        let (ack_tx, ack_rx) = mpsc::channel();
        if self.tx.send(Msg::Flush(ack_tx)).is_err() {
            return;
        }
        let _ = tokio::task::spawn_blocking(move || ack_rx.recv()).await;
    }
}

fn run(db: DbManager, rx: mpsc::Receiver<Msg>) {
    let mut batch: Vec<TickRecord> = Vec::new();
    loop {
        // Wait (without a deadline) for the first message of the next batch.
        let first = match rx.recv() {
            Ok(m) => m,
            Err(_) => return, // all senders gone and nothing queued
        };
        let mut ack = None;
        match first {
            Msg::Tick(t) => batch.push(t),
            Msg::Flush(a) => ack = Some(a),
        }
        // Collect more until the batch is due.
        let deadline = Instant::now() + FLUSH_EVERY;
        let mut closed = false;
        while ack.is_none() && batch.len() < MAX_BATCH {
            let left = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(left) {
                Ok(Msg::Tick(t)) => batch.push(t),
                Ok(Msg::Flush(a)) => ack = Some(a),
                Err(RecvTimeoutError::Timeout) => break,
                Err(RecvTimeoutError::Disconnected) => {
                    closed = true;
                    break;
                }
            }
        }
        write(&db, &mut batch);
        if let Some(a) = ack {
            let _ = a.send(());
        }
        if closed {
            return;
        }
    }
}

fn write(db: &DbManager, batch: &mut Vec<TickRecord>) {
    if batch.is_empty() {
        return;
    }
    // One retry covers a transient SQLITE_BUSY from another process.
    for attempt in 0..2 {
        match db.with_conn(|c| queries::insert_ticks(c, batch)) {
            Ok(()) => {
                batch.clear();
                return;
            }
            Err(e) if attempt == 0 => {
                warn!("[db] writing {} ticks failed ({}), retrying", batch.len(), e);
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(e) => error!("[db] dropped {} ticks: {}", batch.len(), e),
        }
    }
    batch.clear();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tick(t: i64) -> TickRecord {
        TickRecord { symbol: "SOL/USD".into(), t, price: 100.0 + t as f64, source: "test".into() }
    }

    fn count(db: &DbManager) -> i64 {
        db.with_conn(|c| c.query_row("SELECT COUNT(*) FROM ticks", [], |r| r.get(0))).unwrap()
    }

    #[tokio::test]
    async fn test_batches_are_written_on_flush_and_on_timer() {
        let db = DbManager::in_memory().unwrap();
        let w = TickWriter::start(db.clone());
        for t in 0..10 {
            w.push(tick(t));
        }
        // Not committed yet: still inside the batch window
        assert_eq!(count(&db), 0);
        w.flush().await;
        assert_eq!(count(&db), 10);

        // Without an explicit flush, the timer commits within FLUSH_EVERY
        w.push(tick(10));
        tokio::time::sleep(FLUSH_EVERY + Duration::from_millis(300)).await;
        assert_eq!(count(&db), 11);
    }

    #[tokio::test]
    async fn test_full_batch_commits_early() {
        let db = DbManager::in_memory().unwrap();
        let w = TickWriter::start(db.clone());
        for t in 0..MAX_BATCH as i64 {
            w.push(tick(t));
        }
        tokio::time::sleep(Duration::from_millis(300)).await; // well under FLUSH_EVERY
        assert_eq!(count(&db), MAX_BATCH as i64);
    }

    #[test]
    fn test_queued_ticks_written_when_writer_dropped() {
        let db = DbManager::in_memory().unwrap();
        let w = TickWriter::start(db.clone());
        w.push(tick(1));
        w.push(tick(2));
        drop(w);
        // Thread drains and exits; give it a moment
        let start = Instant::now();
        while count(&db) < 2 && start.elapsed() < Duration::from_secs(3) {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(count(&db), 2);
    }
}
