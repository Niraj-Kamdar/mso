//! Batched tick persistence.
//!
//! Ticks are queued in memory and written by one dedicated thread, in a single
//! transaction per batch. A batch is committed when it holds [`MAX_BATCH`] ticks
//! or [`FLUSH_EVERY`] after its first tick arrived, whichever comes first, and
//! on [`TickWriter::flush`] (called at shutdown).
//!
//! Crash behaviour: a committed batch survives a process crash (SQLite WAL).
//! What a hard crash (SIGKILL, panic=abort, OOM kill) can lose is what is still
//! queued in memory: normally at most `FLUSH_EVERY` worth of ticks, and never more
//! than [`MAX_QUEUED`] plus one batch if SQLite stalls (newer ticks are then
//! dropped and counted). A clean stop (Ctrl-C, SIGTERM from `docker stop` /
//! `systemctl stop`) flushes first, waiting at most [`FLUSH_TIMEOUT`], and reports
//! any tick it could not save. With `synchronous = NORMAL`, a *power* loss can
//! also roll back the last few committed transactions, but never corrupts the
//! database.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, TrySendError};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tracing::{error, warn};

use super::queries::{self, TickRecord};
use super::DbManager;

/// Longest a tick waits in memory before it is committed.
pub const FLUSH_EVERY: Duration = Duration::from_secs(1);
/// Commit early once this many ticks are queued.
pub const MAX_BATCH: usize = 1_000;
/// Most ticks waiting for the writer; beyond this, new ones are dropped.
pub const MAX_QUEUED: usize = 10_000;
/// Longest a shutdown waits for the queue to reach disk. With the server drain
/// before it, this stays inside Docker's default 10 s stop grace period.
pub const FLUSH_TIMEOUT: Duration = Duration::from_secs(6);

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum FlushError {
    #[error("{0} ticks were dropped and are not on disk")]
    Dropped(u64),
    #[error("queued ticks were not committed in time")]
    TimedOut,
    #[error("the tick writer has stopped")]
    Stopped,
}

enum Msg {
    Tick(TickRecord),
    Flush(oneshot::Sender<()>),
    /// Answered once everything sent before it has been taken off the queue,
    /// without forcing a commit.
    #[cfg(test)]
    Sync(mpsc::Sender<()>),
}

#[derive(Clone)]
pub struct TickWriter {
    tx: mpsc::SyncSender<Msg>,
    /// Ticks lost since start: queue full, or a write that failed twice.
    dropped: Arc<AtomicU64>,
}

impl TickWriter {
    /// Starts the writer thread. It exits once every `TickWriter` clone is
    /// dropped, after writing whatever is still queued.
    pub fn start(db: DbManager) -> Self {
        Self::spawn(db, FLUSH_EVERY, MAX_QUEUED).0
    }

    fn spawn(db: DbManager, flush_every: Duration, capacity: usize) -> (Self, JoinHandle<()>) {
        let (tx, rx) = mpsc::sync_channel(capacity);
        let dropped = Arc::new(AtomicU64::new(0));
        let counter = dropped.clone();
        let thread = std::thread::Builder::new()
            .name("mso-tick-writer".into())
            .spawn(move || run(db, rx, flush_every, counter))
            .expect("spawn tick writer thread");
        (Self { tx, dropped }, thread)
    }

    /// Queues a tick. Never blocks: if the queue is full the tick is dropped (it
    /// has already reached the live cache and the streams).
    pub fn push(&self, tick: TickRecord) {
        match self.tx.try_send(Msg::Tick(tick)) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                let n = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                if n == 1 || n % 1_000 == 0 {
                    warn!("[db] write queue is full; {} ticks dropped so far", n);
                }
            }
            Err(TrySendError::Disconnected(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                error!("[db] tick writer has stopped; tick dropped");
            }
        }
    }

    /// Commits everything queued so far and waits, at most `limit`, until it is on
    /// disk. Fails if any tick has been dropped since the writer started.
    pub async fn flush(&self, limit: Duration) -> Result<(), FlushError> {
        let (ack_tx, ack_rx) = oneshot::channel();
        let drained = async {
            let mut msg = Msg::Flush(ack_tx);
            loop {
                match self.tx.try_send(msg) {
                    Ok(()) => break,
                    Err(TrySendError::Full(m)) => msg = m,
                    Err(TrySendError::Disconnected(_)) => return Err(FlushError::Stopped),
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            ack_rx.await.map_err(|_| FlushError::Stopped)
        };
        tokio::time::timeout(limit, drained)
            .await
            .map_err(|_| FlushError::TimedOut)??;
        match self.dropped.load(Ordering::Relaxed) {
            0 => Ok(()),
            n => Err(FlushError::Dropped(n)),
        }
    }
}

fn run(db: DbManager, rx: mpsc::Receiver<Msg>, flush_every: Duration, dropped: Arc<AtomicU64>) {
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
            #[cfg(test)]
            Msg::Sync(a) => {
                let _ = a.send(());
            }
        }
        // Collect more until the batch is due.
        let deadline = Instant::now() + flush_every;
        let mut closed = false;
        while ack.is_none() && batch.len() < MAX_BATCH {
            let left = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(left) {
                Ok(Msg::Tick(t)) => batch.push(t),
                Ok(Msg::Flush(a)) => ack = Some(a),
                #[cfg(test)]
                Ok(Msg::Sync(a)) => {
                    let _ = a.send(());
                }
                Err(RecvTimeoutError::Timeout) => break,
                Err(RecvTimeoutError::Disconnected) => {
                    closed = true;
                    break;
                }
            }
        }
        write(&db, &mut batch, &dropped);
        if let Some(a) = ack {
            let _ = a.send(());
        }
        if closed {
            return;
        }
    }
}

fn write(db: &DbManager, batch: &mut Vec<TickRecord>, dropped: &AtomicU64) {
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
            Err(e) => {
                dropped.fetch_add(batch.len() as u64, Ordering::Relaxed);
                error!("[db] dropped {} ticks: {}", batch.len(), e);
            }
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

    /// Long enough that only an explicit trigger can commit during a test.
    const NEVER: Duration = Duration::from_secs(60);

    /// Blocks until the writer has taken everything sent so far off the queue.
    fn sync(w: &TickWriter) {
        let (tx, rx) = mpsc::channel();
        assert!(w.tx.send(Msg::Sync(tx)).is_ok());
        rx.recv_timeout(Duration::from_secs(10)).unwrap();
    }

    fn wait_for_count(db: &DbManager, n: i64) {
        let start = Instant::now();
        while count(db) < n && start.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(count(db), n);
    }

    #[tokio::test]
    async fn test_batch_is_held_until_flush() {
        let db = DbManager::in_memory().unwrap();
        let (w, _) = TickWriter::spawn(db.clone(), NEVER, MAX_QUEUED);
        for t in 0..10 {
            w.push(tick(t));
        }
        sync(&w);
        assert_eq!(count(&db), 0, "received but not yet committed");
        w.flush(FLUSH_TIMEOUT).await.unwrap();
        assert_eq!(count(&db), 10);
    }

    #[test]
    fn test_timer_commits_without_a_flush() {
        let db = DbManager::in_memory().unwrap();
        let w = TickWriter::start(db.clone());
        w.push(tick(1));
        wait_for_count(&db, 1);
    }

    #[test]
    fn test_full_batch_commits_early() {
        let db = DbManager::in_memory().unwrap();
        let (w, _) = TickWriter::spawn(db.clone(), NEVER, MAX_QUEUED);
        for t in 0..MAX_BATCH as i64 {
            w.push(tick(t));
        }
        wait_for_count(&db, MAX_BATCH as i64);
    }

    #[test]
    fn test_queued_ticks_written_when_writer_dropped() {
        let db = DbManager::in_memory().unwrap();
        let (w, thread) = TickWriter::spawn(db.clone(), NEVER, MAX_QUEUED);
        w.push(tick(1));
        w.push(tick(2));
        let start = Instant::now();
        drop(w);
        thread.join().unwrap();
        assert!(start.elapsed() < NEVER, "exit came from the disconnect, not the timer");
        assert_eq!(count(&db), 2);
    }

    #[tokio::test]
    async fn test_flush_reports_failed_writes() {
        let db = DbManager::in_memory().unwrap();
        db.with_conn(|c| c.execute_batch("DROP TABLE ticks")).unwrap();
        let (w, _) = TickWriter::spawn(db, NEVER, MAX_QUEUED);
        w.push(tick(1));
        w.push(tick(2));
        assert_eq!(w.flush(FLUSH_TIMEOUT).await, Err(FlushError::Dropped(2)));
    }

    #[tokio::test]
    async fn test_queue_is_bounded_and_flush_is_too() {
        let db = DbManager::in_memory().unwrap();
        let (w, _) = TickWriter::spawn(db.clone(), Duration::from_millis(1), 4);
        // Stall the writer mid-write by holding the connection
        let (locked_tx, locked_rx) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let holder = std::thread::spawn({
            let db = db.clone();
            move || {
                db.with_conn(|_| {
                    locked_tx.send(()).unwrap();
                    released.recv().unwrap();
                    Ok(())
                })
            }
        });
        locked_rx.recv().unwrap();

        let total = (2 * MAX_BATCH + 10) as i64;
        for t in 0..total {
            w.push(tick(t));
        }
        assert!(w.dropped.load(Ordering::Relaxed) > 0, "queue did not grow without limit");
        assert_eq!(w.flush(Duration::from_millis(200)).await, Err(FlushError::TimedOut));

        release.send(()).unwrap();
        holder.join().unwrap().unwrap();
        let lost = match w.flush(FLUSH_TIMEOUT).await {
            Err(FlushError::Dropped(n)) => n as i64,
            other => panic!("expected dropped ticks to be reported, got {:?}", other),
        };
        assert_eq!(count(&db), total - lost);
    }
}
