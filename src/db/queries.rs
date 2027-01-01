use rusqlite::{params, Connection, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TickRecord {
    pub symbol: String,
    pub t: i64,
    pub price: f64,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CandleRecord {
    pub timestamp: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub twap: f64,
    pub tick_count: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatsRecord {
    pub high: f64,
    pub low: f64,
    pub twap: f64,
    pub tick_count: i32,
    pub open_price: f64,
    pub current_price: f64,
    pub return_pct: f64,
    pub since_timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub id: String,
    pub app_name: String,
    pub key_hash: String,
    pub created_at: i64,
    pub expires_at: Option<i64>,
    pub is_revoked: bool,
}

#[cfg(test)]
pub fn insert_tick(conn: &Connection, symbol: &str, t: i64, price: f64, source: &str) -> Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO ticks (symbol, t, price, source) VALUES (?1, ?2, ?3, ?4)",
        params![symbol, t, price, source],
    )?;
    Ok(())
}

pub fn get_latest_tick(conn: &Connection, symbol: &str) -> Result<Option<TickRecord>> {
    let mut stmt = conn.prepare(
        "SELECT symbol, t, price, source FROM ticks WHERE symbol = ?1 ORDER BY t DESC LIMIT 1",
    )?;
    let mut rows = stmt.query(params![symbol])?;

    if let Some(row) = rows.next()? {
        Ok(Some(TickRecord {
            symbol: row.get(0)?,
            t: row.get(1)?,
            price: row.get(2)?,
            source: row.get(3)?,
        }))
    } else {
        Ok(None)
    }
}

pub fn get_recent_ticks(conn: &Connection, symbol: &str, limit: i32) -> Result<Vec<TickRecord>> {
    let mut stmt = conn.prepare(
        "SELECT symbol, t, price, source FROM ticks WHERE symbol = ?1 ORDER BY t DESC LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![symbol, limit], |row| {
        Ok(TickRecord {
            symbol: row.get(0)?,
            t: row.get(1)?,
            price: row.get(2)?,
            source: row.get(3)?,
        })
    })?;

    let mut list = Vec::new();
    for r in rows {
        list.push(r?);
    }
    // Reverse to chronological order (oldest -> newest)
    list.reverse();
    Ok(list)
}

pub fn get_candles(conn: &Connection, table: &str, symbol: &str, limit: i32) -> Result<Vec<CandleRecord>> {
    // "1s" candles are the raw ticks themselves: one-tick OHLC bars.
    let cols = if table == "ticks" {
        "t, price, price, price, price, price, 1"
    } else {
        "t, open, high, low, close, twap, tick_count"
    };
    let sql = format!(
        "SELECT {} FROM {} WHERE symbol = ?1 ORDER BY t DESC LIMIT ?2",
        cols, table
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params![symbol, limit], |row| {
        Ok(CandleRecord {
            timestamp: row.get(0)?,
            open: row.get(1)?,
            high: row.get(2)?,
            low: row.get(3)?,
            close: row.get(4)?,
            twap: row.get(5)?,
            tick_count: row.get(6)?,
        })
    })?;

    let mut list = Vec::new();
    for r in rows {
        list.push(r?);
    }
    list.reverse();
    Ok(list)
}

pub fn get_stats(conn: &Connection, symbol: &str, window_ms: u64) -> Result<Option<StatsRecord>> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let since = now - (window_ms as i64);

    let mut stmt = conn.prepare(
        r#"
        SELECT 
            MAX(price) AS high,
            MIN(price) AS low,
            AVG(price) AS twap,
            COUNT(*) AS tick_count,
            (SELECT price FROM ticks WHERE symbol = ?1 AND t >= ?2 ORDER BY t ASC LIMIT 1) AS open_price,
            (SELECT price FROM ticks WHERE symbol = ?1 ORDER BY t DESC LIMIT 1) AS current_price
        FROM ticks
        WHERE symbol = ?1 AND t >= ?2
        "#,
    )?;

    let mut rows = stmt.query(params![symbol, since])?;

    if let Some(row) = rows.next()? {
        let count: i32 = row.get(3)?;
        if count == 0 {
            return Ok(None);
        }
        let high: f64 = row.get(0)?;
        let low: f64 = row.get(1)?;
        let twap: f64 = row.get(2)?;
        let open_price: Option<f64> = row.get(4)?;
        let current_price: Option<f64> = row.get(5)?;

        let op = open_price.unwrap_or(0.0);
        let cp = current_price.unwrap_or(0.0);
        let return_pct = if op > 0.0 { ((cp - op) / op) * 100.0 } else { 0.0 };

        Ok(Some(StatsRecord {
            high,
            low,
            twap,
            tick_count: count,
            open_price: op,
            current_price: cp,
            return_pct,
            since_timestamp: since,
        }))
    } else {
        Ok(None)
    }
}

pub fn get_key_by_hash(conn: &Connection, key_hash: &str) -> Result<Option<ApiKeyRecord>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, app_name, key_hash, created_at, expires_at, is_revoked FROM api_keys WHERE key_hash = ?1",
    )?;
    let mut rows = stmt.query(params![key_hash])?;
    match rows.next()? {
        Some(row) => Ok(Some(ApiKeyRecord {
            id: row.get(0)?,
            app_name: row.get(1)?,
            key_hash: row.get(2)?,
            created_at: row.get(3)?,
            expires_at: row.get(4)?,
            is_revoked: row.get::<_, i32>(5)? != 0,
        })),
        None => Ok(None),
    }
}

/// Writes a batch of ticks in one transaction: one fsync-able commit instead of
/// one per tick.
pub fn insert_ticks(conn: &Connection, ticks: &[TickRecord]) -> Result<()> {
    let tx = conn.unchecked_transaction()?;
    {
        let mut stmt = tx.prepare_cached(
            "INSERT OR REPLACE INTO ticks (symbol, t, price, source) VALUES (?1, ?2, ?3, ?4)",
        )?;
        for t in ticks {
            stmt.execute(params![t.symbol, t.t, t.price, t.source])?;
        }
    }
    tx.commit()
}

pub fn count_active_keys(conn: &Connection) -> Result<usize> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    let mut stmt = conn.prepare(
        "SELECT COUNT(*) FROM api_keys WHERE is_revoked = 0 AND (expires_at IS NULL OR expires_at > ?1)",
    )?;
    let count: i64 = stmt.query_row(params![now], |r| r.get(0))?;
    Ok(count as usize)
}

pub fn insert_api_key(
    conn: &Connection,
    id: &str,
    app_name: &str,
    key_hash: &str,
    created_at: i64,
    expires_at: Option<i64>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO api_keys (id, app_name, key_hash, created_at, expires_at, is_revoked) VALUES (?1, ?2, ?3, ?4, ?5, 0)",
        params![id, app_name, key_hash, created_at, expires_at],
    )?;
    Ok(())
}

pub fn revoke_api_key(conn: &Connection, id: &str) -> Result<bool> {
    let affected = conn.execute(
        "UPDATE api_keys SET is_revoked = 1 WHERE id = ?1",
        params![id],
    )?;
    Ok(affected > 0)
}

pub fn list_all_keys(conn: &Connection) -> Result<Vec<ApiKeyRecord>> {
    let mut stmt = conn.prepare(
        "SELECT id, app_name, key_hash, created_at, expires_at, is_revoked FROM api_keys ORDER BY created_at DESC",
    )?;
    let rows = stmt.query_map([], |row| {
        let is_revoked_int: i32 = row.get(5)?;
        Ok(ApiKeyRecord {
            id: row.get(0)?,
            app_name: row.get(1)?,
            key_hash: row.get(2)?,
            created_at: row.get(3)?,
            expires_at: row.get(4)?,
            is_revoked: is_revoked_int != 0,
        })
    })?;

    let mut list = Vec::new();
    for r in rows {
        list.push(r?);
    }
    Ok(list)
}

/// Full rebuild of every closed, fully retained bucket, at the current time.
#[cfg(test)]
pub fn run_downsampling_rollups(conn: &Connection) -> Result<()> {
    run_downsampling_rollups_at(conn, crate::feed::now_ms(), None)
}

/// How far before the last successful pass an incremental run rebuilds each level.
/// Generous enough for late ticks; gaps between passes are covered by counting from
/// the last pass rather than from now.
const LOOKBACK_MS: [i64; 3] = [60 * 60_000, 6 * 3_600_000, 3 * 86_400_000];

/// `last_pass` is the clock of the previous successful pass; `None` rebuilds everything.
pub fn run_downsampling_rollups_at(conn: &Connection, now: i64, last_pass: Option<i64>) -> Result<()> {
    let retention = &crate::config::get().retention;
    let ticks_cutoff = now - retention.ticks_ms();
    let m1_cutoff = now - retention.candles_1m_ms();
    let h1_cutoff = now - retention.candles_1h_ms();

    // Each level is rebuilt only from buckets that are (a) closed, so the candle is
    // final, and (b) still fully retained in the source table. The bucket that
    // straddles a retention line was written while it was whole and is left alone:
    // rebuilding it from a half-pruned source would overwrite a correct candle
    // (and, at the 1h -> 1d level, the permanent archive) with a truncated one.
    let tx = conn.unchecked_transaction()?;
    // Rounded down to the bucket, so a late row in the boundary bucket is included
    let since = |level: usize, bucket: i64| {
        last_pass.map_or(i64::MIN, |t| (t.min(now) - LOOKBACK_MS[level]).div_euclid(bucket) * bucket)
    };
    rollup_level(&tx, "ticks", "candles_1m", 60_000, ticks_cutoff, since(0, 60_000), now)?;
    rollup_level(&tx, "candles_1m", "candles_1h", 3_600_000, m1_cutoff, since(1, 3_600_000), now)?;
    rollup_level(&tx, "candles_1h", "candles_1d", 86_400_000, h1_cutoff, since(2, 86_400_000), now)?;

    // Cascade prune older partitions (candles_1d is a permanent archive)
    tx.execute("DELETE FROM ticks WHERE t < ?1", params![ticks_cutoff])?;
    tx.execute("DELETE FROM candles_1m WHERE t < ?1", params![m1_cutoff])?;
    tx.execute("DELETE FROM candles_1h WHERE t < ?1", params![h1_cutoff])?;
    tx.commit()
}

/// Aggregates `src` rows into `bucket_ms` candles in `dst`, for buckets that end at or
/// before `now` (rounded down). Buckets starting at or after both `retained_from`
/// (rounded up) and `refresh_from` (a bucket boundary) are rewritten. Older ones are only filled in where `dst` has no candle, so rows that
/// expired before they were ever rolled up (downtime) still make it into a candle.
/// Open/close come from the first/last source row via primary-key joins on
/// (symbol, t), instead of a correlated subquery per bucket.
fn rollup_level(
    conn: &Connection,
    src: &str,
    dst: &str,
    bucket_ms: i64,
    retained_from: i64,
    refresh_from: i64,
    now: i64,
) -> Result<usize> {
    let retained = retained_from.div_euclid(bucket_ms) * bucket_ms
        + if retained_from.rem_euclid(bucket_ms) == 0 { 0 } else { bucket_ms };
    let from = retained.max(refresh_from);
    let to = now.div_euclid(bucket_ms) * bucket_ms;
    // Raw ticks carry one price; candle tables carry OHLC + twap + count.
    let (open, close, high, low, twap, count) = if src == "ticks" {
        ("o.price", "c.price", "MAX(price)", "MIN(price)", "AVG(price)", "COUNT(*)")
    } else {
        ("o.open", "c.close", "MAX(high)", "MIN(low)", "AVG(twap)", "SUM(tick_count)")
    };
    let sql = |conflict: &str| format!(
        r#"
        WITH b AS (
            SELECT symbol, (t / {bucket}) * {bucket} AS bt, MIN(t) AS t0, MAX(t) AS t1,
                   {high} AS hi, {low} AS lo, {twap} AS tw, {count} AS n
            FROM {src}
            WHERE t >= ?1 AND t < ?2
            GROUP BY symbol, bt
        )
        INSERT OR {conflict} INTO {dst} (symbol, t, open, high, low, close, twap, tick_count)
        SELECT b.symbol, b.bt, {open}, b.hi, b.lo, {close}, b.tw, b.n
        FROM b
        JOIN {src} o ON o.symbol = b.symbol AND o.t = b.t0
        JOIN {src} c ON c.symbol = b.symbol AND c.t = b.t1
        "#,
        bucket = bucket_ms, src = src, dst = dst, open = open, close = close,
        high = high, low = low, twap = twap, count = count, conflict = conflict,
    );
    let mut written = conn.execute(&sql("IGNORE"), params![i64::MIN, retained.min(to)])?;
    if from < to {
        written += conn.execute(&sql("REPLACE"), params![from, to])?;
    }
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::schema::init_schema;
    use rusqlite::OptionalExtension;

    #[test]
    fn test_tick_and_stats_queries() {
        let conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        // Insert ticks
        insert_tick(&conn, "SOL/USD", now - 30_000, 150.0, "binance-ws").unwrap();
        insert_tick(&conn, "SOL/USD", now - 20_000, 155.0, "binance-ws").unwrap();
        insert_tick(&conn, "SOL/USD", now - 10_000, 145.0, "binance-ws").unwrap();
        insert_tick(&conn, "SOL/USD", now, 160.0, "binance-ws").unwrap();

        // Test latest tick
        let latest = get_latest_tick(&conn, "SOL/USD").unwrap().unwrap();
        assert_eq!(latest.symbol, "SOL/USD");
        assert_eq!(latest.price, 160.0);
        assert_eq!(latest.t, now);

        // Test recent ticks (returned in chronological order oldest -> newest)
        let recent = get_recent_ticks(&conn, "SOL/USD", 2).unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0].price, 145.0);
        assert_eq!(recent[1].price, 160.0);

        // Test stats
        let stats = get_stats(&conn, "SOL/USD", 60_000).unwrap().unwrap();
        assert_eq!(stats.tick_count, 4);
        assert_eq!(stats.high, 160.0);
        assert_eq!(stats.low, 145.0);
        assert_eq!(stats.open_price, 150.0);
        assert_eq!(stats.current_price, 160.0);
        // (160 - 150) / 150 * 100 = 6.666...%
        assert!((stats.return_pct - 6.6666).abs() < 0.01);
    }

    /// Fixed clock shared by test data and rollup, so no test depends on when it runs.
    const NOW: i64 = 1_790_000_030_000;

    fn candle_at(conn: &Connection, table: &str, symbol: &str, t: i64) -> Result<Option<(f64, f64, i32)>> {
        conn.query_row(
            &format!("SELECT open, close, tick_count FROM {} WHERE symbol = ?1 AND t = ?2", table),
            params![symbol, t],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
    }

    /// Rows that aged out before any pass saw them still get a candle, at every level.
    #[test]
    fn test_rollup_fills_candles_for_rows_that_expired_unrolled() {
        let conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();
        let ret = &crate::config::get().retention;
        // Older than both the tick and the 1m retention: the server was down that long
        let old = ((NOW - ret.candles_1m_ms()) / 3_600_000 - 2) * 3_600_000;
        insert_tick(&conn, "BTC/USD", old, 10.0, "test").unwrap();
        insert_tick(&conn, "BTC/USD", old + 1_000, 11.0, "test").unwrap();
        run_downsampling_rollups_at(&conn, NOW, None).unwrap();
        assert_eq!(candle_at(&conn, "candles_1h", "BTC/USD", old).unwrap(), Some((10.0, 11.0, 2)));
        let left: i32 = conn.query_row("SELECT COUNT(*) FROM ticks", [], |r| r.get(0)).unwrap();
        assert_eq!(left, 0);
    }

    /// A finished candle must not be rewritten from a partly pruned source bucket.
    /// The ticks of the minute that straddles the 24h retention line are pruned in
    /// two steps; the 1m candle built while the minute was whole must survive.
    #[test]
    fn test_rollup_does_not_rewrite_candles_at_retention_edge() {
        let conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();
        let ret = crate::config::get().retention.ticks_ms();
        let now = NOW;
        // A minute that will straddle the retention line ~2 minutes from "now"
        let edge_minute = ((now - ret) / 60_000 + 1) * 60_000;
        for (i, p) in [(0, 10.0), (20_000, 11.0), (40_000, 12.0), (59_000, 13.0)] {
            insert_tick(&conn, "BTC/USD", edge_minute + i, p, "test").unwrap();
        }
        run_downsampling_rollups_at(&conn, NOW, None).unwrap();
        assert_eq!(candle_at(&conn, "candles_1m", "BTC/USD", edge_minute).unwrap(), Some((10.0, 13.0, 4)));

        // Time passes: the retention line moves into the middle of that minute
        let later = edge_minute + 30_000 + ret;
        run_downsampling_rollups_at(&conn, later, None).unwrap();
        let left: i32 = conn.query_row("SELECT COUNT(*) FROM ticks", [], |r| r.get(0)).unwrap();
        assert_eq!(left, 2, "the older half of the minute was pruned");
        // A full pass (as on restart) must not rebuild it from the surviving half
        run_downsampling_rollups_at(&conn, later, None).unwrap();
        assert_eq!(
            candle_at(&conn, "candles_1m", "BTC/USD", edge_minute).unwrap(),
            Some((10.0, 13.0, 4)),
            "finished 1m candle was overwritten from a partly pruned minute"
        );
    }

    /// The permanent daily archive must not shrink as hourly candles age out.
    #[test]
    fn test_daily_archive_survives_hourly_pruning() {
        let conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();
        let now = NOW;
        let day = (now / 86_400_000 - 3) * 86_400_000;
        let ret = crate::config::get().retention.candles_1h_ms();
        for h in 0..24 {
            conn.execute(
                "INSERT INTO candles_1h (symbol, t, open, high, low, close, twap, tick_count) VALUES ('BTC/USD', ?1, ?2, ?2, ?2, ?2, ?2, 60)",
                params![day + h * 3_600_000, 100.0 + h as f64],
            )
            .unwrap();
        }
        run_downsampling_rollups_at(&conn, NOW, None).unwrap();
        assert_eq!(candle_at(&conn, "candles_1d", "BTC/USD", day).unwrap(), Some((100.0, 123.0, 1440)));

        // Months later, the first 12 hours of that day age out of candles_1h
        let later = day + 12 * 3_600_000 + ret;
        run_downsampling_rollups_at(&conn, later, None).unwrap();
        let left: i32 = conn.query_row("SELECT COUNT(*) FROM candles_1h", [], |r| r.get(0)).unwrap();
        assert_eq!(left, 12, "the first half of the day was pruned");
        run_downsampling_rollups_at(&conn, later, None).unwrap();
        assert_eq!(
            candle_at(&conn, "candles_1d", "BTC/USD", day).unwrap(),
            Some((100.0, 123.0, 1440)),
            "permanent 1d candle was truncated after hourly pruning"
        );
    }

    /// Candles are only written for buckets that have fully closed.
    #[test]
    fn test_rollup_skips_open_bucket() {
        let conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();
        let now = NOW;
        let cur = (now / 60_000) * 60_000;
        insert_tick(&conn, "BTC/USD", cur, 1.0, "test").unwrap();
        run_downsampling_rollups_at(&conn, NOW, None).unwrap();
        assert_eq!(candle_at(&conn, "candles_1m", "BTC/USD", cur).unwrap(), None);
    }

    /// An incremental pass revisits the whole boundary bucket, and reaches back to the
    /// last successful pass however long ago that was.
    #[test]
    fn test_incremental_rollup_covers_boundary_bucket_and_gaps() {
        let conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();
        // Boundary bucket: starts before `now - 60 min`, row lands after it
        let minute = (NOW - LOOKBACK_MS[0]).div_euclid(60_000) * 60_000;
        insert_tick(&conn, "BTC/USD", minute + 45_000, 1.0, "test").unwrap();
        run_downsampling_rollups_at(&conn, NOW, Some(NOW)).unwrap();
        assert!(candle_at(&conn, "candles_1m", "BTC/USD", minute).unwrap().is_some());

        // Gap: no pass for five hours, and this row is from just before the gap
        let last = NOW - 5 * 3_600_000;
        let before_gap = last.div_euclid(60_000) * 60_000 - 60_000;
        insert_tick(&conn, "BTC/USD", before_gap, 2.0, "test").unwrap();
        run_downsampling_rollups_at(&conn, NOW, Some(last)).unwrap();
        assert!(candle_at(&conn, "candles_1m", "BTC/USD", before_gap).unwrap().is_some());
    }

    /// Steady-state rollup cost with full retention: 24h of 1s SOL ticks, 13 assets
    /// at 60s, 7 days of 1m candles and 90 days of 1h candles for all 14.
    ///   cargo test --release rollup_bench -- --ignored --nocapture
    #[test]
    #[ignore = "benchmark"]
    fn rollup_bench() {
        let conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();
        let now = NOW;
        let syms: Vec<String> = (0..14).map(|i| if i == 0 { "SOL/USD".into() } else { format!("A{}/USD", i) }).collect();
        let tx = conn.unchecked_transaction().unwrap();
        for (i, s) in syms.iter().enumerate() {
            let step = if i == 0 { 1_000 } else { 60_000 };
            let mut t = now - 86_400_000 + 1;
            while t < now {
                insert_tick(&tx, s, t, 100.0 + (t % 997) as f64 / 100.0, "b").unwrap();
                t += step;
            }
            for (table, bucket, span) in [("candles_1m", 60_000i64, 7 * 86_400_000i64), ("candles_1h", 3_600_000, 90 * 86_400_000)] {
                let mut t = (now - span) / bucket * bucket + bucket;
                while t < now - 86_400_000 {
                    tx.execute(&format!("INSERT INTO {} VALUES (?1, ?2, 1, 2, 0.5, 1.5, 1.2, 60)", table), params![s, t]).unwrap();
                    t += bucket;
                }
            }
        }
        tx.commit().unwrap();
        for (label, last) in [("full", None), ("full", None), ("incremental", Some(now)), ("incremental", Some(now))] {
            let t0 = std::time::Instant::now();
            run_downsampling_rollups_at(&conn, now, last).unwrap();
            println!("rollup {}: {:?}", label, t0.elapsed());
        }
        let bytes: i64 = conn.query_row("SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()", [], |r| r.get(0)).unwrap();
        println!("db size at full retention: {:.1} MB", bytes as f64 / 1e6);
    }

    #[test]
    fn test_candles_for_1s_interval_are_ticks() {
        let conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();
        insert_tick(&conn, "SOL/USD", 1_000, 150.0, "test").unwrap();
        insert_tick(&conn, "SOL/USD", 2_000, 151.0, "test").unwrap();
        let c = get_candles(&conn, "ticks", "SOL/USD", 10).expect("1s candles must not error");
        assert_eq!(c.len(), 2);
        assert_eq!((c[1].open, c[1].high, c[1].low, c[1].close, c[1].tick_count), (151.0, 151.0, 151.0, 151.0, 1));
    }

    #[test]
    fn test_downsampling_rollups_and_pruning() {
        let conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();

        let now = NOW;

        // Align to a minute boundary 2 minutes in the past
        let base_minute = (now / 60_000 - 2) * 60_000;
        insert_tick(&conn, "BTC/USD", base_minute + 5_000, 80_000.0, "binance-batch").unwrap();
        insert_tick(&conn, "BTC/USD", base_minute + 15_000, 80_500.0, "binance-batch").unwrap();
        insert_tick(&conn, "BTC/USD", base_minute + 30_000, 79_500.0, "binance-batch").unwrap();
        insert_tick(&conn, "BTC/USD", base_minute + 45_000, 80_200.0, "binance-batch").unwrap();

        // Also insert an ancient tick (> 24 hours ago) that should get pruned
        let ancient = now - (crate::config::get().retention.ticks_ms() + 10_000);
        insert_tick(&conn, "BTC/USD", ancient, 50_000.0, "binance-batch").unwrap();

        // Run rollups and pruning
        run_downsampling_rollups_at(&conn, NOW, None).unwrap();

        // 1. Verify 1m candle was generated for the 2-minutes-ago bucket (chronological order)
        let candles = get_candles(&conn, "candles_1m", "BTC/USD", 10).unwrap();
        assert!(!candles.is_empty());
        let c = candles.last().unwrap();
        assert_eq!(c.open, 80_000.0);
        assert_eq!(c.high, 80_500.0);
        assert_eq!(c.low, 79_500.0);
        assert_eq!(c.close, 80_200.0);
        assert_eq!(c.tick_count, 4);

        // 2. Verify ancient tick was pruned
        let check_ancient: i32 = conn
            .query_row("SELECT COUNT(*) FROM ticks WHERE t = ?1", params![ancient], |r| r.get(0))
            .unwrap();
        assert_eq!(check_ancient, 0);
    }
}
