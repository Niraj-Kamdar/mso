use std::time::Duration;
use tokio::time::interval;
use tracing::{error, info};

use crate::db::DbManager;

pub fn start_downsampler(db: DbManager) {
    tokio::spawn(async move {
        // Runs every 5 minutes
        let mut ticker = interval(Duration::from_secs(300));
        // First pass rebuilds everything retained (fills gaps from downtime);
        // later passes only revisit buckets since shortly before the last success.
        let mut last_pass = None;

        loop {
            ticker.tick().await;
            info!("[Rollup] Running time-series downsampling (1m -> 1h -> 1d) & pruning...");

            let now = crate::feed::now_ms();
            let res = db
                .call(move |conn| crate::db::queries::run_downsampling_rollups_at(conn, now, last_pass))
                .await;

            match res {
                Ok(_) => {
                    last_pass = Some(now);
                    info!("[Rollup] Downsampling and cascade pruning completed successfully.")
                }
                Err(e) => error!("[Rollup] Downsampling failed: {}", e),
            }
        }
    });
}
