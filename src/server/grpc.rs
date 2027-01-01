pub mod proto {
    tonic::include_proto!("oracle.v1");
}

use std::pin::Pin;
use std::time::Duration;
use tokio::sync::broadcast::{self, error::RecvError, error::TryRecvError};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_stream::Stream;
use tonic::{Request, Response, Status};

use proto::oracle_service_server::OracleService;
pub use proto::oracle_service_server::OracleServiceServer;
use proto::*;

use crate::auth::AuthManager;
use crate::config::clamp_effective_ttl;
use crate::feed::FeedCoordinator;
use crate::server::validator::{clamp_limit, clamp_window_ms, validate_symbol};

pub struct GrpcOracleService {
    feed: FeedCoordinator,
    auth: AuthManager,
}

impl GrpcOracleService {
    pub fn new(feed: FeedCoordinator, auth: AuthManager) -> Self {
        Self { feed, auth }
    }

    async fn check_auth<T>(&self, req: &Request<T>) -> Result<(), Status> {
        let key = request_key(req)?;
        authenticate(&self.auth, &key).await
    }
}

/// The API key from `x-api-key` or `authorization: Bearer` metadata.
fn request_key<T>(req: &Request<T>) -> Result<String, Status> {
    let metadata = req.metadata();
    let api_key = metadata
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .or_else(|| {
                metadata
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .map(|v| v.trim_start_matches("Bearer ").trim())
            });

    match api_key {
        Some(key) => Ok(key.to_string()),
        None => Err(Status::unauthenticated("Missing x-api-key metadata header")),
    }
}

async fn authenticate(auth: &AuthManager, key: &str) -> Result<(), Status> {
    match auth.authenticate(key).await {
        Ok(_) => Ok(()),
        Err(e @ crate::auth::AuthError::DatabaseError(_)) => {
            tracing::error!("[auth] key lookup failed: {}", e);
            Err(Status::unavailable("Authentication temporarily unavailable"))
        }
        Err(e) => Err(Status::unauthenticated(e.to_string())),
    }
}

#[tonic::async_trait]
impl OracleService for GrpcOracleService {
    type StreamPricesStream =
        Pin<Box<dyn Stream<Item = Result<PriceTick, Status>> + Send + 'static>>;

    async fn get_price(
        &self,
        request: Request<PriceRequest>,
    ) -> Result<Response<PriceResponse>, Status> {
        self.check_auth(&request).await?;
        let inner = request.into_inner();
        let symbol = validate_symbol(&inner.symbol).map_err(|e| Status::invalid_argument(e.to_string()))?;

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        let effective_ttl = clamp_effective_ttl(&symbol, inner.max_age_ms);

        // 1. Check L1 In-Memory Cache
        if let Some(entry) = self.feed.l1_cache.get(&symbol) {
            if !crate::config::is_future(now, entry.timestamp)
                && crate::config::age_ms(now, entry.cached_at) <= effective_ttl
            {
                return Ok(Response::new(PriceResponse {
                    symbol: entry.symbol.clone(),
                    price: entry.price,
                    timestamp: entry.timestamp,
                    source: entry.source.clone(),
                    is_stale: false,
                }));
            }
        }

        // 2. Fallback to SQLite latest tick
        let db_res = self
            .feed
            .db
            .call({ let s = symbol.clone(); move |conn| crate::db::queries::get_latest_tick(conn, &s) })
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        match db_res {
            Some(record) => {
                let is_stale = crate::config::is_stale(now, record.t, effective_ttl);

                Ok(Response::new(PriceResponse {
                    symbol: record.symbol,
                    price: record.price,
                    timestamp: record.t,
                    source: record.source,
                    is_stale,
                }))
            }
            None => Err(Status::not_found(format!(
                "No price data available yet for symbol: {}",
                symbol
            ))),
        }
    }

    async fn stream_prices(
        &self,
        request: Request<StreamRequest>,
    ) -> Result<Response<Self::StreamPricesStream>, Status> {
        let key = request_key(&request)?;
        authenticate(&self.auth, &key).await?;
        let inner = request.into_inner();
        let target_symbol =
            validate_symbol(&inner.symbol).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let every = (inner.interval_ms > 0).then(|| Duration::from_millis(inner.interval_ms as u64));

        let rx = self.feed.broadcast_tx.subscribe();
        let stream = price_stream(rx, target_symbol, every, self.auth.clone(), key);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn get_candles(
        &self,
        request: Request<CandleRequest>,
    ) -> Result<Response<CandleResponse>, Status> {
        self.check_auth(&request).await?;
        let inner = request.into_inner();
        let symbol = validate_symbol(&inner.symbol).map_err(|e| Status::invalid_argument(e.to_string()))?;

        let limit = clamp_limit(Some(inner.limit));
        let (table_name, interval_code) = match inner.interval {
            1 => ("ticks", inner.interval),
            2 => ("candles_1m", inner.interval),
            3 => ("candles_1h", inner.interval),
            4 => ("candles_1d", inner.interval),
            _ => ("candles_1m", 2),
        };

        let records = self
            .feed
            .db
            .call({ let s = symbol.clone(); move |conn| crate::db::queries::get_candles(conn, table_name, &s, limit) })
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let candles = records
            .into_iter()
            .map(|r| Candle {
                timestamp: r.timestamp,
                open: r.open,
                high: r.high,
                low: r.low,
                close: r.close,
                twap: r.twap,
                tick_count: r.tick_count,
            })
            .collect();

        Ok(Response::new(CandleResponse {
            symbol,
            interval: interval_code,
            candles,
        }))
    }

    async fn get_stats(
        &self,
        request: Request<StatsRequest>,
    ) -> Result<Response<StatsResponse>, Status> {
        self.check_auth(&request).await?;
        let inner = request.into_inner();
        let symbol = validate_symbol(&inner.symbol).map_err(|e| Status::invalid_argument(e.to_string()))?;

        let window = clamp_window_ms(Some(inner.window_ms));

        let stats = self
            .feed
            .db
            .call({ let s = symbol.clone(); move |conn| crate::db::queries::get_stats(conn, &s, window) })
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        match stats {
            Some(s) => Ok(Response::new(StatsResponse {
                symbol,
                high: s.high,
                low: s.low,
                twap: s.twap,
                tick_count: s.tick_count,
                open_price: s.open_price,
                current_price: s.current_price,
                return_pct: s.return_pct,
                since_timestamp: s.since_timestamp,
            })),
            None => Err(Status::not_found(format!(
                "No statistics available for symbol {} in window {}ms",
                symbol, window
            ))),
        }
    }

    async fn get_ticks(
        &self,
        request: Request<TicksRequest>,
    ) -> Result<Response<TicksResponse>, Status> {
        self.check_auth(&request).await?;
        let inner = request.into_inner();
        let symbol = validate_symbol(&inner.symbol).map_err(|e| Status::invalid_argument(e.to_string()))?;

        let limit = clamp_limit(Some(inner.limit));

        let rows = self
            .feed
            .db
            .call({ let s = symbol.clone(); move |conn| crate::db::queries::get_recent_ticks(conn, &s, limit) })
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let samples = rows
            .into_iter()
            .map(|r| PriceTick {
                symbol: r.symbol,
                price: r.price,
                timestamp: r.t,
                gap: false,
            })
            .collect();

        Ok(Response::new(TicksResponse { symbol, samples }))
    }
}


/// How often an open stream re-checks its API key. A key revoked mid-stream
/// ends the stream with UNAUTHENTICATED within this time.
pub const STREAM_AUTH_RECHECK: Duration = Duration::from_secs(1);

enum Wake {
    Recheck,
    Due,
    Msg(Result<crate::feed::PriceTickEvent, RecvError>),
}

/// Ticks for one symbol.
///
/// `every = None` (interval_ms unset or 0): every tick, as soon as it arrives.
/// `every = Some(d)`: at most one tick per `d`. The first tick goes out as soon
/// as it arrives; ticks arriving within `d` of the last one sent are coalesced,
/// and only the newest of them is sent when `d` has passed. Before sending, the
/// queue is drained, so a client that was not reading gets the latest price, not
/// the oldest queued one. Nothing is sent when no new tick arrived, so a slow
/// feed is never padded with repeats.
fn price_stream(
    mut rx: broadcast::Receiver<crate::feed::PriceTickEvent>,
    symbol: String,
    every: Option<Duration>,
    auth: AuthManager,
    key: String,
) -> impl Stream<Item = Result<PriceTick, Status>> + Send + 'static {
    async_stream::try_stream! {
        let mut recheck = tokio::time::interval_at(Instant::now() + STREAM_AUTH_RECHECK, STREAM_AUTH_RECHECK);
        recheck.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut pending = Pending::default();
        let mut next_send = Instant::now();

        loop {
            let due = pending.tick.is_some();
            let wake = tokio::select! {
                _ = recheck.tick() => Wake::Recheck,
                _ = tokio::time::sleep_until(next_send), if due => Wake::Due,
                m = rx.recv() => Wake::Msg(m),
            };
            match wake {
                Wake::Recheck => authenticate(&auth, &key).await?,
                Wake::Due => {}
                Wake::Msg(Err(RecvError::Closed)) => break,
                Wake::Msg(m) => pending.absorb(m, &symbol),
            }
            if every.is_some() {
                if Instant::now() < next_send {
                    continue;
                }
                // Bounded by what is queued now, so a busy feed cannot hold us here
                for _ in 0..rx.len() {
                    match rx.try_recv() {
                        Ok(ev) => pending.absorb(Ok(ev), &symbol),
                        Err(TryRecvError::Lagged(n)) => pending.absorb(Err(RecvError::Lagged(n)), &symbol),
                        Err(_) => break,
                    }
                }
            }
            if let Some(mut tick) = pending.tick.take() {
                if let Some(d) = every {
                    next_send = Instant::now() + d;
                }
                tick.gap = std::mem::take(&mut pending.gap);
                yield tick;
            }
        }
    }
}

/// The tick waiting to be sent, and whether events were dropped since the last one.
#[derive(Default)]
struct Pending {
    tick: Option<PriceTick>,
    gap: bool,
}

impl Pending {
    fn absorb(&mut self, msg: Result<crate::feed::PriceTickEvent, RecvError>, symbol: &str) {
        match msg {
            Ok(ev) if ev.symbol == symbol => {
                let tick = PriceTick { symbol: ev.symbol, price: ev.price, timestamp: ev.timestamp, gap: false };
                self.tick = Some(tick); // newest wins
            }
            // A slow subscriber fell more than the channel capacity behind: skip to
            // the retained ticks, and drop a held one that predates what was lost.
            Err(RecvError::Lagged(n)) => {
                tracing::warn!("[grpc] stream for {} lagged, skipped {} events", symbol, n);
                self.tick = None;
                self.gap = true;
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::DbManager;
    use tokio_stream::StreamExt;

    fn authed<T>(auth: &AuthManager, msg: T) -> Request<T> {
        let (_, secret) = auth.create_key("grpc-test", None).unwrap();
        let mut req = Request::new(msg);
        req.metadata_mut().insert("x-api-key", secret.parse().unwrap());
        req
    }

    fn ev(sym: &str, price: f64) -> crate::feed::PriceTickEvent {
        crate::feed::PriceTickEvent { symbol: sym.into(), price, timestamp: price as i64, source: "t".into() }
    }

    async fn open_stream(
        interval_ms: u32,
    ) -> (FeedCoordinator, AuthManager, String, <GrpcOracleService as OracleService>::StreamPricesStream) {
        let db = DbManager::in_memory().unwrap();
        let auth = AuthManager::new(db.clone());
        let feed = FeedCoordinator::new(db);
        let svc = GrpcOracleService::new(feed.clone(), auth.clone());
        let (id, secret) = auth.create_key("stream-test", None).unwrap();
        let mut req = Request::new(StreamRequest { symbol: "SOL/USD".into(), interval_ms });
        req.metadata_mut().insert("x-api-key", secret.parse().unwrap());
        let stream = svc.stream_prices(req).await.unwrap().into_inner();
        (feed, auth, id, stream)
    }

    async fn next_within<S: Stream<Item = Result<PriceTick, Status>> + Unpin>(s: &mut S, ms: u64) -> Option<Result<PriceTick, Status>> {
        tokio::time::timeout(std::time::Duration::from_millis(ms), s.next()).await.ok().flatten()
    }

    #[tokio::test]
    async fn test_stream_interval_zero_sends_every_tick_immediately() {
        let (feed, _auth, _id, mut stream) = open_stream(0).await;
        for p in [1.0, 2.0, 3.0] {
            feed.broadcast_tx.send(ev("SOL/USD", p)).unwrap();
            feed.broadcast_tx.send(ev("BTC/USD", p)).unwrap(); // other symbols filtered out
        }
        for p in [1.0, 2.0, 3.0] {
            assert_eq!(next_within(&mut stream, 100).await.unwrap().unwrap().price, p);
        }
        assert!(next_within(&mut stream, 200).await.is_none(), "nothing else");
    }

    #[tokio::test]
    async fn test_stream_interval_throttles_to_newest() {
        let (feed, _auth, _id, mut stream) = open_stream(300).await;
        let t0 = std::time::Instant::now();

        // First tick goes out at once
        feed.broadcast_tx.send(ev("SOL/USD", 1.0)).unwrap();
        assert_eq!(next_within(&mut stream, 100).await.unwrap().unwrap().price, 1.0);

        // A burst inside the interval: held back, then only the newest is sent
        for p in [2.0, 3.0, 4.0] {
            feed.broadcast_tx.send(ev("SOL/USD", p)).unwrap();
        }
        assert!(next_within(&mut stream, 150).await.is_none(), "throttled until 300ms");
        let got = next_within(&mut stream, 400).await.unwrap().unwrap();
        assert_eq!(got.price, 4.0, "coalesced to the newest tick");
        let elapsed = t0.elapsed().as_millis();
        assert!((280..600).contains(&elapsed), "sent at the interval boundary, got {}ms", elapsed);

        // No new ticks: nothing is repeated
        assert!(next_within(&mut stream, 500).await.is_none());

        // After a quiet period longer than the interval, a tick goes out at once
        feed.broadcast_tx.send(ev("SOL/USD", 5.0)).unwrap();
        assert_eq!(next_within(&mut stream, 100).await.unwrap().unwrap().price, 5.0);
    }

    #[tokio::test]
    async fn test_stream_ends_when_key_revoked() {
        let (feed, auth, id, mut stream) = open_stream(0).await;
        feed.broadcast_tx.send(ev("SOL/USD", 1.0)).unwrap();
        assert!(next_within(&mut stream, 100).await.unwrap().is_ok());

        assert!(auth.revoke_key(&id).unwrap());
        let ms = STREAM_AUTH_RECHECK.as_millis() as u64 + 500;
        let err = next_within(&mut stream, ms).await.expect("stream must end with an error").unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(next_within(&mut stream, 100).await.is_none(), "stream closed after the error");
    }

    #[tokio::test]
    async fn test_stream_interval_sends_newest_of_what_queued_while_unread() {
        let (feed, _, _, mut stream) = open_stream(200).await;
        for p in [1.0, 2.0, 3.0] {
            feed.broadcast_tx.send(ev("SOL/USD", p)).unwrap();
        }
        assert_eq!(next_within(&mut stream, 100).await.unwrap().unwrap().price, 3.0);

        // A held tick is overtaken by one queued after the deadline passed unread
        feed.broadcast_tx.send(ev("SOL/USD", 4.0)).unwrap();
        assert!(next_within(&mut stream, 50).await.is_none());
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        feed.broadcast_tx.send(ev("SOL/USD", 5.0)).unwrap();
        assert_eq!(next_within(&mut stream, 100).await.unwrap().unwrap().price, 5.0);
    }

    #[tokio::test]
    async fn test_stream_lag_drops_the_held_tick() {
        let (feed, _, _, mut stream) = open_stream(200).await;
        feed.broadcast_tx.send(ev("SOL/USD", 1.0)).unwrap();
        assert_eq!(next_within(&mut stream, 100).await.unwrap().unwrap().price, 1.0);
        feed.broadcast_tx.send(ev("SOL/USD", 2.0)).unwrap();
        assert!(next_within(&mut stream, 50).await.is_none(), "2.0 is held");

        for i in 0..2_000 {
            feed.broadcast_tx.send(ev("BTC/USD", i as f64)).unwrap();
        }
        assert!(next_within(&mut stream, 300).await.is_none(), "2.0 may be outdated by what was lost");
        feed.broadcast_tx.send(ev("SOL/USD", 3.0)).unwrap();
        let next = next_within(&mut stream, 300).await.unwrap().unwrap();
        assert_eq!((next.price, next.gap), (3.0, true));
    }

    #[tokio::test]
    async fn test_stream_survives_lag() {
        let db = DbManager::in_memory().unwrap();
        let auth = AuthManager::new(db.clone());
        let feed = FeedCoordinator::new(db);
        let svc = GrpcOracleService::new(feed.clone(), auth.clone());

        let req = authed(&auth, StreamRequest { symbol: "SOL/USD".into(), ..Default::default() });
        let mut stream = svc.stream_prices(req).await.unwrap().into_inner();

        // Overflow the 1024-slot broadcast channel before the client reads anything
        for i in 0..2_000 {
            let _ = feed.broadcast_tx.send(crate::feed::PriceTickEvent {
                symbol: "SOL/USD".into(), price: i as f64, timestamp: i, source: "t".into(),
            });
        }
        let first = tokio::time::timeout(std::time::Duration::from_secs(1), stream.next())
            .await
            .expect("stream should yield")
            .expect("stream ended after lagging")
            .unwrap();
        assert!(first.price >= 976.0, "resumes at the retained tail, got {}", first.price);
        assert!(first.gap, "the client is told ticks were dropped");
        let second = stream.next().await.unwrap().unwrap();
        assert!(!second.gap, "only the first tick after the loss is marked");
    }

    #[tokio::test]
    async fn test_huge_max_age_does_not_overflow() {
        let db = DbManager::in_memory().unwrap();
        let auth = AuthManager::new(db.clone());
        let feed = FeedCoordinator::new(db.clone());
        // Only in SQLite, so the staleness path runs
        db.with_conn(|c| crate::db::queries::insert_tick(c, "SOL/USD", 1_000, 150.0, "t")).unwrap();
        let svc = GrpcOracleService::new(feed, auth.clone());
        let req = authed(&auth, PriceRequest { symbol: "SOL/USD".into(), max_age_ms: Some(u64::MAX) });
        let res = svc.get_price(req).await.unwrap().into_inner();
        assert_eq!(res.price, 150.0);
    }
}
