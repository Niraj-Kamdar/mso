use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, FromRequest, Query, Request, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Json},
    routing::get,
    Router,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::auth::{ApiKeyMetadata, AuthError, AuthManager};
use crate::config::{self, clamp_effective_ttl};
use crate::feed::{now_ms, FeedCoordinator};
use crate::server::validator::{clamp_limit, clamp_window_ms, validate_interval, validate_symbol};

#[derive(Clone)]
pub struct AppState {
    pub feed: FeedCoordinator,
    pub auth: AuthManager,
    pub start_time: std::time::Instant,
}

#[derive(Deserialize)]
pub struct PriceQuery {
    pub symbol: Option<String>,
    pub max_age_ms: Option<u64>,
    pub key: Option<String>,
}

#[derive(Deserialize)]
pub struct TicksQuery {
    pub symbol: Option<String>,
    pub limit: Option<i32>,
    pub key: Option<String>,
}

#[derive(Deserialize)]
pub struct CandlesQuery {
    pub symbol: Option<String>,
    pub interval: Option<String>,
    pub limit: Option<i32>,
    pub key: Option<String>,
}

#[derive(Deserialize)]
pub struct StatsQuery {
    pub symbol: Option<String>,
    pub window_ms: Option<u64>,
    pub key: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)] // a misspelled `time` must not silently mean "now"
pub struct PushTickPayload {
    pub id: String,
    pub price: f64,
    /// Unix ms; server receive time when omitted.
    #[serde(default)]
    pub time: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushTicksRequest {
    pub source: String,
    pub ticks: Vec<PushTickPayload>,
}

#[derive(Serialize)]
pub struct PushTicksResponse {
    pub accepted: usize,
    pub rejected: Vec<RejectedTick>,
}

#[derive(Serialize)]
pub struct RejectedTick {
    pub id: String,
    pub error: String,
}

const MAX_BATCH_SIZE: usize = 1000;
const MAX_PUSH_BODY_BYTES: usize = 256 * 1024;
const MAX_FUTURE_DRIFT_MS: i64 = 5 * 60_000;

type ApiError = (StatusCode, Json<serde_json::Value>);

fn api_error(status: StatusCode, message: impl Into<String>) -> ApiError {
    (status, Json(serde_json::json!({ "error": message.into() })))
}

fn authenticate_request(headers: &HeaderMap, query_key: Option<&str>, auth: &AuthManager) -> Result<ApiKeyMetadata, ApiError> {
    let key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .or_else(|| {
            headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| {
                    // Case-insensitive bearer scheme parsing
                    let lower = v.to_lowercase();
                    if lower.starts_with("bearer ") {
                        Some(&v[7..])
                    } else {
                        None
                    }
                })
        })
        .or(query_key);

    let Some(key) = key else {
        return Err(api_error(StatusCode::UNAUTHORIZED, "Missing x-api-key header or ?key= parameter"));
    };
    auth.authenticate(key).map_err(|e| {
        let status = match e {
            AuthError::MissingKey | AuthError::InvalidKey | AuthError::ExpiredKey | AuthError::RevokedKey => StatusCode::UNAUTHORIZED,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        api_error(status, e.to_string())
    })
}

pub fn create_rest_router(feed: FeedCoordinator, auth: AuthManager) -> Router {
    let state = Arc::new(AppState {
        feed,
        auth,
        start_time: std::time::Instant::now(),
    });

    Router::new()
        .route("/health", get(health_handler))
        .route("/api/v1/price", get(get_price_handler))
        .route(
            "/api/v1/ticks",
            get(get_ticks_handler)
                .post(post_ticks_handler)
                .layer(DefaultBodyLimit::max(MAX_PUSH_BODY_BYTES)),
        )
        .route("/api/v1/candles", get(get_candles_handler))
        .route("/api/v1/stats", get(get_stats_handler))
        .route("/openapi.json", get(openapi_handler))
        .route("/docs", get(scalar_docs_handler))
        .route("/", get(scalar_docs_handler))
        .with_state(state)
}

async fn health_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let uptime = state.start_time.elapsed().as_secs();
    Json(serde_json::json!({
        "status": "ok",
        "service": "mso",
        "version": "0.1.0",
        "uptime_seconds": uptime
    }))
}

async fn get_price_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<PriceQuery>,
) -> impl IntoResponse {
    if let Err(auth_err) = authenticate_request(&headers, query.key.as_deref(), &state.auth) {
        return auth_err.into_response();
    }

    let raw_symbol = query.symbol.unwrap_or_else(|| "SOL/USD".to_string());
    let symbol = match validate_symbol(&raw_symbol) {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "error": e.to_string() }))).into_response(),
    };

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    let effective_ttl = clamp_effective_ttl(&symbol, query.max_age_ms);

    // 1. Check L1 in-memory hot cache
    if let Some(entry) = state.feed.l1_cache.get(&symbol) {
        // Freshness must account for the tick's own timestamp, not just when it
        // was cached: a pushed tick with an old payload timestamp must not be
        // served as fresh merely because it arrived recently.
        let age = (now - entry.timestamp).max(now - entry.cached_at) as u64;
        if age <= effective_ttl {
            return Json(serde_json::json!({
                "symbol": entry.symbol,
                "price": entry.price,
                "timestamp": entry.timestamp,
                "source": entry.source,
                "is_stale": false,
                "cached": true
            })).into_response();
        }
    }

    // 2. Check SQLite fallback
    let db_res = state.feed.db.with_conn(|conn| crate::db::queries::get_latest_tick(conn, &symbol));
    match db_res {
        Ok(Some(r)) => {
            let age = (now - r.t) as u64;
            let is_stale = age > (effective_ttl * 2);
            Json(serde_json::json!({
                "symbol": r.symbol,
                "price": r.price,
                "timestamp": r.t,
                "source": r.source,
                "is_stale": is_stale,
                "cached": false
            })).into_response()
        }
        Ok(None) => (StatusCode::NOT_FOUND, Json(serde_json::json!({ "error": format!("No price data available for {}", symbol) }))).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": e.to_string() }))).into_response(),
    }
}

async fn get_ticks_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<TicksQuery>,
) -> impl IntoResponse {
    if let Err(auth_err) = authenticate_request(&headers, query.key.as_deref(), &state.auth) {
        return auth_err.into_response();
    }

    let raw_symbol = query.symbol.unwrap_or_else(|| "SOL/USD".to_string());
    let symbol = match validate_symbol(&raw_symbol) {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "error": e.to_string() }))).into_response(),
    };

    let limit = clamp_limit(query.limit);

    let rows = state.feed.db.with_conn(|conn| crate::db::queries::get_recent_ticks(conn, &symbol, limit));
    match rows {
        Ok(samples) => Json(serde_json::json!({
            "symbol": symbol,
            "samples": samples.into_iter().map(|s| serde_json::json!({ "t": s.t, "p": s.price })).collect::<Vec<_>>()
        })).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": e.to_string() }))).into_response(),
    }
}

/// Writes a batch of prices to one push source. The key is checked before the
/// body is read, so unauthenticated callers cannot make the server parse it.
async fn post_ticks_handler(State(state): State<Arc<AppState>>, request: Request) -> Result<Json<PushTicksResponse>, ApiError> {
    // Writes take the key from headers only, never `?key=`.
    let key = authenticate_request(request.headers(), None, &state.auth)?;
    if key.write_sources.is_empty() {
        return Err(api_error(StatusCode::FORBIDDEN, "API key is read-only"));
    }

    let body = Bytes::from_request(request, &state)
        .await
        .map_err(|e| api_error(e.status(), e.body_text()))?;
    let payload: PushTicksRequest = serde_json::from_slice(&body)
        .map_err(|e| api_error(StatusCode::BAD_REQUEST, format!("Invalid request body: {}", e)))?;

    let cfg = config::get();
    let name = payload.source;
    let Some(source) = cfg.push_source(&name) else {
        return Err(api_error(StatusCode::BAD_REQUEST, format!("'{}' is not a push source", name)));
    };
    if !key.can_write(&name) {
        return Err(api_error(StatusCode::FORBIDDEN, format!("API key has no write scope for source '{}'", name)));
    }
    if payload.ticks.is_empty() {
        return Err(api_error(StatusCode::BAD_REQUEST, "ticks must contain at least one item"));
    }
    if payload.ticks.len() > MAX_BATCH_SIZE {
        return Err(api_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("Batch size {} exceeds maximum allowed {}", payload.ticks.len(), MAX_BATCH_SIZE),
        ));
    }

    let now = now_ms();
    let oldest = now - cfg.retention.ticks_ms();
    let declared = cfg.ids_for(source);
    let mut valid = Vec::new();
    let mut rejected = Vec::new();

    for tick in payload.ticks {
        let time = tick.time.unwrap_or(now);
        let error = if !declared.contains(&tick.id) {
            format!("unknown id for source {}", name)
        } else if !(tick.price.is_finite() && tick.price > 0.0) {
            "price must be a finite number greater than 0".to_string()
        } else if time > now + MAX_FUTURE_DRIFT_MS {
            "time is more than 5 minutes in the future".to_string()
        } else if time < oldest {
            "time is older than tick retention".to_string()
        } else {
            valid.push((tick.id, tick.price, time));
            continue;
        };
        rejected.push(RejectedTick { id: tick.id, error });
    }

    let accepted = valid.len();
    if accepted > 0 {
        state
            .feed
            .ingest_batch(source, valid)
            .await
            .map_err(|e| api_error(StatusCode::INTERNAL_SERVER_ERROR, format!("Failed to persist ticks: {}", e)))?;
    }

    Ok(Json(PushTicksResponse { accepted, rejected }))
}

async fn get_candles_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<CandlesQuery>,
) -> impl IntoResponse {
    if let Err(auth_err) = authenticate_request(&headers, query.key.as_deref(), &state.auth) {
        return auth_err.into_response();
    }

    let raw_symbol = query.symbol.unwrap_or_else(|| "SOL/USD".to_string());
    let symbol = match validate_symbol(&raw_symbol) {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "error": e.to_string() }))).into_response(),
    };

    let raw_interval = query.interval.unwrap_or_else(|| "1m".to_string());
    let table = match validate_interval(&raw_interval) {
        Ok(t) => t,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "error": e.to_string() }))).into_response(),
    };

    let limit = clamp_limit(query.limit);

    let rows = state.feed.db.with_conn(|conn| crate::db::queries::get_candles(conn, &table, &symbol, limit));
    match rows {
        Ok(candles) => Json(serde_json::json!({
            "symbol": symbol,
            "interval": raw_interval,
            "candles": candles
        })).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": e.to_string() }))).into_response(),
    }
}

async fn get_stats_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<StatsQuery>,
) -> impl IntoResponse {
    if let Err(auth_err) = authenticate_request(&headers, query.key.as_deref(), &state.auth) {
        return auth_err.into_response();
    }

    let raw_symbol = query.symbol.unwrap_or_else(|| "SOL/USD".to_string());
    let symbol = match validate_symbol(&raw_symbol) {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "error": e.to_string() }))).into_response(),
    };

    let window = clamp_window_ms(query.window_ms);

    let res = state.feed.db.with_conn(|conn| crate::db::queries::get_stats(conn, &symbol, window));
    match res {
        Ok(Some(s)) => Json(serde_json::json!({
            "symbol": symbol,
            "window_ms": window,
            "high": s.high,
            "low": s.low,
            "twap": s.twap,
            "tick_count": s.tick_count,
            "open_price": s.open_price,
            "current_price": s.current_price,
            "return_pct": s.return_pct,
            "since_timestamp": s.since_timestamp
        })).into_response(),
        Ok(None) => (StatusCode::NOT_FOUND, Json(serde_json::json!({ "error": format!("No stats available for {} in window {}ms", symbol, window) }))).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": e.to_string() }))).into_response(),
    }
}

async fn scalar_docs_handler() -> Html<&'static str> {
    Html(r#"
    <!doctype html>
    <html lang="en">
      <head>
        <meta charset="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <title>Metasquare Oracle (mso) - Interactive API Reference</title>
        <link rel="icon" type="image/svg+xml" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><text y='.9em' font-size='90'>🟢</text></svg>">
        <style>
          body { margin: 0; background-color: #0b0d13; }
        </style>
      </head>
      <body>
        <script
          id="api-reference"
          data-url="/openapi.json"
          data-configuration='{
            "theme": "purple",
            "darkMode": true,
            "defaultHttpClient": {
              "targetKey": "shell",
              "clientKey": "curl"
            },
            "servers": [
              { "url": "https://oracle-api.metasquare.tech", "description": "Production Node (Raspberry Pi 5)" },
              { "url": "http://localhost:4000", "description": "Local Development Node" }
            ],
            "metaData": {
              "title": "Metasquare Oracle (mso) API",
              "description": "High-performance multi-tier oracle microservice"
            }
          }'
        ></script>
        <script src="https://cdn.jsdelivr.net/npm/@scalar/api-reference"></script>
      </body>
    </html>
    "#)
}

async fn openapi_handler() -> impl IntoResponse {
    Json(serde_json::json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Metasquare Oracle (mso) API",
            "version": "0.1.0",
            "description": "High-performance, multi-tier, self-hosted oracle microservice running on Raspberry Pi 5 with NVMe SSD. Ingests Fast Tier (SOL/USD 1s) and Standard Tier (60s Batch) feeds with SQLite WAL and time-series pyramid rollups."
        },
        "servers": [
            { "url": "https://oracle-api.metasquare.tech", "description": "Production Node (Raspberry Pi 5)" },
            { "url": "http://localhost:4000", "description": "Local Development Node" }
        ],
        "tags": [
            { "name": "Market Data", "description": "Real-time spot prices, raw chronological ticks, and historical OHLC candles" },
            { "name": "Analytics", "description": "Rolling window TWAP, high/low, and return percentage statistics" },
            { "name": "System", "description": "Service health and uptime monitoring" }
        ],
        "components": {
            "securitySchemes": {
                "ApiKeyHeader": {
                    "type": "apiKey",
                    "in": "header",
                    "name": "x-api-key",
                    "description": "API Key passed in HTTP Header"
                },
                "BearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "description": "Bearer token format: 'Authorization: Bearer <API_KEY>'"
                },
                "ApiKeyQuery": {
                    "type": "apiKey",
                    "in": "query",
                    "name": "key",
                    "description": "API Key passed as URL query parameter '?key=<API_KEY>'"
                }
            },
            "schemas": {
                "PriceResponse": {
                    "type": "object",
                    "properties": {
                        "symbol": { "type": "string", "example": "SOL/USD" },
                        "price": { "type": "number", "example": 152.34 },
                        "timestamp": { "type": "integer", "format": "int64", "example": 1700000000000i64 },
                        "source": { "type": "string", "example": "binance-ws" },
                        "cached": { "type": "boolean", "example": true },
                        "is_stale": { "type": "boolean", "example": false }
                    },
                    "required": ["symbol", "price", "timestamp", "source", "cached", "is_stale"]
                },
                "PriceSample": {
                    "type": "object",
                    "properties": {
                        "t": { "type": "integer", "format": "int64", "example": 1700000000000i64 },
                        "p": { "type": "number", "example": 152.34 }
                    },
                    "required": ["t", "p"]
                },
                "TicksResponse": {
                    "type": "object",
                    "properties": {
                        "symbol": { "type": "string", "example": "SOL/USD" },
                        "samples": {
                            "type": "array",
                            "items": { "$ref": "#/components/schemas/PriceSample" }
                        }
                    },
                    "required": ["symbol", "samples"]
                },
                "Candle": {
                    "type": "object",
                    "properties": {
                        "timestamp": { "type": "integer", "format": "int64", "example": 1700000000000i64 },
                        "open": { "type": "number", "example": 150.0 },
                        "high": { "type": "number", "example": 155.0 },
                        "low": { "type": "number", "example": 149.5 },
                        "close": { "type": "number", "example": 154.2 },
                        "twap": { "type": "number", "example": 152.8 },
                        "tick_count": { "type": "integer", "example": 60 }
                    },
                    "required": ["timestamp", "open", "high", "low", "close", "twap", "tick_count"]
                },
                "CandlesResponse": {
                    "type": "object",
                    "properties": {
                        "symbol": { "type": "string", "example": "SOL/USD" },
                        "interval": { "type": "string", "example": "1m" },
                        "candles": {
                            "type": "array",
                            "items": { "$ref": "#/components/schemas/Candle" }
                        }
                    },
                    "required": ["symbol", "interval", "candles"]
                },
                "StatsResponse": {
                    "type": "object",
                    "properties": {
                        "symbol": { "type": "string", "example": "SOL/USD" },
                        "window_ms": { "type": "integer", "format": "int64", "example": 60000 },
                        "high": { "type": "number", "example": 155.0 },
                        "low": { "type": "number", "example": 149.5 },
                        "twap": { "type": "number", "example": 152.8 },
                        "tick_count": { "type": "integer", "example": 60 },
                        "open_price": { "type": "number", "example": 150.0 },
                        "current_price": { "type": "number", "example": 154.2 },
                        "return_pct": { "type": "number", "example": 2.8 },
                        "since_timestamp": { "type": "integer", "format": "int64", "example": 1699999940000i64 }
                    },
                    "required": ["symbol", "window_ms", "high", "low", "twap", "tick_count", "open_price", "current_price", "return_pct", "since_timestamp"]
                },
                "HealthResponse": {
                    "type": "object",
                    "properties": {
                        "status": { "type": "string", "example": "ok" },
                        "service": { "type": "string", "example": "mso" },
                        "version": { "type": "string", "example": "0.1.0" },
                        "uptime_seconds": { "type": "integer", "example": 3600 }
                    },
                    "required": ["status", "service", "version", "uptime_seconds"]
                },
                "ErrorResponse": {
                    "type": "object",
                    "properties": {
                        "error": { "type": "string", "example": "Invalid or unrecognized API key" }
                    },
                    "required": ["error"]
                },
                "PushTickPayload": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string", "example": "fund-a", "description": "Asset id declared for the source in [[assets]]" },
                        "price": { "type": "number", "exclusiveMinimum": 0, "example": 12.3456 },
                        "time": { "type": "integer", "format": "int64", "example": 1700000000000i64, "description": "Unix ms. Defaults to server receive time; at most 5 minutes ahead and no older than tick retention" }
                    },
                    "required": ["id", "price"],
                    "additionalProperties": false
                },
                "PushTicksRequest": {
                    "type": "object",
                    "properties": {
                        "source": { "type": "string", "example": "my-service", "description": "Name of a [sources.*] entry with type = \"push\"" },
                        "ticks": {
                            "type": "array",
                            "items": { "$ref": "#/components/schemas/PushTickPayload" },
                            "minItems": 1,
                            "maxItems": MAX_BATCH_SIZE
                        }
                    },
                    "required": ["source", "ticks"],
                    "additionalProperties": false
                },
                "PushTicksResponse": {
                    "type": "object",
                    "properties": {
                        "accepted": { "type": "integer", "example": 1 },
                        "rejected": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "id": { "type": "string", "example": "fund-b" },
                                    "error": { "type": "string", "example": "unknown id for source my-service" }
                                },
                                "required": ["id", "error"]
                            }
                        }
                    },
                    "required": ["accepted", "rejected"]
                }
            }
        },
        "paths": {
            "/health": {
                "get": {
                    "tags": ["System"],
                    "summary": "Health and uptime check",
                    "description": "Public health check endpoint returning node status and elapsed uptime in seconds. Used for monitoring and container health checks.",
                    "responses": {
                        "200": {
                            "description": "Node healthy",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/HealthResponse" }
                                }
                            }
                        }
                    }
                }
            },
            "/api/v1/price": {
                "get": {
                    "tags": ["Market Data"],
                    "summary": "Get latest spot price",
                    "description": "Returns the latest real-time or cached spot price for a supported ticker. Sub-millisecond response served from L1 in-memory cache with fallback to SQLite WAL.",
                    "security": [
                        { "ApiKeyHeader": [] },
                        { "BearerAuth": [] },
                        { "ApiKeyQuery": [] }
                    ],
                    "parameters": [
                        {
                            "name": "symbol",
                            "in": "query",
                            "required": false,
                            "schema": {
                                "type": "string",
                                "enum": crate::config::get().assets.iter().map(|a| a.symbol.as_str()).collect::<Vec<_>>(),
                                "default": "SOL/USD"
                            },
                            "description": "Supported market symbol"
                        },
                        {
                            "name": "max_age_ms",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "integer", "format": "int64" },
                            "description": "Requested max cache age in milliseconds (clamped to feed resolution: min 1,000ms for SOL, 60,000ms for standard)"
                        },
                        {
                            "name": "key",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "string" },
                            "description": "API key alternative to x-api-key header"
                        }
                    ],
                    "responses": {
                        "200": {
                            "description": "Latest price tick",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/PriceResponse" }
                                }
                            }
                        },
                        "400": {
                            "description": "Invalid or unsupported symbol",
                            "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
                        },
                        "401": {
                            "description": "Missing or unauthorized API key",
                            "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
                        },
                        "404": {
                            "description": "No price data recorded yet",
                            "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
                        }
                    }
                }
            },
            "/api/v1/ticks": {
                "get": {
                    "tags": ["Market Data"],
                    "summary": "Get recent raw ticks",
                    "description": "Returns chronologically sorted raw price ticks `[{t, p}]` suitable for lightweight SVG sparklines and live chart plots.",
                    "security": [
                        { "ApiKeyHeader": [] },
                        { "BearerAuth": [] },
                        { "ApiKeyQuery": [] }
                    ],
                    "parameters": [
                        {
                            "name": "symbol",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "string", "default": "SOL/USD" },
                            "description": "Supported market symbol"
                        },
                        {
                            "name": "limit",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "integer", "minimum": 1, "maximum": 300, "default": 60 },
                            "description": "Number of samples (clamped between 1 and 300)"
                        },
                        {
                            "name": "key",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "string" }
                        }
                    ],
                    "responses": {
                        "200": {
                            "description": "Chronological tick samples",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/TicksResponse" }
                                }
                            }
                        },
                        "400": { "description": "Invalid parameters" },
                        "401": { "description": "Unauthorized" }
                    }
                },
                "post": {
                    "tags": ["Market Data"],
                    "summary": "Push prices",
                    "description": "Writes a batch of prices to one push source. Needs a key created with `--write <source>`. Invalid ticks are listed in `rejected`; the rest of the batch is applied. Body limit 256 KB, at most 1000 ticks.",
                    "security": [
                        { "ApiKeyHeader": [] },
                        { "BearerAuth": [] }
                    ],
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": {
                                "schema": { "$ref": "#/components/schemas/PushTicksRequest" },
                                "example": { "source": "my-service", "ticks": [{ "id": "fund-a", "price": 12.3456 }] }
                            }
                        }
                    },
                    "responses": {
                        "200": {
                            "description": "Batch processed, including when some or all ticks were rejected",
                            "content": { "application/json": { "schema": { "$ref": "#/components/schemas/PushTicksResponse" } } }
                        },
                        "400": {
                            "description": "Malformed body, empty batch, or not a push source",
                            "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
                        },
                        "401": {
                            "description": "Missing, invalid, expired or revoked key",
                            "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
                        },
                        "403": {
                            "description": "Key has no write scope for this source",
                            "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
                        },
                        "413": {
                            "description": "More than 1000 ticks or a body over 256 KB",
                            "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
                        },
                        "500": {
                            "description": "Ticks could not be persisted",
                            "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ErrorResponse" } } }
                        }
                    }
                }
            },
            "/api/v1/candles": {
                "get": {
                    "tags": ["Market Data"],
                    "summary": "Get historical OHLC & TWAP candles",
                    "description": "Retrieve historical candle bars aggregated by the continuous time-series rollup worker.",
                    "security": [
                        { "ApiKeyHeader": [] },
                        { "BearerAuth": [] },
                        { "ApiKeyQuery": [] }
                    ],
                    "parameters": [
                        {
                            "name": "symbol",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "string", "default": "SOL/USD" }
                        },
                        {
                            "name": "interval",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "string", "enum": ["1s", "1m", "1h", "1d"], "default": "1m" },
                            "description": "Candle bar interval"
                        },
                        {
                            "name": "limit",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "integer", "minimum": 1, "maximum": 300, "default": 60 }
                        },
                        {
                            "name": "key",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "string" }
                        }
                    ],
                    "responses": {
                        "200": {
                            "description": "Candle array in chronological order",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/CandlesResponse" }
                                }
                            }
                        },
                        "400": { "description": "Invalid parameters or interval" },
                        "401": { "description": "Unauthorized" }
                    }
                }
            },
            "/api/v1/stats": {
                "get": {
                    "tags": ["Analytics"],
                    "summary": "Get rolling window statistics",
                    "description": "Computes high, low, TWAP, open price, current price, return percentage, and tick count over a strictly bounded rolling time window.",
                    "security": [
                        { "ApiKeyHeader": [] },
                        { "BearerAuth": [] },
                        { "ApiKeyQuery": [] }
                    ],
                    "parameters": [
                        {
                            "name": "symbol",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "string", "default": "SOL/USD" }
                        },
                        {
                            "name": "window_ms",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "integer", "format": "int64", "minimum": 10000, "maximum": 86400000, "default": 300000 },
                            "description": "Time window in milliseconds (clamped between 10,000ms [10s] and 86,400,000ms [24h])"
                        },
                        {
                            "name": "key",
                            "in": "query",
                            "required": false,
                            "schema": { "type": "string" }
                        }
                    ],
                    "responses": {
                        "200": {
                            "description": "Window statistics",
                            "content": {
                                "application/json": {
                                    "schema": { "$ref": "#/components/schemas/StatsResponse" }
                                }
                            }
                        },
                        "400": { "description": "Invalid parameters" },
                        "401": { "description": "Unauthorized" }
                    }
                }
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{Method, Request};
    use tower::ServiceExt;
    use crate::db::DbManager;
    use serde_json::json;

    #[tokio::test]
    async fn test_rest_endpoints() {
        let db = DbManager::in_memory().unwrap();
        let auth = AuthManager::new(db.clone()).unwrap();
        let feed = FeedCoordinator::new(db.clone());

        // Create an API key
        let (_id, secret) = auth.create_key("integration-test-app", None, &[]).unwrap();

        // Record a tick into L1 cache and DB (current time: /price freshness
        // counts from the tick's own timestamp, so a hardcoded old timestamp
        // would be served as stale)
        feed.record_tick("SOL/USD", 150.50, crate::feed::now_ms(), "test-feed");

        let app = create_rest_router(feed, auth);

        // 1. Test /health (public, no auth)
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        // 2. Test /api/v1/price without API key -> 401 Unauthorized
        let unauth = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/price?symbol=SOL/USD")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        // 3. Test /api/v1/price with valid API key header -> 200 OK
        let authed = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/price?symbol=SOL/USD")
                    .header("x-api-key", &secret)
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(authed.status(), StatusCode::OK);

        // 4. Test /api/v1/price with query parameter ?key=... -> 200 OK
        let authed_query = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/price?symbol=SOL/USD&key={}", secret))
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(authed_query.status(), StatusCode::OK);

        // 5. Test unsupported symbol -> 400 Bad Request
        let bad_sym = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/price?symbol=UNKNOWN/USD&key={}", secret))
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_sym.status(), StatusCode::BAD_REQUEST);

        // 6. Test /api/v1/ticks -> 200 OK
        let ticks = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/ticks?symbol=SOL/USD&limit=10&key={}", secret))
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ticks.status(), StatusCode::OK);

        // 7. Test / (Scalar Interactive Docs) -> 200 OK
        let scalar = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(scalar.status(), StatusCode::OK);

        // 8. Test /openapi.json -> 200 OK
        let openapi = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/openapi.json")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(openapi.status(), StatusCode::OK);
    }

    // ---------- POST /api/v1/ticks (push ingestion) ----------
    // The shared test config (config::install_test_config) declares push sources
    // `nav` and `nav-backup`, with assets FUND-A/NAV and FUND-B/NAV.

    struct TestApp {
        app: Router,
        feed: FeedCoordinator,
        read_key: String,
        write_key: String,
    }

    fn test_app() -> TestApp {
        config::get(); // install the test config
        let db = DbManager::in_memory().unwrap();
        let auth = AuthManager::new(db.clone()).unwrap();
        let feed = FeedCoordinator::new(db);
        let (_, read_key) = auth.create_key("read-app", None, &[]).unwrap();
        let (_, write_key) = auth.create_key("write-app", None, &["nav".to_string()]).unwrap();
        TestApp { app: create_rest_router(feed.clone(), auth), feed, read_key, write_key }
    }

    async fn send(app: &Router, request: Request<axum::body::Body>) -> (StatusCode, serde_json::Value) {
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 10_000_000).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    async fn post_raw(t: &TestApp, key: Option<&str>, body: String) -> (StatusCode, serde_json::Value) {
        let mut builder = Request::builder().method(Method::POST).uri("/api/v1/ticks");
        if let Some(k) = key {
            builder = builder.header("x-api-key", k);
        }
        send(&t.app, builder.body(axum::body::Body::from(body)).unwrap()).await
    }

    /// POST `ticks` to the `nav` source with the write key.
    async fn push(t: &TestApp, ticks: serde_json::Value) -> (StatusCode, serde_json::Value) {
        post_raw(t, Some(&t.write_key), json!({ "source": "nav", "ticks": ticks }).to_string()).await
    }

    async fn get(t: &TestApp, uri: &str, key: &str) -> (StatusCode, serde_json::Value) {
        let request = Request::builder().uri(uri).header("x-api-key", key).body(axum::body::Body::empty()).unwrap();
        send(&t.app, request).await
    }

    #[tokio::test]
    async fn test_post_ticks_auth_and_scope() {
        let t = test_app();
        let body = |source: &str| json!({ "source": source, "ticks": [{ "id": "fund-a", "price": 1.0 }] }).to_string();

        assert_eq!(post_raw(&t, None, body("nav")).await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(post_raw(&t, Some("nope"), body("nav")).await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(post_raw(&t, Some(&t.read_key), body("nav")).await.0, StatusCode::FORBIDDEN);
        // A write key for `nav` may not write to another push source
        assert_eq!(post_raw(&t, Some(&t.write_key), body("nav-backup")).await.0, StatusCode::FORBIDDEN);
        assert_eq!(post_raw(&t, Some(&t.write_key), body("nav")).await.0, StatusCode::OK);

        // The key is checked first: a bad body from a stranger is 401, not 400 or 413
        assert_eq!(post_raw(&t, None, "x".repeat(MAX_PUSH_BODY_BYTES + 1)).await.0, StatusCode::UNAUTHORIZED);
        // `?key=` is not accepted for writes
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("/api/v1/ticks?key={}", t.write_key))
            .body(axum::body::Body::from(body("nav")))
            .unwrap();
        assert_eq!(send(&t.app, request).await.0, StatusCode::UNAUTHORIZED);
        // Bearer scheme, any case
        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/ticks")
            .header("authorization", format!("bEaReR {}", t.write_key))
            .body(axum::body::Body::from(body("nav")))
            .unwrap();
        assert_eq!(send(&t.app, request).await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn test_write_key_keeps_read_access() {
        let t = test_app();
        push(&t, json!([{ "id": "fund-a", "price": 1.0 }])).await;
        let (status, _) = get(&t, "/api/v1/price?symbol=FUND-A/NAV", &t.write_key).await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn test_post_ticks_bad_requests() {
        let t = test_app();
        for source in ["binance", "binance-ws", "unknown"] {
            let body = json!({ "source": source, "ticks": [{ "id": "SOLUSDT", "price": 1.0 }] }).to_string();
            assert_eq!(post_raw(&t, Some(&t.write_key), body).await.0, StatusCode::BAD_REQUEST, "{}", source);
        }
        for body in [
            "not json".to_string(),
            json!({ "ticks": [] }).to_string(),
            json!({ "source": "nav", "ticks": [] }).to_string(),
            json!({ "source": "nav", "ticks": [{ "id": "fund-a", "price": 1.0, "timestamp": 1 }] }).to_string(),
        ] {
            assert_eq!(post_raw(&t, Some(&t.write_key), body.clone()).await.0, StatusCode::BAD_REQUEST, "{}", body);
        }
        assert!(t.feed.l1_cache.is_empty());
    }

    #[tokio::test]
    async fn test_post_ticks_size_limits() {
        let t = test_app();
        let ticks: Vec<_> = (0..=MAX_BATCH_SIZE).map(|_| json!({ "id": "fund-a", "price": 1.0 })).collect();
        assert_eq!(push(&t, json!(ticks)).await.0, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(push(&t, json!(ticks[..MAX_BATCH_SIZE])).await.0, StatusCode::OK);

        let big = json!([{ "id": "x".repeat(MAX_PUSH_BODY_BYTES), "price": 1.0 }]);
        assert_eq!(push(&t, big).await.0, StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn test_post_ticks_rejects_bad_ticks_and_applies_the_rest() {
        let t = test_app();
        let now = now_ms();
        let retention = config::get().retention.ticks_ms();
        let (status, body) = push(&t, json!([
            { "id": "SOLUSDT", "price": 150.0 },
            { "id": "fund-a", "price": 0.0 },
            { "id": "fund-a", "price": -1.0 },
            { "id": "fund-a", "price": 2.0, "time": now + 360_000 },
            { "id": "fund-a", "price": 3.0, "time": now - retention - 60_000 },
            { "id": "fund-a", "price": 12.5 },
        ])).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["accepted"], 1);
        let errors: Vec<&str> = body["rejected"].as_array().unwrap().iter().map(|r| r["error"].as_str().unwrap()).collect();
        assert_eq!(errors, [
            "unknown id for source nav",
            "price must be a finite number greater than 0",
            "price must be a finite number greater than 0",
            "time is more than 5 minutes in the future",
            "time is older than tick retention",
        ]);
        assert_eq!(body["rejected"][0]["id"], "SOLUSDT");

        // A polled asset was never touched
        assert!(t.feed.l1_cache.get("SOL/USD").is_none());

        // A batch with nothing valid is still 200
        let (status, body) = push(&t, json!([{ "id": "nope", "price": 1.0 }])).await;
        assert_eq!((status, body["accepted"].as_u64()), (StatusCode::OK, Some(0)));

        // 4 minutes of clock drift is allowed
        let (_, body) = push(&t, json!([{ "id": "fund-a", "price": 13.0, "time": now + 240_000 }])).await;
        assert_eq!(body["accepted"], 1);
    }

    #[tokio::test]
    async fn test_pushed_tick_is_served_everywhere() {
        let t = test_app();
        let mut stream = t.feed.broadcast_tx.subscribe(); // what gRPC StreamPrices reads
        let minute = (now_ms() / 60_000 - 2) * 60_000;
        let (status, _) = push(&t, json!([
            { "id": "fund-a", "price": 10.0, "time": minute + 1_000 },
            { "id": "fund-a", "price": 11.0, "time": minute + 2_000 },
        ])).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(stream.try_recv().unwrap().price, 10.0);
        assert_eq!(stream.try_recv().unwrap().price, 11.0);

        let (_, price) = get(&t, "/api/v1/price?symbol=FUND-A/NAV", &t.read_key).await;
        assert_eq!((price["price"].as_f64(), price["source"].as_str()), (Some(11.0), Some("nav")));

        // Persisted before the response returned
        let (_, ticks) = get(&t, "/api/v1/ticks?symbol=FUND-A/NAV", &t.read_key).await;
        assert_eq!(ticks["samples"].as_array().unwrap().len(), 2);

        t.feed.db.with_conn(crate::db::queries::run_downsampling_rollups).unwrap();
        let (_, candles) = get(&t, "/api/v1/candles?symbol=FUND-A/NAV&interval=1m", &t.read_key).await;
        let candle = &candles["candles"][0];
        assert_eq!((candle["open"].as_f64(), candle["close"].as_f64()), (Some(10.0), Some(11.0)));
    }

    #[tokio::test]
    async fn test_push_staleness_follows_cadence() {
        let t = test_app();
        let now = now_ms();

        // `every = 60s`: a 50s-old price is still fresh
        push(&t, json!([{ "id": "fund-a", "price": 55.0, "time": now - 50_000 }])).await;
        let (_, price) = get(&t, "/api/v1/price?symbol=FUND-A/NAV", &t.read_key).await;
        assert_eq!(price["is_stale"], false);

        // Hours old is stale, however recently it arrived
        let (_, body) = push(&t, json!([{ "id": "fund-b", "price": 55.0, "time": now - 2 * 3_600_000 }])).await;
        assert_eq!(body["accepted"], 1);
        let (_, price) = get(&t, "/api/v1/price?symbol=FUND-B/NAV", &t.read_key).await;
        assert_eq!(price["is_stale"], true);
    }
}
