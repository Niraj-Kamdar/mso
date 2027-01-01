# Metasquare Oracle (`mso`)

[![CI](https://github.com/Niraj-Kamdar/mso/actions/workflows/ci.yml/badge.svg)](https://github.com/Niraj-Kamdar/mso/actions/workflows/ci.yml)
[![Docker](https://github.com/Niraj-Kamdar/mso/actions/workflows/docker-publish.yml/badge.svg)](https://github.com/Niraj-Kamdar/mso/actions/workflows/docker-publish.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Container Image](https://img.shields.io/badge/ghcr.io-niraj--kamdar%2Fmso-blue?logo=docker)](https://github.com/Niraj-Kamdar/mso/pkgs/container/mso)

Self-hosted, multi-asset price oracle for your own apps: one service polls the price sources, so apps share a single set of upstream calls (no duplicate requests, no per-app API limits) and get a local price history. Built to run on a small Linux node (Raspberry Pi 5 with NVMe SSD), with REST and gRPC exposed through a Cloudflare Tunnel.

> **Not a low-latency oracle.** Prices are only as fresh as the feed intervals below (1 s at best, 60 s for most assets), and the service has not been latency-benchmarked. Use it for dashboards, PnL, history and off-chain logic, not for anything that needs sub-second guarantees.

---

## Features

- **Multi-Tier Ingestion**:
  - **Fast Tier (1-second update)**: `SOL/USD` continuous Binance WebSocket stream with Hyperliquid fallback.
  - **Standard Tier (60-second batch)**: `BTC/USD`, `ETH/USD`, `ZEC/USD`, `PAXG/USD` (Tokenized Gold via Binance/Jupiter) and Backed xStocks (`SPY/USD`, `NVDA/USD`, `GOOG/USD`, `QQQ/USD`, `TSLA/USD` via Jupiter DEX with Yahoo Finance fallback).
  - **Ethereum L1 (opt-in)**: any Uniswap V3 pool as an on-chain TWAP oracle (e.g. `WETH/USDT`), read via `observe()` with a configurable window (`hot` 1m / `warm` 10m / `cool` 30m / `cold` 1h / custom).
- **Time-Series Rollup Pyramid**:
  - Auto-downsamples raw ticks (24-hour retention) $\rightarrow$ `candles_1m` (7-day retention) $\rightarrow$ `candles_1h` (90-day retention) $\rightarrow$ `candles_1d` (permanent archive).
  - Runs every 5 minutes. Only closed buckets are written; the first run after startup rebuilds everything still retained (filling gaps from downtime), later runs only revisit recent buckets.
  - Storage: about 32 MB at full retention for 14 assets (one at 1 s ticks, 13 at 60 s), measured by `cargo test --release rollup_bench -- --ignored --nocapture`. It scales with the number of assets; the permanent daily archive adds only tens of KB per asset per year.
- **In-Memory Hot Caching & Smart TTL**:
  - The latest price per asset is served from memory, falling back to SQLite when the cached entry is older than the allowed age.
  - Client `max_age_ms` is raised to at least the configured interval of the asset's primary source (by default 1 s for the fast tier, 60 s for standard); there is no upper bound. A SQLite fallback answer is marked `is_stale` when it is older than twice that effective age, or its timestamp is more than 30 s in the future.
- **API Key Quota Management**:
  - Scoped time-to-live API keys, stored as SHA-256 hashes and checked on every request (revocation is immediate).
  - Hard cap of 100 active keys to eliminate resource exhaustion.
- **Dual Interface**:
  - **gRPC (Tonic)**: unary calls plus a `StreamPrices` server stream on port `50051` (see [gRPC](#grpc)).
  - **REST / Web (Axum)**: REST API endpoints + Scalar Interactive API Reference on port `4000`.

---

## Quickstart

### Option A: Run via Docker (Recommended)

Pre-built multi-arch images (`linux/amd64` and `linux/arm64` for Raspberry Pi) are published automatically to GitHub Packages:

```bash
docker run -d \
  --name metasquare-oracle \
  --restart unless-stopped \
  -p 4000:4000 \
  -p 50051:50051 \
  -v mso-data:/data \
  -v $(pwd)/mso.toml:/config/mso.toml:ro \
  -e MSO_CONFIG=/config/mso.toml \
  ghcr.io/niraj-kamdar/mso:latest
```

### Option B: Run via Docker Compose

```bash
# Clone the repository
git clone https://github.com/Niraj-Kamdar/mso.git
cd mso

# Start in background with persistent volume
docker compose up -d
```

### Option C: Build & Run from Source (Native)

```bash
# Prerequisites: Rust 1.80+ and protoc
# On Debian/Ubuntu/Raspberry Pi OS: sudo apt install -y protobuf-compiler

# Build release binary
cargo build --release

# Run Oracle node with production config (starts feeds, rollups, REST & gRPC servers)
./target/release/mso serve --config mso.toml
```

---

## Configuration

Assets, poll frequency, and retention come from a TOML file. With no file, the built-in
[`src/config.default.toml`](src/config.default.toml) is used (it also serves as the reference).
A custom file only needs the keys it changes; `assets` replaces the default list when present.

```toml
# mso.toml
[poll_secs]
binance = 10          # poll Binance every 10s instead of 60s

[[assets]]
symbol = "SOL/USD"
source = "binance-ws" # binance-ws | binance | hyperliquid | jupiter | yahoo | uniswap
id = "SOLUSDT"
fallback = { source = "hyperliquid", id = "SOL" }

[[assets]]
symbol = "DOGE/USD"
source = "hyperliquid"
id = "DOGE"
```

```bash
./target/release/mso serve --config mso.toml   # or MSO_CONFIG=mso.toml
# Docker: mount the file and set MSO_CONFIG
docker run ... -v $PWD/mso.toml:/config/mso.toml:ro -e MSO_CONFIG=/config/mso.toml ghcr.io/niraj-kamdar/mso:latest
```

Unknown keys, duplicate symbols, unknown sources, and zero intervals are rejected at startup.

### Ethereum mainnet via Uniswap V3 TWAP

Any Uniswap V3 pool can be served as a time-weighted average price. The asset `id` is the
**pool contract address**; the price is `token0` quoted in `token1` (for the WETH/USDT 0.05%
pool, `token0` = WETH and `token1` = USDT, so the feed reports USDT per WETH). Token
addresses and decimals are read from the chain, and the TWAP is computed exactly like the
periphery `OracleLibrary.consult` (`observe([window, 0])`, arithmetic mean tick floored,
`1.0001^tick` scaled by decimals). Chain access goes through [alloy](https://github.com/alloy-rs/alloy)
(`sol!` bindings for `token0`/`token1`/`observe`), with JSON-RPC sent over the same HTTP
client as every other feed.

```toml
[poll_secs]
uniswap = 60                # how often observe() is called

[feeds.uniswap]             # feed-specific settings
twap = "warm"               # default window: hot (1m) | warm (10m) | cool (30m) | cold (1h)
# twap = { custom = 120 }   # or any number of seconds (1 .. 604800)

[[assets]]
symbol = "WETH/USDT"
source = "uniswap"
id = "0x11b815efB8f581194ae79006d24E0d814B7697F6"   # WETH/USDT 0.05% pool
twap = "hot"                                        # optional override (uniswap is primary)
fallback = { source = "binance", id = "ETHUSDT" }

[[assets]]
symbol = "ETH/USD"
source = "binance"
id = "ETHUSDT"
# uniswap as fallback: its window lives inside the fallback table
fallback = { source = "uniswap", id = "0x11b815efB8f581194ae79006d24E0d814B7697F6", twap = { custom = 30 } }
```

The mainnet JSON-RPC endpoint comes from the environment, never the config file (it usually
embeds an API key):

```bash
export MSO_ETH_RPC_URL=https://mainnet.infura.io/v3/<key>   # any Ethereum mainnet JSON-RPC (or ETH_RPC_URL)
./target/release/mso serve --config mso.toml
```

Startup fails fast if Uniswap assets are configured without `MSO_ETH_RPC_URL` (or `ETH_RPC_URL`).
Non-loopback RPC endpoints must use HTTPS to keep credentials secure (HTTP is only permitted for local development on localhost/127.0.0.1).
Pool ids must be valid addresses (EIP-55 checksums are verified when mixed case; ids are normalized to EIP-55), `twap` is only accepted on
the leg whose source is Uniswap (top level for a primary, inside `fallback = { ... }` for a
fallback), and two legs sharing a pool must agree on its window. Longer windows are more
manipulation-resistant but lag spot; a pool must hold enough observation history for the
window (`increaseObservationCardinalityNext`), otherwise the poll logs an `OLD` revert.

To smoke-test the feed against mainnet (queries WETH/USDT on every preset):

```bash
MSO_ETH_RPC_URL=https://... cargo test live_uniswap -- --ignored --nocapture
```

---

## API Key Management

```bash
# When running via Docker:
docker exec -it metasquare-oracle mso key create --app pnl-backend --ttl-days 30

# When running locally:
./target/release/mso key create --app pnl-backend --ttl-days 30

# List all keys and quota status:
./target/release/mso key list

# Revoke a key:
./target/release/mso key revoke --id <KEY_ID>
```

---

## API Reference

All requests must provide an active API key via `x-api-key: <KEY>` header, `Authorization: Bearer <KEY>`, or `?key=<KEY>` query parameter.

Keys are checked against SQLite on every request, so `mso key create` and `mso key revoke` take effect immediately on a running server, with no restart. The `key` subcommands use the same database as the server: `--db`, else `MSO_DB_PATH`, else `oracle.db`.

When upgrading from a release that cached keys at startup, stop or restart every old instance: until then, an old instance keeps accepting a key revoked on a new one. If the key lookup itself fails, the request is refused (`503` / gRPC `UNAVAILABLE`).

| Endpoint | Method | Parameters | Description |
|---|---|---|---|
| `/health` | GET | None (Public) | Node uptime and service health check |
| `/api/v1/price` | GET | `symbol`, `max_age_ms` | Latest price tick with cache indicator |
| `/api/v1/ticks` | GET | `symbol`, `limit` (1..300) | Recent chronological ticks for charts & sparklines |
| `/api/v1/candles` | GET | `symbol`, `interval` (`1s`,`1m`,`1h`,`1d`), `limit` | Historical OHLC + TWAP candle bars (`1s` returns raw ticks as one-tick bars) |
| `/api/v1/stats` | GET | `symbol`, `window_ms` (10s..24h) | Windowed High/Low, TWAP, and return percentage |
| `/` or `/docs` | GET | None (Public) | Interactive Scalar API Reference & Docs |
| `/openapi.json` | GET | None (Public) | OpenAPI 3.1.0 JSON Specification |

### gRPC

Service `oracle.v1.OracleService` ([`proto/oracle.proto`](proto/oracle.proto)), with the same key in `x-api-key` or `authorization: Bearer <KEY>` metadata: `GetPrice`, `GetTicks`, `GetCandles`, `GetStats` and `StreamPrices`.

`StreamPrices` sends ticks for one symbol, paced by `StreamRequest.interval_ms`:

- **`0` or unset**: every tick, as soon as it is ingested (about one per second for the fast tier, one per poll for the rest).
- **`N > 0`**: at most one tick per `N` ms. The first tick is sent at once; ticks that arrive within `N` ms of the last one sent are coalesced and only the newest is sent when the interval ends. Nothing is sent if no new tick arrived, so values are never repeated.

A client that falls more than 1,024 ticks behind skips ahead to the newest ones instead of being disconnected; the next tick it receives has `gap = true`. The stream re-checks its API key every second and ends with `UNAUTHENTICATED` once the key is revoked or expired.

---

## Durability

Ticks are written to SQLite in batches: one transaction per second, or per 1,000 ticks if that comes first. Reads and rollups run on a blocking-thread pool, so a slow query never stalls the feeds or other requests.

- **Clean stop** (Ctrl-C, or SIGTERM from `docker stop` / `systemctl stop`): new connections are refused, open requests and streams get 3 s to finish, the feeds stop, and queued ticks are flushed (waiting at most 6 s). If any tick could not be saved, the process logs it and exits with an error.
- **Hard crash** (SIGKILL, OOM kill, panic): the batch still in memory is lost, at most about 1 second of ticks. Committed data is safe. If SQLite stalls, the queue is capped at 10,000 ticks; newer ones are dropped from history (live prices and streams are unaffected) and counted in the log.
- **Power loss**: SQLite runs in WAL mode with `synchronous = NORMAL`, so the last few commits can roll back, but the database is never corrupted.

Lost ticks are not re-fetched. The 1-minute candle for that second is built from the ticks that did arrive.

## Deployment on Raspberry Pi 5 with Cloudflare Tunnel

### Systemd Service (`/etc/systemd/system/mso.service`)
```ini
[Unit]
Description=Metasquare Oracle (mso)
After=network.target

[Service]
Type=simple
User=pi
WorkingDirectory=/home/pi/mso
ExecStart=/home/pi/mso/target/release/mso serve --db /home/pi/mso/oracle.db --config /home/pi/mso/mso.toml
Restart=always
RestartSec=5
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

### Cloudflare Tunnel Config (`~/.cloudflared/config.yml`)
```yaml
tunnel: <TUNNEL_UUID>
credentials-file: /home/pi/.cloudflared/<TUNNEL_UUID>.json

ingress:
  - hostname: oracle.metasquare.tech
    service: http://localhost:4000
  - service: http_status:404
```

---

## License

This project is licensed under the [MIT License](LICENSE).
