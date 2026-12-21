# Price-Fetcher

A small standalone service that streams live **index prices** into Redis, so
market-maker bots and their frontend index API read **one shared price**
instead of each hitting upstream providers independently.

One Redis contract, with separate feeds:

- **External crypto** (BTC, ETH, AVAX, LINK, SOL, DOGE, TAO, ADA, XRP):
  Binance Global Spot USDT is primary; Coinbase Exchange Spot USDT is backup.
- **BI2X:** the dedicated BI2X feed, unchanged.
- **FX / metals / energy / US stocks:** optional Live-Rates.com polling,
  disabled by default and unaffected by crypto failover.

## Why this exists

The platform previously derived prices from several independent sources — a
hardcoded mock seed, per-component Binance calls in the browser, and the
engine's own book — which drifted apart (e.g. header showing ~$64.7k while the
trade panel showed ~$67.4k). This service gives a single authoritative index
price with centralized exchange connections and per-asset source selection.

## What it is (and isn't)

- **External index price** — this service publishes the reference that
  market-maker bots quote around. It does not directly set the matching
  engine’s mark: that is derived from matching-engine market data.
- **Order-book / last-trade price** — produced by the matching engine from real
  orders. **This service does NOT touch it.**

Keeping these separate is deliberate: copying Binance into the order book would
turn the exchange into a mirror with no real liquidity.

## How it works

```
Binance Spot USDT (primary) ─────┐
Coinbase Exchange USDT (backup) ─┴── per-asset selector ─┐
Dedicated BI2X feed ────────────────────────────────────┼──> Redis (SET + PUBLISH)
Live-Rates.com REST ────────────────────────────────────┘
```

- Both crypto connections run independently. Binance aggregate trades are the
  price source; its rolling tickers supply display stats only. Coinbase ticker
  trade events are eligible only for confirmed, tradeable USDT products.
- A crypto trade becomes ineligible at four seconds old. The selector accepts
  only fresh, correctly denominated, positive finite prices and never republishes
  an old trade with a new time. If both sources are stale, it stops publishing
  for that asset. Redis retains the previous timestamp until the key expires.
- Sustained Binance recovery (at least three valid events across at least two
  seconds) is required before returning from a still-fresh Coinbase feed. If
  Coinbase is stale, a fresh Binance event can take over immediately. A switch
  cannot publish a timestamp that is equal to or older than the last one sent.
- Coinbase product discovery excludes unavailable markets without affecting
  the other USDT pairs. TAO-USDT is mapped but absent from the checked Coinbase
  catalog; TAO has no secondary price unless Coinbase lists it and streams a
  fresh trade. No pair is substituted with a USD market.
- Both upstream crypto sources really quote USDT. The existing BI2XUSD trading
  and settlement currency is not renamed or changed; the platform defines its
  quote unit at 1:1 with USDT. No fiat-USD or USDT/USD FX conversion is assumed.
- Non-crypto instruments poll Live-Rates.com `/api/price` every
  `LIVERATES_POLL_INTERVAL` (default 1s → 1 req/s, at their
  1 req/s fair-use throttle). The published index price is the **bid/ask
  mid**; `change_percent` is vs the session open; `quote_volume` is always 0
  (not provided by live-rates).
- Instrument symbols are CASE-SENSITIVE at live-rates (`CrudeOIL`, not
  `CRUDEOIL`; `AAPL.us`, not `aapl.us`). FX quotes echo back slashed
  (`EUR/USD`) but are matched and published as `EURUSD`.
- For each selected index publication it writes to Redis in a single pipeline:
  - `SET  price:<ASSET>` → JSON, with a short TTL (default 30s).
  - `PUBLISH price.<ASSET>` → JSON, for push consumers.

## Redis contract

**Key** `price:BTC` and **channel** `price.BTC` both carry:

```json
{
  "asset": "BTC",
  "source": "binance:btcusdt",
  "quote_asset": "USDT",
  "last": 64711.05,
  "change_percent": 1.08,
  "high_24h": 64967.25,
  "low_24h": 63887.73,
  "quote_volume": 538960000.0,
  "timestamp_ms": 1752921600000
}
```

For crypto, `timestamp_ms` is the actual venue trade time. **Consumers must
check `timestamp_ms`.** If it is older than your freshness
threshold, treat the price as stale — in particular, do NOT liquidate on a
frozen price. The key TTL is a backstop; the timestamp is the real guard.

Note for non-crypto assets: FX and equities only move during market hours —
outside sessions the quote freezes while `timestamp_ms` keeps advancing (it
records fetch time, not venue time). Factor that into freshness logic.

## Configuration

All via environment (or a local `.env`). Only `REDIS_SERVICE_URI` is required.

| Var | Default | Meaning |
|---|---|---|
| `REDIS_SERVICE_URI` | — | `rediss://` (TLS) or `redis://` connection string |
| `ASSETS` | built-in list | **External crypto** base symbols (both venues), e.g. `BTC,ETH,SOL` |
| `PRICE_QUOTE` | `USDT` | Must be USDT for both crypto venues |
| `PRICE_KEY_PREFIX` | `price` | Namespace for keys (`price:BTC`) / channels (`price.BTC`) |
| `PRICE_STALE_TTL` | `30` | Latest-key TTL; seconds (`30`) or duration (`30s`) |
| `PRICE_HEALTH_ADDR` | `:8083` | Listen address for `/healthz` |
| `LIVERATES_API_KEY` | — | Live-Rates.com API key (required only if instruments are enabled) — supplies all non-crypto instruments |
| `LIVERATES_INSTRUMENTS` | none | Non-crypto symbols, **case-sensitive**: `EURUSD,GOLD,CrudeOIL,AAPL.us…` |
| `LIVERATES_BASE_URL` | `https://www.live-rates.com` | API base; pin `eu.`/`us.`/`as.` regional host for lower latency |
| `LIVERATES_POLL_INTERVAL` | `1` | REST poll cadence; seconds (`1`) or duration (`1s`) |

## Run

```bash
go mod tidy
go run ./cmd/fetcher
# or build:
go build -o price-fetcher ./cmd/fetcher && ./price-fetcher
```

## Health

`GET /healthz` returns `200` once at least one asset has a fresh (<30s) price,
`503` otherwise, with a per-asset age breakdown. A fresh BI2X alone can keep
the liveness response at 200; inspect the specific external assets and their
trade timestamps rather than treating HTTP 200 as proof that every feed is fresh:

```json
{ "ok": true, "assets": { "BTC": { "last": 64711.05, "age_ms": 420, "updated_at": "...", "source": "binance:btcusdt", "quote_asset": "USDT" } } }
```

## Consuming the price (examples)

Read latest (any service):

```go
data, err := rdb.Get(ctx, "price:BTC").Bytes()
```

Subscribe to updates:

```go
sub := rdb.Subscribe(ctx, "price.BTC")
for msg := range sub.Channel() { /* unmarshal msg.Payload */ }
```

## Local verification

Run `go test -race ./...` and `go vet ./...`. The suite exercises both clients
against local WebSocket/catalog fixtures and checks asset isolation, stale
handling, duplicate/reordered event rejection, unsupported TAO, and failback.
No production feed is contacted by the tests.

### BI2X Futures V2 trusted index (off by default)

The ordinary BI2X price for existing bots remains on `price:BI2X` and its
existing pub/sub channel. For the isolated Futures V2 candidate, the separate
`BITDX_V2_BI2X_SOURCE_URL`, `BITDX_V2_BI2X_REDIS_URI`,
`BITDX_V2_BI2X_REDIS_CA_FILE`, and `BITDX_V2_BI2X_REDIS_SPKI_SHA256` must all
be explicitly set. The last two pin the protected TLS Redis server using
an operator-provisioned CA bundle and lowercase public-key SHA-256. The verified BitDx-origin tick path is
`https://bitdx-feed.onrender.com/tick`; no upstream or Redis destination is
enabled by default. Redirects are not followed. Accepted ticks must contain
the exact `BI2X/BI2XUSD` instrument and the source's original millisecond
timestamp; `BI2X/BIUSDB`, other assets, or poll time cannot substitute.

Use a certificate- and hostname-verifying `rediss` connection and separate
Redis ACL principal `bitdx-v2-bi2x-writer` with database zero and write access
only to `v2mark:BI2X`. The ordinary Redis credentials may not use that
principal, nor can the ordinary key prefix be `v2mark`. Supplying incomplete
protected settings or an unauthorized connection leaves protected publishing off; the normal legacy feed continues. Provision and audit the
writer ACL and independent reader before enablement. Do not put test secrets
into host configuration.

The poller writes only `v2mark:BI2X` (no public channel). The frame's source is
`bitdxfeed:BI2X`, its quote is `BI2XUSD`, and the exact original upstream
timestamp and decimal price are carried into the JSON. The Redis write checks
its own clock and prior frame atomically. Duplicate or older events do not
extend the key's expiration; the maximum lifetime is four seconds from the
original tick. An expired, invalid, missing, or wrong-quote mark is not
replaced with the legacy price.

For the native reproduction, set `BITDX_PRICE_FETCHER_TEST_REDIS_BIN` to a
local Redis 7 executable and run
`go test -race ./internal/bitdxfeed -run '^TestTrustedBI2X'`. The integration
test starts a disposable Redis Unix socket and a local HTTPS server.
