// Package price defines the shared on-the-wire price representation written to
// Redis by the fetcher and read by every other service (backend, engine, bots,
// frontend API).
//
// This is the single source of truth for the INDEX price of an asset — the
// external pricing reference for consumers such as market-maker bots. It is
// not the matching engine's order-book last-trade price or mark price.
package price

import "time"

const (
	CryptoMaxAge        = 4 * time.Second
	cryptoMaxFutureSkew = time.Second
)

// CryptoEventPlausible rejects stale, malformed, or implausibly future-dated
// venue events before they enter the monotonically ordered stream.
func CryptoEventPlausible(timestampMs int64, now time.Time) bool {
	return timestampMs > 0 &&
		timestampMs > now.Add(-CryptoMaxAge).UnixMilli() &&
		timestampMs <= now.Add(cryptoMaxFutureSkew).UnixMilli()
}

// IndexPrice is the JSON payload stored at "<prefix>:<ASSET>" and published on
// channel "<prefix>.<ASSET>".
type IndexPrice struct {
	// Asset is the base symbol, e.g. "BTC".
	Asset string `json:"asset"`

	// Source is the upstream feed, e.g. "binance:BTCUSDT".
	Source string `json:"source"`

	// QuoteAsset records the actual upstream quote currency for crypto indexes.
	QuoteAsset string `json:"quote_asset,omitempty"`

	// Last is the latest traded price from the source.
	Last float64 `json:"last"`

	// ChangePercent is the source's 24h price change percentage.
	ChangePercent float64 `json:"change_percent"`

	// High24h / Low24h are the source's rolling 24h extremes.
	High24h float64 `json:"high_24h"`
	Low24h  float64 `json:"low_24h"`

	// QuoteVolume is the source's 24h quote-asset volume.
	QuoteVolume float64 `json:"quote_volume"`

	// TimestampMs is the venue's event time for crypto, or the fetch time for
	// polling sources, in Unix milliseconds. Consumers
	// MUST treat the price as stale (and refuse to liquidate on it) if this is
	// older than their freshness threshold.
	TimestampMs int64 `json:"timestamp_ms"`
}
