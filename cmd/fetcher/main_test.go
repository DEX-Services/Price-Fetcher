package main

import (
	"reflect"
	"testing"
	"time"

	"github.com/dex/price-fetcher/internal/config"
	"github.com/dex/price-fetcher/internal/price"
)

func TestIndependentAssetsCannotBeTakenOverByCryptoFeeds(t *testing.T) {
	cfg := config.Config{
		Assets:         []string{"BTC", "TAO", "BI2X", "OTHER", "EURUSD", "BTC"},
		BitDxFeedAsset: "other", Instruments: []string{"EURUSD"},
	}
	if got := externalAssets(cfg); !reflect.DeepEqual(got, []string{"BTC", "TAO"}) {
		t.Fatalf("external keys = %v", got)
	}
}

func TestHealthDoesNotMakeAnOldVenueEventLookNew(t *testing.T) {
	h := newHealthTracker()
	stamp := time.Now().Add(-45 * time.Second).UnixMilli()
	h.mark(price.IndexPrice{Asset: "BTC", Last: 1, QuoteAsset: "USDT", Source: "binance:btcusdt", TimestampMs: stamp})
	assets, healthy := h.snapshot()
	if healthy || assets["BTC"].AgeMs < 44000 || assets["BTC"].Quote != "USDT" || assets["BTC"].Source != "binance:btcusdt" {
		t.Fatalf("old venue event appeared fresh: %+v, healthy=%v", assets, healthy)
	}
	h.mark(price.IndexPrice{Asset: "BI2X", Last: 2, Source: "bitdx:bi2x"})
	assets, healthy = h.snapshot()
	if !healthy || assets["BI2X"].AgeMs > 1000 || assets["BI2X"].Quote != "" {
		t.Fatalf("BI2X health no longer behaves independently: %+v, healthy=%v", assets, healthy)
	}
}
