package coinbase

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dex/price-fetcher/internal/price"
	"github.com/gorilla/websocket"
)

func TestCatalogIsolatesAbsentTAOAndRequiresRealFreshUSDTTrades(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	var addTAO atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/products":
			products := []catalogProduct{
				{ID: "BTC-USDT", BaseCurrency: "BTC", QuoteCurrency: "USDT", Status: "online"},
				{ID: "ETH-USDT", BaseCurrency: "ETH", QuoteCurrency: "USDT", Status: "online"},
				{ID: "TAO-USD", BaseCurrency: "TAO", QuoteCurrency: "USD", Status: "online"},
				{ID: "XRP-USDT", BaseCurrency: "XRP", QuoteCurrency: "USDT", Status: "online", TradingDisabled: true},
			}
			if addTAO.Load() {
				products = append(products, catalogProduct{ID: "TAO-USDT", BaseCurrency: "TAO", QuoteCurrency: "USDT", Status: "online"})
			}
			_ = json.NewEncoder(w).Encode(products)
		case "/ws":
			c, err := (&websocket.Upgrader{}).Upgrade(w, req, nil)
			if err != nil {
				return
			}
			defer c.Close()
			var sub struct {
				ProductIDs []string `json:"product_ids"`
			}
			if err := c.ReadJSON(&sub); err != nil {
				t.Errorf("read subscription: %v", err)
				return
			}
			want := []string{"BTC-USDT", "ETH-USDT"}
			if addTAO.Load() {
				want = append(want, "TAO-USDT")
			}
			if !reflect.DeepEqual(sub.ProductIDs, want) {
				t.Errorf("subscribed %v, want %v", sub.ProductIDs, want)
				return
			}
			frames := []map[string]any{
				msg("BTC-USD", "200", 20, now),
				msg("TAO-USD", "300", 20, now),
				msg("XRP-USDT", "3", 20, now),
				msg("BTC-USDT", "Infinity", 30, now),
				msg("BTC-USDT", "100", 40, now.Add(-30*time.Second)),
				msg("BTC-USDT", "103", 10, now),
				msg("BTC-USDT", "104", 10, now.Add(time.Millisecond)),
				msg("ETH-USDT", "100", 11, now),
			}
			if addTAO.Load() {
				frames = append(frames, msg("TAO-USDT", "301", 20, now))
			}
			for _, f := range frames {
				if c.WriteJSON(f) != nil {
					return
				}
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	c := newClient([]string{"BTC", "ETH", "TAO", "XRP"}, "USDT", slog.New(slog.NewTextHandler(io.Discard, nil)), "ws"+strings.TrimPrefix(srv.URL, "http")+"/ws", srv.URL+"/products")
	if c.productMap["TAO-USDT"] != "TAO" {
		t.Fatal("TAO-USDT mapping missing")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var got []price.IndexPrice
	record := func(p price.IndexPrice) { got = append(got, p) }
	_ = c.connectAndStream(ctx, record)
	if len(got) != 2 || got[0].Source != "coinbase:btc-usdt" ||
		got[0].QuoteAsset != "USDT" || got[0].Last != 103 || got[0].TimestampMs != now.UnixMilli() ||
		got[0].ChangePercent != 3 || got[0].QuoteVolume != 1030 || got[1].Asset != "ETH" {
		t.Fatalf("published %+v", got)
	}
	addTAO.Store(true)
	_ = c.connectAndStream(ctx, record)
	if len(got) != 3 || got[2].Source != "coinbase:tao-usdt" {
		t.Fatalf("listing refresh / reconnect dedup published %+v", got)
	}
}

func TestBlockedCatalogIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	c := newClient([]string{"BTC", "TAO"}, "USDT", slog.New(slog.NewTextHandler(io.Discard, nil)), srv.URL, srv.URL)
	_, err := c.listedProducts(context.Background())
	if err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("wrong catalog result %v", err)
	}
}

func msg(product, last string, id int64, at time.Time) map[string]any {
	return map[string]any{
		"type": "ticker", "product_id": product, "price": last, "trade_id": id, "time": at.Format(time.RFC3339Nano),
		"open_24h": "100", "high_24h": "120", "low_24h": "80", "volume_24h": "10",
	}
}
