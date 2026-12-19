package binance

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dex/price-fetcher/internal/price"
	"github.com/gorilla/websocket"
)

func TestAggregateTradeTimeAndRollingStatsAreSeparate(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		streams := req.URL.Query().Get("streams")
		if streams != "btcusdt@aggTrade/btcusdt@ticker/taousdt@aggTrade/taousdt@ticker" {
			t.Errorf("unexpected streams: %s", streams)
		}
		c, err := (&websocket.Upgrader{}).Upgrade(w, req, nil)
		if err != nil {
			return
		}
		defer c.Close()
		ticker := fmt.Sprintf(`{"stream":"btcusdt@ticker","data":{"s":"BTCUSDT","E":%d,"C":%d,"c":"9000","P":"-2","h":"110","l":"90","q":"3333"}}`, now.UnixMilli(), now.UnixMilli())
		frames := []string{
			ticker, // Cannot independently publish an index.
			tradeFrame("btcusdt", "ETHUSDT", "101", 50, now.UnixMilli()),                       // Wrong pair for stream
			tradeFrame("btcusdt", "BTCUSDT", "NaN", 60, now.UnixMilli()),                       // Bad number
			tradeFrame("btcusdt", "BTCUSDT", "101", 70, now.Add(-10*time.Second).UnixMilli()),  // Old trade, fresh connection
			tradeFrame("btcusdt", "BTCUSDT", "102.3", 12, now.UnixMilli()),                     // Valid
			tradeFrame("btcusdt", "BTCUSDT", "103", 12, now.Add(time.Millisecond).UnixMilli()), // Duplicate ID
			tradeFrame("btcusdt", "BTCUSDT", "104", 11, now.Add(time.Millisecond).UnixMilli()), // Older ID
			tradeFrame("taousdt", "TAOUSDT", "200", 4, now.UnixMilli()),                        // Independent symbol
		}
		for _, f := range frames {
			if c.WriteMessage(websocket.TextMessage, []byte(f)) != nil {
				return
			}
		}
	}))
	defer server.Close()
	client := newClient([]string{"BTC", "TAO"}, "USDT", slog.New(slog.NewTextHandler(io.Discard, nil)), "ws"+strings.TrimPrefix(server.URL, "http")+"/stream")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var got []price.IndexPrice
	_ = client.connectAndStream(ctx, func(p price.IndexPrice) { got = append(got, p) })
	if len(got) != 2 {
		t.Fatalf("ticks = %+v", got)
	}
	p := got[0]
	if p.Source != "binance:btcusdt" || p.QuoteAsset != "USDT" || p.Last != 102.3 || p.TimestampMs != now.UnixMilli() ||
		p.ChangePercent != -2 || p.High24h != 110 || p.Low24h != 90 || p.QuoteVolume != 3333 {
		t.Fatalf("wrong normalized BTC tick %+v", p)
	}
	if got[1].Source != "binance:taousdt" || got[1].Last != 200 {
		t.Fatalf("wrong TAO tick %+v", got[1])
	}
	_ = client.connectAndStream(ctx, func(p price.IndexPrice) { t.Errorf("reconnect replay published %+v", p) })
}

func tradeFrame(streamBase, symbol, last string, id, ms int64) string {
	return fmt.Sprintf(`{"stream":%q,"data":{"e":"aggTrade","E":%d,"s":%q,"a":%d,"p":%q,"T":%d}}`,
		streamBase+"@aggTrade", ms+2, symbol, id, last, ms)
}
