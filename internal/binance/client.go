// Package binance streams live ticker data from Binance over a single combined
// WebSocket connection and emits normalized price.IndexPrice values.
//
// Aggregate trades supply the actual trade timestamp used for freshness; the
// rolling ticker supplies display stats only. Both share one connection.
package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dex/price-fetcher/internal/price"
	"github.com/gorilla/websocket"
)

const (
	// wsBase is the Binance spot combined-stream endpoint.
	wsBase = "wss://stream.binance.com:443/stream"

	// writeWait / pongWait / pingPeriod keep the connection healthy. Binance
	// sends ping control frames; the default handler responds, and we also
	// send our own pings to detect a dead peer quickly.
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 30 * time.Second

	// reconnectMin / reconnectMax bound the exponential backoff between retries.
	reconnectMin = 1 * time.Second
	reconnectMax = 30 * time.Second
)

// streamMessage is the envelope Binance wraps each event in on a combined
// stream: {"stream":"btcusdt@ticker","data":{...}}.
type streamMessage struct {
	Stream string          `json:"stream"`
	Data   json.RawMessage `json:"data"`
}

// tickerEvent is the subset of Binance's 24hr ticker payload we care about.
//
// The payload contains BOTH lowercase and uppercase single-letter keys that
// collide case-insensitively — e.g. "c" (last price, string) and "C" (stat
// close time, number). Go's encoding/json matches fields case-insensitively
// and, when both keys are present, may bind the WRONG one (we observed "c"
// receiving the "C" timestamp). To avoid that ambiguity we decode into a
// map[string]json.RawMessage and pull exact keys ourselves.
type tickerEvent struct {
	Symbol      string
	EventMs     int64
	PriceChange json.Number
	High        json.Number
	Low         json.Number
	QuoteVolume json.Number
}

// parseTicker extracts the fields we need from a raw ticker payload using
// exact (case-sensitive) key lookups.
func parseTicker(data json.RawMessage) (tickerEvent, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return tickerEvent{}, err
	}
	var ev tickerEvent
	_ = json.Unmarshal(raw["s"], &ev.Symbol)
	var err error
	ev.EventMs, err = numFrom(raw["E"]).Int64()
	if err != nil {
		return tickerEvent{}, fmt.Errorf("invalid event time: %w", err)
	}
	ev.PriceChange = numFrom(raw["P"])
	ev.High = numFrom(raw["h"])
	ev.Low = numFrom(raw["l"])
	ev.QuoteVolume = numFrom(raw["q"])
	return ev, nil
}

// numFrom converts a raw JSON value (string "1.23" or number 1.23) into a
// json.Number, tolerating either encoding.
func numFrom(r json.RawMessage) json.Number {
	if len(r) == 0 {
		return ""
	}
	// String-encoded: strip the surrounding quotes.
	if r[0] == '"' {
		var s string
		if err := json.Unmarshal(r, &s); err == nil {
			return json.Number(s)
		}
		return ""
	}
	return json.Number(r)
}

// Client streams ticker updates for a set of assets.
type Client struct {
	quote        string
	streamMap    map[string]string // "BTCUSDT" -> "BTC"
	lastTradeIDs map[string]int64  // owned by the Run goroutine, across reconnects
	stats        map[string]tickerEvent
	wsBase       string
	log          *slog.Logger
}

// New builds a Client for the given base assets and quote asset.
func New(assets []string, quote string, log *slog.Logger) *Client {
	return newClient(assets, quote, log, wsBase)
}

func newClient(assets []string, quote string, log *slog.Logger, endpoint string) *Client {
	quote = strings.ToUpper(quote)
	streamMap := make(map[string]string, len(assets))
	for _, a := range assets {
		a = strings.ToUpper(a)
		streamMap[a+quote] = a
	}
	return &Client{quote: quote, streamMap: streamMap, lastTradeIDs: make(map[string]int64), stats: make(map[string]tickerEvent), wsBase: endpoint, log: log}
}

// Run connects and streams until ctx is cancelled, reconnecting with backoff on
// any error. Each normalized update is delivered to onPrice. onPrice must be
// safe to call from this goroutine and should not block for long.
func (c *Client) Run(ctx context.Context, onPrice func(price.IndexPrice)) {
	backoff := reconnectMin
	for {
		if ctx.Err() != nil {
			return
		}
		started := time.Now()
		err := c.connectAndStream(ctx, onPrice)
		if time.Since(started) >= reconnectMax {
			backoff = reconnectMin
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			c.log.Warn("binance stream ended, reconnecting", "err", err, "backoff", backoff)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		// Exponential backoff, capped.
		backoff *= 2
		if backoff > reconnectMax {
			backoff = reconnectMax
		}
	}
}

// connectAndStream runs a single connection lifecycle. It returns when the
// connection drops or ctx is cancelled.
func (c *Client) connectAndStream(ctx context.Context, onPrice func(price.IndexPrice)) error {
	url := c.streamURL()
	c.log.Info("connecting to binance", "streams", len(c.streamMap))

	dialer := websocket.Dialer{HandshakeTimeout: 15 * time.Second}
	conn, _, err := dialer.DialContext(ctx, url, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()
	conn.SetReadLimit(1 << 20)
	conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	// Ping loop in a child goroutine; cancelled when this function returns.
	pingCtx, cancelPing := context.WithCancel(ctx)
	defer cancelPing()
	go c.pingLoop(pingCtx, conn)

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		conn.SetReadDeadline(time.Now().Add(pongWait))

		var msg streamMessage
		if err := json.Unmarshal(raw, &msg); err != nil {
			c.log.Debug("skip unparsable frame", "err", err)
			continue
		}
		now := time.Now()
		switch {
		case strings.HasSuffix(msg.Stream, "@ticker"):
			ev, err := parseTicker(msg.Data)
			if err == nil && msg.Stream == strings.ToLower(ev.Symbol)+"@ticker" &&
				c.streamMap[ev.Symbol] != "" && price.CryptoEventPlausible(ev.EventMs, now) &&
				ev.EventMs > c.stats[ev.Symbol].EventMs {
				c.stats[ev.Symbol] = ev
			}
		case strings.HasSuffix(msg.Stream, "@aggTrade"):
			var ev tradeEvent
			if err := json.Unmarshal(msg.Data, &ev); err != nil ||
				ev.Type != "aggTrade" || msg.Stream != strings.ToLower(ev.Symbol)+"@aggTrade" {
				continue
			}
			asset, ok := c.streamMap[ev.Symbol]
			if !ok {
				continue
			}
			p, ok := c.normalize(asset, ev, now)
			if !ok {
				continue
			}
			if previous, exists := c.lastTradeIDs[ev.Symbol]; exists && *ev.ID <= previous {
				continue
			}
			c.lastTradeIDs[ev.Symbol] = *ev.ID
			onPrice(p)
		}
	}
}

// pingLoop sends periodic WebSocket pings so a dead peer is detected via the
// read deadline even when Binance is quiet.
func (c *Client) pingLoop(ctx context.Context, conn *websocket.Conn) {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeWait)); err != nil {
				return
			}
		}
	}
}

type tradeEvent struct {
	Type    string `json:"e"`
	EventMs int64  `json:"E"` // distinguish case from the event type
	Symbol  string `json:"s"`
	Last    string `json:"p"`
	ID      *int64 `json:"a"`
	TimeMs  int64  `json:"T"`
}

func (c *Client) normalize(asset string, ev tradeEvent, now time.Time) (price.IndexPrice, bool) {
	last, err := strconv.ParseFloat(ev.Last, 64)
	if err != nil || last <= 0 || math.IsNaN(last) || math.IsInf(last, 0) ||
		ev.ID == nil || *ev.ID < 0 || !price.CryptoEventPlausible(ev.TimeMs, now) {
		return price.IndexPrice{}, false
	}
	p := price.IndexPrice{
		Asset: asset, Source: "binance:" + strings.ToLower(ev.Symbol), QuoteAsset: c.quote,
		Last: last, TimestampMs: ev.TimeMs,
	}
	stats := c.stats[ev.Symbol]
	if price.CryptoEventPlausible(stats.EventMs, now) {
		p.ChangePercent = parseFloatOr(stats.PriceChange, 0)
		p.High24h = parseFloatOr(stats.High, 0)
		p.Low24h = parseFloatOr(stats.Low, 0)
		p.QuoteVolume = parseFloatOr(stats.QuoteVolume, 0)
	}
	return p, true
}

// streamURL builds the combined-stream URL, e.g.
// wss://.../stream?streams=btcusdt@aggTrade/btcusdt@ticker
func (c *Client) streamURL() string {
	parts := make([]string, 0, len(c.streamMap)*2)
	for sym := range c.streamMap {
		parts = append(parts, strings.ToLower(sym)+"@aggTrade", strings.ToLower(sym)+"@ticker")
	}
	sort.Strings(parts)
	return c.wsBase + "?streams=" + strings.Join(parts, "/")
}

func parseFloatOr(n json.Number, def float64) float64 {
	if f, err := strconv.ParseFloat(n.String(), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
		return f
	}
	return def
}
