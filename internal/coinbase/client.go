// Package coinbase streams spot tickers from Coinbase Exchange's public feed.
package coinbase

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dex/price-fetcher/internal/price"
	"github.com/gorilla/websocket"
)

const (
	wsURL       = "wss://ws-feed.exchange.coinbase.com"
	productsURL = "https://api.exchange.coinbase.com/products"

	writeWait    = 10 * time.Second
	pongWait     = 60 * time.Second
	pingPeriod   = 30 * time.Second
	reconnectMin = time.Second
	reconnectMax = 30 * time.Second
)

type tickerMessage struct {
	Type      string `json:"type"`
	ProductID string `json:"product_id"`
	Price     string `json:"price"`
	Time      string `json:"time"`
	TradeID   *int64 `json:"trade_id"`
	Open24h   string `json:"open_24h"`
	High24h   string `json:"high_24h"`
	Low24h    string `json:"low_24h"`
	Volume24h string `json:"volume_24h"`
	Message   string `json:"message"`
}

type catalogProduct struct {
	ID              string `json:"id"`
	BaseCurrency    string `json:"base_currency"`
	QuoteCurrency   string `json:"quote_currency"`
	Status          string `json:"status"`
	TradingDisabled bool   `json:"trading_disabled"`
	CancelOnly      bool   `json:"cancel_only"`
	AuctionMode     bool   `json:"auction_mode"`
	PostOnly        bool   `json:"post_only"`
}

// Client keeps the requested mappings separate from the products the venue
// has actually listed, so an unsupported product can't poison the subscription.
type Client struct {
	quote       string
	productMap  map[string]string
	lastTradeID map[string]int64
	websocket   string
	catalog     string
	http        *http.Client
	log         *slog.Logger
}

func New(assets []string, quote string, log *slog.Logger) *Client {
	return newClient(assets, quote, log, wsURL, productsURL)
}

func newClient(assets []string, quote string, log *slog.Logger, endpoint, catalog string) *Client {
	quote = strings.ToUpper(quote)
	productMap := make(map[string]string, len(assets))
	for _, asset := range assets {
		base := strings.ToUpper(asset)
		productMap[base+"-"+quote] = base
	}
	return &Client{
		quote: quote, productMap: productMap, lastTradeID: make(map[string]int64), websocket: endpoint, catalog: catalog,
		http: &http.Client{Timeout: 6 * time.Second}, log: log,
	}
}

// listedProducts is called at each reconnect. It fails closed if the catalog
// cannot be read; it doesn't invent a USD substitute or accept an error frame
// as a price. Coinbase maintenance may return 200 but disable trading.
func (c *Client) listedProducts(ctx context.Context) (map[string]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.catalog, nil)
	if err != nil {
		return nil, err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("product catalog HTTP %d", res.StatusCode)
	}
	var products []catalogProduct
	if err := json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&products); err != nil {
		return nil, fmt.Errorf("product catalog: %w", err)
	}
	listed := make(map[string]string, len(c.productMap))
	for _, p := range products {
		base, wanted := c.productMap[p.ID]
		if wanted && p.BaseCurrency == base && p.QuoteCurrency == c.quote &&
			p.Status == "online" && !p.TradingDisabled && !p.CancelOnly && !p.AuctionMode && !p.PostOnly {
			listed[p.ID] = base
		}
	}
	return listed, nil
}

// Run reconnects with bounded backoff. A silent or unavailable backup does
// not interfere with the primary feed's connection or publication.
func (c *Client) Run(ctx context.Context, onPrice func(price.IndexPrice)) {
	backoff := reconnectMin
	for ctx.Err() == nil {
		started := time.Now()
		err := c.connectAndStream(ctx, onPrice)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) >= reconnectMax {
			backoff = reconnectMin
		}
		if err != nil {
			c.log.Warn("coinbase stream ended, reconnecting", "err", err, "backoff", backoff)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, reconnectMax)
	}
}

func (c *Client) connectAndStream(ctx context.Context, onPrice func(price.IndexPrice)) error {
	listed, err := c.listedProducts(ctx)
	if err != nil {
		return err
	}
	var productIDs, unavailable []string
	for id := range c.productMap {
		if _, ok := listed[id]; ok {
			productIDs = append(productIDs, id)
		} else {
			unavailable = append(unavailable, id)
		}
	}
	sort.Strings(productIDs)
	sort.Strings(unavailable)
	if len(productIDs) == 0 {
		return fmt.Errorf("no tradeable Coinbase %s products available for %v", c.quote, unavailable)
	}
	c.log.Info("connecting to coinbase", "products", productIDs, "backup_unavailable", unavailable)
	dialer := websocket.Dialer{HandshakeTimeout: 15 * time.Second}
	conn, _, err := dialer.DialContext(ctx, c.websocket, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()
	conn.SetReadLimit(1 << 20)
	_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
	if err := conn.WriteJSON(map[string]any{
		"type": "subscribe", "product_ids": productIDs, "channels": []string{"ticker"},
	}); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	pingCtx, cancelPing := context.WithCancel(ctx)
	defer cancelPing()
	go pingLoop(pingCtx, conn)
	for ctx.Err() == nil {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		conn.SetReadDeadline(time.Now().Add(pongWait))
		var msg tickerMessage
		if err := json.Unmarshal(raw, &msg); err != nil {
			continue
		}
		if msg.Type == "error" {
			return fmt.Errorf("coinbase subscription: %s", msg.Message)
		}
		base, ok := listed[msg.ProductID]
		if msg.Type != "ticker" || !ok {
			continue
		}
		p, ok := c.normalize(base, msg)
		if !ok {
			continue
		}
		if previous, exists := c.lastTradeID[msg.ProductID]; exists && *msg.TradeID <= previous {
			continue
		}
		c.lastTradeID[msg.ProductID] = *msg.TradeID
		onPrice(p)
	}
	return ctx.Err()
}

func pingLoop(ctx context.Context, conn *websocket.Conn) {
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

func (c *Client) normalize(asset string, msg tickerMessage) (price.IndexPrice, bool) {
	last := parseFloat(msg.Price)
	eventTime, err := time.Parse(time.RFC3339Nano, msg.Time)
	if last <= 0 || err != nil || !price.CryptoEventPlausible(eventTime.UnixMilli(), time.Now()) || msg.TradeID == nil || *msg.TradeID < 0 {
		return price.IndexPrice{}, false
	}
	open := parseFloat(msg.Open24h)
	change := 0.0
	if open > 0 {
		change = (last - open) / open * 100
	}
	return price.IndexPrice{
		Asset: asset, Source: "coinbase:" + strings.ToLower(msg.ProductID), QuoteAsset: c.quote,
		Last: last, High24h: parseFloat(msg.High24h), Low24h: parseFloat(msg.Low24h),
		ChangePercent: finiteOrZero(change), QuoteVolume: finiteOrZero(parseFloat(msg.Volume24h) * last),
		TimestampMs: eventTime.UnixMilli(),
	}, true
}

func parseFloat(s string) float64 {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0
	}
	return finiteOrZero(f)
}

func finiteOrZero(f float64) float64 {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0
	}
	return f
}
