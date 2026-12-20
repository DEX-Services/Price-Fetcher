// Package bitdxfeed polls the dedicated BI2X index.
package bitdxfeed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	TrustedRedisKey      = "v2mark:BI2X"
	TrustedBI2XMaxAge    = 4 * time.Second
	trustedInstrument    = "BI2X/BI2XUSD"
	trustedSource        = "bitdxfeed:BI2X"
	trustedAsset         = "BI2X"
	trustedQuote         = "BI2XUSD"
	trustedFrameMaxBytes = 4096
)

var (
	errTrustedBI2XQuote = errors.New("invalid, mismatched, or expired BI2X/BI2XUSD tick")
	exactMarkPrice      = regexp.MustCompile("^(0|[1-9][0-9]{0,10})(\\.[0-9]{1,8})?$")
	eventMilliseconds   = regexp.MustCompile("^[1-9][0-9]{12}$")
)

type TrustedTick struct {
	Asset       string
	Source      string
	QuoteAsset  string
	Last        json.Number
	TimestampMs int64
}

func (t TrustedTick) WireJSON(now time.Time) ([]byte, error) {
	if t.Asset != trustedAsset || t.QuoteAsset != trustedQuote || t.Source != trustedSource ||
		!validEventMs(t.TimestampMs, now) || !validMarkPrice(t.Last.String()) {
		return nil, errTrustedBI2XQuote
	}
	// Keep the established exact nine-field price envelope. Ancillary statistics
	// are intentionally absent upstream as validated 24h statistics and emitted
	// as zero; only last and the original timestamp drive risk.
	frame := map[string]any{
		"asset": t.Asset, "source": t.Source, "quote_asset": t.QuoteAsset,
		"last": t.Last, "change_percent": 0, "high_24h": 0, "low_24h": 0,
		"quote_volume": 0, "timestamp_ms": t.TimestampMs,
	}
	return json.Marshal(frame)
}

func validMarkPrice(s string) bool {
	if !exactMarkPrice.MatchString(s) {
		return false
	}
	whole, fraction, _ := strings.Cut(s, ".")
	scaled := strings.TrimLeft(whole+fraction+strings.Repeat("0", 8-len(fraction)), "0")
	n, err := strconv.ParseInt(scaled, 10, 64)
	return err == nil && n > 0
}

func validEventMs(ms int64, now time.Time) bool {
	event := time.UnixMilli(ms)
	return ms > 0 && !event.After(now) && event.Add(TrustedBI2XMaxAge).After(now)
}

type TrustedClient struct {
	endpoint string
	httpc    *http.Client
}

func NewTrustedClient(endpoint string) (*TrustedClient, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, errors.New("BI2X trusted index requires a separate approved HTTPS endpoint")
	}
	return &TrustedClient{endpoint: parsed.String(), httpc: &http.Client{
		Timeout:       1200 * time.Millisecond,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
		Transport:     http.DefaultTransport,
	}}, nil
}

func (c *TrustedClient) Fetch(ctx context.Context) (TrustedTick, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint, nil)
	if err != nil {
		return TrustedTick{}, errTrustedBI2XQuote
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpc.Do(req)
	if err != nil {
		return TrustedTick{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return TrustedTick{}, fmt.Errorf("%w: HTTP %d", errTrustedBI2XQuote, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, trustedFrameMaxBytes+1))
	if err != nil || len(body) > trustedFrameMaxBytes {
		return TrustedTick{}, errTrustedBI2XQuote
	}
	return decodeTrustedTick(body, time.Now())
}

func (c *TrustedClient) Run(ctx context.Context, poll time.Duration, publish func(context.Context, TrustedTick) error, log *slog.Logger) {
	if poll <= 0 || poll >= TrustedBI2XMaxAge {
		poll = time.Second
	}
	pollOnce := func() {
		tick, err := c.Fetch(ctx)
		if err == nil {
			err = publish(ctx, tick)
		}
		// Avoid logging an upstream response or configured URL as an error.
		if ctx.Err() == nil && err != nil {
			log.Warn("BI2X trusted index not published")
		}
	}
	pollOnce()
	t := time.NewTicker(poll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			pollOnce()
		}
	}
}

func decodeTrustedTick(body []byte, now time.Time) (TrustedTick, error) {
	// Reject duplicate JSON properties and refuse legacy/cross-quote symbols.
	d := json.NewDecoder(bytes.NewReader(body))
	start, err := d.Token()
	if err != nil || start != json.Delim('{') {
		return TrustedTick{}, errTrustedBI2XQuote
	}
	fields := map[string]string{}
	for d.More() {
		name, err := d.Token()
		k, ok := name.(string)
		if err != nil || !ok {
			return TrustedTick{}, errTrustedBI2XQuote
		}
		switch k {
		case "symbol", "rate", "high", "low", "open", "close", "volume", "timestamp":
		default:
			return TrustedTick{}, errTrustedBI2XQuote
		}
		if _, exists := fields[k]; exists {
			return TrustedTick{}, errTrustedBI2XQuote
		}
		token, err := d.Token()
		value, ok := token.(string)
		if err != nil || !ok {
			return TrustedTick{}, errTrustedBI2XQuote
		}
		fields[k] = value
	}
	end, err := d.Token()
	if err != nil || end != json.Delim('}') || d.Decode(new(any)) != io.EOF ||
		len(fields) != 8 || fields["symbol"] != trustedInstrument || !validMarkPrice(fields["rate"]) ||
		!eventMilliseconds.MatchString(fields["timestamp"]) {
		return TrustedTick{}, errTrustedBI2XQuote
	}
	ts, err := strconv.ParseInt(fields["timestamp"], 10, 64)
	if err != nil || !validEventMs(ts, now) {
		return TrustedTick{}, errTrustedBI2XQuote
	}
	return TrustedTick{Asset: trustedAsset, Source: trustedSource, QuoteAsset: trustedQuote,
		Last: json.Number(fields["rate"]), TimestampMs: ts}, nil
}
