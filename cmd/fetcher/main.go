// Command price-fetcher streams live index prices and publishes them to
// Redis, giving every other service (backend, matching engine, bots,
// frontend API) a single shared source of truth for the INDEX price.
//
// One Redis contract for independent feeds:
//   - Crypto (BTC, ETH, …) uses Binance Spot USDT tickers, with Coinbase
//     Exchange USDT tickers as per-asset backup.
//   - Non-crypto instruments (FX majors, GOLD/SILVER, CrudeOIL, US stocks)
//     are polled from the Live-Rates.com REST API. Currently DISABLED
//     (empty DefaultInstruments) — crypto-only launch, see config.go.
//   - BI2X polls its own dedicated single-symbol feed (internal/bitdxfeed).
//
// The bots quote around this external index. It does not directly set
// the matching engine's own order-book last price or mark price.
//
// Usage:
//
//	price-fetcher            # reads config from environment / .env
//
// Required env:  REDIS_SERVICE_URI
// Optional env:  ASSETS (crypto), PRICE_QUOTE, PRICE_KEY_PREFIX,
//
//	PRICE_STALE_TTL, PRICE_HEALTH_ADDR,
//	LIVERATES_API_KEY, LIVERATES_INSTRUMENTS, LIVERATES_BASE_URL,
//	LIVERATES_POLL_INTERVAL,
//	BITDX_FEED_ENABLED, BITDX_FEED_ASSET, BITDX_FEED_URL,
//	BITDX_FEED_POLL_INTERVAL
package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/dex/price-fetcher/internal/binance"
	"github.com/dex/price-fetcher/internal/bitdxfeed"
	"github.com/dex/price-fetcher/internal/coinbase"
	"github.com/dex/price-fetcher/internal/config"
	"github.com/dex/price-fetcher/internal/failover"
	"github.com/dex/price-fetcher/internal/liverates"
	"github.com/dex/price-fetcher/internal/price"
	"github.com/dex/price-fetcher/internal/store"
	"github.com/joho/godotenv"
)

// With neither setting, this path is not constructed or contacted. Never
// substitute the ordinary Redis URI for a missing protected destination.
func trustedBI2XConfig(source, redisURI, caFile, serverSPKI, legacyRedisURI string) (*bitdxfeed.TrustedClient, *bitdxfeed.TrustedRedisWriter, error) {
	if source == "" && redisURI == "" && caFile == "" && serverSPKI == "" {
		return nil, nil, nil
	}
	trusted, err := bitdxfeed.NewTrustedClient(source)
	if err != nil {
		return nil, nil, err
	}
	ca, err := os.Open(caFile)
	if err != nil {
		return nil, nil, errors.New("approved BI2X Redis CA unavailable")
	}
	defer ca.Close()
	st, err := ca.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() < 1 || st.Size() > 64<<10 {
		return nil, nil, errors.New("approved BI2X Redis CA unavailable")
	}
	caPEM, err := io.ReadAll(io.LimitReader(ca, (64<<10)+1))
	if err != nil {
		return nil, nil, errors.New("approved BI2X Redis CA unavailable")
	}
	writer, err := bitdxfeed.NewTrustedRedisWriter(redisURI, legacyRedisURI, caPEM, serverSPKI)
	if err != nil {
		return nil, nil, err
	}
	return trusted, writer, nil
}

func main() {
	// Load .env if present (matches backend/engine convention). Ignore error:
	// in production env vars are set directly.
	_ = godotenv.Load()

	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)

	cfg := config.Load()
	if cfg.KeyPrefix == "v2mark" {
		log.Error("reserved prefix v2mark cannot be used by legacy price feed")
		os.Exit(1)
	}
	trustedBI2XSource := strings.TrimSpace(os.Getenv("BITDX_V2_BI2X_SOURCE_URL"))
	trustedBI2XRedis := strings.TrimSpace(os.Getenv("BITDX_V2_BI2X_REDIS_URI"))
	trustedBI2XCA := strings.TrimSpace(os.Getenv("BITDX_V2_BI2X_REDIS_CA_FILE"))
	trustedBI2XServerPin := strings.TrimSpace(os.Getenv("BITDX_V2_BI2X_REDIS_SPKI_SHA256"))
	trusted, trustedWriter, trustedErr := trustedBI2XConfig(trustedBI2XSource, trustedBI2XRedis, trustedBI2XCA, trustedBI2XServerPin, cfg.RedisURI)
	if trustedErr != nil {
		// Opt-in failure stops only the V2 path. Never carry legacy prices
		// into it or interrupt standard bot/index publication.
		log.Error("protected BI2X index disabled by invalid configuration", "error", trustedErr)
	}
	if trustedWriter != nil {
		defer trustedWriter.Close()
	}
	if !strings.EqualFold(cfg.Quote, failover.Quote) {
		log.Error("crypto index supports USDT pairs only", "configured_quote", cfg.Quote)
		os.Exit(1)
	}
	cfg.Assets = externalAssets(cfg)
	log.Info("price-fetcher starting",
		"crypto_assets", cfg.Assets,
		"instruments", cfg.Instruments,
		"bitdx_feed_enabled", cfg.BitDxFeedEnabled,
		"bitdx_feed_asset", cfg.BitDxFeedAsset,
		"quote", cfg.Quote,
		"key_prefix", cfg.KeyPrefix,
		"health_addr", cfg.HealthAddr,
	)

	// Fail fast rather than silently serving half the catalog: consumers key
	// liquidation logic off these prices, so a missing feed must be loud.
	if len(cfg.Instruments) > 0 && cfg.LiveRatesAPIKey == "" {
		log.Error("LIVERATES_API_KEY is required: non-crypto instruments are tracked via Live-Rates.com",
			"instruments", cfg.Instruments)
		os.Exit(1)
	}

	// Root context cancelled on SIGINT/SIGTERM for graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Connect with bounded retries: fresh instances and platform restarts can
	// hit transient DNS/TLS hiccups against the managed Redis host (seen as
	// "lookup ...: i/o timeout" on Render), and a single failed ping must not
	// kill the deploy. Gives up after ~95s of consecutive failures.
	var (
		st  *store.Store
		err error
	)
	connectBackoff := time.Second
	for attempt := 1; ; attempt++ {
		st, err = store.New(ctx, cfg.RedisURI, cfg.KeyPrefix, cfg.StaleTTL, log)
		if err == nil {
			break
		}
		if ctx.Err() != nil || attempt >= 12 {
			log.Error("failed to connect to redis", "err", err, "attempts", attempt)
			os.Exit(1)
		}
		log.Warn("redis connect failed, retrying",
			"err", err, "attempt", attempt, "backoff", connectBackoff)
		select {
		case <-ctx.Done():
			os.Exit(1)
		case <-time.After(connectBackoff):
		}
		connectBackoff *= 2
		if connectBackoff > 10*time.Second {
			connectBackoff = 10 * time.Second
		}
	}
	defer st.Close()

	// health tracks the last time we successfully published each asset, exposed
	// via /healthz so orchestration can tell a live feed from a stalled one.
	health := newHealthTracker()
	go serveHealth(cfg, health, log)

	// onPrice is called for every normalized tick from EITHER feed. Publishing
	// to Redis is fast (single pipeline), so we do it inline; failures are
	// logged, not fatal. Both feeds funnel through here, so Redis keys,
	// channels, and health tracking treat every asset identically.
	onPrice := func(p price.IndexPrice) {
		if err := st.Publish(ctx, p); err != nil {
			if ctx.Err() != nil {
				return // shutting down: in-flight publishes are expected to fail
			}
			log.Warn("failed to publish price", "asset", p.Asset, "err", err)
			return
		}
		health.mark(p)
	}

	// Non-crypto instruments poll Live-Rates.com in their own goroutine; the
	// loop stops when ctx is cancelled on shutdown.
	if len(cfg.Instruments) > 0 {
		lrClient := liverates.New(
			cfg.Instruments, cfg.LiveRatesAPIKey, cfg.LiveRatesBaseURL,
			cfg.LiveRatesPoll, log,
		)
		go lrClient.Run(ctx, onPrice)
	}

	// BI2X polls its own dedicated single-symbol feed (internal/bitdxfeed),
	// same shape as the Live-Rates goroutine above: its own poll loop, same
	// onPrice funnel, so Redis keys/channels/health tracking treat it
	// identically to every other asset. See BitDxFeedEnabled's doc comment
	// for the disable-without-a-code-change escape hatch.
	if cfg.BitDxFeedEnabled {
		bdClient := bitdxfeed.New(cfg.BitDxFeedAsset, cfg.BitDxFeedURL, cfg.BitDxFeedPoll, log)
		go bdClient.Run(ctx, onPrice)
	}

	// The trusted Futures V2 index is an explicit, default-off source.
	// Never substitute the legacy BI2X quote or change bot channels.
	if trusted != nil && trustedWriter != nil {
		go trusted.Run(ctx, time.Second, trustedWriter.Publish, log)
	}

	// Both venues stay connected. Only the fresh selected USDT feed may
	// publish for each crypto asset. BI2X and Live-Rates use their own paths.
	if len(cfg.Assets) == 0 {
		<-ctx.Done()
	} else {
		failover.Run(ctx, cfg.Assets,
			binance.New(cfg.Assets, failover.Quote, log),
			coinbase.New(cfg.Assets, failover.Quote, log), log, onPrice)
	}

	log.Info("price-fetcher shutting down")
}

// Protect the independent BI2X and non-crypto keys even if an operator
// accidentally adds one to the list of external crypto assets.
func externalAssets(cfg config.Config) []string {
	seen := map[string]bool{"BI2X": true, strings.ToUpper(cfg.BitDxFeedAsset): true}
	for _, inst := range cfg.Instruments {
		seen[strings.ToUpper(inst)] = true
	}
	assets := make([]string, 0, len(cfg.Assets))
	for _, asset := range cfg.Assets {
		if !seen[asset] {
			assets = append(assets, asset)
			seen[asset] = true
		}
	}
	return assets
}

// healthTracker records the last publish time and price per asset.
type healthTracker struct {
	mu      sync.RWMutex
	updated map[string]assetStatus
}

type assetStatus struct {
	Last      float64 `json:"last"`
	UpdatedAt string  `json:"updated_at"`
	AgeMs     int64   `json:"age_ms"`
	Source    string  `json:"source,omitempty"`
	Quote     string  `json:"quote_asset,omitempty"`
}

func newHealthTracker() *healthTracker {
	return &healthTracker{updated: make(map[string]assetStatus)}
}

func (h *healthTracker) mark(p price.IndexPrice) {
	h.mu.Lock()
	defer h.mu.Unlock()
	updatedAt := time.Now().UTC()
	if p.QuoteAsset == failover.Quote {
		updatedAt = time.UnixMilli(p.TimestampMs).UTC()
	}
	h.updated[p.Asset] = assetStatus{
		Last: p.Last, UpdatedAt: updatedAt.Format(time.RFC3339Nano), Source: p.Source, Quote: p.QuoteAsset,
	}
}

// snapshot returns a copy of current statuses with freshly computed ages.
func (h *healthTracker) snapshot() (map[string]assetStatus, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make(map[string]assetStatus, len(h.updated))
	anyFresh := false
	for asset, s := range h.updated {
		if t, err := time.Parse(time.RFC3339Nano, s.UpdatedAt); err == nil {
			s.AgeMs = time.Since(t).Milliseconds()
			if s.AgeMs < 30_000 {
				anyFresh = true
			}
		}
		out[asset] = s
	}
	return out, anyFresh
}

// serveHealth exposes /healthz. It returns 200 once at least one asset has a
// fresh (<30s) price, else 503 — so a stalled feed is visibly unhealthy.
func serveHealth(cfg config.Config, h *healthTracker, log *slog.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		statuses, anyFresh := h.snapshot()
		w.Header().Set("Content-Type", "application/json")
		if !anyFresh {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":     anyFresh,
			"assets": statuses,
		})
	})
	srv := &http.Server{Addr: cfg.HealthAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Info("health endpoint listening", "addr", cfg.HealthAddr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Warn("health server stopped", "err", err)
	}
}
