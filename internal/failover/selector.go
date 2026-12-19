// Package failover chooses a fresh, same-quote crypto index per asset.
package failover

import (
	"context"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/dex/price-fetcher/internal/price"
)

const (
	// The bots discard index values older than five seconds by default. Switch
	// earlier to leave room for publication and delivery.
	MaxAge          = price.CryptoMaxAge
	publishInterval = 500 * time.Millisecond
	recoverySpan    = 2 * time.Second
	recoveryTicks   = 3
	evaluatePeriod  = 100 * time.Millisecond
	Quote           = "USDT"
)

type provider uint8

const (
	primary provider = iota
	backup
	unset
)

type assetState struct {
	ticks           [2]price.IndexPrice
	active          provider
	publishedMs     int64
	publishedAt     time.Time
	recoveryCount   int
	firstRecoveryAt time.Time
	firstRecoveryMs int64
	lastRecoveryAt  time.Time
}

type selector struct {
	assets []string
	state  map[string]*assetState
}

func newSelector(assets []string) *selector {
	s := &selector{state: make(map[string]*assetState, len(assets))}
	for _, asset := range assets {
		if _, ok := s.state[asset]; !ok {
			s.assets = append(s.assets, asset)
			s.state[asset] = &assetState{active: unset}
		}
	}
	return s
}

func quoteSource(asset string, from provider) string {
	base := strings.ToLower(asset)
	if from == primary {
		return "binance:" + base + "usdt"
	}
	return "coinbase:" + base + "-usdt"
}

func (s *selector) offer(from provider, p price.IndexPrice, now time.Time) (price.IndexPrice, bool) {
	a, ok := s.state[p.Asset]
	if !ok || p.QuoteAsset != Quote || p.Source != quoteSource(p.Asset, from) ||
		!positive(p.Last) || !finite(p.ChangePercent) || !finite(p.High24h) ||
		!finite(p.Low24h) || !finite(p.QuoteVolume) {
		return price.IndexPrice{}, false
	}
	if !price.CryptoEventPlausible(p.TimestampMs, now) {
		return price.IndexPrice{}, false
	}
	prev := a.ticks[from]
	if p.TimestampMs <= prev.TimestampMs {
		return price.IndexPrice{}, false
	}
	a.ticks[from] = p
	if from == primary && a.active == backup && p.TimestampMs <= now.UnixMilli() {
		if a.recoveryCount == 0 || now.Sub(a.lastRecoveryAt) >= MaxAge ||
			p.TimestampMs-prev.TimestampMs >= MaxAge.Milliseconds() {
			a.recoveryCount = 0
			a.firstRecoveryAt = now
			a.firstRecoveryMs = p.TimestampMs
		}
		a.recoveryCount++
		a.lastRecoveryAt = now
	}
	return a.choose(now)
}

func (a *assetState) choose(now time.Time) (price.IndexPrice, bool) {
	fresh := func(p price.IndexPrice) bool {
		age := now.UnixMilli() - p.TimestampMs
		return p.TimestampMs > 0 && age >= 0 && age < MaxAge.Milliseconds()
	}
	prim, sec := a.ticks[primary], a.ticks[backup]
	pFresh, bFresh := fresh(prim), fresh(sec)
	next := unset
	switch a.active {
	case backup:
		// Return to a healthy primary only once recovery is sustained. If the
		// backup itself goes stale, using an eligible primary is not flapping.
		recovered := a.recoveryCount >= recoveryTicks &&
			a.lastRecoveryAt.Sub(a.firstRecoveryAt) >= recoverySpan &&
			prim.TimestampMs-a.firstRecoveryMs >= recoverySpan.Milliseconds()
		if pFresh && (!bFresh || recovered) && prim.TimestampMs > a.publishedMs {
			next = primary
		} else if bFresh {
			next = backup
		}
	default:
		if pFresh {
			next = primary
		} else if bFresh {
			next = backup
		}
	}
	if next == unset || a.ticks[next].TimestampMs <= a.publishedMs {
		return price.IndexPrice{}, false
	}
	if next == a.active && now.Sub(a.publishedAt) < publishInterval {
		return price.IndexPrice{}, false
	}
	if next != a.active {
		a.recoveryCount = 0
		a.active = next
	}
	a.publishedMs = a.ticks[next].TimestampMs
	a.publishedAt = now
	return a.ticks[next], true
}

func finite(f float64) bool   { return !math.IsNaN(f) && !math.IsInf(f, 0) }
func positive(f float64) bool { return f > 0 && finite(f) }

// Feed is implemented by each venue's independent connection/reconnect loop.
type Feed interface {
	Run(context.Context, func(price.IndexPrice))
}

// Run merges the feeds in one goroutine so an older backup cannot overtake a
// primary publication even if both arrive at the same time. No cached value
// is re-dated or re-published once exhausted.
func Run(ctx context.Context, assets []string, first, second Feed, log *slog.Logger, publish func(price.IndexPrice)) {
	type update struct {
		from provider
		tick price.IndexPrice
	}
	updates := make(chan update, 32)
	primaryDone, backupDone := make(chan struct{}), make(chan struct{})
	runFeed := func(which provider, feed Feed, done chan struct{}) {
		defer close(done)
		feed.Run(ctx, func(p price.IndexPrice) {
			select {
			case updates <- update{which, p}:
			case <-ctx.Done():
			}
		})
	}
	go runFeed(primary, first, primaryDone)
	go runFeed(backup, second, backupDone)
	defer func() {
		<-primaryDone
		<-backupDone
	}()

	s := newSelector(assets)
	sources := make(map[string]string, len(assets))
	emit := func(p price.IndexPrice) {
		if ctx.Err() != nil {
			return
		}
		if prior := sources[p.Asset]; prior != p.Source {
			log.Info("crypto index source selected", "asset", p.Asset, "previous", prior, "source", p.Source, "quote", p.QuoteAsset)
			sources[p.Asset] = p.Source
		}
		publish(p)
	}

	timer := time.NewTicker(evaluatePeriod)
	defer timer.Stop()
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case u := <-updates:
			if p, ok := s.offer(u.from, u.tick, time.Now()); ok {
				emit(p)
			}
		case <-timer.C:
			for _, asset := range s.assets {
				if p, ok := s.state[asset].choose(time.Now()); ok {
					emit(p)
				}
			}
		}
	}
}
