package failover

import (
	"context"
	"io"
	"log/slog"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/dex/price-fetcher/internal/price"
)

var start = time.Unix(1_790_000_000, 0)

func sample(asset string, venue provider, event time.Time, last float64) price.IndexPrice {
	return price.IndexPrice{
		Asset: asset, Source: quoteSource(asset, venue), QuoteAsset: Quote,
		Last: last, TimestampMs: event.UnixMilli(),
	}
}

func expect(t *testing.T, p price.IndexPrice, ok bool, want price.IndexPrice) {
	t.Helper()
	if want == (price.IndexPrice{}) {
		if ok {
			t.Fatalf("unexpected publication: %+v", p)
		}
	} else if !ok || p != want {
		t.Fatalf("publication %+v, %v; want %+v", p, ok, want)
	}
}

func offer(t *testing.T, s *selector, from provider, p price.IndexPrice, now time.Time, want price.IndexPrice) {
	t.Helper()
	got, ok := s.offer(from, p, now)
	expect(t, got, ok, want)
}

func flush(t *testing.T, s *selector, asset string, now time.Time, want price.IndexPrice) {
	t.Helper()
	got, ok := s.state[asset].choose(now)
	expect(t, got, ok, want)
}

func TestIndependentPriorityFailoverAndNoStaleRefresh(t *testing.T) {
	s := newSelector([]string{"BTC", "ETH", "TAO"})
	btc1 := sample("BTC", primary, start, 100)
	eth1 := sample("ETH", primary, start, 20)
	tao1 := sample("TAO", primary, start, 10)
	for _, p := range []price.IndexPrice{btc1, eth1, tao1} {
		offer(t, s, primary, p, start, p)
	}
	at := start.Add(3 * time.Second)
	btc2 := sample("BTC", backup, at, 101)
	eth2 := sample("ETH", primary, at, 21)
	offer(t, s, backup, btc2, at, price.IndexPrice{})
	offer(t, s, primary, eth2, at, eth2)
	flush(t, s, "BTC", start.Add(MaxAge), btc2)
	flush(t, s, "ETH", start.Add(MaxAge), price.IndexPrice{})
	flush(t, s, "TAO", start.Add(MaxAge), price.IndexPrice{})
	flush(t, s, "BTC", at.Add(MaxAge), price.IndexPrice{})
	offer(t, s, backup, btc2, at.Add(MaxAge), price.IndexPrice{})
	if got := s.state["BTC"].publishedMs; got != btc2.TimestampMs {
		t.Fatalf("old price timestamp was changed: %d", got)
	}
}

func TestSustainedFailbackAfterBurstAndRecoveryGap(t *testing.T) {
	s := newSelector([]string{"BTC"})
	b0 := sample("BTC", backup, start, 101)
	offer(t, s, backup, b0, start, b0)
	// Three fresh events arriving in a burst do not imply sustained recovery.
	now := start.Add(2 * time.Second)
	for i := 0; i <= 2; i++ {
		offer(t, s, primary, sample("BTC", primary, start.Add(time.Duration(i)*time.Second), 100), now, price.IndexPrice{})
	}
	flush(t, s, "BTC", now, price.IndexPrice{})
	for i := 3; i <= 4; i++ {
		now = start.Add(time.Duration(i) * time.Second)
		b := sample("BTC", backup, now.Add(-time.Millisecond), 101)
		offer(t, s, backup, b, now, b)
		p := sample("BTC", primary, now, 102)
		if i == 4 {
			offer(t, s, primary, p, now, p)
		} else {
			offer(t, s, primary, p, now, price.IndexPrice{})
		}
	}
	now = start.Add(8 * time.Second)
	b8 := sample("BTC", backup, now, 103)
	offer(t, s, backup, b8, now, b8)
	p8 := sample("BTC", primary, now.Add(time.Millisecond), 105)
	offer(t, s, primary, p8, now.Add(time.Millisecond), price.IndexPrice{})
	if n := s.state["BTC"].recoveryCount; n != 1 {
		t.Fatalf("recovery after gap counted prior observations: %d", n)
	}
}

func TestEmergencyReturnWhenBackupStales(t *testing.T) {
	s := newSelector([]string{"BTC"})
	b := sample("BTC", backup, start, 100)
	offer(t, s, backup, b, start, b)
	p := sample("BTC", primary, start.Add(3*time.Second), 101)
	offer(t, s, primary, p, start.Add(3*time.Second), price.IndexPrice{})
	flush(t, s, "BTC", start.Add(MaxAge), p)
}

func TestRejectInvalidQuotePriceSourceAndEvent(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*price.IndexPrice)
	}{
		{"wrong symbol", func(p *price.IndexPrice) { p.Asset = "TAO" }},
		{"wrong quote", func(p *price.IndexPrice) { p.QuoteAsset = "USD" }},
		{"mislabelled pair", func(p *price.IndexPrice) { p.Source = "binance:btcusd" }},
		{"wrong provider", func(p *price.IndexPrice) { p.Source = "coinbase:btc-usdt" }},
		{"negative", func(p *price.IndexPrice) { p.Last = -1 }},
		{"zero", func(p *price.IndexPrice) { p.Last = 0 }},
		{"nonfinite", func(p *price.IndexPrice) { p.Last = math.NaN() }},
		{"nonfinite stats", func(p *price.IndexPrice) { p.QuoteVolume = math.Inf(1) }},
		{"missing timestamp", func(p *price.IndexPrice) { p.TimestampMs = 0 }},
		{"expired", func(p *price.IndexPrice) { p.TimestampMs = start.Add(-MaxAge).UnixMilli() }},
		{"far future", func(p *price.IndexPrice) { p.TimestampMs = start.Add(2 * time.Second).UnixMilli() }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			s := newSelector([]string{"BTC"})
			p := sample("BTC", primary, start, 100)
			test.mutate(&p)
			offer(t, s, primary, p, start, price.IndexPrice{})
			good := sample("BTC", primary, start, 101)
			offer(t, s, primary, good, start, good)
		})
	}
}

func TestDoesNotRegressOrRepublishAndCoalescesBursts(t *testing.T) {
	s := newSelector([]string{"BTC"})
	first := sample("BTC", primary, start, 100)
	offer(t, s, primary, first, start, first)
	offer(t, s, primary, first, start.Add(time.Millisecond), price.IndexPrice{})
	older := sample("BTC", primary, start.Add(-time.Millisecond), 99)
	offer(t, s, primary, older, start.Add(time.Millisecond), price.IndexPrice{})
	for i := 1; i < 4; i++ {
		now := start.Add(time.Duration(i) * time.Millisecond)
		offer(t, s, primary, sample("BTC", primary, now, float64(100+i)), now, price.IndexPrice{})
	}
	flush(t, s, "BTC", start.Add(publishInterval), sample("BTC", primary, start.Add(3*time.Millisecond), 103))
	flush(t, s, "BTC", start.Add(time.Second), price.IndexPrice{})
}

func TestSmallClockSkewNeverPublishesFuturePrice(t *testing.T) {
	s := newSelector([]string{"BTC"})
	p := sample("BTC", primary, start.Add(time.Millisecond), 100)
	offer(t, s, primary, p, start, price.IndexPrice{})
	flush(t, s, "BTC", start.Add(time.Millisecond), p)
}

type channelFeed <-chan price.IndexPrice

func (f channelFeed) Run(ctx context.Context, publish func(price.IndexPrice)) {
	for {
		select {
		case <-ctx.Done():
			return
		case p := <-f:
			publish(p)
		}
	}
}

func TestRunHandlesBothFeedsAndStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first, second := make(chan price.IndexPrice, 1), make(chan price.IndexPrice, 1)
	publications := make(chan price.IndexPrice, 8)
	done := make(chan struct{})
	var guard sync.Mutex
	go func() {
		defer close(done)
		Run(ctx, []string{"BTC", "ETH"}, channelFeed(first), channelFeed(second),
			slog.New(slog.NewTextHandler(io.Discard, nil)), func(p price.IndexPrice) {
				if !guard.TryLock() {
					t.Error("concurrent publisher")
					return
				}
				defer guard.Unlock()
				publications <- p
			})
	}()
	btc := sample("BTC", primary, time.Now(), 100)
	eth := sample("ETH", backup, time.Now(), 20)
	first <- btc
	second <- eth
	wants := map[string]price.IndexPrice{"BTC": btc, "ETH": eth}
	for len(wants) > 0 {
		select {
		case got := <-publications:
			expect(t, got, true, wants[got.Asset])
			delete(wants, got.Asset)
		case <-time.After(time.Second):
			t.Fatalf("missing publications: %+v", wants)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("runner did not stop")
	}
}
