package failover

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dex/price-fetcher/internal/price"
	"github.com/dex/price-fetcher/internal/store"
	"github.com/redis/go-redis/v9"
)

// TestRealRedisSelectedCryptoIndex uses only an explicitly supplied, private
// throwaway Unix-socket instance, never service environment or live Redis.
func TestRealRedisSelectedCryptoIndex(t *testing.T) {
	socket := os.Getenv("BITDX_TEST_SELECTOR_REDIS_SOCKET")
	if socket == "" {
		t.Skip("private disposable selector Redis instance not supplied")
	}
	root, err := filepath.EvalSymlinks(filepath.Dir(socket))
	if err != nil || (filepath.Dir(root) != "/private/tmp" && filepath.Dir(root) != "/tmp") ||
		!strings.HasPrefix(filepath.Base(root), "bitdx-redis-selector-") || filepath.Base(socket) != "redis.sock" {
		t.Fatal("must supply the exact test socket")
	}
	d, err := os.Lstat(root)
	if err != nil || !d.IsDir() || d.Mode().Perm() != 0700 {
		t.Fatal("fixture parent must be a private directory")
	}
	f, err := os.Lstat(filepath.Join(root, "redis.sock"))
	if err != nil || f.Mode()&os.ModeSocket == 0 || f.Mode().Perm()&0077 != 0 {
		t.Fatal("fixture socket must be private")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rdb := redis.NewClient(&redis.Options{Network: "unix", Addr: socket})
	defer rdb.Close()
	if exists, e := rdb.Exists(ctx, "price:BTC").Result(); e != nil || exists != 0 {
		t.Fatalf("fixture is not empty: %d %v", exists, e)
	}
	uri := (&url.URL{Scheme: "unix", Path: socket}).String()
	st, err := store.New(ctx, uri, "price", 30*time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	sub := rdb.Subscribe(ctx, "price.BTC")
	defer sub.Close()
	if _, err = sub.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	s := newSelector([]string{"BTC"})
	base := time.Now().UTC().Truncate(time.Millisecond)
	a := sample("BTC", primary, base, 100)
	b := sample("BTC", backup, base.Add(3*time.Second), 101)
	write := func(p price.IndexPrice, ok bool, want price.IndexPrice) {
		t.Helper()
		expect(t, p, ok, want)
		if !ok {
			return
		}
		if e := st.Publish(ctx, p); e != nil {
			t.Fatal(e)
		}
		raw, e := rdb.Get(ctx, "price:BTC").Result()
		if e != nil {
			t.Fatal(e)
		}
		var fromRedis price.IndexPrice
		if e := json.Unmarshal([]byte(raw), &fromRedis); e != nil || fromRedis != want {
			t.Fatalf("Redis snapshot decoded to %+v (%v)", fromRedis, e)
		}
		m, e := sub.ReceiveMessage(ctx)
		if e != nil || m.Payload != raw {
			t.Fatalf("Pub/Sub and snapshot differ: %v", e)
		}
	}
	p, ok := s.offer(primary, a, base)
	write(p, ok, a)
	p, ok = s.offer(backup, b, bTime(b))
	write(p, ok, price.IndexPrice{})
	p, ok = s.state["BTC"].choose(base.Add(MaxAge))
	write(p, ok, b)
	p, ok = s.state["BTC"].choose(bTime(b).Add(MaxAge))
	write(p, ok, price.IndexPrice{})
	raw, err := rdb.Get(ctx, "price:BTC").Result()
	if err != nil {
		t.Fatal(err)
	}
	var final price.IndexPrice
	if e := json.Unmarshal([]byte(raw), &final); e != nil || final.TimestampMs != b.TimestampMs {
		t.Fatalf("old Redis key freshness must not be artificially extended: %+v (%v)", final, e)
	}
}

func bTime(p price.IndexPrice) time.Time { return time.UnixMilli(p.TimestampMs) }
