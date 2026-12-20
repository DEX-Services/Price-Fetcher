package bitdxfeed

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestTrustedBI2XNativeRedis(t *testing.T) {
	bin := os.Getenv("BITDX_PRICE_FETCHER_TEST_REDIS_BIN")
	if bin == "" {
		t.Skip("native Redis executable not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("/tmp", "bi2xr-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "r.sock")
	p := exec.CommandContext(ctx, bin, "--port", "0", "--unixsocket", socket,
		"--unixsocketperm", "700", "--save", "", "--appendonly", "no", "--dir", dir)
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Process.Kill(); _ = p.Wait() }()
	client := redis.NewClient(&redis.Options{Network: "unix", Addr: socket})
	defer client.Close()
	for err := client.Ping(ctx).Err(); err != nil; err = client.Ping(ctx).Err() {
		if ctx.Err() != nil {
			t.Fatalf("isolated Redis not ready: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	var upstream atomic.Value
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, upstream.Load().(string))
	}))
	defer server.Close()
	c, err := NewTrustedClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	c.httpc.Transport = server.Client().Transport
	w := &TrustedRedisWriter{client}
	first := time.Now().UnixMilli() - 350
	upstream.Store(sampleTick("BI2X/BIUSDB", "3.2", first))
	if _, err := c.Fetch(ctx); err == nil {
		t.Fatal("wrong settlement quote admitted")
	}
	if n := client.Exists(ctx, TrustedRedisKey).Val(); n != 0 {
		t.Fatal("rejected frame wrote mark")
	}

	upstream.Store(sampleTick(trustedInstrument, "3.20000001", first))
	tick, err := c.Fetch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Publish(ctx, tick); err != nil {
		t.Fatal(err)
	}
	assert := func(ms int64, last string) {
		t.Helper()
		raw, err := client.Get(ctx, TrustedRedisKey).Result()
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal([]byte(raw), &fields); err != nil {
			t.Fatal(err)
		}
		deadline := client.Do(ctx, "PEXPIRETIME", TrustedRedisKey).Val()
		if string(fields["last"]) != last || string(fields["timestamp_ms"]) != fmt.Sprint(ms) ||
			deadline != ms+TrustedBI2XMaxAge.Milliseconds() {
			t.Fatalf("incorrect frame %s or deadline %v", raw, deadline)
		}
	}
	assert(first, "3.20000001")
	tick.Last = "3.90000000"
	if err := w.Publish(ctx, tick); err != nil {
		t.Fatal(err)
	}
	tick.TimestampMs--
	if err := w.Publish(ctx, tick); err != nil {
		t.Fatal(err)
	}
	assert(first, "3.20000001")
	next := time.Now().UnixMilli()
	tick.TimestampMs, tick.Last = next, "3.30000001"
	if err := w.Publish(ctx, tick); err != nil {
		t.Fatal(err)
	}
	assert(next, "3.30000001")
	// Competing writers must end on the highest original sequence,
	// regardless of order of arrival.
	time.Sleep(35 * time.Millisecond)
	base := time.Now().UnixMilli() - 17
	var wg sync.WaitGroup
	for i := int64(0); i < 16; i++ {
		wg.Add(1)
		go func(seq int64) {
			defer wg.Done()
			candidate := tick
			candidate.TimestampMs, candidate.Last = seq, "3.40000001"
			if err := w.Publish(ctx, candidate); err != nil {
				t.Errorf("concurrent trusted publish: %v", err)
			}
		}(base + i)
	}
	wg.Wait()
	assert(base+15, "3.40000001")

	// Exercise the same continuous poll loop that the fetcher binary starts.
	original := time.Now().UnixMilli()
	upstream.Store(sampleTick(trustedInstrument, "3.50000001", original))
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	pollComplete := make(chan error, 1)
	go c.Run(runCtx, time.Second, func(ctx context.Context, quote TrustedTick) error {
		err := w.Publish(ctx, quote)
		pollComplete <- err
		stop()
		return err
	}, slog.Default())
	select {
	case err := <-pollComplete:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("poller did not publish")
	}
	assert(original, "3.50000001")

	if n := client.Exists(ctx, "price:BI2X").Val(); n != 0 {
		t.Fatal("legacy price key modified")
	}
}
