//go:build darwin || linux

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPublisherDefaultOffAndProtectsConfig(t *testing.T) {
	var msg bytes.Buffer
	if rc := run(nil, io.Discard, &msg); rc != 2 || msg.Len() == 0 {
		t.Fatalf("standalone publisher did not default off: %d", rc)
	}
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	root, e := filepath.EvalSymlinks(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(root, "protected")
	if e = os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	p := filepath.Join(dir, "publisher.json")
	data := config{Version: 1, Mode: mode, HostRef: "isolated-host", ReleaseRef: "isolated-candidate",
		NotBeforeUTC: now.Add(-time.Minute).Format(time.RFC3339Nano), ExpiresUTC: now.Add(time.Minute).Format(time.RFC3339Nano),
		SourceURL: "https://127.0.0.1:4444/tick", RedisURI: "rediss://example.invalid:6380/0", SourceCAPEM: []byte("fixture"), RedisSPKI: "fixture", RedisCAPEM: []byte("fixture")}
	b, e := json.Marshal(data)
	if e != nil {
		t.Fatal(e)
	}
	put := func(payload []byte) string {
		t.Helper()
		if err := os.WriteFile(p, payload, 0600); err != nil {
			t.Fatal(err)
		}
		h := sha256.Sum256(payload)
		return hex.EncodeToString(h[:])
	}
	pin := put(b)
	if got, end, err := readConfig(p, pin, now); err != nil || got.Mode != mode || !end.Equal(now.Add(time.Minute)) {
		t.Fatal("private unexpired fixture config was not accepted", err)
	}
	if _, _, err := readConfig(p, pin, now.Add(2*time.Minute)); err == nil {
		t.Fatal("expired authorization accepted")
	}
	if _, _, err := readConfig(p, "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", now); err == nil {
		t.Fatal("altered pin accepted")
	}
	if err := os.Chmod(p, 0640); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readConfig(p, pin, now); err == nil {
		t.Fatal("non-private configuration accepted")
	}
	if err := os.Chmod(p, 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "other.json")
	if e = os.Symlink(p, link); e != nil {
		t.Fatal(e)
	}
	if _, _, err := readConfig(link, pin, now); err == nil {
		t.Fatal("linked configuration accepted")
	}
	if e = os.Link(p, filepath.Join(dir, "hard.json")); e != nil {
		t.Fatal(e)
	}
	if _, _, err := readConfig(p, pin, now); err == nil {
		t.Fatal("hard-linked configuration accepted")
	}
	if e = os.Remove(filepath.Join(dir, "hard.json")); e != nil {
		t.Fatal(e)
	}
	for _, extra := range [][]byte{[]byte(",\"mode\":\"other\"}"), []byte(",\"legacyRedisUri\":\"redis://example.invalid\"}")} {
		raw := append(append([]byte(nil), b[:len(b)-1]...), extra...)
		if _, _, err := readConfig(p, put(raw), now); err == nil {
			t.Fatal("unknown or duplicate field admitted")
		}
	}
}
