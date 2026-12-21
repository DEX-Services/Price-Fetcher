//go:build linux || darwin

package standingmark

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func signed(t *testing.T, path string, key ed25519.PrivateKey, c Claims) {
	t.Helper()
	b, e := json.Marshal(c)
	if e != nil {
		t.Fatal(e)
	}
	sig := ed25519.Sign(key, append([]byte(Domain), b...))
	wire, e := json.Marshal(envelope{b, sig})
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(path, wire, 0600); e != nil {
		t.Fatal(e)
	}
}

func TestStandingLeaseMonotonicAndStickyNative(t *testing.T) {
	temp := t.TempDir()
	dir := filepath.Join(temp, "state")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	pub, priv, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	_, wrong, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	pins := Pins{Role: Writer, HostRef: "fixture-host", ReleaseRef: "fixture-mark-release", PolicySHA256: strings.Repeat("a", 64),
		LeasePath: filepath.Join(temp, "lease.json"), StateDir: dir, Issuer: pub, InitialGeneration: 9}
	ready := time.UnixMilli(1797867901000).UTC()
	c := Claims{Version: 1, Role: Writer, HostRef: pins.HostRef, ReleaseRef: pins.ReleaseRef, PolicySHA256: pins.PolicySHA256,
		Generation: 9, NotBeforeUnixMS: ready.Add(-time.Second).UnixMilli(), ExpiresUnixMS: ready.Add(time.Second).UnixMilli(), Status: "active"}
	s, e := Open(pins)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if other, e := Open(pins); e == nil {
		other.Close()
		t.Fatal("second process acquired the same write-state lock")
	}
	test := func(in Claims, k ed25519.PrivateKey, now time.Time, want error) {
		t.Helper()
		signed(t, pins.LeasePath, k, in)
		got, e := s.Check(now)
		if !errors.Is(e, want) || want == nil && got != in {
			t.Fatalf("gen=%d status=%s wrong result: %v", in.Generation, in.Status, e)
		}
	}
	test(c, wrong, ready, ErrUnavailable)
	wrongScope := c
	wrongScope.Role = Reader
	test(wrongScope, priv, ready, ErrUnavailable)
	jump := c
	jump.Generation++
	test(jump, priv, ready, ErrUnavailable)
	test(c, priv, ready, nil)
	test(c, priv, ready, nil)
	changed := c
	changed.ExpiresUnixMS++
	test(changed, priv, ready, ErrUnavailable)
	if e = os.Remove(pins.LeasePath); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Check(ready); !errors.Is(e, ErrUnavailable) {
		t.Fatal("disappearing approval was reused")
	}
	test(c, priv, ready.Add(time.Second), ErrUnavailable)
	s.Close()
	s, e = Open(pins)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	// Once observed expired, a backward wall clock cannot revive that generation.
	test(c, priv, ready, ErrUnavailable)
	r := c
	r.Generation++
	r.ExpiresUnixMS += 2000
	test(r, priv, ready, nil)
	r2 := r
	r2.Generation++
	r2.ExpiresUnixMS += 2000
	test(r2, priv, ready, nil)
	test(r, priv, ready, ErrUnavailable)
	revoked := r2
	revoked.Generation++
	revoked.Status = "revoked"
	// Recognize authentic revocation even after its own expiry.
	test(revoked, priv, ready.Add(time.Minute), ErrRevoked)
	s.Close()
	s, e = Open(pins)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	after := r2
	after.Generation = revoked.Generation + 1
	test(after, priv, ready, ErrRevoked)
	test(r2, priv, ready, ErrRevoked)
}

func TestStandingLeaseProtectionRefusal(t *testing.T) {
	temp := t.TempDir()
	dir := filepath.Join(temp, "state")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	pk, priv, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	p := Pins{Role: Writer, HostRef: "h", ReleaseRef: "r", PolicySHA256: strings.Repeat("a", 64), LeasePath: filepath.Join(temp, "lease.json"),
		StateDir: dir, Issuer: pk, InitialGeneration: 1}
	n := time.UnixMilli(1797867901000).UTC()
	c := Claims{Version: 1, Role: p.Role, HostRef: p.HostRef, ReleaseRef: p.ReleaseRef, PolicySHA256: p.PolicySHA256, Generation: 1,
		NotBeforeUnixMS: n.UnixMilli() - 1, ExpiresUnixMS: n.UnixMilli() + 1000, Status: "active"}
	signed(t, p.LeasePath, priv, c)
	if e = os.Chmod(p.LeasePath, 0640); e != nil {
		t.Fatal(e)
	}
	s, e := Open(p)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if _, e = s.Check(n); !errors.Is(e, ErrUnavailable) {
		t.Fatal("permissive lease accepted")
	}
	if e = os.Chmod(p.LeasePath, 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Check(n); e != nil {
		t.Fatal(e)
	}
	s.Close()
	path := filepath.Join(dir, "highwater.json")
	if e = os.Rename(path, filepath.Join(dir, "outside")); e != nil {
		t.Fatal(e)
	}
	if e = os.Symlink("outside", path); e != nil {
		t.Fatal(e)
	}
	if s, e = Open(p); e == nil {
		s.Close()
		t.Fatal("symlink watermark read")
	}
}
