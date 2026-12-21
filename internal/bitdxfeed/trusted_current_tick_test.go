package bitdxfeed

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Exact public upstream eight-field observation. No credentials, data host
// values, or durable market records. A deterministic fixture time lets the
// test prove the original timestamp rather than manufacturing poll time.
const confirmedBI2XTick = `{"close":"2.65856","high":"2.66172","low":"2.65387","open":"2.65944","rate":"2.65856","symbol":"BI2X/BI2XUSD","timestamp":"1797853781000","volume":"0.34"}`
const confirmedBI2XTickMillis = int64(1797853781000)

func TestTrustedBI2XConfirmedUpstreamContract(t *testing.T) {
	when := time.UnixMilli(confirmedBI2XTickMillis + 731)
	got, err := decodeTrustedTick([]byte(confirmedBI2XTick), when)
	if err != nil || got.TimestampMs != confirmedBI2XTickMillis || got.Last.String() != "2.65856" ||
		got.Source != "bitdxfeed:BI2X" || got.QuoteAsset != "BI2XUSD" {
		t.Fatalf("verified upstream contract incompatible: %+v %v", got, err)
	}
	frame, err := got.WireJSON(when)
	var o struct {
		Asset, Source string
		Quote         string `json:"quote_asset"`
		Last          json.Number
		Time          int64 `json:"timestamp_ms"`
	}
	if err != nil || json.Unmarshal(frame, &o) != nil || o.Asset != "BI2X" || o.Source != got.Source || o.Quote != got.QuoteAsset ||
		o.Last.String() != "2.65856" || o.Time != confirmedBI2XTickMillis {
		t.Fatal("did not preserve exact protected reader envelope", err)
	}
	for _, changed := range []string{
		strings.Replace(confirmedBI2XTick, "BI2X/BI2XUSD", "BI2X/BIUSDB", 1),
		strings.Replace(confirmedBI2XTick, "BI2X/BI2XUSD", "BI2X/USDT", 1),
		strings.Replace(confirmedBI2XTick, `"timestamp":"1797853781000",`, "", 1),
		strings.Replace(confirmedBI2XTick, `"1797853781000"`, `1797853781000`, 1),
	} {
		if _, err = decodeTrustedTick([]byte(changed), when); err == nil {
			t.Fatal("wrong or missing original source accepted")
		}
	}
	for _, clock := range []time.Time{time.UnixMilli(confirmedBI2XTickMillis - 1), time.UnixMilli(confirmedBI2XTickMillis + 4000)} {
		if _, err = decodeTrustedTick([]byte(confirmedBI2XTick), clock); err == nil {
			t.Fatal("future or stale original record accepted")
		}
	}
}

func protectedRedisNativeCert(t *testing.T) ([]byte, []byte, []byte, string) {
	t.Helper()
	pub, priv, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(911), Subject: pkix.Name{CommonName: "isolated held mark fixture"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	der, e := x509.CreateCertificate(rand.Reader, ca, ca, pub, priv)
	if e != nil {
		t.Fatal(e)
	}
	signedCA, e := x509.ParseCertificate(der)
	if e != nil {
		t.Fatal(e)
	}
	cp, ck, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(912), Subject: pkix.Name{CommonName: "127.0.0.1"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	leaf, e := x509.CreateCertificate(rand.Reader, cert, signedCA, cp, priv)
	if e != nil {
		t.Fatal(e)
	}
	parsed, e := x509.ParseCertificate(leaf)
	if e != nil {
		t.Fatal(e)
	}
	rawKey, e := x509.MarshalPKCS8PrivateKey(ck)
	if e != nil {
		t.Fatal(e)
	}
	digest := sha256.Sum256(parsed.RawSubjectPublicKeyInfo)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: rawKey}), hex.EncodeToString(digest[:])
}

func TestTrustedBI2XProtectedConfiguration(t *testing.T) {
	ca, _, _, pin := protectedRedisNativeCert(t)
	good := "rediss://" + TrustedRedisWriterUser + ":fixture-password@127.0.0.1:6379/0"
	legacy := "redis://127.0.0.1:6379/0"
	o, e := trustedRedisOptions(good, legacy, ca, pin)
	if e != nil || o.TLSConfig == nil || o.TLSConfig.MinVersion != tls.VersionTLS13 || o.TLSConfig.InsecureSkipVerify || o.PoolSize != 1 {
		t.Fatal("protected default not exact", e)
	}
	for _, bad := range []string{"", legacy, strings.Replace(good, "rediss://", "redis://", 1),
		strings.Replace(good, TrustedRedisWriterUser, "default", 1), strings.Replace(good, ":fixture-password", "", 1),
		strings.Replace(good, "/0", "/1", 1), good + "?protocol=3", good + "#alias"} {
		if _, e = trustedRedisOptions(bad, legacy, ca, pin); e == nil {
			t.Fatal("unsafe writer DSN accepted")
		}
	}
	if _, e = trustedRedisOptions(good, good, ca, pin); e == nil {
		t.Fatal("legacy and protected principal overlap accepted")
	}
	if _, e = trustedRedisOptions(good, legacy, nil, pin); e == nil {
		t.Fatal("missing approved CA accepted")
	}
	if _, e = trustedRedisOptions(good, legacy, ca, strings.Repeat("0", 64)); e == nil {
		t.Fatal("empty Redis server identity accepted")
	}
}

func TestTrustedBI2XProtectedNativePublisher(t *testing.T) {
	bin := os.Getenv("BITDX_PRICE_FETCHER_TEST_REDIS_BIN")
	if bin == "" {
		t.Skip("native TLS Redis fixture not supplied")
	}
	if !filepath.IsAbs(bin) || filepath.Base(bin) != "redis-server" {
		t.Fatal("unexpected Redis fixture executable")
	}
	dir, e := os.MkdirTemp("/tmp", "bitdx-bi2x-protected-")
	if e != nil {
		t.Fatal(e)
	}
	defer os.RemoveAll(dir)
	ca, cert, key, pin := protectedRedisNativeCert(t)
	write := func(name string, b []byte) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if os.WriteFile(p, b, 0600) != nil {
			t.Fatal("could not write local fixture")
		}
		return p
	}
	c, k, root := write("redis.crt", cert), write("redis.key", key), write("root.pem", ca)
	secret := func() string {
		var x [32]byte
		if _, e := rand.Read(x[:]); e != nil {
			t.Fatal(e)
		}
		return hex.EncodeToString(x[:])
	}
	pw, rpw := secret(), secret()
	const reader = "v2stage-reader"
	users := fmt.Sprintf("user default off\nuser %s on >%s ~v2mark:BI2X +hello +time +eval +get +set +ping\nuser %s on >%s ~v2mark:BI2X +hello +getrange +ping\n",
		TrustedRedisWriterUser, pw, reader, rpw)
	acl := write("users.acl", []byte(users))
	socket, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	addr := socket.Addr().String()
	_, port, _ := net.SplitHostPort(addr)
	socket.Close()
	cfg := fmt.Sprintf("port 0\ntls-port %s\nbind 127.0.0.1\nprotected-mode yes\nmaxmemory 32mb\nsave \"\"\nappendonly no\ndir %s\ntls-cert-file %s\ntls-key-file %s\ntls-ca-cert-file %s\ntls-auth-clients no\naclfile %s\nlogfile %s\n", port, dir, c, k, root, acl, filepath.Join(dir, "redis.log"))
	ctx, stop := context.WithTimeout(context.Background(), 18*time.Second)
	defer stop()
	p := exec.CommandContext(ctx, bin, write("redis.conf", []byte(cfg)))
	if e = p.Start(); e != nil {
		t.Fatal("native held Redis start", e)
	}
	defer func() { _ = p.Process.Kill(); _ = p.Wait() }()
	legacy := "redis://127.0.0.1:1/0"
	uri := "rediss://" + url.UserPassword(TrustedRedisWriterUser, pw).String() + "@" + addr + "/0"
	w, e := NewTrustedRedisWriter(uri, legacy, ca, pin)
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close()
	deadline := time.Now().Add(4 * time.Second)
	for {
		if e = w.client.Ping(ctx).Err(); e == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("native fixture not reachable with exact CA/cert pin/ACL", e)
		}
		time.Sleep(25 * time.Millisecond)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca)
	r := redis.NewClient(&redis.Options{Addr: addr, Protocol: 2, DisableIndentity: true, Username: reader, Password: rpw,
		TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, ServerName: "127.0.0.1", RootCAs: roots}})
	defer r.Close()
	var payload atomic.Value
	payload.Store(confirmedBI2XTick)
	httpSrc := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tick" {
			http.NotFound(w, r)
			return
		}
		_, _ = fmt.Fprint(w, payload.Load().(string))
	}))
	defer httpSrc.Close()
	client, e := NewTrustedClient(httpSrc.URL + "/tick")
	if e != nil {
		t.Fatal(e)
	}
	client.httpc.Transport = httpSrc.Client().Transport
	rebased := func(ms int64) string {
		return strings.Replace(confirmedBI2XTick, strconv.FormatInt(confirmedBI2XTickMillis, 10), strconv.FormatInt(ms, 10), 1)
	}
	now := time.Now().UnixMilli() - 32
	payload.Store(strings.Replace(rebased(now), "BI2X/BI2XUSD", "BI2X/BIUSDB", 1))
	if _, e = client.Fetch(ctx); e == nil {
		t.Fatal("legacy quote accepted")
	}
	if empty, e := r.GetRange(ctx, TrustedRedisKey, 0, 4096).Result(); e != nil || empty != "" {
		t.Fatal("rejected tick created a protected mark", e)
	}
	payload.Store(rebased(now))
	tick, e := client.Fetch(ctx)
	if e != nil || tick.TimestampMs != now || w.Publish(ctx, tick) != nil {
		t.Fatal("actual scoped producer did not preserve first event", e)
	}
	observed, e := r.GetRange(ctx, TrustedRedisKey, 0, 4096).Result()
	if e != nil || !strings.Contains(observed, `"timestamp_ms":`+strconv.FormatInt(now, 10)) || !strings.Contains(observed, `"last":2.65856`) {
		t.Fatal("independent read did not get the exact source price/time", e)
	}
	bad, e := NewTrustedRedisWriter(uri, legacy, ca, strings.Repeat("a", 64))
	if e != nil {
		t.Fatal(e)
	}
	defer bad.Close()
	if e = bad.Publish(ctx, tick); e == nil {
		t.Fatal("wrong TLS server-key binding accepted")
	}
	if e = w.client.Set(ctx, "price:BI2X", "not-authorized", 0).Err(); e == nil {
		t.Fatal("protected publisher could mutate legacy key")
	}
	if e = r.Set(ctx, TrustedRedisKey, "not-authorized", 0).Err(); e == nil {
		t.Fatal("reader could mutate protected mark")
	}
	if _, e = r.GetRange(ctx, "price:BI2X", 0, 4096).Result(); e == nil {
		t.Fatal("protected reader could read legacy book")
	}
	if matcher := os.Getenv("BITDX_PRICE_FETCHER_MATCHER_NATIVE_PROBE"); matcher != "" {
		if !filepath.IsAbs(matcher) || filepath.Base(matcher) != "engine.test" {
			t.Fatal("invalid isolated matcher test path")
		}
		raw, _ := json.Marshal(struct {
			Addr, Pin, User, Password string
			CA                        []byte
			Time                      int64
			Price                     string
		}{addr, pin, reader, rpw, ca, now, "2.65856"})
		marker := write("native-price-reader-fixture.json", raw)
		child := exec.CommandContext(ctx, matcher, "-test.v", "-test.run", "^TestNativeExactPriceFetcherBI2XHandoff$")
		child.Env = []string{"BITDX_NATIVE_PRICE_READER_FIXTURE=" + marker, "GOMAXPROCS=2", "PATH=/usr/bin:/bin"}
		if out, e := child.CombinedOutput(); e != nil || !strings.Contains(string(out), "exact Price Fetcher original mark verified by actual matcher reader") {
			t.Fatal("actual matcher handoff not verified", e, string(out))
		} else {
			t.Logf("%s", out)
		}
	}
	t.Log("actual dedicated BI2X HTTPS→TLS Redis protected publication preserved original quote, decimal, and timestamp; legacy routes untouched")
}
