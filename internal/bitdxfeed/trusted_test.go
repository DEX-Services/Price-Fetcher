package bitdxfeed

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func sampleTick(symbol, rate string, ms int64) string {
	return fmt.Sprintf("{\"symbol\":%q,\"rate\":%q,\"high\":\"3.5\",\"low\":\"3.1\",\"open\":\"3.2\",\"close\":\"3.2\",\"volume\":\"0.05\",\"timestamp\":\"%d\"}", symbol, rate, ms)
}

func TestTrustedBI2XExactWire(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	payload := sampleTick(trustedInstrument, "3.12345678", now.UnixMilli()-20)
	tick, err := decodeTrustedTick([]byte(payload), now)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := tick.WireJSON(now)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(wire, &fields); err != nil {
		t.Fatal(err)
	}
	if len(fields) != 9 || string(fields["last"]) != "3.12345678" ||
		string(fields["timestamp_ms"]) != fmt.Sprint(now.UnixMilli()-20) ||
		string(fields["source"]) != "\"bitdxfeed:BI2X\"" || string(fields["quote_asset"]) != "\"BI2XUSD\"" ||
		string(fields["asset"]) != "\"BI2X\"" {
		t.Fatalf("wrong exact matcher envelope %s", wire)
	}
	bad := map[string]string{
		"checked-in legacy source": sampleTick("BI2X/BIUSDB", "3.2", now.UnixMilli()),
		"USDT quoted source":       sampleTick("BI2X/USDT", "3.2", now.UnixMilli()),
		"stale":                    sampleTick(trustedInstrument, "3.2", now.UnixMilli()-4000),
		"future":                   sampleTick(trustedInstrument, "3.2", now.UnixMilli()+1),
		"dust":                     sampleTick(trustedInstrument, "0.000000001", now.UnixMilli()),
		"fixedpoint overflow":      sampleTick(trustedInstrument, "92233720368.54775808", now.UnixMilli()),
		"zero":                     sampleTick(trustedInstrument, "0.00000000", now.UnixMilli()),
		"negative":                 sampleTick(trustedInstrument, "-1", now.UnixMilli()),
		"nonfinite":                sampleTick(trustedInstrument, "NaN", now.UnixMilli()),
		"duplicate":                strings.Replace(payload, "\"rate\":", "\"rate\":\"3.12\",\"rate\":", 1),
		"trailing JSON":            payload + "{}",
		"broken timestamp":         strings.Replace(payload, "\"timestamp\":", "\"timestamp_ms\":", 1),
	}
	for reason, raw := range bad {
		t.Run(reason, func(t *testing.T) {
			if got, err := decodeTrustedTick([]byte(raw), now); err == nil || got != (TrustedTick{}) {
				t.Fatalf("unexpectedly accepted: %+v %v", got, err)
			}
		})
	}
	if _, err := tick.WireJSON(now.Add(4 * time.Second)); err == nil {
		t.Fatal("stale tick survived before write")
	}
}

func TestTrustedBI2XHTTPSIdentityAndNoRedirect(t *testing.T) {
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, sampleTick(trustedInstrument, "3.2", time.Now().UnixMilli()))
	}))
	defer target.Close()
	redirect := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirect.Close()
	for _, invalid := range []string{"http://example.test/", "https://u:p@example.test/", "https://example.test/?a=1", ""} {
		if _, err := NewTrustedClient(invalid); err == nil {
			t.Fatalf("allowed %q", invalid)
		}
	}
	c, err := NewTrustedClient(redirect.URL)
	if err != nil {
		t.Fatal(err)
	}
	c.httpc.Transport = redirect.Client().Transport
	if _, err := c.Fetch(context.Background()); err == nil {
		t.Fatal("followed redirect")
	}
	c, err = NewTrustedClient(target.URL)
	if err != nil {
		t.Fatal(err)
	}
	c.httpc.Transport = target.Client().Transport
	if got, err := c.Fetch(context.Background()); err != nil || got.Last != "3.2" {
		t.Fatalf("local authorized HTTPS feed: %+v %v", got, err)
	}
}
