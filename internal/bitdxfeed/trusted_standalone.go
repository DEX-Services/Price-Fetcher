package bitdxfeed

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"time"
)

const standalonePlatformURL = "https://bitdx-feed.onrender.com/tick"

// NewStandaloneTrustedClient shares Fetch, Run, and the exact 3ccc5c1
// feed decoder. Standalone mode never uses proxy env or follows redirects.
// A noncanonical synthetic host must be independently pinned.
func NewStandaloneTrustedClient(endpoint string, caPEM []byte, spki string) (*TrustedClient, error) {
	bad := errors.New("BI2X publisher-only input requires an approved TLS tick")
	p, err := url.Parse(endpoint)
	if err != nil || p.Scheme != "https" || p.Hostname() == "" || p.Path != "/tick" || p.RawPath != "" ||
		p.User != nil || p.Opaque != "" || p.RawQuery != "" || p.ForceQuery || p.Fragment != "" {
		return nil, bad
	}
	tc := &tls.Config{MinVersion: tls.VersionTLS13, ServerName: p.Hostname()}
	switch {
	case len(caPEM) == 0 && spki == "":
		if endpoint != standalonePlatformURL {
			return nil, bad
		}
	default:
		pin, e := hex.DecodeString(spki)
		roots := x509.NewCertPool()
		if e != nil || len(pin) != sha256.Size || hex.EncodeToString(pin) != spki ||
			bytes.Equal(pin, make([]byte, sha256.Size)) || len(caPEM) < 1 || len(caPEM) > 64<<10 ||
			!roots.AppendCertsFromPEM(caPEM) {
			return nil, bad
		}
		tc.RootCAs = roots
		tc.VerifyConnection = func(c tls.ConnectionState) error {
			if len(c.VerifiedChains) == 0 || len(c.PeerCertificates) == 0 {
				return bad
			}
			d := sha256.Sum256(c.PeerCertificates[0].RawSubjectPublicKeyInfo)
			if subtle.ConstantTimeCompare(d[:], pin) != 1 {
				return bad
			}
			return nil
		}
	}
	tr := &http.Transport{
		TLSClientConfig: tc, TLSHandshakeTimeout: 600 * time.Millisecond,
		MaxIdleConns: 1, MaxIdleConnsPerHost: 1, MaxConnsPerHost: 1, IdleConnTimeout: 3 * time.Second,
		DisableCompression: true,
	}
	return &TrustedClient{endpoint: p.String(), httpc: &http.Client{
		Timeout: 1200 * time.Millisecond, Transport: tr,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (c *TrustedClient) CloseIdleConnections() { c.httpc.CloseIdleConnections() }
