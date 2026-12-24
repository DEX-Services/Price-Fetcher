package bitdxfeed

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"net/url"
	"time"

	"github.com/redis/go-redis/v9"
)

// Check freshness and sequence at Redis, without extending the event deadline.
const publishTrustedBI2XLua = `
local event = tonumber(ARGV[1])
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local deadline = event + tonumber(ARGV[2])
if event > now or deadline <= now then return -1 end
local prior = redis.call('GET', KEYS[1])
if prior then
  local ok, tick = pcall(cjson.decode, prior)
  if not ok or type(tick) ~= 'table' or type(tick.timestamp_ms) ~= 'number' or
    tick.asset ~= 'BI2X' or tick.source ~= 'bitdxfeed:BI2X' or tick.quote_asset ~= 'BI2XUSD' then
    return redis.error_reply('invalid prior BI2X trusted mark')
  end
  if tick.timestamp_ms >= event then return 0 end
end
redis.call('SET', KEYS[1], ARGV[3], 'PXAT', deadline)
return 1
`

type TrustedRedisWriter struct{ client *redis.Client }

// TrustedRedisWriterUser must be provisioned independently with access only
// to the exact BI2X mark. Do not grant this principal the legacy price space.
const TrustedRedisWriterUser = "bitdx-v2-bi2x-writer"

func trustedRedisOptions(redisURI, legacyRedisURI string, caPEM []byte, serverSPKI string) (*redis.Options, error) {
	legacy, err := redis.ParseURL(legacyRedisURI)
	if err != nil || legacy.Username == TrustedRedisWriterUser {
		return nil, errors.New("BI2X trusted index needs dedicated, independently pinned TLS Redis access")
	}
	return standaloneTrustedRedisOptions(redisURI, caPEM, serverSPKI)
}

func standaloneTrustedRedisOptions(redisURI string, caPEM []byte, serverSPKI string) (*redis.Options, error) {
	invalid := errors.New("BI2X trusted index needs dedicated, independently pinned TLS Redis access")
	pin, err := hex.DecodeString(serverSPKI)
	if err != nil || len(pin) != sha256.Size || hex.EncodeToString(pin) != serverSPKI ||
		bytes.Equal(pin, make([]byte, sha256.Size)) || len(caPEM) < 1 || len(caPEM) > 64<<10 {
		return nil, invalid
	}
	pins := x509.NewCertPool()
	if !pins.AppendCertsFromPEM(caPEM) {
		return nil, invalid
	}
	dst, err := url.Parse(redisURI)
	if err != nil || dst.Scheme != "rediss" || dst.Hostname() == "" || dst.Opaque != "" ||
		dst.User == nil || dst.User.Username() != TrustedRedisWriterUser || dst.RawQuery != "" ||
		dst.ForceQuery || dst.Fragment != "" || dst.RawPath != "" ||
		(dst.Path != "" && dst.Path != "/" && dst.Path != "/0") {
		return nil, invalid
	}
	password, supplied := dst.User.Password()
	if !supplied || password == "" {
		return nil, invalid
	}
	options, err := redis.ParseURL(redisURI)
	if err != nil || options.TLSConfig == nil || options.TLSConfig.InsecureSkipVerify ||
		options.TLSConfig.ServerName != dst.Hostname() || options.DB != 0 {
		return nil, invalid
	}
	options.TLSConfig.MinVersion = tls.VersionTLS13
	options.TLSConfig.RootCAs = pins
	options.TLSConfig.VerifyConnection = func(c tls.ConnectionState) error {
		if len(c.VerifiedChains) == 0 || len(c.PeerCertificates) == 0 {
			return invalid
		}
		got := sha256.Sum256(c.PeerCertificates[0].RawSubjectPublicKeyInfo)
		if subtle.ConstantTimeCompare(got[:], pin) != 1 {
			return invalid
		}
		return nil
	}
	options.Protocol = 2
	options.DisableIndentity = true
	options.MaxRetries = -1
	options.PoolSize = 1
	return options, nil
}

func NewTrustedRedisWriter(redisURI, legacyRedisURI string, caPEM []byte, serverSPKI string) (*TrustedRedisWriter, error) {
	options, err := trustedRedisOptions(redisURI, legacyRedisURI, caPEM, serverSPKI)
	if err != nil {
		return nil, err
	}
	return &TrustedRedisWriter{client: redis.NewClient(options)}, nil
}

// NewStandaloneTrustedRedisWriter has no legacy Redis connection or fallback.
func NewStandaloneTrustedRedisWriter(redisURI string, caPEM []byte, serverSPKI string) (*TrustedRedisWriter, error) {
	options, err := standaloneTrustedRedisOptions(redisURI, caPEM, serverSPKI)
	if err != nil {
		return nil, err
	}
	if len(options.Password) < 32 || len(options.Password) > 256 {
		return nil, errors.New("BI2X publisher-only access requires an independently generated credential")
	}
	return &TrustedRedisWriter{client: redis.NewClient(options)}, nil
}

func (w *TrustedRedisWriter) Close() error { return w.client.Close() }

func (w *TrustedRedisWriter) Publish(ctx context.Context, tick TrustedTick) error {
	raw, err := tick.WireJSON(time.Now())
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	applied, err := w.client.Eval(ctx, publishTrustedBI2XLua,
		[]string{TrustedRedisKey}, tick.TimestampMs, TrustedBI2XMaxAge.Milliseconds(), string(raw)).Int()
	if err != nil {
		return err
	}
	if applied < 0 {
		return errTrustedBI2XQuote
	}
	return nil
}

const publishStandingTrustedBI2XLua = `
local event = tonumber(ARGV[1])
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local leaseStart = tonumber(ARGV[4])
local leaseEnd = tonumber(ARGV[5])
if not leaseStart or not leaseEnd or leaseStart > now or leaseEnd <= now then return -1 end
local deadline = math.min(event + tonumber(ARGV[2]), leaseEnd)
if event > now or deadline <= now then return -1 end
local prior = redis.call('GET', KEYS[1])
if prior then
  local ok, tick = pcall(cjson.decode, prior)
  if not ok or type(tick) ~= 'table' or type(tick.timestamp_ms) ~= 'number' or
    tick.asset ~= 'BI2X' or tick.source ~= 'bitdxfeed:BI2X' or tick.quote_asset ~= 'BI2XUSD' then
    return redis.error_reply('invalid prior BI2X trusted mark')
  end
  if tick.timestamp_ms >= event then return 0 end
end
redis.call('SET', KEYS[1], ARGV[3], 'PXAT', deadline)
return 1
`

// PublishStanding authorizes this specific mark against Redis TIME as well as
// the process's checked approval. Expiry cannot be bypassed by a delayed
// reply, and the accepted key cannot outlive the original event or its lease.
// The bool reports a new Redis write; a prior or equal mark is a no-op.
func (w *TrustedRedisWriter) PublishStanding(ctx context.Context, tick TrustedTick, leaseStart, leaseEnd time.Time) (bool, error) {
	if w == nil || w.client == nil || ctx == nil || !leaseEnd.After(leaseStart) || leaseEnd.Sub(leaseStart) > 15*time.Minute {
		return false, errTrustedBI2XQuote
	}
	now := time.Now()
	if now.Before(leaseStart) || !now.Before(leaseEnd) {
		return false, errTrustedBI2XQuote
	}
	raw, err := tick.WireJSON(now)
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	applied, err := w.client.Eval(ctx, publishStandingTrustedBI2XLua, []string{TrustedRedisKey}, tick.TimestampMs,
		TrustedBI2XMaxAge.Milliseconds(), string(raw), leaseStart.UnixMilli(), leaseEnd.UnixMilli()).Int()
	if err != nil {
		return false, err
	}
	if applied < 0 {
		return false, errTrustedBI2XQuote
	}
	return applied == 1, nil
}
