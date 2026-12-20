package bitdxfeed

import (
	"context"
	"errors"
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

func NewTrustedRedisWriter(redisURI string) (*TrustedRedisWriter, error) {
	options, err := redis.ParseURL(redisURI)
	if err != nil {
		return nil, errors.New("invalid BI2X trusted index Redis connection")
	}
	options.PoolSize = 1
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
