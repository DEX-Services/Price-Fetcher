//go:build darwin || linux

package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dex/price-fetcher/internal/bitdxfeed"
	"github.com/dex/price-fetcher/internal/standingmark"
)

const standingMode = "BI2X_STANDING_MARK_PUBLISHER"
const standingUsage = "usage: bi2x-mark-publisher --standing-config <protected-absolute-path> --config-sha256 <pinned-sha256>"

type standingConfig struct {
	Version                                    int
	Mode, HostRef, ReleaseRef                  string
	SourceURL, SourceSPKI, RedisURI, RedisSPKI string
	SourceCAPEM, RedisCAPEM                    []byte
	LeasePath, StateDir                        string
	LeaseIssuerKey                             []byte
	InitialGeneration                          uint64
}
type standingPollSource interface {
	Fetch(context.Context) (bitdxfeed.TrustedTick, error)
	CloseIdleConnections()
}
type standingDestination interface {
	PublishStanding(context.Context, bitdxfeed.TrustedTick, time.Time, time.Time) (bool, error)
	Close() error
}

func runStanding(args []string, out, errOut io.Writer) int {
	fail := func() int { io.WriteString(errOut, "BI2X standing publisher refused or stopped\n"); return 1 }
	if len(args) != 4 || args[0] != "--standing-config" || args[2] != "--config-sha256" {
		io.WriteString(errOut, standingUsage+"\n")
		return 2
	}
	raw, e := standingmark.ReadPinnedConfig(args[1], args[3], 192<<10)
	var cfg standingConfig
	if e != nil || json.Unmarshal(raw, &cfg) != nil {
		return fail()
	}
	canon, e := json.Marshal(cfg)
	if e != nil || !bytes.Equal(canon, bytes.TrimSpace(raw)) || cfg.Version != 1 || cfg.Mode != standingMode {
		return fail()
	}
	s, e := standingmark.Open(standingmark.Pins{
		Role: standingmark.Writer, HostRef: cfg.HostRef, ReleaseRef: cfg.ReleaseRef, PolicySHA256: args[3],
		LeasePath: cfg.LeasePath, StateDir: cfg.StateDir, Issuer: ed25519.PublicKey(cfg.LeaseIssuerKey), InitialGeneration: cfg.InitialGeneration,
	})
	if e != nil {
		return fail()
	}
	defer s.Close()
	// Reject at the absolute boundary before constructing any network client.
	if _, e = s.Check(time.Now()); e != nil {
		return fail()
	}
	source, e := bitdxfeed.NewStandaloneTrustedClient(cfg.SourceURL, cfg.SourceCAPEM, cfg.SourceSPKI)
	if e != nil {
		return fail()
	}
	defer source.CloseIdleConnections()
	dst, e := bitdxfeed.NewStandaloneTrustedRedisWriter(cfg.RedisURI, cfg.RedisCAPEM, cfg.RedisSPKI)
	if e != nil {
		return fail()
	}
	defer dst.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	io.WriteString(out, "BI2X_STANDING_MARK_WRITER_STARTED\n")
	if e = runStandingLoop(ctx, s, source, dst, out, time.Now, time.Second); e != nil {
		return fail()
	}
	io.WriteString(out, "BI2X_STANDING_MARK_WRITER_STOPPED\n")
	return 0
}

func runStandingLoop(ctx context.Context, s *standingmark.Store, src standingPollSource, dst standingDestination,
	out io.Writer, clock func() time.Time, period time.Duration) error {
	if ctx == nil || s == nil || src == nil || dst == nil || clock == nil || period <= 0 || period >= time.Second*2 {
		return standingmark.ErrUnavailable
	}
	// Do not republish a mark from before this process's boot. Until a
	// newer original event is observed this lane stays unavailable.
	floor := clock().UnixMilli()
	var lastGeneration, markedGeneration uint64
	t := time.NewTicker(period)
	defer t.Stop()
	for {
		if ctx.Err() != nil {
			return nil
		}
		live, e := s.Check(clock())
		if e != nil {
			return e
		}
		if live.Generation != lastGeneration {
			lastGeneration = live.Generation
			io.WriteString(out, "BI2X_STANDING_WRITER_LEASE_OBSERVED\n")
		}
		fetch, done := context.WithDeadline(ctx, live.Deadline())
		tick, e := src.Fetch(fetch)
		done()
		// Read the independently updated file again *after* any upstream I/O.
		// A revocation/replacement is never deferred until the next tick.
		current, checkErr := s.Check(clock())
		if ctx.Err() != nil {
			return nil
		}
		if checkErr != nil {
			return checkErr
		}
		if e == nil && tick.TimestampMs > floor {
			// Remember the highest attempted event too: a lost Redis response
			// cannot make this process replay an older producer observation.
			floor = tick.TimestampMs
			op, end := context.WithDeadline(ctx, current.Deadline())
			written, publishErr := dst.PublishStanding(op, tick, time.UnixMilli(current.NotBeforeUnixMS), current.Deadline())
			if publishErr == nil && written && markedGeneration != current.Generation {
				markedGeneration = current.Generation
				io.WriteString(out, "BI2X_STANDING_WRITER_MARK_ACCEPTED\n")
			}
			end()
		}
		// Do not wait for the next full poll when the current approval ends.
		until := current.Deadline().Sub(clock())
		if until < 0 {
			until = 0
		}
		next := time.NewTimer(until)
		select {
		case <-ctx.Done():
			next.Stop()
			return nil
		case <-t.C:
			next.Stop()
		case <-next.C:
		}
	}
}
