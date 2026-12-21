//go:build darwin || linux

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/dex/price-fetcher/internal/bitdxfeed"
)

const mode = "BI2X_MARK_PUBLISHER_ONLY"
const usage = "usage: bi2x-mark-publisher --config <protected-absolute-path> --config-sha256 <pinned-sha256>"

var (
	ref       = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
	badConfig = errors.New("protected BI2X publisher scope unavailable")
)

type config struct {
	Version                                    int
	Mode, HostRef, ReleaseRef                  string
	NotBeforeUTC, ExpiresUTC                   string
	SourceURL, SourceSPKI, RedisURI, RedisSPKI string
	SourceCAPEM, RedisCAPEM                    []byte
}

func privateDir(path string, owner uint32) bool {
	st, err := os.Lstat(path)
	if err != nil || !st.IsDir() || st.Mode().Perm()&0022 != 0 {
		return false
	}
	s, ok := st.Sys().(*syscall.Stat_t)
	if !ok || (s.Uid != owner && s.Uid != 0) {
		return false
	}
	actual, err := filepath.EvalSymlinks(path)
	if err != nil {
		return false
	}
	return actual == path
}

func readConfig(path, digest string, now time.Time) (config, time.Time, error) {
	var cfg config
	var zero time.Time
	want, err := hex.DecodeString(digest)
	if err != nil || len(want) != sha256.Size || hex.EncodeToString(want) != digest ||
		!filepath.IsAbs(path) || filepath.Clean(path) != path || filepath.Ext(path) != ".json" {
		return cfg, zero, badConfig
	}
	owner := uint32(os.Geteuid())
	parent := filepath.Dir(path)
	if !privateDir(parent, owner) {
		return cfg, zero, badConfig
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return cfg, zero, badConfig
	}
	defer root.Close()
	in, err := root.Stat(".")
	if err != nil || !in.IsDir() || in.Mode().Perm()&0022 != 0 {
		return cfg, zero, badConfig
	}
	if st, ok := in.Sys().(*syscall.Stat_t); !ok || (st.Uid != owner && st.Uid != 0) {
		return cfg, zero, badConfig
	}
	f, err := root.OpenFile(filepath.Base(path), syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return cfg, zero, badConfig
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm() != 0600 || fi.Size() <= 0 || fi.Size() > 192<<10 {
		return cfg, zero, badConfig
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != owner || st.Nlink != 1 {
		return cfg, zero, badConfig
	}
	b, err := io.ReadAll(io.LimitReader(f, (192<<10)+1))
	if err != nil || int64(len(b)) != fi.Size() {
		return cfg, zero, badConfig
	}
	got := sha256.Sum256(b)
	if subtle.ConstantTimeCompare(got[:], want) != 1 || decodeConfig(b, &cfg) != nil {
		return cfg, zero, badConfig
	}
	start, e1 := time.Parse(time.RFC3339Nano, cfg.NotBeforeUTC)
	end, e2 := time.Parse(time.RFC3339Nano, cfg.ExpiresUTC)
	if cfg.Version != 1 || cfg.Mode != mode || !ref.MatchString(cfg.HostRef) || !ref.MatchString(cfg.ReleaseRef) ||
		e1 != nil || e2 != nil || !strings.HasSuffix(cfg.NotBeforeUTC, "Z") || !strings.HasSuffix(cfg.ExpiresUTC, "Z") ||
		now.IsZero() || start.After(now) || !end.After(now) || end.Sub(start) > 15*time.Minute ||
		cfg.SourceURL == "" || cfg.RedisURI == "" || len(cfg.RedisCAPEM) == 0 || cfg.RedisSPKI == "" {
		return config{}, zero, badConfig
	}
	return cfg, end, nil
}

func decodeConfig(b []byte, dst *config) error {
	// All fields are scalar strings/byte encodings or the version number.
	// Reject duplicate names even if only ASCII case differs.
	d := json.NewDecoder(bytes.NewReader(b))
	open, e := d.Token()
	if e != nil || open != json.Delim('{') {
		return badConfig
	}
	seen := map[string]bool{}
	for d.More() {
		n, e := d.Token()
		k, ok := n.(string)
		k = strings.ToLower(k)
		if e != nil || !ok || seen[k] {
			return badConfig
		}
		seen[k] = true
		var raw json.RawMessage
		if d.Decode(&raw) != nil || bytes.Equal(raw, []byte("null")) {
			return badConfig
		}
	}
	t, e := d.Token()
	if e != nil || t != json.Delim('}') || d.Decode(new(any)) != io.EOF {
		return badConfig
	}
	strict := json.NewDecoder(bytes.NewReader(b))
	strict.DisallowUnknownFields()
	if strict.Decode(dst) != nil || strict.Decode(new(any)) != io.EOF {
		return badConfig
	}
	return nil
}

func publisherArgs(args []string) (string, string, bool) {
	if len(args) != 4 || args[0] != "--config" || args[2] != "--config-sha256" {
		return "", "", false
	}
	return args[1], args[3], true
}

func run(args []string, out, errOut io.Writer) int {
	if len(args) > 0 && args[0] == "--standing-config" {
		return runStanding(args, out, errOut)
	}
	if len(args) == 1 && args[0] == "--help" {
		io.WriteString(out, usage+"\n")
		return 0
	}
	path, digest, valid := publisherArgs(args)
	if !valid {
		io.WriteString(errOut, usage+"; disabled without exact approval\n")
		return 2
	}
	cfg, until, err := readConfig(path, digest, time.Now())
	if err != nil {
		io.WriteString(errOut, badConfig.Error()+"\n")
		return 1
	}
	src, err := bitdxfeed.NewStandaloneTrustedClient(cfg.SourceURL, cfg.SourceCAPEM, cfg.SourceSPKI)
	if err != nil {
		io.WriteString(errOut, badConfig.Error()+"\n")
		return 1
	}
	w, err := bitdxfeed.NewStandaloneTrustedRedisWriter(cfg.RedisURI, cfg.RedisCAPEM, cfg.RedisSPKI)
	if err != nil {
		src.CloseIdleConnections()
		io.WriteString(errOut, badConfig.Error()+"\n")
		return 1
	}
	defer src.CloseIdleConnections()
	defer w.Close()
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithDeadline(signalCtx, until)
	defer cancel()
	if ctx.Err() != nil {
		io.WriteString(errOut, badConfig.Error()+"\n")
		return 1
	}
	io.WriteString(out, "BI2X_MARK_ONLY_PUBLISHER_STARTED\n")
	src.Run(ctx, time.Second, w.Publish, slog.New(slog.NewTextHandler(errOut, nil)))
	io.WriteString(out, "BI2X_MARK_ONLY_PUBLISHER_STOPPED\n")
	return 0
}

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
