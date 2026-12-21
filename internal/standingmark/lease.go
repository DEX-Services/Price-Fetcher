//go:build linux || darwin

// Package standingmark validates explicitly provisioned, independently
// signed leases for the BI2X mark-only publisher and read-only observer.
package standingmark

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"time"
)

const (
	Domain   = "BITDX_BI2X_STANDING_MARK_LEASE_V1\n"
	Writer   = "BI2X_MARK_WRITER"
	Reader   = "BI2X_MARK_READER"
	MaxLease = 15 * time.Minute
)

var (
	ErrUnavailable = errors.New("standing BI2X lease unavailable")
	ErrRevoked     = errors.New("standing BI2X lease revoked")
	idPattern      = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
)

type Claims struct {
	Version         int    `json:"version"`
	Role            string `json:"role"`
	HostRef         string `json:"hostRef"`
	ReleaseRef      string `json:"releaseRef"`
	PolicySHA256    string `json:"policySha256"`
	Generation      uint64 `json:"generation"`
	NotBeforeUnixMS int64  `json:"notBeforeUnixMs"`
	ExpiresUnixMS   int64  `json:"expiresUnixMs"`
	Status          string `json:"status"`
}
type envelope struct {
	Claims    []byte `json:"claims"`
	Signature []byte `json:"signature"`
}
type record struct {
	Version    int    `json:"version"`
	Generation uint64 `json:"generation"`
	Digest     string `json:"digest"`
	Revoked    bool   `json:"revoked"`
	Expired    bool   `json:"expired"`
}
type Pins struct {
	Role, HostRef, ReleaseRef, PolicySHA256, LeasePath, StateDir string
	Issuer                                                       ed25519.PublicKey
	InitialGeneration                                            uint64
}
type Store struct {
	pins  Pins
	fd    *os.File
	state record
}

func validRole(s string) bool { return s == Writer || s == Reader }
func validDigest(s string) bool {
	b, e := hex.DecodeString(s)
	return e == nil && len(b) == 32 && hex.EncodeToString(b) == s
}
func hash(b []byte) string { d := sha256.Sum256(b); return hex.EncodeToString(d[:]) }
func canonical(b []byte, target any) bool {
	if json.Unmarshal(b, target) != nil {
		return false
	}
	x, e := json.Marshal(target)
	return e == nil && bytes.Equal(bytes.TrimSpace(b), x)
}
func privatePath(p string) bool {
	return filepath.IsAbs(p) && filepath.Clean(p) == p && filepath.Ext(p) == ".json" && filepath.Base(p) != ".json"
}
func privateDir(p string, exclusive bool) bool {
	if !filepath.IsAbs(p) || filepath.Clean(p) != p {
		return false
	}
	x, e := filepath.EvalSymlinks(p)
	if e != nil || x != p {
		return false
	}
	i, e := os.Lstat(p)
	if e != nil || !i.IsDir() {
		return false
	}
	st, ok := i.Sys().(*syscall.Stat_t)
	u := uint32(os.Geteuid())
	if !ok {
		return false
	}
	if exclusive {
		return st.Uid == u && i.Mode().Perm() == 0700
	}
	return (st.Uid == u || st.Uid == 0) && i.Mode().Perm()&0022 == 0
}
func checkedFile(st os.FileInfo, u uint32, max int64, exactOwner bool) bool {
	if st == nil || !st.Mode().IsRegular() || st.Mode().Perm() != 0600 || st.Size() > max {
		return false
	}
	own, ok := st.Sys().(*syscall.Stat_t)
	return ok && own.Nlink == 1 && (own.Uid == u || (!exactOwner && own.Uid == 0))
}
func readProtected(path string, max int64, exactOwner bool) ([]byte, error) {
	if !privatePath(path) || !privateDir(filepath.Dir(path), exactOwner) {
		return nil, ErrUnavailable
	}
	root, e := os.OpenRoot(filepath.Dir(path))
	if e != nil {
		return nil, ErrUnavailable
	}
	defer root.Close()
	rootInfo, e := root.Stat(".")
	if e != nil || !rootInfo.IsDir() || rootInfo.Mode().Perm()&0022 != 0 {
		return nil, ErrUnavailable
	}
	owner, ok := rootInfo.Sys().(*syscall.Stat_t)
	u := uint32(os.Geteuid())
	if !ok || (owner.Uid != u && (exactOwner || owner.Uid != 0)) {
		return nil, ErrUnavailable
	}
	name := filepath.Base(path)
	before, e := root.Lstat(name)
	if errors.Is(e, os.ErrNotExist) {
		return nil, os.ErrNotExist
	}
	if e != nil || !checkedFile(before, u, max, exactOwner) || before.Size() < 1 {
		return nil, ErrUnavailable
	}
	f, e := root.OpenFile(name, syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if e != nil {
		return nil, ErrUnavailable
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil || !checkedFile(st, u, max, exactOwner) || !os.SameFile(before, st) || st.Size() != before.Size() {
		return nil, ErrUnavailable
	}
	b, e := io.ReadAll(io.LimitReader(f, max+1))
	if e != nil || int64(len(b)) != st.Size() {
		return nil, ErrUnavailable
	}
	after, e := root.Lstat(name)
	if e != nil || !checkedFile(after, u, max, exactOwner) || !os.SameFile(st, after) || after.Size() != st.Size() || !after.ModTime().Equal(st.ModTime()) {
		return nil, ErrUnavailable
	}
	return b, nil
}

// ReadPinnedConfig does not reveal path/configuration errors or secrets.
func ReadPinnedConfig(path, digest string, max int64) ([]byte, error) {
	b, e := readProtected(path, max, false)
	if !validDigest(digest) || e != nil || hash(b) != digest {
		return nil, ErrUnavailable
	}
	return b, nil
}
func Open(p Pins) (*Store, error) {
	if !validRole(p.Role) || !idPattern.MatchString(p.HostRef) || !idPattern.MatchString(p.ReleaseRef) ||
		!validDigest(p.PolicySHA256) || !privatePath(p.LeasePath) || filepath.Dir(p.LeasePath) == p.StateDir ||
		!privateDir(p.StateDir, true) || p.InitialGeneration == 0 || len(p.Issuer) != ed25519.PublicKeySize ||
		bytes.Equal(p.Issuer, make([]byte, ed25519.PublicKeySize)) {
		return nil, ErrUnavailable
	}
	r, e := os.OpenRoot(p.StateDir)
	if e != nil {
		return nil, ErrUnavailable
	}
	defer r.Close()
	const lockName = "standing.lock"
	u := uint32(os.Geteuid())
	seen, e := r.Lstat(lockName)
	flags := syscall.O_RDWR | syscall.O_NOFOLLOW | syscall.O_CLOEXEC
	if errors.Is(e, os.ErrNotExist) {
		flags |= syscall.O_CREAT | syscall.O_EXCL
	} else if e != nil || !checkedFile(seen, u, 0, true) || seen.Size() != 0 {
		return nil, ErrUnavailable
	}
	fd, e := r.OpenFile(lockName, flags, 0600)
	if e != nil {
		return nil, ErrUnavailable
	}
	good := false
	defer func() {
		if !good {
			fd.Close()
		}
	}()
	st, e := fd.Stat()
	if e != nil || !checkedFile(st, u, 0, true) || st.Size() != 0 || (seen != nil && !os.SameFile(seen, st)) {
		return nil, ErrUnavailable
	}
	if syscall.Flock(int(fd.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return nil, ErrUnavailable
	}
	final, e := r.Lstat(lockName)
	if e != nil || !checkedFile(final, u, 0, true) || !os.SameFile(st, final) {
		return nil, ErrUnavailable
	}
	p.Issuer = bytes.Clone(p.Issuer)
	s := &Store{pins: p, fd: fd}
	b, e := readProtected(filepath.Join(p.StateDir, "highwater.json"), 4096, true)
	if !errors.Is(e, os.ErrNotExist) && (e != nil || !canonical(b, &s.state) ||
		s.state.Version != 1 || s.state.Generation < p.InitialGeneration || !validDigest(s.state.Digest)) {
		return nil, ErrUnavailable
	}
	good = true
	return s, nil
}
func (s *Store) Close() {
	if s != nil && s.fd != nil {
		_ = s.fd.Close()
		s.fd = nil
	}
}
func (s *Store) save(r record) error {
	if !privateDir(s.pins.StateDir, true) {
		return ErrUnavailable
	}
	raw, e := json.Marshal(r)
	if e != nil {
		return ErrUnavailable
	}
	f, e := os.CreateTemp(s.pins.StateDir, ".standing-state-")
	if e != nil {
		return ErrUnavailable
	}
	path := f.Name()
	defer os.Remove(path)
	defer f.Close()
	if _, e = f.Write(raw); e != nil || f.Sync() != nil || f.Close() != nil {
		return ErrUnavailable
	}
	if os.Rename(path, filepath.Join(s.pins.StateDir, "highwater.json")) != nil {
		return ErrUnavailable
	}
	dir, e := os.Open(s.pins.StateDir)
	if e != nil {
		return ErrUnavailable
	}
	defer dir.Close()
	if dir.Sync() != nil {
		return ErrUnavailable
	}
	s.state = r
	return nil
}
func (s *Store) Check(now time.Time) (Claims, error) {
	var c Claims
	if s == nil || s.fd == nil || now.IsZero() {
		return c, ErrUnavailable
	}
	if s.state.Revoked {
		return c, ErrRevoked
	}
	raw, e := readProtected(s.pins.LeasePath, 16<<10, false)
	var l envelope
	if e != nil || !canonical(raw, &l) || len(l.Signature) != ed25519.SignatureSize ||
		!canonical(l.Claims, &c) || !bytes.Equal(l.Claims, bytes.TrimSpace(l.Claims)) || !ed25519.Verify(s.pins.Issuer, append([]byte(Domain), l.Claims...), l.Signature) {
		return Claims{}, ErrUnavailable
	}
	if c.Version != 1 || c.Role != s.pins.Role || c.HostRef != s.pins.HostRef || c.ReleaseRef != s.pins.ReleaseRef ||
		c.PolicySHA256 != s.pins.PolicySHA256 || c.Generation == 0 || c.NotBeforeUnixMS <= 0 ||
		c.NotBeforeUnixMS > now.UnixMilli() || c.ExpiresUnixMS <= c.NotBeforeUnixMS ||
		c.ExpiresUnixMS-c.NotBeforeUnixMS > MaxLease.Milliseconds() ||
		(c.Status != "active" && c.Status != "revoked") {
		return Claims{}, ErrUnavailable
	}
	d := hash(l.Claims)
	g := s.state.Generation
	if (g == 0 && c.Generation != s.pins.InitialGeneration) || c.Generation < g ||
		(c.Generation == g && d != s.state.Digest) {
		return Claims{}, ErrUnavailable
	}
	expired := c.Status == "active" && c.ExpiresUnixMS <= now.UnixMilli()
	if c.Generation == g && s.state.Expired {
		return Claims{}, ErrUnavailable
	}
	if c.Generation > g || expired {
		if e := s.save(record{Version: 1, Generation: c.Generation, Digest: d, Revoked: c.Status == "revoked", Expired: expired}); e != nil {
			return Claims{}, ErrUnavailable
		}
	}
	if c.Status == "revoked" {
		return Claims{}, ErrRevoked
	}
	if expired {
		return Claims{}, ErrUnavailable
	}
	return c, nil
}
func (c Claims) Deadline() time.Time { return time.UnixMilli(c.ExpiresUnixMS).UTC() }
func (s *Store) String() string      { return fmt.Sprintf("%s lease store", s.pins.Role) }
