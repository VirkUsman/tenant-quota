// Package limiter implements token buckets and concurrency leases on Redis.
package limiter

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/VirkUsman/tenant-quota/internal/config"
)

//go:embed acquire.lua
var acquireSrc string

//go:embed release.lua
var releaseSrc string

//go:embed renew.lua
var renewSrc string

// Reason says why an Acquire was refused.
type Reason int

const (
	ReasonNone Reason = iota
	ReasonRate
	ReasonConcurrency
	ReasonCostExceedsBurst
)

// Decision is the outcome of one Acquire.
type Decision struct {
	Granted    bool
	LeaseID    string // empty when no lease was taken
	Reason     Reason
	Remaining  uint64
	RetryAfter time.Duration
}

// ErrBadTenant is returned for tenant names that cannot be used in a key.
var ErrBadTenant = errors.New("tenant must be 1-128 chars without braces or whitespace")

// Limiter talks to Redis. It is safe for concurrent use and holds no state of
// its own, so any number of processes can share one Redis.
type Limiter struct {
	rdb     redis.UniversalClient
	cfg     func() *config.Config
	acquire *redis.Script
	release *redis.Script
	renew   *redis.Script
}

// New builds a Limiter. cfg is called on every request so a reload takes effect at once.
func New(rdb redis.UniversalClient, cfg func() *config.Config) *Limiter {
	return &Limiter{
		rdb:     rdb,
		cfg:     cfg,
		acquire: redis.NewScript(acquireSrc),
		release: redis.NewScript(releaseSrc),
		renew:   redis.NewScript(renewSrc),
	}
}

// Ping checks the backend.
func (l *Limiter) Ping(ctx context.Context) error { return l.rdb.Ping(ctx).Err() }

// ValidTenant reports whether a tenant name is usable.
func ValidTenant(t string) error {
	if t == "" || len(t) > 128 || strings.ContainsAny(t, "{} \t\r\n") {
		return ErrBadTenant
	}
	return nil
}

// The {tenant} hash tag keeps both keys on one slot, so the script also
// works on Redis Cluster.
func bucketKey(t string) string { return "tq:{" + t + "}:bucket" }
func leaseKey(t string) string  { return "tq:{" + t + "}:leases" }

func newLeaseID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

// Acquire spends tokens and, if the tenant has a concurrency limit and
// wantLease is set, takes a lease. Nothing is taken on a refusal.
func (l *Limiter) Acquire(ctx context.Context, tenant string, tokens uint32, wantLease bool) (Decision, error) {
	if err := ValidTenant(tenant); err != nil {
		return Decision{}, err
	}
	c := l.cfg().For(tenant)
	id := newLeaseID()
	wl := "0"
	if wantLease {
		wl = "1"
	}
	res, err := l.acquire.Run(ctx, l.rdb,
		[]string{bucketKey(tenant), leaseKey(tenant)},
		tokens, c.Rate, c.Burst, c.MaxConcurrent, c.LeaseTTL.Milliseconds(), id, wl,
	).Int64Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("acquire script: %w", err)
	}
	if len(res) != 4 {
		return Decision{}, fmt.Errorf("acquire script: %d values", len(res))
	}
	d := Decision{
		Granted:    res[0] == 1,
		Reason:     Reason(res[1]),
		Remaining:  uint64(max(res[2], 0)),
		RetryAfter: time.Duration(res[3]) * time.Millisecond,
	}
	if d.Granted && wantLease && c.MaxConcurrent > 0 {
		d.LeaseID = id
	}
	return d, nil
}

// Release returns a lease. It reports whether a live lease was removed.
func (l *Limiter) Release(ctx context.Context, tenant, leaseID string) (bool, error) {
	if err := ValidTenant(tenant); err != nil {
		return false, err
	}
	n, err := l.release.Run(ctx, l.rdb, []string{leaseKey(tenant)}, leaseID).Int()
	if err != nil {
		return false, fmt.Errorf("release script: %w", err)
	}
	return n == 1, nil
}

// Renew extends a live lease by the tenant's lease TTL.
func (l *Limiter) Renew(ctx context.Context, tenant, leaseID string) (bool, error) {
	if err := ValidTenant(tenant); err != nil {
		return false, err
	}
	ttl := l.cfg().For(tenant).LeaseTTL
	n, err := l.renew.Run(ctx, l.rdb, []string{leaseKey(tenant)}, leaseID, ttl.Milliseconds()).Int()
	if err != nil {
		return false, fmt.Errorf("renew script: %w", err)
	}
	return n == 1, nil
}

// LeaseTTL returns the lease TTL configured for a tenant.
func (l *Limiter) LeaseTTL(tenant string) time.Duration { return l.cfg().For(tenant).LeaseTTL }
