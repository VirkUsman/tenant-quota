package limiter

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/VirkUsman/tenant-quota/internal/config"
	"github.com/VirkUsman/tenant-quota/internal/testredis"
)

var redisAddr string

func TestMain(m *testing.M) {
	addr, stop, ok := testredis.Start()
	if !ok {
		fmt.Println("no Redis and no Docker: skipping integration tests")
		os.Exit(0)
	}
	redisAddr = addr
	code := m.Run()
	stop()
	os.Exit(code)
}

var seq atomic.Int64

// fresh returns a limiter and a tenant name no other test uses.
func fresh(t *testing.T, tn config.Tenant) (*Limiter, string) {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr, PoolSize: 128})
	t.Cleanup(func() { rdb.Close() })
	name := fmt.Sprintf("%s-%d", t.Name(), seq.Add(1))
	cfg := &config.Config{Tenants: map[string]config.Tenant{name: tn}}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return New(rdb, func() *config.Config { return cfg }), name
}

func TestBurstThenDeny(t *testing.T) {
	l, tn := fresh(t, config.Tenant{Rate: 1, Burst: 5})
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		d, err := l.Acquire(ctx, tn, 1, false)
		if err != nil || !d.Granted {
			t.Fatalf("call %d: %+v %v", i, d, err)
		}
		if want := uint64(4 - i); d.Remaining != want {
			t.Fatalf("call %d remaining %d want %d", i, d.Remaining, want)
		}
	}
	d, _ := l.Acquire(ctx, tn, 1, false)
	if d.Granted || d.Reason != ReasonRate {
		t.Fatalf("expected rate denial: %+v", d)
	}
	if d.RetryAfter <= 0 || d.RetryAfter > time.Second+50*time.Millisecond {
		t.Fatalf("retry after %v", d.RetryAfter)
	}
}

func TestCostAboveBurst(t *testing.T) {
	l, tn := fresh(t, config.Tenant{Rate: 10, Burst: 3})
	d, err := l.Acquire(context.Background(), tn, 4, false)
	if err != nil || d.Granted || d.Reason != ReasonCostExceedsBurst {
		t.Fatalf("%+v %v", d, err)
	}
}

func TestRefillUsesRedisTime(t *testing.T) {
	l, tn := fresh(t, config.Tenant{Rate: 20, Burst: 4})
	ctx := context.Background()
	for i := 0; i < 4; i++ {
		l.Acquire(ctx, tn, 1, false)
	}
	if d, _ := l.Acquire(ctx, tn, 1, false); d.Granted {
		t.Fatal("bucket should be empty")
	}
	time.Sleep(260 * time.Millisecond) // 20/s * 0.26s = 5.2, capped at burst 4
	got := 0
	for i := 0; i < 10; i++ {
		if d, _ := l.Acquire(ctx, tn, 1, false); d.Granted {
			got++
		}
	}
	if got < 4 || got > 5 {
		t.Fatalf("after refill granted %d, want 4 (cap) with at most 1 extra from timing", got)
	}
}

func TestFailedRateCheckTakesNoLease(t *testing.T) {
	l, tn := fresh(t, config.Tenant{Rate: 0.001, Burst: 1, MaxConcurrent: 10, LeaseTTL: time.Minute})
	ctx := context.Background()
	d, _ := l.Acquire(ctx, tn, 1, true)
	if !d.Granted || d.LeaseID == "" {
		t.Fatalf("first: %+v", d)
	}
	d2, _ := l.Acquire(ctx, tn, 1, true)
	if d2.Granted {
		t.Fatal("second should be rate-limited")
	}
	n, _ := l.rdb.ZCard(ctx, leaseKey(tn)).Result()
	if n != 1 {
		t.Fatalf("lease count %d, want 1: a refused call must not take a lease", n)
	}
}

func TestFailedConcurrencyCheckSpendsNoTokens(t *testing.T) {
	l, tn := fresh(t, config.Tenant{Rate: 0.001, Burst: 3, MaxConcurrent: 1, LeaseTTL: time.Minute})
	ctx := context.Background()
	d, _ := l.Acquire(ctx, tn, 1, true)
	if !d.Granted {
		t.Fatal(d)
	}
	for i := 0; i < 5; i++ {
		d2, _ := l.Acquire(ctx, tn, 1, true)
		if d2.Granted || d2.Reason != ReasonConcurrency {
			t.Fatalf("%+v", d2)
		}
	}
	// 2 tokens must still be there.
	for i := 0; i < 2; i++ {
		if d3, _ := l.Acquire(ctx, tn, 1, false); !d3.Granted {
			t.Fatalf("token %d was spent by a concurrency refusal", i)
		}
	}
}

func TestLeaseExpiry(t *testing.T) {
	l, tn := fresh(t, config.Tenant{MaxConcurrent: 1, LeaseTTL: 300 * time.Millisecond})
	ctx := context.Background()
	d, _ := l.Acquire(ctx, tn, 0, true)
	if !d.Granted {
		t.Fatal(d)
	}
	d2, _ := l.Acquire(ctx, tn, 0, true)
	if d2.Granted || d2.Reason != ReasonConcurrency {
		t.Fatalf("second lease should be refused: %+v", d2)
	}
	if d2.RetryAfter <= 0 || d2.RetryAfter > 300*time.Millisecond {
		t.Fatalf("retry hint %v", d2.RetryAfter)
	}
	time.Sleep(400 * time.Millisecond)
	d3, _ := l.Acquire(ctx, tn, 0, true)
	if !d3.Granted {
		t.Fatalf("lease should have expired: %+v", d3)
	}
	// The expired holder cannot renew or release it back to life.
	if ok, _ := l.Renew(ctx, tn, d.LeaseID); ok {
		t.Fatal("renewed an expired lease")
	}
	if ok, _ := l.Release(ctx, tn, d.LeaseID); ok {
		t.Fatal("released an expired lease as live")
	}
}

func TestRenewKeepsLeaseAlive(t *testing.T) {
	l, tn := fresh(t, config.Tenant{MaxConcurrent: 1, LeaseTTL: 300 * time.Millisecond})
	ctx := context.Background()
	d, _ := l.Acquire(ctx, tn, 0, true)
	for i := 0; i < 4; i++ {
		time.Sleep(150 * time.Millisecond)
		if ok, err := l.Renew(ctx, tn, d.LeaseID); err != nil || !ok {
			t.Fatalf("renew %d: %v %v", i, ok, err)
		}
	}
	if d2, _ := l.Acquire(ctx, tn, 0, true); d2.Granted {
		t.Fatal("lease expired despite renewals (600ms > 300ms ttl)")
	}
}

func TestReleaseFreesSlotAndIsIdempotent(t *testing.T) {
	l, tn := fresh(t, config.Tenant{MaxConcurrent: 1, LeaseTTL: time.Minute})
	ctx := context.Background()
	d, _ := l.Acquire(ctx, tn, 0, true)
	if ok, _ := l.Release(ctx, tn, d.LeaseID); !ok {
		t.Fatal("release failed")
	}
	if ok, _ := l.Release(ctx, tn, d.LeaseID); ok {
		t.Fatal("second release should report false")
	}
	if d2, _ := l.Acquire(ctx, tn, 0, true); !d2.Granted {
		t.Fatal("slot not freed")
	}
}

func TestBadTenant(t *testing.T) {
	l, _ := fresh(t, config.Tenant{})
	for _, name := range []string{"", "a{b}", "a b"} {
		if _, err := l.Acquire(context.Background(), name, 1, false); err == nil {
			t.Errorf("tenant %q accepted", name)
		}
	}
}

// N clients hammer one bucket. Grants can never exceed burst plus what the
// refill could have produced during the whole window.
func TestNoOverGrantTokens(t *testing.T) {
	const rate, burst = 200.0, 500
	l, tn := fresh(t, config.Tenant{Rate: rate, Burst: burst})
	ctx := context.Background()
	var granted atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	deadline := start.Add(1500 * time.Millisecond)
	for w := 0; w < 64; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				d, err := l.Acquire(ctx, tn, 1, false)
				if err != nil {
					t.Error(err)
					return
				}
				if d.Granted {
					granted.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	max := float64(burst) + rate*elapsed + 1
	g := float64(granted.Load())
	t.Logf("granted %v of at most %.1f over %.2fs", g, max, elapsed)
	if g > max {
		t.Fatalf("over-grant: %v > %.1f", g, max)
	}
	if g < burst {
		t.Fatalf("under-grant: %v < burst %d", g, burst)
	}
}

// Many clients, two limiter instances (as two server processes would be),
// concurrency cap of 5. The number of leases held at any instant stays <= 5.
func TestNoOverGrantConcurrency(t *testing.T) {
	const cap = 5
	l1, tn := fresh(t, config.Tenant{MaxConcurrent: cap, LeaseTTL: time.Minute})
	l2 := New(l1.rdb, l1.cfg)
	ctx := context.Background()
	var held, peak, grants atomic.Int64
	var wg sync.WaitGroup
	deadline := time.Now().Add(1500 * time.Millisecond)
	for w := 0; w < 64; w++ {
		wg.Add(1)
		l := l1
		if w%2 == 1 {
			l = l2
		}
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				d, err := l.Acquire(ctx, tn, 0, true)
				if err != nil {
					t.Error(err)
					return
				}
				if !d.Granted {
					continue
				}
				grants.Add(1)
				n := held.Add(1)
				for {
					p := peak.Load()
					if n <= p || peak.CompareAndSwap(p, n) {
						break
					}
				}
				time.Sleep(time.Millisecond)
				// Count down before releasing so held never exceeds live leases.
				held.Add(-1)
				if ok, err := l.Release(ctx, tn, d.LeaseID); err != nil || !ok {
					t.Errorf("release: %v %v", ok, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("%d grants, peak concurrent %d (cap %d)", grants.Load(), peak.Load(), cap)
	if peak.Load() > cap {
		t.Fatalf("over-grant: peak %d > %d", peak.Load(), cap)
	}
	if peak.Load() < cap {
		t.Fatalf("test never reached the cap (peak %d), so it proves nothing", peak.Load())
	}
	if n, _ := l1.rdb.ZCard(ctx, leaseKey(tn)).Result(); n != 0 {
		t.Fatalf("%d leases leaked", n)
	}
}
