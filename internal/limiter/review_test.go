package limiter

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/VirkUsman/tenant-quota/internal/config"
)

// A reload that lowers burst must cap the tokens already in the bucket.
// Before the fix the stored count was only capped when refill added
// something, so a full bucket at the old burst kept granting at the old size
// until it was spent.
func TestLowerBurstCapsStoredTokens(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()
	name := fmt.Sprintf("burst-lowered-%d", seq.Add(1))
	var cur atomic.Pointer[config.Config]
	set := func(tn config.Tenant) {
		c := &config.Config{Tenants: map[string]config.Tenant{name: tn}}
		if err := c.Validate(); err != nil {
			t.Fatal(err)
		}
		cur.Store(c)
	}
	set(config.Tenant{Rate: 0.001, Burst: 100})
	l := New(rdb, cur.Load)
	ctx := context.Background()
	if d, err := l.Acquire(ctx, name, 1, false); err != nil || !d.Granted {
		t.Fatalf("first: %+v %v", d, err)
	}
	set(config.Tenant{Rate: 0.001, Burst: 5})
	granted := 0
	for i := 0; i < 50; i++ {
		d, err := l.Acquire(ctx, name, 1, false)
		if err != nil {
			t.Fatal(err)
		}
		if d.Granted {
			granted++
		}
	}
	if granted > 5 {
		t.Fatalf("burst lowered to 5 but %d calls were granted straight after", granted)
	}
}

// If Redis's clock steps backwards (a failover to a replica whose clock is
// behind, or an NTP step), the stored timestamp is in the future. Before the
// fix elapsed was clamped to zero but the timestamp was kept, so the bucket
// did not refill at all until the clock caught up with it: an hour's step
// meant an hour of refusals.
func TestClockStepBackDoesNotFreezeRefill(t *testing.T) {
	l, tn := fresh(t, config.Tenant{Rate: 1000, Burst: 10})
	ctx := context.Background()
	tm, err := l.rdb.Time(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	future := tm.Add(time.Hour).UnixMicro()
	l.rdb.HSet(ctx, bucketKey(tn), "t", "0", "ts", fmt.Sprint(future))
	l.rdb.PExpire(ctx, bucketKey(tn), time.Hour)

	l.Acquire(ctx, tn, 1, false) // sees the future timestamp
	time.Sleep(50 * time.Millisecond)
	d, err := l.Acquire(ctx, tn, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	if !d.Granted {
		t.Fatalf("50 ms at 1000/s after the clock stepped back, still refused: %+v", d)
	}
}

// A very slow rate with a large burst made the refill time overflow what
// PEXPIRE accepts. The script failed after HSET had already spent the tokens,
// so the caller got an error and the tokens were gone anyway.
func TestSlowRateDoesNotBreakTheScript(t *testing.T) {
	l, tn := fresh(t, config.Tenant{Rate: 1e-9, Burst: 1 << 31, MaxConcurrent: 2})
	ctx := context.Background()
	d, err := l.Acquire(ctx, tn, 1000, true)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if !d.Granted || d.LeaseID == "" {
		t.Fatalf("not granted: %+v", d)
	}
	ttl, _ := l.rdb.PTTL(ctx, bucketKey(tn)).Result()
	if ttl <= 0 {
		t.Fatalf("bucket key has no expiry: %v", ttl)
	}
	// And a refusal on such a tenant reports a retry that fits in the reply.
	l2, tn2 := fresh(t, config.Tenant{Rate: 1e-9, Burst: 1})
	l2.Acquire(ctx, tn2, 1, false)
	d, err = l2.Acquire(ctx, tn2, 1, false)
	if err != nil || d.Granted || d.RetryAfter <= 0 {
		t.Fatalf("refusal: %+v %v", d, err)
	}
}
