package server

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	quotav1 "github.com/VirkUsman/tenant-quota/gen/quota/v1"
	"github.com/VirkUsman/tenant-quota/internal/config"
	"github.com/VirkUsman/tenant-quota/internal/limiter"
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

type env struct {
	c      quotav1.QuotaClient
	tenant string
	rdb    *redis.Client
	m      *Metrics
}

func setup(t *testing.T, tn config.Tenant) env {
	t.Helper()
	name := fmt.Sprintf("srv-%d", seq.Add(1))
	cfg := &config.Config{Tenants: map[string]config.Tenant{name: tn}}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	get := func() *config.Config { return cfg }
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr, PoolSize: 64})
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	quotav1.RegisterQuotaServer(gs, New(limiter.New(rdb, get), get, m))
	go gs.Serve(lis)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(); gs.Stop(); rdb.Close() })
	return env{quotav1.NewQuotaClient(conn), name, rdb, m}
}

func (e env) leases(t *testing.T) int64 {
	n, err := e.rdb.ZCard(context.Background(), "tq:{"+e.tenant+"}:leases").Result()
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestUnaryAcquireRelease(t *testing.T) {
	e := setup(t, config.Tenant{Rate: 1, Burst: 2, MaxConcurrent: 1, LeaseTTL: time.Minute})
	ctx := context.Background()
	r, err := e.c.Acquire(ctx, &quotav1.AcquireRequest{Tenant: e.tenant, Tokens: 1})
	if err != nil || !r.Granted || r.LeaseId == "" || r.RemainingTokens != 1 {
		t.Fatalf("%v %v", r, err)
	}
	r2, _ := e.c.Acquire(ctx, &quotav1.AcquireRequest{Tenant: e.tenant, Tokens: 1})
	if r2.Granted || r2.DenyReason != quotav1.DenyReason_DENY_REASON_CONCURRENCY {
		t.Fatalf("%v", r2)
	}
	rel, err := e.c.Release(ctx, &quotav1.ReleaseRequest{Tenant: e.tenant, LeaseId: r.LeaseId})
	if err != nil || !rel.Released {
		t.Fatalf("%v %v", rel, err)
	}
	if got := testutil.ToFloat64(e.m.TenantResults.WithLabelValues(e.tenant, "granted")); got != 1 {
		t.Fatalf("granted metric %v", got)
	}
	if got := testutil.ToFloat64(e.m.TenantResults.WithLabelValues(e.tenant, "denied_concurrency")); got != 1 {
		t.Fatalf("denied metric %v", got)
	}
}

func TestInvalidArguments(t *testing.T) {
	e := setup(t, config.Tenant{})
	_, err := e.c.Acquire(context.Background(), &quotav1.AcquireRequest{Tenant: "bad{x}"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got %v", err)
	}
	_, err = e.c.Release(context.Background(), &quotav1.ReleaseRequest{Tenant: e.tenant})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got %v", err)
	}
}

func TestBackendDownIsUnavailable(t *testing.T) {
	cfg := &config.Config{}
	_ = cfg.Validate()
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 200 * time.Millisecond})
	defer rdb.Close()
	s := New(limiter.New(rdb, func() *config.Config { return cfg }), func() *config.Config { return cfg }, nil)
	_, err := s.Acquire(context.Background(), &quotav1.AcquireRequest{Tenant: "x", Tokens: 1})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("got %v", err)
	}
}

func TestSessionRoundTripAndCloseReleases(t *testing.T) {
	e := setup(t, config.Tenant{MaxConcurrent: 3, LeaseTTL: time.Minute})
	ctx := context.Background()
	st, err := e.c.Session(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		id := fmt.Sprint("a", i)
		if err := st.Send(&quotav1.SessionRequest{RequestId: id, Op: &quotav1.SessionRequest_Acquire{
			Acquire: &quotav1.AcquireRequest{Tenant: e.tenant}}}); err != nil {
			t.Fatal(err)
		}
		resp, err := st.Recv()
		if err != nil || resp.RequestId != id || !resp.GetAcquire().Granted {
			t.Fatalf("%v %v", resp, err)
		}
	}
	if n := e.leases(t); n != 3 {
		t.Fatalf("leases %d", n)
	}
	// A fourth is refused, in-band, and the stream stays usable.
	st.Send(&quotav1.SessionRequest{RequestId: "x", Op: &quotav1.SessionRequest_Acquire{Acquire: &quotav1.AcquireRequest{Tenant: e.tenant}}})
	resp, _ := st.Recv()
	if resp.GetAcquire().Granted {
		t.Fatal("4th lease granted")
	}
	// Bad request comes back as an error message, not a dead stream.
	st.Send(&quotav1.SessionRequest{RequestId: "bad", Op: &quotav1.SessionRequest_Acquire{Acquire: &quotav1.AcquireRequest{Tenant: "a b"}}})
	resp, _ = st.Recv()
	if resp.GetError() == "" || resp.RequestId != "bad" {
		t.Fatalf("%v", resp)
	}
	st.CloseSend()
	waitFor(t, 3*time.Second, func() bool { return e.leases(t) == 0 }, "leases not released after stream close")
	if got := testutil.ToFloat64(e.m.StreamCleanup); got != 3 {
		t.Fatalf("cleanup metric %v", got)
	}
}

func TestSessionAbortReleases(t *testing.T) {
	e := setup(t, config.Tenant{MaxConcurrent: 2, LeaseTTL: time.Minute})
	ctx, cancel := context.WithCancel(context.Background())
	st, _ := e.c.Session(ctx)
	st.Send(&quotav1.SessionRequest{RequestId: "1", Op: &quotav1.SessionRequest_Acquire{Acquire: &quotav1.AcquireRequest{Tenant: e.tenant}}})
	if r, err := st.Recv(); err != nil || !r.GetAcquire().Granted {
		t.Fatal(r, err)
	}
	cancel() // client vanishes without CloseSend
	waitFor(t, 3*time.Second, func() bool { return e.leases(t) == 0 }, "lease survived a cancelled stream")
}

func TestSessionKeepsLeaseAliveBeyondTTL(t *testing.T) {
	e := setup(t, config.Tenant{MaxConcurrent: 1, LeaseTTL: 600 * time.Millisecond})
	ctx := context.Background()
	st, _ := e.c.Session(ctx)
	st.Send(&quotav1.SessionRequest{RequestId: "1", Op: &quotav1.SessionRequest_Acquire{Acquire: &quotav1.AcquireRequest{Tenant: e.tenant}}})
	if r, err := st.Recv(); err != nil || !r.GetAcquire().Granted {
		t.Fatal(r, err)
	}
	time.Sleep(2 * time.Second) // more than three TTLs
	r, _ := e.c.Acquire(ctx, &quotav1.AcquireRequest{Tenant: e.tenant})
	if r.Granted {
		t.Fatal("stream lease expired although the stream was open")
	}
	st.CloseSend()
	waitFor(t, 3*time.Second, func() bool { return e.leases(t) == 0 }, "not released")
}

func TestSessionReleaseOp(t *testing.T) {
	e := setup(t, config.Tenant{MaxConcurrent: 1, LeaseTTL: time.Minute})
	st, _ := e.c.Session(context.Background())
	st.Send(&quotav1.SessionRequest{RequestId: "1", Op: &quotav1.SessionRequest_Acquire{Acquire: &quotav1.AcquireRequest{Tenant: e.tenant}}})
	r, _ := st.Recv()
	st.Send(&quotav1.SessionRequest{RequestId: "2", Op: &quotav1.SessionRequest_Release{
		Release: &quotav1.ReleaseRequest{Tenant: e.tenant, LeaseId: r.GetAcquire().LeaseId}}})
	r2, _ := st.Recv()
	if !r2.GetRelease().Released {
		t.Fatal(r2)
	}
	if e.leases(t) != 0 {
		t.Fatal("lease still there")
	}
}

// Many streams, each pipelining requests, against a cap of 4.
func TestSessionsNoOverGrant(t *testing.T) {
	const cap = 4
	e := setup(t, config.Tenant{MaxConcurrent: cap, LeaseTTL: time.Minute})
	var held, peak atomic.Int64
	var wg sync.WaitGroup
	deadline := time.Now().Add(1500 * time.Millisecond)
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, err := e.c.Session(context.Background())
			if err != nil {
				t.Error(err)
				return
			}
			for i := 0; time.Now().Before(deadline); i++ {
				st.Send(&quotav1.SessionRequest{RequestId: "a", Op: &quotav1.SessionRequest_Acquire{Acquire: &quotav1.AcquireRequest{Tenant: e.tenant}}})
				resp, err := st.Recv()
				if err != nil {
					t.Error(err)
					return
				}
				a := resp.GetAcquire()
				if !a.Granted {
					continue
				}
				n := held.Add(1)
				for {
					p := peak.Load()
					if n <= p || peak.CompareAndSwap(p, n) {
						break
					}
				}
				held.Add(-1)
				st.Send(&quotav1.SessionRequest{RequestId: "r", Op: &quotav1.SessionRequest_Release{Release: &quotav1.ReleaseRequest{Tenant: e.tenant, LeaseId: a.LeaseId}}})
				if _, err := st.Recv(); err != nil {
					t.Error(err)
					return
				}
			}
			st.CloseSend()
		}()
	}
	wg.Wait()
	t.Logf("peak concurrent leases %d (cap %d)", peak.Load(), cap)
	if peak.Load() > cap {
		t.Fatalf("over-grant: %d", peak.Load())
	}
	waitFor(t, 3*time.Second, func() bool { return e.leases(t) == 0 }, "leaked leases")
}

func waitFor(t *testing.T, d time.Duration, f func() bool, msg string) {
	t.Helper()
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if f() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal(msg)
}
