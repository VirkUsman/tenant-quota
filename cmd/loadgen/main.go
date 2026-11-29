// loadgen drives quotad with N concurrent workers, each doing
// Acquire then Release in a loop, and prints throughput and latency
// percentiles for the Acquire call.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	quotav1 "github.com/VirkUsman/tenant-quota/gen/quota/v1"
)

type result struct {
	acq     []time.Duration
	rel     []time.Duration
	granted int64
	denied  int64
	errs    int64
}

func main() {
	addr := flag.String("addr", "127.0.0.1:9090", "quotad gRPC address")
	mode := flag.String("mode", "unary", "unary or stream")
	workers := flag.Int("workers", 64, "concurrent workers")
	dur := flag.Duration("duration", 10*time.Second, "measured run length")
	warm := flag.Duration("warmup", 2*time.Second, "warmup, not measured")
	tenants := flag.Int("tenants", 4, "spread load over tenants load-0..load-N-1")
	conns := flag.Int("conns", 4, "gRPC connections to spread workers over")
	noLease := flag.Bool("no-lease", false, "token bucket only, skip leases and Release")
	flag.Parse()

	cc := make([]*grpc.ClientConn, *conns)
	for i := range cc {
		c, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatal(err)
		}
		defer c.Close()
		cc[i] = c
	}

	var measuring atomic.Bool
	stop := make(chan struct{})
	results := make([]*result, *workers)
	var wg sync.WaitGroup
	for w := 0; w < *workers; w++ {
		r := &result{}
		results[w] = r
		client := quotav1.NewQuotaClient(cc[w%len(cc)])
		tenant := fmt.Sprintf("load-%d", w%*tenants)
		wg.Add(1)
		go func() {
			defer wg.Done()
			var run func()
			switch *mode {
			case "unary":
				run = unary(client, tenant, *noLease, &measuring, stop, r)
			case "stream":
				run = stream(client, tenant, *noLease, &measuring, stop, r)
			default:
				log.Fatalf("unknown mode %q", *mode)
			}
			run()
		}()
	}

	time.Sleep(*warm)
	measuring.Store(true)
	start := time.Now()
	time.Sleep(*dur)
	measuring.Store(false)
	elapsed := time.Since(start)
	close(stop)
	wg.Wait()

	var acq, rel []time.Duration
	var granted, denied, errs int64
	for _, r := range results {
		acq = append(acq, r.acq...)
		rel = append(rel, r.rel...)
		granted += r.granted
		denied += r.denied
		errs += r.errs
	}
	calls := len(acq) + len(rel)
	fmt.Printf("mode=%s workers=%d conns=%d tenants=%d no_lease=%v duration=%s\n",
		*mode, *workers, *conns, *tenants, *noLease, elapsed.Round(time.Millisecond))
	fmt.Printf("granted=%d denied=%d errors=%d\n", granted, denied, errs)
	fmt.Printf("throughput: %.0f acquires/s, %.0f calls/s (acquire + release)\n",
		float64(len(acq))/elapsed.Seconds(), float64(calls)/elapsed.Seconds())
	pr("acquire", acq)
	pr("release", rel)
	if errs > 0 {
		os.Exit(1)
	}
}

func pr(name string, d []time.Duration) {
	if len(d) == 0 {
		return
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	p := func(q float64) time.Duration { return d[int(float64(len(d)-1)*q)] }
	fmt.Printf("%-8s n=%d p50=%s p90=%s p99=%s p99.9=%s max=%s\n", name, len(d),
		p(.50).Round(time.Microsecond), p(.90).Round(time.Microsecond),
		p(.99).Round(time.Microsecond), p(.999).Round(time.Microsecond), d[len(d)-1].Round(time.Microsecond))
}

func unary(c quotav1.QuotaClient, tenant string, noLease bool, measuring *atomic.Bool, stop chan struct{}, r *result) func() {
	return func() {
		ctx := context.Background()
		for {
			select {
			case <-stop:
				return
			default:
			}
			m := measuring.Load()
			t0 := time.Now()
			resp, err := c.Acquire(ctx, &quotav1.AcquireRequest{Tenant: tenant, Tokens: 1, NoLease: noLease})
			d := time.Since(t0)
			if err != nil {
				if m {
					r.errs++
				}
				continue
			}
			if m {
				r.acq = append(r.acq, d)
				if resp.Granted {
					r.granted++
				} else {
					r.denied++
				}
			}
			if resp.LeaseId != "" {
				t1 := time.Now()
				_, err := c.Release(ctx, &quotav1.ReleaseRequest{Tenant: tenant, LeaseId: resp.LeaseId})
				if m {
					if err != nil {
						r.errs++
					} else {
						r.rel = append(r.rel, time.Since(t1))
					}
				}
			}
		}
	}
}

func stream(c quotav1.QuotaClient, tenant string, noLease bool, measuring *atomic.Bool, stop chan struct{}, r *result) func() {
	return func() {
		st, err := c.Session(context.Background())
		if err != nil {
			log.Fatal(err)
		}
		defer st.CloseSend()
		for {
			select {
			case <-stop:
				return
			default:
			}
			m := measuring.Load()
			t0 := time.Now()
			if err := st.Send(&quotav1.SessionRequest{RequestId: "a", Op: &quotav1.SessionRequest_Acquire{
				Acquire: &quotav1.AcquireRequest{Tenant: tenant, Tokens: 1, NoLease: noLease}}}); err != nil {
				log.Fatal(err)
			}
			resp, err := st.Recv()
			d := time.Since(t0)
			if err != nil || resp.GetAcquire() == nil {
				if m {
					r.errs++
				}
				continue
			}
			a := resp.GetAcquire()
			if m {
				r.acq = append(r.acq, d)
				if a.Granted {
					r.granted++
				} else {
					r.denied++
				}
			}
			if a.LeaseId != "" {
				t1 := time.Now()
				_ = st.Send(&quotav1.SessionRequest{RequestId: "r", Op: &quotav1.SessionRequest_Release{
					Release: &quotav1.ReleaseRequest{Tenant: tenant, LeaseId: a.LeaseId}}})
				_, err := st.Recv()
				if m {
					if err != nil {
						r.errs++
					} else {
						r.rel = append(r.rel, time.Since(t1))
					}
				}
			}
		}
	}
}
