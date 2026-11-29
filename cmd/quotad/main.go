// quotad is the tenant quota service: gRPC on one port, Prometheus metrics
// and a health check on another.
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	quotav1 "github.com/VirkUsman/tenant-quota/gen/quota/v1"
	"github.com/VirkUsman/tenant-quota/internal/config"
	"github.com/VirkUsman/tenant-quota/internal/limiter"
	"github.com/VirkUsman/tenant-quota/internal/server"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	grpcAddr := flag.String("grpc", env("QUOTA_GRPC_ADDR", ":9090"), "gRPC listen address")
	httpAddr := flag.String("http", env("QUOTA_HTTP_ADDR", ":9091"), "metrics and health listen address")
	redisAddr := flag.String("redis", env("QUOTA_REDIS_ADDR", "127.0.0.1:6379"), "Redis address")
	cfgPath := flag.String("config", env("QUOTA_CONFIG", "quota.yaml"), "tenant config file (reloaded on SIGHUP)")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	var cur atomic.Pointer[config.Config]
	cur.Store(cfg)
	getCfg := func() *config.Config { return cur.Load() }

	rdb := redis.NewClient(&redis.Options{Addr: *redisAddr, PoolSize: 64, MinIdleConns: 8})
	defer rdb.Close()

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := server.NewMetrics(reg)
	lim := limiter.New(rdb, getCfg)

	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatal(err)
	}
	gs := grpc.NewServer()
	quotav1.RegisterQuotaServer(gs, server.New(lim, getCfg, m))

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := lim.Ping(ctx); err != nil {
			http.Error(w, "redis: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	hs := &http.Server{Addr: *httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		if err := hs.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	go func() {
		log.Printf("quotad: grpc %s, http %s, redis %s", lis.Addr(), *httpAddr, *redisAddr)
		if err := gs.Serve(lis); err != nil {
			log.Fatal(err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	for s := range sig {
		if s == syscall.SIGHUP {
			if n, err := config.Load(*cfgPath); err != nil {
				log.Printf("reload failed, keeping old config: %v", err)
			} else {
				cur.Store(n)
				log.Printf("config reloaded: %d tenants", len(n.Tenants))
			}
			continue
		}
		break
	}
	log.Print("shutting down")
	done := make(chan struct{})
	go func() { gs.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		gs.Stop()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = hs.Shutdown(ctx)
}
