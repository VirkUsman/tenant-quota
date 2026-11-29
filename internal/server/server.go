// Package server exposes the limiter over gRPC.
package server

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	quotav1 "github.com/VirkUsman/tenant-quota/gen/quota/v1"
	"github.com/VirkUsman/tenant-quota/internal/config"
	"github.com/VirkUsman/tenant-quota/internal/limiter"
)

// maxInFlightPerStream bounds how many requests one stream may have running at once.
const maxInFlightPerStream = 64

// Server implements quotav1.QuotaServer.
type Server struct {
	quotav1.UnimplementedQuotaServer
	lim *limiter.Limiter
	cfg func() *config.Config
	m   *Metrics
}

// New builds the service. m may be nil.
func New(lim *limiter.Limiter, cfg func() *config.Config, m *Metrics) *Server {
	return &Server{lim: lim, cfg: cfg, m: m}
}

func (s *Server) observe(method, result string, start time.Time) {
	if s.m == nil {
		return
	}
	s.m.Requests.WithLabelValues(method, result).Inc()
	s.m.Duration.WithLabelValues(method).Observe(time.Since(start).Seconds())
}

func (s *Server) tenantResult(tenant, result string) {
	if s.m == nil {
		return
	}
	if _, ok := s.cfg().Tenants[tenant]; !ok {
		tenant = "other"
	}
	s.m.TenantResults.WithLabelValues(tenant, result).Inc()
}

func resultName(d limiter.Decision) string {
	if d.Granted {
		return "granted"
	}
	switch d.Reason {
	case limiter.ReasonRate:
		return "denied_rate"
	case limiter.ReasonConcurrency:
		return "denied_concurrency"
	case limiter.ReasonCostExceedsBurst:
		return "denied_cost"
	}
	return "denied"
}

func toProto(d limiter.Decision) *quotav1.AcquireResponse {
	r := &quotav1.AcquireResponse{
		Granted:         d.Granted,
		LeaseId:         d.LeaseID,
		RemainingTokens: d.Remaining,
		RetryAfter:      durationpb.New(d.RetryAfter),
	}
	switch d.Reason {
	case limiter.ReasonRate:
		r.DenyReason = quotav1.DenyReason_DENY_REASON_RATE
	case limiter.ReasonConcurrency:
		r.DenyReason = quotav1.DenyReason_DENY_REASON_CONCURRENCY
	case limiter.ReasonCostExceedsBurst:
		r.DenyReason = quotav1.DenyReason_DENY_REASON_COST_EXCEEDS_BURST
	}
	return r
}

func toStatus(err error) error {
	switch {
	case errors.Is(err, limiter.ErrBadTenant):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		return status.Error(codes.Unavailable, "quota backend unavailable")
	}
}

func (s *Server) acquire(ctx context.Context, method string, r *quotav1.AcquireRequest) (*quotav1.AcquireResponse, error) {
	start := time.Now()
	d, err := s.lim.Acquire(ctx, r.GetTenant(), r.GetTokens(), !r.GetNoLease())
	if err != nil {
		res := "error"
		if errors.Is(err, limiter.ErrBadTenant) {
			res = "invalid"
		}
		s.observe(method, res, start)
		return nil, toStatus(err)
	}
	s.observe(method, resultName(d), start)
	s.tenantResult(r.GetTenant(), resultName(d))
	return toProto(d), nil
}

// Acquire implements quotav1.QuotaServer.
func (s *Server) Acquire(ctx context.Context, r *quotav1.AcquireRequest) (*quotav1.AcquireResponse, error) {
	return s.acquire(ctx, "Acquire", r)
}

func (s *Server) release(ctx context.Context, method string, r *quotav1.ReleaseRequest) (*quotav1.ReleaseResponse, error) {
	start := time.Now()
	if r.GetLeaseId() == "" {
		s.observe(method, "invalid", start)
		return nil, status.Error(codes.InvalidArgument, "lease_id required")
	}
	ok, err := s.lim.Release(ctx, r.GetTenant(), r.GetLeaseId())
	if err != nil {
		s.observe(method, "error", start)
		return nil, toStatus(err)
	}
	s.observe(method, "ok", start)
	return &quotav1.ReleaseResponse{Released: ok}, nil
}

// Release implements quotav1.QuotaServer.
func (s *Server) Release(ctx context.Context, r *quotav1.ReleaseRequest) (*quotav1.ReleaseResponse, error) {
	return s.release(ctx, "Release", r)
}

// Renew implements quotav1.QuotaServer.
func (s *Server) Renew(ctx context.Context, r *quotav1.RenewRequest) (*quotav1.RenewResponse, error) {
	start := time.Now()
	if r.GetLeaseId() == "" {
		s.observe("Renew", "invalid", start)
		return nil, status.Error(codes.InvalidArgument, "lease_id required")
	}
	ok, err := s.lim.Renew(ctx, r.GetTenant(), r.GetLeaseId())
	if err != nil {
		s.observe("Renew", "error", start)
		return nil, toStatus(err)
	}
	s.observe("Renew", "ok", start)
	return &quotav1.RenewResponse{Renewed: ok}, nil
}

// streamLeases tracks the leases one stream holds and keeps them alive.
type streamLeases struct {
	s      *Server
	mu     sync.Mutex
	closed bool
	held   map[string]*held
}

type held struct {
	tenant string
	timer  *time.Timer
}

func (sl *streamLeases) add(tenant, id string) {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	if sl.closed {
		return
	}
	h := &held{tenant: tenant}
	every := sl.s.lim.LeaseTTL(tenant) / 3
	var tick func()
	tick = func() {
		sl.mu.Lock()
		cur, ok := sl.held[id]
		sl.mu.Unlock()
		if !ok || cur != h {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), every+time.Second)
		alive, err := sl.s.lim.Renew(ctx, tenant, id)
		cancel()
		sl.mu.Lock()
		defer sl.mu.Unlock()
		if sl.closed || sl.held[id] != h {
			return
		}
		if err == nil && !alive {
			delete(sl.held, id) // expired on the server, nothing left to keep
			sl.s.gauge(-1)
			return
		}
		h.timer.Reset(every) // on a Redis error, try again next interval
	}
	h.timer = time.AfterFunc(every, tick)
	sl.held[id] = h
	sl.s.gauge(1)
}

func (sl *streamLeases) forget(id string) {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	if h, ok := sl.held[id]; ok {
		h.timer.Stop()
		delete(sl.held, id)
		sl.s.gauge(-1)
	}
}

// closeAll stops renewing and releases whatever is still held.
func (sl *streamLeases) closeAll() {
	sl.mu.Lock()
	sl.closed = true
	left := sl.held
	sl.held = nil
	for _, h := range left {
		h.timer.Stop()
	}
	sl.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for id, h := range left {
		// Best effort. If Redis is down the lease TTL is the backstop.
		_, _ = sl.s.lim.Release(ctx, h.tenant, id)
		sl.s.gauge(-1)
		if sl.s.m != nil {
			sl.s.m.StreamCleanup.Inc()
		}
	}
}

func (s *Server) gauge(d float64) {
	if s.m != nil {
		s.m.StreamLeases.Add(d)
	}
}

// Session implements quotav1.QuotaServer.
func (s *Server) Session(stream quotav1.Quota_SessionServer) error {
	if s.m != nil {
		s.m.ActiveStreams.Inc()
		defer s.m.ActiveStreams.Dec()
	}
	ctx := stream.Context()
	sl := &streamLeases{s: s, held: map[string]*held{}}
	var wg sync.WaitGroup
	defer func() {
		wg.Wait() // let in-flight acquires finish so their leases are tracked
		sl.closeAll()
	}()

	var sendMu sync.Mutex
	send := func(r *quotav1.SessionResponse) {
		sendMu.Lock()
		defer sendMu.Unlock()
		_ = stream.Send(r)
	}
	sem := make(chan struct{}, maxInFlightPerStream)

	for {
		req, err := stream.Recv()
		if err != nil {
			if err == io.EOF || ctx.Err() != nil {
				return nil
			}
			return err
		}
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			resp := &quotav1.SessionResponse{RequestId: req.GetRequestId()}
			switch op := req.GetOp().(type) {
			case *quotav1.SessionRequest_Acquire:
				r, err := s.acquire(ctx, "Session.Acquire", op.Acquire)
				if err != nil {
					resp.Result = &quotav1.SessionResponse_Error{Error: status.Convert(err).Message()}
					break
				}
				if r.GetLeaseId() != "" {
					sl.add(op.Acquire.GetTenant(), r.GetLeaseId())
				}
				resp.Result = &quotav1.SessionResponse_Acquire{Acquire: r}
			case *quotav1.SessionRequest_Release:
				r, err := s.release(ctx, "Session.Release", op.Release)
				if err != nil {
					resp.Result = &quotav1.SessionResponse_Error{Error: status.Convert(err).Message()}
					break
				}
				sl.forget(op.Release.GetLeaseId())
				resp.Result = &quotav1.SessionResponse_Release{Release: r}
			default:
				resp.Result = &quotav1.SessionResponse_Error{Error: "request has no op"}
			}
			send(resp)
		}()
	}
}
