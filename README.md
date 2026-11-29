# tenant-quota

A quota service for multi-tenant systems. Callers ask "may tenant X do this
now?" over gRPC and get a yes or a no with a retry hint. It enforces two
limits per tenant:

- a **token bucket** (rate and burst), and
- a **concurrency cap** held as leases that expire on their own if the holder dies.

State lives in Redis. The service itself keeps none, so you can run as many
`quotad` processes as you like against one Redis and they all enforce the same limits.

## API

`proto/quota/v1/quota.proto`

| RPC | What it does |
|---|---|
| `Acquire(tenant, tokens, no_lease)` | Spends tokens and takes a lease if the tenant has a concurrency limit. Both succeed or neither is taken. A refusal is a normal response (`granted=false`, a reason, `retry_after`), not a gRPC error. |
| `Release(tenant, lease_id)` | Gives a lease back. Releasing a lease that is gone returns `released=false`. |
| `Renew(tenant, lease_id)` | Pushes a live lease's expiry out by its TTL. An expired lease cannot be renewed. |
| `Session(stream)` | Bidirectional stream carrying Acquire and Release with a `request_id`. Leases taken on a stream are renewed by the server while it is open and released when it closes, cleanly or not. |

Bad tenant names and empty lease ids are `InvalidArgument`. A Redis failure is `Unavailable`.
The service fails closed: if it cannot ask Redis it does not grant.

Config is per tenant (`quota.yaml`, reloaded on `SIGHUP`):

```yaml
default: {rate: 100, burst: 200, max_concurrent: 20, lease_ttl: 30s}
tenants:
  acme: {rate: 1000, burst: 2000, max_concurrent: 100, lease_ttl: 10s}
```

## Architecture

```
 clients ──gRPC──> quotad ──EVALSHA──> Redis
                     │                  tq:{tenant}:bucket   hash  (micro-tokens, timestamp)
                     └─ :9091 /metrics  tq:{tenant}:leases   zset  (lease id -> expiry ms)
                              /healthz
```

**One script per decision.** `Acquire` is a single Lua script. It reads the
bucket, purges expired leases, checks both limits, and only then writes. Redis
runs a script without interleaving anything else, so two callers can never both
see the last token or the last lease slot. A refused call changes nothing: a
concurrency refusal spends no tokens, a rate refusal takes no lease.

**Time comes from Redis.** Refill and lease expiry are computed from the Redis
`TIME` command inside the script. Client and server clocks are never compared,
so skewed hosts cannot hand out extra tokens or keep a lease alive too long.
Redis's own clock can still step backwards (a failover to a replica whose clock
is behind, or an NTP step). The script then restarts the refill from the new
"now" instead of waiting for the clock to pass the stored timestamp again, so
the tenant loses at most the refill for the backward gap. Lease expiry scores
are not rewritten: after a backward step leases live longer than their TTL by
the size of the step, which errs on the side of holding the slot.

**Integer tokens.** The bucket stores micro-tokens as integers and refills by
`elapsed_microseconds * rate`. There is no float accumulation, and a very low
rate still refills (the timestamp only moves when at least one micro-token was added).
The stored count is capped to the current burst on every call, so a reload that
lowers burst takes effect at once. Expiry and retry times are capped at 30 days,
which keeps a tiny rate with a large burst from producing a number `PEXPIRE`
rejects. The cost of that cap: a bucket that needs more than 30 days to refill
is forgotten after 30 idle days and comes back full.

**Leases are a sorted set scored by expiry.** Count live leases with
`ZREMRANGEBYSCORE` then `ZCARD`. A crashed client costs nothing but its TTL.
There is no sweeper process.

**Hash tags.** Both keys of a tenant share a `{tenant}` hash tag, so they land
on one slot and the script also works on Redis Cluster (not tested here).

**Streams.** A `Session` stream tracks the leases it granted and renews each at
a third of its TTL. When the stream ends, for any reason, it releases them. If
Redis is unreachable at that moment, the TTL is the backstop.

**Metrics** (`:9091/metrics`): `tenantquota_requests_total{method,result}`,
`tenantquota_tenant_decisions_total{tenant,result}`,
`tenantquota_request_duration_seconds{method}`, `tenantquota_active_streams`,
`tenantquota_stream_leases`, `tenantquota_stream_leases_released_on_close_total`.
The `tenant` label is only filled for tenants named in the config. Everyone else is
counted as `other`, so a client inventing tenant names cannot create unbounded series.

## Trade-offs

- **Redis is the single point of truth and of failure.** Every call is one Redis
  round trip. If Redis is down the service refuses everything (fail closed). A
  fail-open mode would be easy to add but I did not, because a quota that silently
  stops enforcing is worse for most callers than one that says "unavailable".
- **No replication safety.** With an async replica and a failover, a few recent
  grants can be lost and re-granted. Run Redis with persistence and accept this,
  or use a different store if you need hard guarantees.
- **A lease is not a lock.** It limits how many holders there are, not what they
  do. A holder that stalls past its TTL loses the slot and may still be working.
  Renew often, or size the TTL for your slowest operation.
- **TTL is the only crash detector for unary leases.** A client that dies
  without releasing holds a slot for up to `lease_ttl`. Use `Session` if you
  want the server to notice a dropped connection at once.
- **Stream cancellation can race an in-flight Acquire.** If a stream is cancelled
  while its Acquire script is already running, that one lease is not tracked and
  expires by TTL instead of being released at close.
- **Tenant config is a file.** Reload is `SIGHUP`, per process. There is no
  shared config store, so rolling a change across instances is your deploy's job.
- **One key pair per tenant.** A tenant with enormous traffic puts all of it on
  one Redis slot. A single Redis handles on the order of 100k simple commands/s
  on this machine (see below), which is well above what these runs reach.
- **Denied calls still cost a round trip.** There is no local cache of "this
  tenant is empty". It would cut load but would break the exactness the tests check.

## Review findings

Each row has a test in `internal/limiter/review_test.go` that failed before the fix.

| What | Why it mattered | Fix |
|---|---|---|
| Stored tokens were only capped to the burst when a refill added something | After a reload lowered burst from 100 to 5, 7 calls in a row were granted (the test sends 50 at a rate of 0.001/s) | Cap on every call |
| A stored timestamp in the future (Redis clock stepped back) was kept and elapsed clamped to zero | No refill at all until Redis's clock passed the old timestamp: a one hour step meant one hour of refusals for that tenant. The test saw a refusal 50 ms after the step at 1000 tokens/s | Rebase the timestamp to now, and persist that on a refusal too |
| Refill time for the key's `PEXPIRE` was `burst / rate` with no bound | Rate 1e-9 with burst 2^31 made `PEXPIRE` fail with "value is not an integer or out of range". Lua scripts are not rolled back, so the `HSET` that spent the tokens had already run and the caller got an error | Expiry and retry capped at 30 days |
| CI never ran: `QUOTA_TEST_REDIS` used `job.services` in job-level `env` | GitHub rejects the `job` context there, so every push failed in 0 s with "workflow file issue" | The variable moved into the test step |

Checked and left as is: the acquire script is one `EVALSHA`, so the bucket and
lease checks are atomic and a refusal writes nothing (apart from the clock
rebase above); refill is integer micro-tokens times rate with no accumulation of
float error; retry times are correct to the millisecond; a lease that expires
between the client's last use and its `Release` reports `false` and is still
removed; the bucket key's TTL is the time to refill plus one second and the
lease set's TTL follows the longest lease, so idle tenants leave nothing behind.
Redis failure is fail closed and `TestBackendDownIsUnavailable` covers it.

## Run it

```sh
docker compose up --build        # redis + quotad on :9090 (gRPC) and :9091 (metrics)
curl localhost:9091/healthz
```

Without Docker for quotad: `go build -o bin/quotad ./cmd/quotad && ./bin/quotad -redis 127.0.0.1:6379 -config quota.yaml`.
Flags also read `QUOTA_GRPC_ADDR`, `QUOTA_HTTP_ADDR`, `QUOTA_REDIS_ADDR`, `QUOTA_CONFIG`.

Regenerate the protobuf code with `make proto` (needs `buf`, `protoc-gen-go`, `protoc-gen-go-grpc`; versions in the Makefile). The generated code is committed and CI checks it is current.

## Tests

```sh
go test -race -count=1 ./...
```

The tests run against a real Redis. If `QUOTA_TEST_REDIS=host:port` is set
(CI does this with a service container) that Redis is used. Otherwise the tests
run `docker run redis:7.4-alpine` on a random host port and remove the
container when they finish. With neither, the integration tests skip.

24 tests, all passing with `-race` (macOS, Apple Silicon, Redis 7.4 in Docker via Colima). The ones that matter:

| Test | What it proves |
|---|---|
| `TestNoOverGrantTokens` | 64 goroutines hit one bucket (burst 500, 200/s) for 1.5 s. Grants never exceed `burst + rate * elapsed`. Last run: 793 granted of at most 801. |
| `TestNoOverGrantConcurrency` | 64 goroutines over two limiter instances share a cap of 5. Peak leases held at once is 5, never 6, and nothing leaks. Last run: 2401 grants. |
| `TestSessionsNoOverGrant` | The same, through 32 gRPC streams. |
| `TestLeaseExpiry`, `TestRenewKeepsLeaseAlive` | A lease dies at its TTL and frees the slot. An expired lease cannot be renewed or released back to life. Renewals keep one alive past its TTL. |
| `TestFailedRateCheckTakesNoLease`, `TestFailedConcurrencyCheckSpendsNoTokens` | A refusal takes nothing. |
| `TestSessionAbortReleases`, `TestSessionKeepsLeaseAliveBeyondTTL` | A cancelled stream frees its leases. An open stream keeps its leases alive for several TTLs. |

The concurrency tests decrement their own counter before calling Release, so the
counter can only under-count live leases. A peak at or below the cap is therefore a real bound.

## Load test

`cmd/loadgen` runs N workers, each doing Acquire then Release in a loop over
unary calls or one stream per worker, and prints throughput and latency percentiles.

```sh
go build -o bin/quotad ./cmd/quotad && go build -o bin/loadgen ./cmd/loadgen
docker run -d --rm --name tq-bench -p 127.0.0.1::6379 redis:7.4-alpine
./bin/quotad -redis "$(docker port tq-bench 6379/tcp | head -1)" -grpc 127.0.0.1:19090 -http 127.0.0.1:19091 &
./bin/loadgen -addr 127.0.0.1:19090 -mode unary -workers 64 -duration 10s -warmup 2s
```

Measured on one Apple Silicon Mac (10 cores) with quotad, loadgen and Redis all
on the same machine. Redis runs in a Colima VM, so every call crosses the VM's
port forward. 10 s runs after a 2 s warmup, 64 workers over 4 connections and 4
tenants with limits high enough that nothing was denied.

| Run | Acquires/s | Acquire p50 | p99 | p99.9 |
|---|---|---|---|---|
| unary, Acquire + Release, 64 workers | 12,354 | 2.42 ms | 6.44 ms | 12.05 ms |
| stream, Acquire + Release, 64 workers | 11,982 | 2.54 ms | 5.28 ms | 10.67 ms |
| unary, tokens only (no lease), 64 workers | 24,222 | 2.55 ms | 4.79 ms | 7.49 ms |
| unary, Acquire + Release, 1 worker | 634 | 0.66 ms | 3.59 ms | 6.94 ms |

Rerun after the script changes, same commands, load average about 4 to 5:

| Run | Acquires/s | Acquire p50 | p99 | p99.9 |
|---|---|---|---|---|
| unary, Acquire + Release, 64 workers | 15,704 | 2.01 ms | 3.30 ms | 3.90 ms |
| unary, tokens only (no lease), 64 workers | 30,957 | 2.02 ms | 3.38 ms | 4.01 ms |

These are higher than the first table because the machine was less loaded, not
because the script got faster: the change adds one `math.min` per call.

Release latency in each run matched Acquire within a few percent. In the
lease runs the service handled about 24,700 calls/s (Acquire plus Release).

Read these with care:

- The machine was busy. Load average was 9 to 12 on 10 cores during the runs
  because other work was running on it, so p99 and p99.9 are noisy and the
  absolute numbers are a floor, not a ceiling.
- Everything shares CPU: loadgen, quotad and the Redis VM compete with each other.
- A baseline with `redis-benchmark -t ping -c 50` inside the container gave
  about 123,000 req/s with p50 0.22 ms, so Redis was not the limit. The
  Docker port forward and CPU contention account for much of the 0.66 ms single-worker p50.
- With a lease, one Acquire runs a heavier script (ZREMRANGEBYSCORE, ZCARD, ZADD, HSET)
  and is followed by a Release, which is why acquires/s is about half of the tokens-only run.
- Streams did not beat unary calls here. The cost is in the Redis round trip, not gRPC framing.

## Layout

```
proto/quota/v1/    API definition        internal/limiter/   Lua scripts and Go wrapper
gen/quota/v1/      generated code        internal/server/    gRPC service, streams, metrics
cmd/quotad/        the service           internal/config/    YAML tenant config
cmd/loadgen/       load test tool        internal/testredis/ Redis for tests
```

MIT licensed.
