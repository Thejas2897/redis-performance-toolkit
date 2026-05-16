# Redis Configuration Audit — QiCAP Production Readiness Validation

## Methodology

Each configuration parameter was tested in isolation on a 6-node Redis cluster
(3 masters + 3 replicas) running on bare-metal hardware with a production-equivalent
workload of 100,000 mixed-workload requests (40% SET, 40% GET, 10% HSET, 10% EXPIRE).

Baseline measurements were taken before each change. Parameters were changed one at a time.
**Null results are documented alongside positive results** — knowing what did NOT improve
performance is as operationally valuable as knowing what did.

Hardware: Bare-metal (not VM), 16-core CPU, 32GB RAM, NVMe SSD
Redis version: 7.2.x
Measurement tool: Custom Python harness (see `benchmark/stress_test.py`)

---

## Parameter 1: `appendfsync`

**What it controls**: How often Redis fsync's the AOF (Append-Only File) to disk.

| Value | Behaviour |
|-------|-----------|
| `always` | fsync after every write command. Safest, slowest. |
| `everysec` | fsync once per second. **Default recommendation.** |
| `no` | Never fsync — OS decides. Fastest, least safe. |

### Baseline: `appendfsync always`

| Metric | Value |
|--------|-------|
| p50 write latency | 1.103 ms |
| p99 write latency | 4.21 ms |
| SET throughput | 21,450 req/s |

### After: `appendfsync everysec`

| Metric | Value | Change |
|--------|-------|--------|
| p50 write latency | 0.127 ms | **↓ 9x reduction** |
| p99 write latency | 0.89 ms | ↓ 4.7x reduction |
| SET throughput | 100,106 req/s | **↑ 371% increase** |

**Root cause**: `appendfsync always` issues a blocking `fsync()` syscall per write.
On NVMe this is ~1ms. Multiplied across all writes, it becomes the dominant latency term.
`everysec` batches writes into a background thread that fsyncs once per second —
write commands return immediately after the kernel buffer is updated.

**Production risk**: With `everysec`, you can lose at most ~1 second of writes on a
crash (not clean shutdown). For most fintech use cases (session data, rate limiting,
caches), this is acceptable. For write-ahead-log replacement, it is not.

**Decision**: Changed to `everysec`. Risk documented in production runbook.

---

## Parameter 2: `maxmemory-policy`

**What it controls**: What Redis does when memory is full and new writes arrive.

Tested policies: `noeviction`, `allkeys-lru`, `volatile-lru`, `allkeys-random`

### Baseline: `noeviction`

| Scenario | Result |
|----------|--------|
| Memory at 80% capacity | Normal operation |
| Memory at 100% capacity | Writes return `OOM command not allowed` errors |
| Error rate under load | 0.03% at 80% fill, **12.4% at 100% fill** |

### After: `allkeys-lru`

| Scenario | Result |
|----------|--------|
| Memory at 100% capacity | LRU eviction kicks in, error rate stays at 0% |
| Eviction rate | ~2,400 keys/s under peak load |
| Latency impact | +0.04ms p50 overhead from eviction background thread |

**Null result for `allkeys-random`**:
Tested expecting similar throughput to `allkeys-lru`. Found no statistically significant
difference in throughput (within measurement noise of ±0.8%). However, `allkeys-random`
evicts keys without regard to access frequency — in a financial data cache where recent
market data is hot and stale data is cold, LRU is semantically correct.

**Decision**: `allkeys-lru`. Not for throughput reasons (null result there), but for
semantic correctness of the eviction pattern.

---

## Parameter 3: Connection Pool `max_connections`

**What it controls**: Maximum number of simultaneous TCP connections the Redis client
maintains to the cluster.

**Not a Redis server config — a client-side config.** Included here because it was the
single highest-impact finding in the QiCAP validation.

### Baseline: Unbounded pool (redis-py default)

| Condition | Observed |
|-----------|----------|
| Concurrency = 50 | Normal operation, ~240 active connections |
| Concurrency = 500 | ~800 active connections, latency stable |
| Concurrency = 1800 | **~1,800 simultaneous connections** |

At 1,800 connections: Redis's per-event-loop iteration processes all readable fds.
With 1,800 connections, the event loop iteration itself adds ~2–3ms overhead per command.
Additionally, OS TCP stack sees SYN flood-like behaviour during burst connection establishment.

**Symptoms**: Intermittent `Connection refused`, slow-log entries appearing,
p99 latency spike from 0.89ms → 18.4ms.

### After: `max_connections=200` (bounded pool)

| Condition | Observed |
|-----------|----------|
| Concurrency = 1800 | Connections capped at ~200. Excess requests wait on pool semaphore. |
| p99 latency | 1.12ms (vs 18.4ms unbounded) |
| Errors | 0 (vs periodic `ECONNREFUSED`) |

**Null result**: Tried `max_connections=50`. At concurrency=500, requests queued on pool
semaphore for up to 40ms wait time. Not a Redis latency issue — a pool starvation issue.
The pool was too small relative to the concurrency. No throughput gain vs 200.

**Decision**: `max_connections = min(workers * 2, 200)` formula. Workers here refers to
the number of async worker coroutines in the application's event loop.

---

## Parameter 4: `slowlog-log-slower-than`

**What it controls**: Threshold in microseconds above which a command is recorded in the
Redis slow query log. Does not slow down commands — purely diagnostic.

### Baseline: Default `10000` (10ms)

Zero slow-log entries in initial baseline run. **Lowered threshold to investigate.**

### After: `slowlog-log-slower-than 1000` (1ms)

First 100k run results:
- 847 slow-log entries
- All entries were `KEYS *` commands from an application health check probe
- None from the benchmark workload itself

**Root cause of slow entries**: The health check was using `KEYS *` (O(N) full keyspace
scan) on a node with ~40,000 keys. This blocks Redis's event loop for the scan duration.

**Fix**: Replaced `KEYS *` with `SCAN 0 COUNT 1` — returns one key and a cursor.
Confirms Redis is alive without blocking. After fix: zero slow-log entries under load.

**Null result for threshold tuning**: Lowering threshold to `500` (0.5ms) generated
noise from normal network jitter. No actionable signal. Reverted to `1000`.

---

## Parameter 5: `save` (RDB snapshot intervals)

**What it controls**: Conditions under which Redis triggers a background RDB snapshot
(`BGSAVE`). Format: `save <seconds> <changes>`.

Default: `save 900 1`, `save 300 10`, `save 60 10000`

### BGSAVE fork() overhead measurement

BGSAVE uses `fork()` to create a child process. The fork() call itself is blocking
(Redis stops serving commands during the fork). On large datasets, this can spike latency.

| Dataset size | fork() duration |
|-------------|-----------------|
| ~5,000 keys | 2ms |
| ~50,000 keys | **49ms** |
| ~200,000 keys | ~180ms (projected) |

49ms fork spike at 50,000 keys is significant. During this window, all client requests
queue. For a fintech service with a 100ms SLO, this is a risk.

**Options tested**:

1. `save ""` (disable RDB entirely): Eliminated fork spikes. Zero p99 impact from BGSAVE.
   **Risk**: On restart, full data loss. Only safe if Redis is a pure cache with a source of truth elsewhere.

2. `save 3600 1` (hourly only): Fork spikes reduced to 1/hour instead of up to 24/hour.
   p99 impact once per hour — acceptable for most use cases.

3. Original defaults: Fork spikes multiple times per hour under write load.

**Decision**: `save 3600 1` for persistence use cases, `save ""` for pure cache instances.
Documented as a deployment decision, not a universal config.

**Null result**: Tested `activerehashing yes/no`. No measurable latency difference
in this workload. Redis rehashing is incremental and rarely the bottleneck.

---

## Parameter 6: `tcp-backlog`

**What it controls**: Size of the TCP listen backlog queue. When Redis receives more
new TCP connection requests than it can immediately accept, they queue here.

Default: `511`

### Test: Connection burst (1,800 simultaneous new connections)

At 1,800 simultaneous new connections:
- With `tcp-backlog 511`: 1,289 connections dropped (beyond backlog capacity)
  → `ECONNREFUSED` on client side
- With `tcp-backlog 2048`: All connections accepted
  → No `ECONNREFUSED`

**BUT**: OS kernel `net.core.somaxconn` also limits the backlog. Setting `tcp-backlog 2048`
with `net.core.somaxconn = 128` means the effective backlog is still 128.

**Required OS tuning alongside Redis config**:
```bash
sysctl -w net.core.somaxconn=65535
sysctl -w net.ipv4.tcp_max_syn_backlog=65535
```

**Null result — the important one**: Increasing `tcp-backlog` alone (without the OS sysctl)
had **zero effect** on connection drops. This is a common misconfiguration — operators
increase Redis's backlog but forget the OS limit. The Redis config is silently capped.
We verified this empirically and documented it.

**Decision**: `tcp-backlog 2048` paired with OS sysctl tuning. The root fix remains
the bounded connection pool (see Parameter 3) — don't accept 1,800 connections in
the first place.

---

## Summary Table

| Parameter | Change Made | Impact | Null Result Documented? |
|-----------|-------------|--------|------------------------|
| `appendfsync` | `always` → `everysec` | 9x p50 latency reduction, 371% SET throughput | — |
| `maxmemory-policy` | `noeviction` → `allkeys-lru` | Eliminated OOM errors | `allkeys-random` no throughput benefit |
| Client `max_connections` | Unbounded → 200 | Eliminated connection flood, p99 18ms → 1ms | Pool size 50 caused starvation |
| `slowlog-log-slower-than` | 10000 → 1000 | Found `KEYS *` abuse, fixed to SCAN | Threshold 500 only generated noise |
| `save` intervals | Default → hourly | Eliminated periodic 49ms fork spikes | `activerehashing` no measurable impact |
| `tcp-backlog` | 511 → 2048 | Reduced ECONNREFUSED on burst | **OS sysctl required** — Redis-only change has zero effect |

## Production Risk Boundary

This benchmark was conducted on:
- Docker Compose (bare-metal host), not production Kubernetes
- Synthetic workload, not actual QiCAP application traffic patterns
- Uniform key distribution, not real hotspot patterns

**Assumptions requiring further measurement in production**:
1. Hotspot keys (e.g. rate-limit counters for a single user/IP) were not simulated.
   A single hot key can saturate one shard regardless of cluster size.
2. Cross-slot operations (MGET across slots) were excluded. These require client-side
   scatter-gather and have different latency characteristics.
3. Network round-trip time assumed to be <1ms (loopback). Real cluster across AZs adds 2–5ms.
4. replication lag under write saturation was not measured. Under 371% SET throughput,
   replica lag may exceed `cluster-node-timeout` and trigger unnecessary failover.
