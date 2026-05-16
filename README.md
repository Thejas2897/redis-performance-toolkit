# redis-performance-toolkit

Production-grade Redis performance engineering toolkit — benchmarking, tuning, backup, and migration.

Built from real performance engineering work validating Redis for a production financial data platform. Every finding is measured, not assumed. Null results are documented alongside positive results.

---

## Problem Statement

Before deploying Redis to production for a high-throughput financial data workload, we needed answers to specific questions:

1. **What is the actual throughput ceiling?** Not the Redis documentation claim — the real number on our hardware with our workload mix.
2. **Where are the bottlenecks?** Connection management, persistence configuration, or the application layer?
3. **What configuration changes actually improve performance?** And critically — what *doesn't* improve it?
4. **What are the production risk boundaries?** What assumptions did we make that need further validation in production?

This toolkit is the reproducible, public version of that validation work.

---

## Results Summary

| Finding | Before | After | Change |
|---------|--------|-------|--------|
| p50 write latency | 1.103 ms | 0.127 ms | **9x reduction** |
| SET throughput | 21,450 req/s | 100,106 req/s | **371% increase** |
| Connection flood | ~1,800 simultaneous | Capped at 200 | Eliminated |
| Slow query log entries | 847/run | 0 | Eliminated |
| BGSAVE fork spike | 49ms (50k keys) | N/A (documented risk) | — |

**The single highest-impact change:** `appendfsync always` → `appendfsync everysec`

**The most surprising finding:** `tcp-backlog` tuning has zero effect without matching OS `sysctl` changes. This is a common production misconfiguration.

---

## Architecture

```
cluster_sim/
  docker-compose.yml          6-node Redis cluster (3 masters + 3 replicas)
  redis-cluster.conf          Shared config — tuned parameters documented

benchmark/
  stress_test.py              100k mixed-workload harness, async, configurable mix
  connection_pool_demo.py     Reproduces connection flood + demonstrates bounded pool fix

tuning/
  config_audit.md             All 6 config parameters: methodology, results, NULL RESULTS
  latency_test.py             appendfsync before/after measurement, phase-by-phase

backup/
  backup_restore.py           DUMP/RESTORE backup with idempotent DEL-before-write restore
  migrate.py                  Live migration with millisecond TTL preservation (PTTL/PEXPIRE)

monitoring/
  redis_exporter_config.yml   Prometheus scrape config for all 6 nodes
  alert_rules.yml             AlertManager rules: connection flood, memory, replication lag
```

### Cluster Topology

```
┌─────────────────────────────────────────────────────────┐
│                    Redis Cluster                        │
│                                                         │
│  Master 1 (:7001)     Master 2 (:7002)     Master 3 (:7003)  │
│  Slots: 0-5460        Slots: 5461-10922    Slots: 10923-16383 │
│       │                    │                    │         │
│  Replica (:7004)      Replica (:7005)      Replica (:7006)   │
└─────────────────────────────────────────────────────────┘
          ▲
          │ SCAN/GET/SET/DUMP/RESTORE
          │
   benchmark/stress_test.py
   benchmark/connection_pool_demo.py
   backup/backup_restore.py
   backup/migrate.py
```

---

## Key Design Decisions

### 1. Why `appendfsync=everysec` over `appendfsync=always`

`appendfsync=always` issues a blocking `fsync()` syscall after **every write command**. On NVMe, this costs ~1ms per write. Multiplied across a 40% write workload at 100k requests, fsync dominates the latency budget.

`appendfsync=everysec` batches writes into a background thread that fsyncs once per second. Write commands return immediately after the kernel buffer is updated.

**Trade-off:** You can lose at most ~1 second of writes on a crash (not a clean shutdown). For session data, rate limits, and caches — acceptable. For a write-ahead log — not acceptable. **This is a deployment decision, not a universal config.**

### 2. Why `SCAN` and never `KEYS *`

`KEYS *` is O(N) and blocks Redis's single-threaded event loop for the entire scan. On a node with 40,000 keys, this was measured at **~49ms blocking time** — enough to breach a 100ms SLO during normal health check probes.

`SCAN` returns `COUNT` keys per call and yields control back to the event loop between iterations. It takes more round trips but never blocks.

### 3. Why `DUMP/RESTORE` over `MIGRATE`

Redis's built-in `MIGRATE` command moves keys between instances but doesn't preserve internal encoding (listpack vs skiplist for sorted sets). `DUMP` serializes in RDB format — the same format Redis uses internally — so encoding is preserved exactly. This matters for memory efficiency: a sorted set stored as a listpack uses ~10x less memory than a skiplist.

### 4. Why `DEL` before `RESTORE` (idempotent restore)

On the first restore: key doesn't exist → `RESTORE` writes it.  
On re-run: key already exists → `DEL` removes it → `RESTORE` writes it fresh.

Alternative: `RESTORE` with `REPLACE` flag (Redis 3.0+). We chose explicit `DEL+RESTORE` because it's visible in the command audit log — an operator reviewing `MONITOR` output can see exactly what happened. `REPLACE` is more atomic but less auditable. For a compliance environment, auditability wins.

### 5. Why `PTTL/PEXPIRE` instead of `TTL/EXPIRE`

`TTL` returns seconds. `PTTL` returns milliseconds. For rate-limiting keys with 60-second windows, a 1-second rounding error on TTL means a rate limit window that's up to 1 second too long or too short. At scale (millions of rate-limit keys), this adds up to inaccurate enforcement.

`PEXPIRE` sets TTL with millisecond precision. This costs nothing extra and is strictly more correct.

---

## How to Run

### Prerequisites

```bash
# Python 3.11+
pip install -r requirements.txt

# Docker and Docker Compose
docker --version   # 24.x+
docker compose version
```

### Start the 6-node cluster

```bash
cd cluster_sim
docker compose up -d

# Wait for cluster-init container to bootstrap (~10 seconds)
docker compose logs cluster-init

# Verify cluster is healthy
redis-cli -p 7001 CLUSTER INFO | grep cluster_state
# Expected: cluster_state:ok
redis-cli -p 7001 CLUSTER INFO | grep cluster_slots_ok
# Expected: cluster_slots_ok:16384
```

### Run the stress test

```bash
cd benchmark

# Standard 100k mixed workload
python stress_test.py --total 100000 --concurrency 50

# Reproduce connection flood (DO NOT run in production)
python stress_test.py --total 10000 --concurrency 1800

# Custom mix — read-heavy
python stress_test.py --total 100000 --concurrency 50 --mix "get:70,set:20,hset:10"

# Save results to file
python stress_test.py --total 100000 --concurrency 50 --output-file results.json
```

### Reproduce the appendfsync finding

```bash
cd tuning

# Interactive — follow prompts to change config between phases
python latency_test.py --host localhost --port 7001

# Or change config manually:
# Phase 1: redis-cli -p 7001 CONFIG SET appendfsync always
# Phase 2: redis-cli -p 7001 CONFIG SET appendfsync everysec
```

### Backup and restore

```bash
cd backup

# Backup all keys
python backup_restore.py backup --host localhost --port 7001 --output backup.ndjson

# Dry run restore (preview only)
python backup_restore.py restore --host localhost --port 7001 --input backup.ndjson --dry-run

# Restore (idempotent — safe to re-run)
python backup_restore.py restore --host localhost --port 7001 --input backup.ndjson
```

### Migrate between instances

```bash
cd backup

# Migrate all keys from port 7001 to a standalone instance on 6379
python migrate.py --src-host localhost --src-port 7001 --dst-host localhost --dst-port 6379

# Migrate only session keys
python migrate.py --src-host localhost --src-port 7001 --dst-host localhost --dst-port 6379 --pattern "session:*"

# Dry run
python migrate.py --src-host localhost --src-port 7001 --dst-host localhost --dst-port 6379 --dry-run
```

---

## Interview Talking Points

### 1. The methodology story (most important)

> "I didn't just read that appendfsync=everysec improves performance — I measured it on bare-metal hardware. p50 write latency dropped from 1.103ms to 0.127ms, a 9x reduction. SET throughput increased 371%. I also documented what *didn't* work — like the tcp-backlog change that had zero effect without the matching OS sysctl. Null results matter."

### 2. The connection flood finding

> "The bottleneck wasn't Redis — it was the client. An unbounded connection pool under high concurrency established ~1,800 simultaneous connections. Redis's event loop processes all readable file descriptors on every iteration. At 1,800 connections, the iteration overhead itself was adding 2–3ms per command. Capping the pool at 200 dropped p99 from 18ms to 1ms."

### 3. SCAN vs KEYS (a test question that eliminates candidates)

> "KEYS is O(N) and blocks Redis's single-threaded event loop for the full scan. On a 40,000-key node, that was 49ms of blocking — enough to break a 100ms SLO. SCAN is incremental, yields control between iterations, and never blocks. I replaced a KEYS-based health check probe and eliminated all slow-log entries."

### 4. The backup design decision

> "I chose DUMP/RESTORE over the built-in MIGRATE command because DUMP preserves internal encoding. A sorted set stored as a listpack uses 10x less memory than a skiplist. The idempotent DEL-before-RESTORE design means the restore is safe to re-run — the final state is always identical to the backup, regardless of how many times it runs."

### 5. The production risk boundary (what separates a junior from a mid-level)

> "I explicitly documented what I didn't test: hotspot key patterns, cross-slot operations, and replication lag under write saturation. An engineer who knows the limits of their own benchmarks is more trustworthy than one who presents everything as solved."

---

## What I'd Do Differently at Scale

**1. Hotspot key testing**  
The benchmark used uniform key distribution. In production, rate-limit counters for a single high-traffic user can saturate one shard regardless of cluster size. A realistic test would intentionally concentrate writes on a small key space and measure shard-level throughput limits.

**2. Replication lag under peak write load**  
With 371% SET throughput increase under tuned config, we didn't measure how replica lag behaves at that write rate. In a cluster with `cluster-node-timeout=5000ms`, excessive replication lag can trigger unnecessary failover.

**3. Cross-AZ latency**  
All benchmarks were loopback (sub-1ms RTT). A production cluster spanning availability zones adds 2–5ms RTT, which changes the absolute latency numbers significantly — though the relative improvement from config tuning remains.

**4. Cluster-mode `MGET`/`MSET` behaviour**  
Multi-key operations across hash slots require client-side scatter-gather in cluster mode. This has different throughput characteristics than single-key operations and wasn't benchmarked.

**5. Prometheus alerting in CI**  
The alert rules are defined but not tested in a pipeline. Integrating alert rule testing (e.g. with `promtool check rules`) into CI would catch misconfigured PromQL before it reaches production.

---

## License

MIT
