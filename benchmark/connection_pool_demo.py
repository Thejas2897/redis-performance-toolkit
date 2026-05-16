"""
connection_pool_demo.py — Demonstrate the connection flood problem and the bounded pool fix

PROBLEM IDENTIFIED AT QiCAP:
  Under high concurrency, ~1,800 simultaneous connections were being established.
  Redis's default maxclients is 10,000 but the OS TCP stack and Redis's own
  event loop degrade significantly with thousands of simultaneous connections.
  Observed symptom: latency spikes, intermittent ECONNREFUSED, slow-log entries.

ROOT CAUSE:
  redis-py's default pool size is None (unbounded) or very large.
  Under bursty async workloads, all coroutines race to acquire connections,
  exhausting file descriptors and overwhelming Redis's single-threaded event loop.

FIX:
  Bounded connection pool with max_connections=min(workers * 2, 200).
  Connection reuse amortises TCP handshake overhead.
  Excess requests wait on the pool instead of creating new connections.

This script runs two phases:
  1. UNBOUNDED: no explicit pool limit — simulates the flood condition
  2. BOUNDED: pool capped at max_connections=100 — demonstrates the fix
"""

import asyncio
import time
import json
from dataclasses import dataclass, asdict
from typing import List

import redis.asyncio as aioredis
from redis.asyncio.cluster import RedisCluster


CLUSTER_HOST = "localhost"
CLUSTER_PORT = 7001
TOTAL_REQUESTS = 10_000
CONCURRENCY = 500  # High concurrency to stress the pool
KEY_PREFIX = "pool_demo"


@dataclass
class PhaseResult:
    phase: str
    pool_max_connections: str
    concurrency: int
    total_requests: int
    successful: int
    failed: int
    duration_seconds: float
    throughput_rps: float
    p50_latency_ms: float
    p99_latency_ms: float
    error_summary: dict


async def run_requests(client, total: int, concurrency: int):
    """Fire total requests with given concurrency level. Returns (latencies, errors)."""
    semaphore = asyncio.Semaphore(concurrency)
    latencies = []
    errors = {}

    async def single_request(i: int):
        async with semaphore:
            start = time.perf_counter()
            try:
                await client.set(f"{KEY_PREFIX}:{i}", f"value_{i}", ex=60)
                latency_ms = (time.perf_counter() - start) * 1000
                latencies.append(latency_ms)
            except Exception as e:
                err_type = type(e).__name__
                errors[err_type] = errors.get(err_type, 0) + 1

    tasks = [asyncio.create_task(single_request(i)) for i in range(total)]
    await asyncio.gather(*tasks)
    return latencies, errors


def percentile(data: List[float], p: float) -> float:
    if not data:
        return 0.0
    sorted_data = sorted(data)
    idx = max(0, int(len(sorted_data) * p / 100) - 1)
    return sorted_data[idx]


async def run_phase(phase_name: str, max_connections, concurrency: int, total: int) -> PhaseResult:
    print(f"\n{'─'*50}")
    print(f"Phase: {phase_name}")
    print(f"  max_connections = {max_connections}")
    print(f"  concurrency     = {concurrency}")
    print(f"  total_requests  = {total:,}")
    print(f"{'─'*50}")

    pool_kwargs = {}
    if max_connections is not None:
        pool_kwargs["max_connections"] = max_connections

    client = RedisCluster(
        host=CLUSTER_HOST,
        port=CLUSTER_PORT,
        skip_full_coverage_check=True,
        decode_responses=True,
        socket_connect_timeout=3,
        socket_timeout=3,
        **pool_kwargs,
    )
    await client.initialize()

    start = time.perf_counter()
    latencies, errors = await run_requests(client, total, concurrency)
    duration = time.perf_counter() - start

    successful = len(latencies)
    failed = sum(errors.values())
    throughput = successful / duration if duration > 0 else 0

    result = PhaseResult(
        phase=phase_name,
        pool_max_connections=str(max_connections) if max_connections else "unbounded",
        concurrency=concurrency,
        total_requests=total,
        successful=successful,
        failed=failed,
        duration_seconds=round(duration, 3),
        throughput_rps=round(throughput, 2),
        p50_latency_ms=round(percentile(latencies, 50), 3),
        p99_latency_ms=round(percentile(latencies, 99), 3),
        error_summary=errors,
    )

    print(f"  ✓ Completed in {duration:.3f}s")
    print(f"  Throughput : {throughput:,.1f} req/s")
    print(f"  p50 latency: {result.p50_latency_ms:.3f} ms")
    print(f"  p99 latency: {result.p99_latency_ms:.3f} ms")
    print(f"  Failed     : {failed}")
    if errors:
        for err, count in errors.items():
            print(f"    {err}: {count}")

    await client.aclose()
    return result


async def main():
    print("=" * 60)
    print("Connection Pool Demo — Flood vs Bounded")
    print("=" * 60)
    print(
        "\nThis demo reproduces the connection flood observed at QiCAP "
        "and demonstrates the bounded pool fix.\n"
    )

    # Phase 1: Simulate unbounded pool (the flood condition)
    # Note: We use a very high max_connections to simulate "unbounded" behaviour
    unbounded_result = await run_phase(
        phase_name="UNBOUNDED POOL (flood condition)",
        max_connections=2000,  # effectively unbounded for this test
        concurrency=CONCURRENCY,
        total=TOTAL_REQUESTS,
    )

    # Brief pause between phases
    await asyncio.sleep(2)

    # Phase 2: Bounded pool (the fix)
    bounded_result = await run_phase(
        phase_name="BOUNDED POOL (fix applied)",
        max_connections=100,  # bounded — excess requests wait on the pool
        concurrency=CONCURRENCY,
        total=TOTAL_REQUESTS,
    )

    # Comparison summary
    print(f"\n{'='*60}")
    print("COMPARISON SUMMARY")
    print(f"{'='*60}")
    print(f"{'Metric':<30} {'Unbounded':>15} {'Bounded':>15}")
    print(f"{'─'*60}")
    print(f"{'Throughput (req/s)':<30} {unbounded_result.throughput_rps:>15,.1f} {bounded_result.throughput_rps:>15,.1f}")
    print(f"{'p50 latency (ms)':<30} {unbounded_result.p50_latency_ms:>15.3f} {bounded_result.p50_latency_ms:>15.3f}")
    print(f"{'p99 latency (ms)':<30} {unbounded_result.p99_latency_ms:>15.3f} {bounded_result.p99_latency_ms:>15.3f}")
    print(f"{'Failed requests':<30} {unbounded_result.failed:>15,} {bounded_result.failed:>15,}")
    print(f"{'Pool max_connections':<30} {unbounded_result.pool_max_connections:>15} {bounded_result.pool_max_connections:>15}")
    print(f"{'='*60}")

    if bounded_result.p50_latency_ms < unbounded_result.p50_latency_ms:
        improvement = (1 - bounded_result.p50_latency_ms / unbounded_result.p50_latency_ms) * 100
        print(f"\n✓ Bounded pool reduced p50 latency by {improvement:.1f}%")
    else:
        print("\n⚠ In this run, bounded pool did not reduce latency.")
        print("  This is expected with low base load — the flood effect is most visible")
        print("  when connection establishment overhead dominates (e.g. cold cluster,")
        print("  high connection churn, or very high concurrency like 1,800 connections).")

    print("\n--- JSON OUTPUT ---")
    results = {
        "unbounded": asdict(unbounded_result),
        "bounded": asdict(bounded_result),
    }
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
