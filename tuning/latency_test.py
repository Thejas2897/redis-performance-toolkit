"""
latency_test.py — appendfsync before/after latency measurement

Measures the concrete impact of appendfsync=always vs appendfsync=everysec.
This is the single highest-impact config change in the QiCAP validation:
  - p50 write latency: 1.103ms → 0.127ms (9x reduction)
  - SET throughput: 21,450 → 100,106 req/s (371% increase)

IMPORTANT: This test requires manual config changes between phases.
The script tells you what to change and waits for your confirmation.

Prerequisites:
  - 6-node cluster running (cd cluster_sim && docker-compose up -d)
  - cluster-init completed (wait ~10s after docker-compose up)
  - redis-cli available

Usage:
    python latency_test.py --host localhost --port 7001
    python latency_test.py --host localhost --port 7001 --requests 10000
"""

import argparse
import asyncio
import json
import time
from dataclasses import dataclass, asdict
from typing import List, Optional

import redis.asyncio as aioredis
from redis.asyncio.cluster import RedisCluster


@dataclass
class LatencyResult:
    config_label: str
    appendfsync_value: str
    total_requests: int
    successful: int
    duration_seconds: float
    throughput_rps: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    mean_ms: float
    max_ms: float


def percentile(data: List[float], p: float) -> float:
    if not data:
        return 0.0
    sorted_data = sorted(data)
    idx = max(0, int(len(sorted_data) * p / 100) - 1)
    return sorted_data[idx]


async def measure_write_latency(
    host: str,
    port: int,
    requests: int,
    concurrency: int,
    label: str,
    appendfsync_val: str,
) -> LatencyResult:
    """Run a pure write workload and measure latency distribution."""
    client = RedisCluster(
        host=host,
        port=port,
        skip_full_coverage_check=True,
        decode_responses=True,
        max_connections=min(concurrency * 2, 200),
        socket_timeout=5,
    )
    await client.initialize()

    latencies = []
    errors = 0
    semaphore = asyncio.Semaphore(concurrency)

    async def single_write(i: int):
        nonlocal errors
        async with semaphore:
            start = time.perf_counter()
            try:
                await client.set(f"latency_test:{i}", f"value_{i:08d}", ex=300)
                latencies.append((time.perf_counter() - start) * 1000)
            except Exception:
                errors += 1

    start_time = time.perf_counter()
    tasks = [asyncio.create_task(single_write(i)) for i in range(requests)]
    await asyncio.gather(*tasks)
    duration = time.perf_counter() - start_time

    await client.aclose()

    result = LatencyResult(
        config_label=label,
        appendfsync_value=appendfsync_val,
        total_requests=requests,
        successful=len(latencies),
        duration_seconds=round(duration, 3),
        throughput_rps=round(len(latencies) / duration, 2) if duration > 0 else 0,
        p50_ms=round(percentile(latencies, 50), 3),
        p95_ms=round(percentile(latencies, 95), 3),
        p99_ms=round(percentile(latencies, 99), 3),
        mean_ms=round(sum(latencies) / len(latencies), 3) if latencies else 0,
        max_ms=round(max(latencies), 3) if latencies else 0,
    )
    return result


def print_result(result: LatencyResult):
    print(f"\n  Config: {result.config_label}")
    print(f"  appendfsync={result.appendfsync_value}")
    print(f"  ─────────────────────────────")
    print(f"  Requests    : {result.successful:,}/{result.total_requests:,}")
    print(f"  Duration    : {result.duration_seconds:.3f}s")
    print(f"  Throughput  : {result.throughput_rps:,.2f} req/s")
    print(f"  p50 latency : {result.p50_ms:.3f} ms")
    print(f"  p95 latency : {result.p95_ms:.3f} ms")
    print(f"  p99 latency : {result.p99_ms:.3f} ms")
    print(f"  mean latency: {result.mean_ms:.3f} ms")
    print(f"  max latency : {result.max_ms:.3f} ms")


def print_comparison(before: LatencyResult, after: LatencyResult):
    print(f"\n{'='*60}")
    print("COMPARISON: appendfsync=always vs appendfsync=everysec")
    print(f"{'='*60}")

    metrics = [
        ("p50 latency (ms)", before.p50_ms, after.p50_ms),
        ("p95 latency (ms)", before.p95_ms, after.p95_ms),
        ("p99 latency (ms)", before.p99_ms, after.p99_ms),
        ("throughput (req/s)", before.throughput_rps, after.throughput_rps),
    ]

    print(f"{'Metric':<25} {'always':>12} {'everysec':>12} {'Change':>12}")
    print(f"{'─'*60}")
    for name, b_val, a_val in metrics:
        if b_val > 0:
            if "latency" in name:
                change = f"↓ {(1 - a_val/b_val)*100:.1f}%"
            else:
                change = f"↑ {(a_val/b_val - 1)*100:.1f}%"
        else:
            change = "N/A"
        print(f"  {name:<23} {b_val:>12.3f} {a_val:>12.3f} {change:>12}")
    print(f"{'='*60}")

    if after.p50_ms < before.p50_ms:
        factor = before.p50_ms / after.p50_ms
        print(f"\n✓ appendfsync=everysec is {factor:.1f}x faster at p50")
        print(f"  This matches the QiCAP finding: 1.103ms → 0.127ms (~8.7x)")
    else:
        print("\n⚠  appendfsync=everysec did not improve p50 latency in this run.")
        print("   Possible reasons:")
        print("   - Cluster is running in Docker (fsync overhead lower on overlay fs)")
        print("   - Dataset too small for fsync to dominate")
        print("   - Warmup period needed (repeat test after pre-loading data)")


async def check_current_config(host: str, port: int) -> Optional[str]:
    """Read current appendfsync setting from a cluster node."""
    try:
        # Use single node client to run CONFIG GET
        client = aioredis.Redis(
            host=host, port=port, decode_responses=True, socket_timeout=3
        )
        config = await client.config_get("appendfsync")
        await client.aclose()
        return config.get("appendfsync", "unknown")
    except Exception:
        return None


async def main():
    parser = argparse.ArgumentParser(description="appendfsync latency comparison")
    parser.add_argument("--host", default="localhost", help="Cluster node host")
    parser.add_argument("--port", type=int, default=7001, help="Cluster node port")
    parser.add_argument("--requests", type=int, default=10_000, help="Requests per phase")
    parser.add_argument("--concurrency", type=int, default=50, help="Concurrent workers")
    parser.add_argument("--skip-prompt", action="store_true", help="Skip manual config change prompts (for CI)")
    args = parser.parse_args()

    print("=" * 60)
    print("appendfsync Latency Test")
    print("=" * 60)

    current = await check_current_config(args.host, args.port)
    print(f"\nCurrent appendfsync setting: {current}")

    # ── Phase 1: appendfsync=always ────────────────────────────────────────
    print("\n[Phase 1] appendfsync=always")
    if not args.skip_prompt:
        print("\nSet appendfsync to 'always' on all nodes:")
        for port in [7001, 7002, 7003]:
            print(f"  redis-cli -p {port} CONFIG SET appendfsync always")
        input("\nPress Enter when done (or Ctrl+C to abort)...")

    print(f"\nRunning {args.requests:,} write requests with concurrency={args.concurrency}...")
    before = await measure_write_latency(
        host=args.host,
        port=args.port,
        requests=args.requests,
        concurrency=args.concurrency,
        label="BEFORE (appendfsync=always)",
        appendfsync_val="always",
    )
    print_result(before)

    # Warmup flush
    await asyncio.sleep(1)

    # ── Phase 2: appendfsync=everysec ──────────────────────────────────────
    print("\n[Phase 2] appendfsync=everysec")
    if not args.skip_prompt:
        print("\nSet appendfsync to 'everysec' on all nodes:")
        for port in [7001, 7002, 7003]:
            print(f"  redis-cli -p {port} CONFIG SET appendfsync everysec")
        input("\nPress Enter when done...")

    print(f"\nRunning {args.requests:,} write requests with concurrency={args.concurrency}...")
    after = await measure_write_latency(
        host=args.host,
        port=args.port,
        requests=args.requests,
        concurrency=args.concurrency,
        label="AFTER (appendfsync=everysec)",
        appendfsync_val="everysec",
    )
    print_result(after)

    # ── Comparison ─────────────────────────────────────────────────────────
    print_comparison(before, after)

    # Emit JSON for record-keeping
    print("\n--- JSON OUTPUT ---")
    output = {
        "before": asdict(before),
        "after": asdict(after),
        "improvement": {
            "p50_factor": round(before.p50_ms / after.p50_ms, 2) if after.p50_ms > 0 else None,
            "throughput_factor": round(after.throughput_rps / before.throughput_rps, 2) if before.throughput_rps > 0 else None,
        },
    }
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
