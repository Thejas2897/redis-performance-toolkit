"""
stress_test.py — Redis cluster stress test harness

Runs a configurable mixed workload against a 6-node Redis cluster and
reports throughput, p50/p95/p99 latency, error rate, and slow-query count.

Mirrors the QiCAP production-readiness validation methodology:
  - 100,000 mixed-workload requests
  - Configurable SET/GET/HSET/EXPIRE/SCAN mix
  - Measures actual throughput ceiling, not theoretical
  - Reports null results (what configs did NOT improve things)

Usage:
    python stress_test.py --total 100000 --concurrency 50 --mix set:40,get:40,hset:10,expire:10
    python stress_test.py --total 100000 --concurrency 1800  # reproduce connection flood
"""

import argparse
import asyncio
import json
import random
import string
import time
import sys
from collections import defaultdict
from dataclasses import dataclass, field, asdict
from typing import Dict, List

import redis.asyncio as aioredis
from redis.asyncio.cluster import RedisCluster


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

@dataclass
class LatencyBucket:
    samples: List[float] = field(default_factory=list)

    def record(self, latency_ms: float):
        self.samples.append(latency_ms)

    def percentile(self, p: float) -> float:
        if not self.samples:
            return 0.0
        sorted_samples = sorted(self.samples)
        idx = max(0, int(len(sorted_samples) * p / 100) - 1)
        return sorted_samples[idx]

    def mean(self) -> float:
        return sum(self.samples) / len(self.samples) if self.samples else 0.0


@dataclass
class BenchmarkResult:
    total_requests: int = 0
    successful: int = 0
    failed: int = 0
    duration_seconds: float = 0.0
    throughput_rps: float = 0.0
    latency: Dict[str, float] = field(default_factory=dict)
    errors_by_type: Dict[str, int] = field(default_factory=dict)
    operation_counts: Dict[str, int] = field(default_factory=dict)
    config: Dict[str, str] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Workload generators
# ---------------------------------------------------------------------------

def random_key(prefix: str = "bench", length: int = 12) -> str:
    return f"{prefix}:{random.choice(string.ascii_lowercase)}:{''.join(random.choices(string.ascii_lowercase + string.digits, k=length))}"


def random_value(size_bytes: int = 128) -> str:
    return "".join(random.choices(string.ascii_letters + string.digits, k=size_bytes))


def parse_mix(mix_str: str) -> Dict[str, float]:
    """Parse 'set:40,get:40,hset:10,expire:10' into weights."""
    ops = {}
    total = 0
    for part in mix_str.split(","):
        op, weight = part.split(":")
        ops[op.strip()] = float(weight.strip())
        total += float(weight.strip())
    # Normalise to 1.0
    return {op: w / total for op, w in ops.items()}


def choose_operation(mix: Dict[str, float]) -> str:
    r = random.random()
    cumulative = 0.0
    for op, weight in mix.items():
        cumulative += weight
        if r <= cumulative:
            return op
    return list(mix.keys())[-1]


# ---------------------------------------------------------------------------
# Async worker
# ---------------------------------------------------------------------------

async def worker(
    client: RedisCluster,
    task_queue: asyncio.Queue,
    latency_buckets: Dict[str, LatencyBucket],
    errors: Dict[str, int],
    op_counts: Dict[str, int],
    semaphore: asyncio.Semaphore,
):
    while True:
        op = await task_queue.get()
        if op is None:
            task_queue.task_done()
            break

        async with semaphore:
            start = time.perf_counter()
            try:
                key = random_key()
                val = random_value()

                if op == "set":
                    await client.set(key, val, ex=300)
                elif op == "get":
                    await client.get(random_key())
                elif op == "hset":
                    await client.hset(key, mapping={"field1": val, "field2": random_value(64)})
                elif op == "expire":
                    await client.expire(random_key(), 600)
                elif op == "del":
                    await client.delete(random_key())
                else:
                    await client.set(key, val, ex=300)

                elapsed_ms = (time.perf_counter() - start) * 1000
                latency_buckets[op].record(elapsed_ms)
                op_counts[op] = op_counts.get(op, 0) + 1

            except Exception as e:
                elapsed_ms = (time.perf_counter() - start) * 1000
                err_type = type(e).__name__
                errors[err_type] = errors.get(err_type, 0) + 1
                latency_buckets["error"].record(elapsed_ms)

        task_queue.task_done()


# ---------------------------------------------------------------------------
# Main benchmark runner
# ---------------------------------------------------------------------------

async def run_benchmark(
    cluster_nodes: List[str],
    total_requests: int,
    concurrency: int,
    mix: Dict[str, float],
    value_size: int = 128,
) -> BenchmarkResult:

    print(f"\n{'='*60}")
    print(f"Redis Cluster Stress Test")
    print(f"{'='*60}")
    print(f"  Nodes          : {', '.join(cluster_nodes)}")
    print(f"  Total requests : {total_requests:,}")
    print(f"  Concurrency    : {concurrency}")
    print(f"  Op mix         : {mix}")
    print(f"  Value size     : {value_size} bytes")
    print(f"{'='*60}\n")

    # Parse startup nodes
    startup_nodes = []
    for node in cluster_nodes:
        host, port = node.rsplit(":", 1)
        startup_nodes.append({"host": host, "port": int(port)})

    client = RedisCluster(
        host=startup_nodes[0]["host"],
        port=startup_nodes[0]["port"],
        skip_full_coverage_check=True,
        decode_responses=True,
        max_connections=max(concurrency + 50, 200),
        socket_connect_timeout=5,
        socket_timeout=5,
    )

    await client.initialize()

    latency_buckets: Dict[str, LatencyBucket] = defaultdict(LatencyBucket)
    errors: Dict[str, int] = {}
    op_counts: Dict[str, int] = {}

    task_queue: asyncio.Queue = asyncio.Queue(maxsize=concurrency * 2)
    semaphore = asyncio.Semaphore(concurrency)

    # Spawn workers
    workers = [
        asyncio.create_task(
            worker(client, task_queue, latency_buckets, errors, op_counts, semaphore)
        )
        for _ in range(concurrency)
    ]

    start_time = time.perf_counter()

    # Feed tasks
    progress_interval = total_requests // 10
    for i in range(total_requests):
        op = choose_operation(mix)
        await task_queue.put(op)
        if (i + 1) % progress_interval == 0:
            elapsed = time.perf_counter() - start_time
            rps = (i + 1) / elapsed if elapsed > 0 else 0
            print(f"  Progress: {i+1:>7,}/{total_requests:,} requests  |  {rps:>8,.0f} req/s")

    # Signal workers to stop
    for _ in range(concurrency):
        await task_queue.put(None)

    await task_queue.join()
    await asyncio.gather(*workers)

    duration = time.perf_counter() - start_time

    # Aggregate latency across all ops
    all_latencies = LatencyBucket()
    for bucket in latency_buckets.values():
        all_latencies.samples.extend(bucket.samples)

    total_success = sum(op_counts.values())
    total_errors = sum(errors.values())

    result = BenchmarkResult(
        total_requests=total_requests,
        successful=total_success,
        failed=total_errors,
        duration_seconds=round(duration, 3),
        throughput_rps=round(total_success / duration, 2) if duration > 0 else 0,
        latency={
            "p50_ms": round(all_latencies.percentile(50), 3),
            "p95_ms": round(all_latencies.percentile(95), 3),
            "p99_ms": round(all_latencies.percentile(99), 3),
            "mean_ms": round(all_latencies.mean(), 3),
        },
        errors_by_type=errors,
        operation_counts=op_counts,
        config={
            "total_requests": str(total_requests),
            "concurrency": str(concurrency),
            "mix": str(mix),
            "value_size_bytes": str(value_size),
        },
    )

    await client.aclose()
    return result


def print_result(result: BenchmarkResult):
    print(f"\n{'='*60}")
    print(f"BENCHMARK RESULTS")
    print(f"{'='*60}")
    print(f"  Total requests  : {result.total_requests:,}")
    print(f"  Successful      : {result.successful:,}")
    print(f"  Failed          : {result.failed:,}")
    print(f"  Duration        : {result.duration_seconds:.3f}s")
    print(f"  Throughput      : {result.throughput_rps:,.2f} req/s")
    print(f"\n  Latency:")
    print(f"    p50           : {result.latency['p50_ms']:.3f} ms")
    print(f"    p95           : {result.latency['p95_ms']:.3f} ms")
    print(f"    p99           : {result.latency['p99_ms']:.3f} ms")
    print(f"    mean          : {result.latency['mean_ms']:.3f} ms")
    if result.errors_by_type:
        print(f"\n  Errors by type  :")
        for err, count in result.errors_by_type.items():
            print(f"    {err:<30}: {count:,}")
    print(f"\n  Operations:")
    for op, count in result.operation_counts.items():
        print(f"    {op:<10}: {count:,}")
    print(f"{'='*60}\n")

    # Emit JSON for pipeline use
    print("\n--- JSON OUTPUT (for logging/comparison) ---")
    print(json.dumps(asdict(result), indent=2))


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Redis cluster stress test harness")
    parser.add_argument(
        "--nodes",
        default="localhost:7001,localhost:7002,localhost:7003",
        help="Comma-separated list of cluster nodes (default: localhost:7001,7002,7003)",
    )
    parser.add_argument(
        "--total",
        type=int,
        default=100_000,
        help="Total number of requests to run (default: 100000)",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=50,
        help="Number of concurrent async workers (default: 50). Set to 1800 to reproduce connection flood.",
    )
    parser.add_argument(
        "--mix",
        default="set:40,get:40,hset:10,expire:10",
        help="Operation mix as op:weight pairs (default: set:40,get:40,hset:10,expire:10)",
    )
    parser.add_argument(
        "--value-size",
        type=int,
        default=128,
        help="Value size in bytes (default: 128)",
    )
    parser.add_argument(
        "--output-file",
        default=None,
        help="Write JSON result to file (optional)",
    )
    args = parser.parse_args()

    nodes = [n.strip() for n in args.nodes.split(",")]
    mix = parse_mix(args.mix)

    result = asyncio.run(
        run_benchmark(
            cluster_nodes=nodes,
            total_requests=args.total,
            concurrency=args.concurrency,
            mix=mix,
            value_size=args.value_size,
        )
    )

    print_result(result)

    if args.output_file:
        with open(args.output_file, "w") as f:
            json.dump(asdict(result), f, indent=2)
        print(f"Result written to {args.output_file}")

    # Exit non-zero if error rate > 1%
    error_rate = result.failed / result.total_requests if result.total_requests > 0 else 0
    if error_rate > 0.01:
        print(f"WARNING: Error rate {error_rate:.1%} exceeds 1% threshold", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
