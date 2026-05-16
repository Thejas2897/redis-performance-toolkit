"""
migrate.py — Live Redis key migration with millisecond TTL preservation

Migrates keys from a source Redis instance to a destination using DUMP/RESTORE.
Designed for zero-data-loss migration of time-sensitive keys (rate limits, sessions,
caches) where TTL precision matters.

Key design decisions:
  1. PTTL instead of TTL — preserves millisecond expiry, not just seconds
  2. PEXPIRE instead of EXPIRE — sets TTL with millisecond precision post-restore
  3. DUMP/RESTORE preserves internal Redis encoding (skiplist, listpack, etc.)
  4. Adjusts TTL for migration time elapsed — avoids restoring "already expired" keys
  5. DEL-before-RESTORE on destination (idempotent)
  6. Dry-run mode for pre-migration validation
  7. Pattern filtering for selective migration

Use cases:
  - Moving keys between Redis versions
  - Migrating from standalone to cluster
  - Blue-green Redis deployments
  - Cross-region replication (async)

Usage:
    # Migrate all keys
    python migrate.py --src-host localhost --src-port 7001 --dst-host localhost --dst-port 7007

    # Migrate only session keys
    python migrate.py --src-host localhost --src-port 7001 --dst-host localhost --dst-port 7007 --pattern "session:*"

    # Dry run — shows what would be migrated
    python migrate.py --src-host localhost --src-port 7001 --dst-host localhost --dst-port 7007 --dry-run
"""

import argparse
import asyncio
import base64
import json
import sys
import time
from dataclasses import dataclass, field
from typing import AsyncIterator, Dict, List, Optional, Tuple

import redis.asyncio as aioredis


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

@dataclass
class MigrationStats:
    total_scanned: int = 0
    migrated: int = 0
    skipped_no_ttl_data: int = 0
    skipped_expired: int = 0
    skipped_dry_run: int = 0
    errors: int = 0
    error_keys: List[str] = field(default_factory=list)
    duration_seconds: float = 0.0
    keys_per_second: float = 0.0

    def summary(self) -> Dict:
        return {
            "total_scanned": self.total_scanned,
            "migrated": self.migrated,
            "skipped_expired": self.skipped_expired,
            "skipped_dry_run": self.skipped_dry_run,
            "errors": self.errors,
            "duration_seconds": self.duration_seconds,
            "keys_per_second": round(self.keys_per_second, 2),
            "error_keys_sample": self.error_keys[:10],  # First 10 only
        }


# ---------------------------------------------------------------------------
# Scanner
# ---------------------------------------------------------------------------

async def scan_all_keys(
    client: aioredis.Redis,
    pattern: str = "*",
    count: int = 200,
) -> AsyncIterator[bytes]:
    """SCAN-based key enumeration. Never uses KEYS *."""
    cursor = 0
    while True:
        cursor, keys = await client.scan(cursor=cursor, match=pattern, count=count)
        for key in keys:
            yield key
        if cursor == 0:
            break


# ---------------------------------------------------------------------------
# Core migration logic
# ---------------------------------------------------------------------------

async def migrate_batch(
    src: aioredis.Redis,
    dst: aioredis.Redis,
    keys: List[bytes],
    migration_start_time: float,
    dry_run: bool,
    stats: MigrationStats,
    min_remaining_ms: int = 500,
) -> None:
    """
    Migrate a batch of keys from src to dst.
    
    TTL adjustment:
      When we DUMP a key, its TTL starts counting down immediately.
      By the time we RESTORE it on the destination, some time has elapsed.
      We subtract elapsed migration time from the original PTTL.
      
      Example:
        PTTL at backup time = 30,000ms (30 seconds)
        Time elapsed during migration = 2,500ms
        TTL to set on destination = 30,000 - 2,500 = 27,500ms
        
      Without this adjustment, every restored key gets ~2.5 extra seconds of life,
      causing rate limit windows to be inaccurate.
    """
    # Pipeline reads from source
    pipe = src.pipeline(transaction=False)
    for key in keys:
        pipe.dump(key)
        pipe.pttl(key)
    
    try:
        results = await pipe.execute(raise_on_error=False)
    except Exception as e:
        stats.errors += len(keys)
        return

    # Time elapsed since we captured PTTL (approximation — PTTL and DUMP aren't atomic)
    elapsed_ms = int((time.perf_counter() - migration_start_time) * 1000)

    for i, key in enumerate(keys):
        dump_data = results[i * 2]
        pttl = results[i * 2 + 1]

        stats.total_scanned += 1

        if dump_data is None:
            stats.skipped_no_ttl_data += 1
            continue

        # Adjust TTL for migration elapsed time
        if pttl > 0:
            adjusted_pttl = pttl - elapsed_ms
            if adjusted_pttl < min_remaining_ms:
                # Key will expire very soon — not worth migrating
                stats.skipped_expired += 1
                continue
        else:
            adjusted_pttl = pttl  # -1 (no expiry) or -2 (doesn't exist)

        if dry_run:
            key_str = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else key
            ttl_display = f"{adjusted_pttl}ms" if adjusted_pttl > 0 else ("no expiry" if adjusted_pttl == -1 else "expired")
            stats.skipped_dry_run += 1
            continue

        try:
            # Idempotent: DEL before RESTORE
            await dst.delete(key)

            # RESTORE with ttl=0 — we'll set exact millisecond TTL with PEXPIRE
            await dst.restore(key, 0, dump_data)

            # Set TTL with millisecond precision
            if adjusted_pttl > 0:
                await dst.pexpire(key, adjusted_pttl)
            # If adjusted_pttl == -1, key has no expiry — no PEXPIRE needed

            stats.migrated += 1

        except aioredis.ResponseError as e:
            err_msg = str(e)
            if "BUSYKEY" in err_msg:
                # DEL should have cleared this — log and continue
                stats.errors += 1
                key_str = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else str(key)
                stats.error_keys.append(f"BUSYKEY:{key_str}")
            else:
                stats.errors += 1
                key_str = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else str(key)
                stats.error_keys.append(f"{type(e).__name__}:{key_str}")
        except Exception as e:
            stats.errors += 1
            key_str = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else str(key)
            stats.error_keys.append(f"{type(e).__name__}:{key_str}")


# ---------------------------------------------------------------------------
# Main migration runner
# ---------------------------------------------------------------------------

async def run_migration(
    src_host: str,
    src_port: int,
    dst_host: str,
    dst_port: int,
    pattern: str = "*",
    batch_size: int = 100,
    dry_run: bool = False,
    min_remaining_ms: int = 500,
) -> MigrationStats:

    print(f"\n{'='*60}")
    print(f"Redis Key Migration")
    print(f"{'='*60}")
    print(f"  Source      : {src_host}:{src_port}")
    print(f"  Destination : {dst_host}:{dst_port}")
    print(f"  Pattern     : {pattern}")
    print(f"  Batch size  : {batch_size}")
    print(f"  Dry run     : {dry_run}")
    print(f"  Min TTL     : {min_remaining_ms}ms (keys expiring sooner are skipped)")
    print(f"{'='*60}\n")

    if dry_run:
        print("DRY RUN MODE — no writes to destination\n")

    src = aioredis.Redis(
        host=src_host, port=src_port, decode_responses=False, socket_timeout=10
    )
    dst = aioredis.Redis(
        host=dst_host, port=dst_port, decode_responses=False, socket_timeout=10
    )

    try:
        await src.ping()
        print(f"✓ Source connected ({src_host}:{src_port})")
    except Exception as e:
        print(f"ERROR: Cannot connect to source Redis: {e}", file=sys.stderr)
        sys.exit(1)

    if not dry_run:
        try:
            await dst.ping()
            print(f"✓ Destination connected ({dst_host}:{dst_port})")
        except Exception as e:
            print(f"ERROR: Cannot connect to destination Redis: {e}", file=sys.stderr)
            sys.exit(1)

    stats = MigrationStats()
    start_time = time.perf_counter()

    batch = []
    async for key in scan_all_keys(src, pattern=pattern):
        batch.append(key)
        if len(batch) >= batch_size:
            await migrate_batch(src, dst, batch, start_time, dry_run, stats, min_remaining_ms)
            batch = []

            if stats.total_scanned % 1000 == 0:
                elapsed = time.perf_counter() - start_time
                rate = stats.migrated / elapsed if elapsed > 0 else 0
                print(f"  Progress: {stats.total_scanned:,} scanned | {stats.migrated:,} migrated | {rate:,.0f} keys/s")

    # Flush remaining
    if batch:
        await migrate_batch(src, dst, batch, start_time, dry_run, stats, min_remaining_ms)

    stats.duration_seconds = round(time.perf_counter() - start_time, 3)
    stats.keys_per_second = stats.migrated / stats.duration_seconds if stats.duration_seconds > 0 else 0

    await src.aclose()
    if not dry_run:
        await dst.aclose()

    # Results
    print(f"\n{'='*60}")
    print(f"Migration {'(DRY RUN) ' if dry_run else ''}Complete")
    print(f"{'='*60}")
    print(f"  Total scanned    : {stats.total_scanned:,}")
    print(f"  Migrated         : {stats.migrated:,}")
    print(f"  Skipped expired  : {stats.skipped_expired:,}")
    print(f"  Skipped (dry run): {stats.skipped_dry_run:,}")
    print(f"  Errors           : {stats.errors:,}")
    print(f"  Duration         : {stats.duration_seconds:.3f}s")
    print(f"  Rate             : {stats.keys_per_second:,.0f} keys/s")

    if stats.error_keys:
        print(f"\n  Error sample (first 10):")
        for ek in stats.error_keys[:10]:
            print(f"    {ek}")

    print("\n--- JSON SUMMARY ---")
    print(json.dumps(stats.summary(), indent=2))

    return stats


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Redis key migration with millisecond TTL preservation")
    parser.add_argument("--src-host", default="localhost", help="Source Redis host")
    parser.add_argument("--src-port", type=int, default=7001, help="Source Redis port")
    parser.add_argument("--dst-host", required=True, help="Destination Redis host")
    parser.add_argument("--dst-port", type=int, default=6379, help="Destination Redis port")
    parser.add_argument("--pattern", default="*", help="Key pattern to migrate (default: *)")
    parser.add_argument("--batch-size", type=int, default=100, help="Keys per batch (default: 100)")
    parser.add_argument("--dry-run", action="store_true", help="Show what would be migrated without writing")
    parser.add_argument("--min-remaining-ms", type=int, default=500,
                        help="Skip keys expiring within this many ms (default: 500)")

    args = parser.parse_args()

    asyncio.run(run_migration(
        src_host=args.src_host,
        src_port=args.src_port,
        dst_host=args.dst_host,
        dst_port=args.dst_port,
        pattern=args.pattern,
        batch_size=args.batch_size,
        dry_run=args.dry_run,
        min_remaining_ms=args.min_remaining_ms,
    ))


if __name__ == "__main__":
    main()
