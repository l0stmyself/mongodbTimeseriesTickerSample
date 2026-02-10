#!/usr/bin/env python3
from __future__ import annotations
"""
MongoDB Time Series Benchmark — Ticker Data Ingestion
======================================================

Simulates ingesting real-time ticker data for ~80K stocks into a MongoDB
Atlas time series collection at 1-second intervals.

Architecture:
  1. Generates realistic NSE/BSE tick data for N symbols.
  2. Partitions symbols across M worker threads.
  3. Each tick (every 1 second):
     - Generates 80K documents (one per symbol).
     - Each worker inserts its partition via insertMany(ordered=False).
     - Documents within each batch are pre-sorted by metaField (symbol).
  4. Records per-tick and per-batch latency.
  5. Computes P50, P90, P95, P99 percentiles and throughput metrics.

Best practices applied (from MongoDB docs):
  - insertMany with ordered=False
  - Documents sorted by metaField within each batch
  - Consistent field order across all documents
  - No empty fields/arrays
  - Numeric data rounded to 2 decimal places
  - metaField uses stable identifiers (symbol + exchange)
  - granularity="seconds" for per-second data
  - Multiple concurrent writer threads

Usage:
  python benchmark.py                        # uses config.yaml
  python benchmark.py --config my_config.yaml
  python benchmark.py --workers 32 --duration 60 --symbols 80000
"""

import argparse
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from threading import Barrier

import yaml
from dotenv import load_dotenv
from pymongo import MongoClient, WriteConcern

from src.collection_setup import print_collection_stats, setup_collection
from src.data_generator import TickDataGenerator, generate_symbols
from src.metrics import MetricsCollector, format_summary_table


# ---------------------------------------------------------------------------
# Worker function — runs in a thread pool
# ---------------------------------------------------------------------------
def _worker_insert(
    collection,
    docs: list[dict],
    barrier: Barrier | None = None,
) -> float:
    """
    Insert a batch of documents and return the elapsed time in seconds.

    Parameters
    ----------
    collection : pymongo Collection
        The target time series collection.
    docs : list[dict]
        Documents to insert. Must already be sorted by metaField.
    barrier : Barrier, optional
        If provided, all workers synchronize before inserting to ensure
        they start as close together as possible.

    Returns
    -------
    float
        Elapsed time for the insertMany call in seconds.
    """
    if barrier:
        barrier.wait()

    start = time.perf_counter()
    collection.insert_many(docs, ordered=False)
    elapsed = time.perf_counter() - start
    return elapsed


# ---------------------------------------------------------------------------
# Main benchmark loop
# ---------------------------------------------------------------------------
def run_benchmark(config: dict) -> dict:
    """
    Execute the benchmark and return a summary dict.
    """
    # --- Unpack configuration ---
    mongo_cfg = config["mongodb"]
    bench_cfg = config["benchmark"]
    exchange_cfg = config["exchange"]
    output_cfg = config["output"]

    uri = mongo_cfg["uri"]
    db_name = mongo_cfg["database"]
    coll_name = mongo_cfg["collection"]
    ts_cfg = mongo_cfg["timeseries"]

    num_symbols = bench_cfg["num_symbols"]
    num_workers = bench_cfg["num_workers"]
    max_batch = bench_cfg["max_batch_size"]
    duration = bench_cfg["duration_seconds"]
    warmup = bench_cfg["warmup_seconds"]
    tick_interval = bench_cfg["tick_interval_seconds"]
    drop_before = bench_cfg["drop_before_run"]

    progress_interval = output_cfg["progress_interval"]

    # --- Connect to MongoDB Atlas ---
    print("\n[1/5] Connecting to MongoDB Atlas...")
    client = MongoClient(
        uri,
        maxPoolSize=mongo_cfg.get("max_pool_size", 64),
        compressors=mongo_cfg.get("compressors", "zstd"),
    )
    # Verify connection
    client.admin.command("ping")
    print("  Connected successfully.")

    server_info = client.server_info()
    print(f"  Server version: {server_info.get('version', 'unknown')}")

    # --- Set up collection ---
    print("\n[2/5] Setting up time series collection...")
    wc = WriteConcern(w=mongo_cfg.get("write_concern", "majority"))
    setup_collection(
        client=client,
        database=db_name,
        collection=coll_name,
        time_field=ts_cfg["time_field"],
        meta_field=ts_cfg["meta_field"],
        granularity=ts_cfg["granularity"],
        expire_after_seconds=mongo_cfg.get("expire_after_seconds"),
        drop_existing=drop_before,
    )

    db = client[db_name]
    collection = db.get_collection(coll_name, write_concern=wc)

    # --- Generate symbols and create data generator ---
    print(f"\n[3/5] Generating {num_symbols:,} symbols...")
    symbols = generate_symbols(num_symbols, exchange=exchange_cfg["name"])
    print(f"  {len(symbols):,} symbols ready.")

    # Partition symbols across workers (each partition is contiguous = sorted by symbol)
    partitions = _partition_list(symbols, num_workers)
    generators = [TickDataGenerator(part, seed=42 + i) for i, part in enumerate(partitions)]

    print(f"  {num_workers} workers, ~{len(partitions[0]):,} symbols each.")

    # --- Warmup + Benchmark ---
    total_ticks = warmup + duration
    metrics = MetricsCollector(warmup_ticks=warmup)

    print(f"\n[4/5] Running benchmark: {warmup}s warmup + {duration}s measurement")
    print(f"  Tick interval: {tick_interval}s | Target: {num_symbols:,} docs/tick")
    print("-" * 70)

    metrics.start()

    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        for tick in range(total_ticks):
            tick_start = time.perf_counter()
            timestamp = datetime.now(timezone.utc)

            # Generate documents for each worker's partition
            # (each generator produces docs sorted by symbol — best practice)
            worker_doc_batches = []
            for gen in generators:
                docs = gen.generate_tick_batch(timestamp)
                # If a partition is larger than max_batch, split into sub-batches
                if len(docs) > max_batch:
                    for j in range(0, len(docs), max_batch):
                        worker_doc_batches.append(docs[j : j + max_batch])
                else:
                    worker_doc_batches.append(docs)

            # Use a barrier so all workers start inserting simultaneously
            barrier = Barrier(len(worker_doc_batches))

            # Submit all batches to the thread pool
            futures = []
            for batch in worker_doc_batches:
                future = executor.submit(
                    _worker_insert, collection, batch, barrier
                )
                futures.append(future)

            # Collect results
            batch_latencies = []
            for future in as_completed(futures):
                try:
                    latency = future.result()
                    batch_latencies.append(latency)
                except Exception as e:
                    print(f"\n  ERROR in worker: {e}")
                    batch_latencies.append(float("inf"))

            tick_latency = time.perf_counter() - tick_start

            # Record metrics
            metrics.record_tick(
                tick_number=tick,
                tick_latency_s=tick_latency,
                batch_latencies_s=batch_latencies,
                num_documents=num_symbols,
                tick_interval=tick_interval,
            )

            # Live progress
            phase = "WARMUP" if tick < warmup else "MEASURE"
            if tick % progress_interval == 0:
                print(
                    f"  [{phase}] Tick {tick:>5d}/{total_ticks} | "
                    f"latency {tick_latency * 1000:>8.1f} ms | "
                    f"batches {len(worker_doc_batches)}"
                )

            # Sleep until next tick boundary
            elapsed = time.perf_counter() - tick_start
            sleep_time = tick_interval - elapsed
            if sleep_time > 0:
                time.sleep(sleep_time)

    # --- Results ---
    print("\n[5/5] Computing results...")

    summary = metrics.compute_summary()

    # Save outputs
    os.makedirs(output_cfg["results_dir"], exist_ok=True)
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")

    if output_cfg.get("save_summary_json", True):
        json_path = os.path.join(output_cfg["results_dir"], f"summary_{run_id}.json")
        metrics.save_summary_json(json_path)
        print(f"  Summary saved to: {json_path}")

    if output_cfg.get("save_detail_csv", True):
        csv_path = os.path.join(output_cfg["results_dir"], f"detail_{run_id}.csv")
        metrics.save_detail_csv(csv_path)
        print(f"  Detail CSV saved to: {csv_path}")

    # Print collection stats
    try:
        print_collection_stats(client, db_name, coll_name)
    except Exception as e:
        print(f"  Could not fetch collection stats: {e}")

    # Print formatted results
    print("\n" + format_summary_table(summary))

    client.close()
    return summary


def _partition_list(items: list, n: int) -> list[list]:
    """Split a list into n roughly-equal partitions."""
    k, remainder = divmod(len(items), n)
    partitions = []
    start = 0
    for i in range(n):
        end = start + k + (1 if i < remainder else 0)
        partitions.append(items[start:end])
        start = end
    return partitions


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def load_config(path: str) -> dict:
    """Load and return the YAML config file."""
    with open(path) as f:
        return yaml.safe_load(f)


def main():
    parser = argparse.ArgumentParser(
        description="MongoDB Time Series Benchmark — Ticker Data Ingestion",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python benchmark.py
  python benchmark.py --config prod_config.yaml
  python benchmark.py --workers 32 --duration 60 --symbols 80000
  python benchmark.py --uri "mongodb+srv://user:pass@cluster.mongodb.net/"
        """,
    )
    parser.add_argument(
        "--config", default="config.yaml", help="Path to YAML config file"
    )
    parser.add_argument(
        "--uri", default=None, help="Override MongoDB connection URI"
    )
    parser.add_argument(
        "--symbols", type=int, default=None, help="Override number of symbols"
    )
    parser.add_argument(
        "--workers", type=int, default=None, help="Override number of workers"
    )
    parser.add_argument(
        "--duration", type=int, default=None, help="Override duration (seconds)"
    )
    parser.add_argument(
        "--warmup", type=int, default=None, help="Override warmup (seconds)"
    )
    parser.add_argument(
        "--batch-size", type=int, default=None, help="Override max batch size"
    )
    parser.add_argument(
        "--no-drop", action="store_true", help="Don't drop collection before run"
    )

    args = parser.parse_args()

    # Load environment variables from .env file (if present)
    load_dotenv()

    # Load config
    if not os.path.exists(args.config):
        print(f"Config file not found: {args.config}")
        sys.exit(1)

    config = load_config(args.config)

    # Apply CLI overrides
    if args.symbols:
        config["benchmark"]["num_symbols"] = args.symbols
    if args.workers:
        config["benchmark"]["num_workers"] = args.workers
    if args.duration:
        config["benchmark"]["duration_seconds"] = args.duration
    if args.warmup:
        config["benchmark"]["warmup_seconds"] = args.warmup
    if args.batch_size:
        config["benchmark"]["max_batch_size"] = args.batch_size
    if args.no_drop:
        config["benchmark"]["drop_before_run"] = False

    # Resolve MongoDB URI: --uri flag > MONGODB_URI env var > config.yaml value
    if args.uri:
        config["mongodb"]["uri"] = args.uri
    else:
        cfg_uri = str(config["mongodb"].get("uri", ""))
        # If config value is an env-var reference like ${MONGODB_URI}, resolve it
        if cfg_uri.startswith("${") and cfg_uri.endswith("}"):
            env_key = cfg_uri[2:-1]
            env_val = os.environ.get(env_key)
            if env_val:
                config["mongodb"]["uri"] = env_val
            else:
                print(
                    f"ERROR: Environment variable {env_key} is not set.\n"
                    f"  Set it in a .env file (see .env.example) or export it directly:\n"
                    f"    export {env_key}=\"mongodb+srv://user:pass@cluster.mongodb.net/\"\n"
                    f"  Or pass it via --uri on the command line."
                )
                sys.exit(1)
        elif not cfg_uri or "<username>" in cfg_uri:
            # Fall back to MONGODB_URI env var if config has a placeholder
            env_val = os.environ.get("MONGODB_URI")
            if env_val:
                config["mongodb"]["uri"] = env_val
            else:
                print(
                    "ERROR: No MongoDB URI configured.\n"
                    "  Set MONGODB_URI in a .env file (see .env.example), or use --uri."
                )
                sys.exit(1)

    print("=" * 70)
    print("  MongoDB Time Series Benchmark — Ticker Data Ingestion")
    print("=" * 70)
    print(f"  Symbols:  {config['benchmark']['num_symbols']:,}")
    print(f"  Workers:  {config['benchmark']['num_workers']}")
    print(f"  Duration: {config['benchmark']['duration_seconds']}s + {config['benchmark']['warmup_seconds']}s warmup")
    print(f"  Batch:    {config['benchmark']['max_batch_size']:,} docs/insertMany")

    try:
        run_benchmark(config)
    except KeyboardInterrupt:
        print("\n\nBenchmark interrupted by user.")
        sys.exit(0)
    except Exception as e:
        print(f"\nFATAL: {e}")
        raise


if __name__ == "__main__":
    main()
