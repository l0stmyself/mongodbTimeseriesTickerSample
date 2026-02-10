"""
Metrics collector for the time series benchmark.

Records per-tick and per-batch latencies, computes percentiles, and
exports results to JSON and CSV.
"""

import csv
import json
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

import numpy as np


@dataclass
class TickResult:
    """Result of inserting all documents for a single tick (1 second of data)."""

    tick_number: int
    timestamp: str
    tick_latency_ms: float       # Wall-clock time for the entire tick
    batch_latencies_ms: list     # Latency of each worker's insertMany
    num_documents: int
    overrun: bool                # True if tick took longer than the interval


@dataclass
class MetricsCollector:
    """Collects and aggregates benchmark metrics."""

    tick_results: list = field(default_factory=list)
    warmup_ticks: int = 0
    _start_time: float = 0.0
    _total_docs: int = 0

    def start(self):
        self._start_time = time.perf_counter()

    def record_tick(
        self,
        tick_number: int,
        tick_latency_s: float,
        batch_latencies_s: list[float],
        num_documents: int,
        tick_interval: float,
    ):
        """Record the result of one tick."""
        result = TickResult(
            tick_number=tick_number,
            timestamp=datetime.now(timezone.utc).isoformat(),
            tick_latency_ms=round(tick_latency_s * 1000, 3),
            batch_latencies_ms=[round(b * 1000, 3) for b in batch_latencies_s],
            num_documents=num_documents,
            overrun=tick_latency_s > tick_interval,
        )
        self.tick_results.append(result)
        self._total_docs += num_documents

    def _measurement_results(self) -> list[TickResult]:
        """Return only results after warmup."""
        return self.tick_results[self.warmup_ticks:]

    def compute_summary(self) -> dict:
        """Compute aggregate statistics over the measurement period."""
        results = self._measurement_results()
        if not results:
            return {"error": "No measurement data collected"}

        tick_latencies = np.array([r.tick_latency_ms for r in results])
        all_batch_latencies = np.array(
            [b for r in results for b in r.batch_latencies_ms]
        )
        total_docs = sum(r.num_documents for r in results)
        elapsed_s = (time.perf_counter() - self._start_time) if self._start_time else 0
        num_overruns = sum(1 for r in results if r.overrun)

        summary = {
            "benchmark_info": {
                "measurement_ticks": len(results),
                "warmup_ticks": self.warmup_ticks,
                "total_documents_inserted": total_docs,
                "elapsed_seconds": round(elapsed_s, 2),
                "overrun_ticks": num_overruns,
                "overrun_pct": round(num_overruns / len(results) * 100, 2),
            },
            "throughput": {
                "avg_docs_per_second": round(
                    total_docs / max(len(results), 1), 0
                ),
                "effective_docs_per_second": round(
                    total_docs / max(elapsed_s, 0.001), 0
                ),
            },
            "tick_latency_ms": _percentile_summary(tick_latencies),
            "batch_latency_ms": _percentile_summary(all_batch_latencies),
        }

        return summary

    def save_summary_json(self, filepath: str):
        """Save summary statistics to a JSON file."""
        summary = self.compute_summary()
        os.makedirs(os.path.dirname(filepath) or ".", exist_ok=True)
        with open(filepath, "w") as f:
            json.dump(summary, f, indent=2)
        return summary

    def save_detail_csv(self, filepath: str):
        """Save per-tick detail to a CSV file."""
        results = self._measurement_results()
        os.makedirs(os.path.dirname(filepath) or ".", exist_ok=True)
        with open(filepath, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow([
                "tick_number",
                "timestamp",
                "tick_latency_ms",
                "min_batch_ms",
                "max_batch_ms",
                "mean_batch_ms",
                "num_documents",
                "overrun",
            ])
            for r in results:
                batches = r.batch_latencies_ms
                writer.writerow([
                    r.tick_number,
                    r.timestamp,
                    r.tick_latency_ms,
                    round(min(batches), 3) if batches else 0,
                    round(max(batches), 3) if batches else 0,
                    round(sum(batches) / len(batches), 3) if batches else 0,
                    r.num_documents,
                    r.overrun,
                ])

    def print_live_progress(self, tick_number: int, tick_latency_ms: float):
        """Print a single line of live progress."""
        results = self._measurement_results()
        if not results:
            return
        recent = results[-min(10, len(results)):]
        avg_lat = sum(r.tick_latency_ms for r in recent) / len(recent)
        total_docs = sum(r.num_documents for r in results)
        overruns = sum(1 for r in results if r.overrun)
        print(
            f"  Tick {tick_number:>5d} | "
            f"latency {tick_latency_ms:>8.1f} ms | "
            f"avg(10) {avg_lat:>8.1f} ms | "
            f"docs {total_docs:>12,d} | "
            f"overruns {overruns:>4d}"
        )


def _percentile_summary(data: np.ndarray) -> dict:
    """Compute standard percentile statistics for an array of values."""
    if len(data) == 0:
        return {}
    return {
        "min": round(float(np.min(data)), 3),
        "p50": round(float(np.percentile(data, 50)), 3),
        "p75": round(float(np.percentile(data, 75)), 3),
        "p90": round(float(np.percentile(data, 90)), 3),
        "p95": round(float(np.percentile(data, 95)), 3),
        "p99": round(float(np.percentile(data, 99)), 3),
        "p999": round(float(np.percentile(data, 99.9)), 3),
        "max": round(float(np.max(data)), 3),
        "mean": round(float(np.mean(data)), 3),
        "std": round(float(np.std(data)), 3),
    }


def format_summary_table(summary: dict) -> str:
    """Format the summary dict as a human-readable table."""
    from tabulate import tabulate

    lines = []

    # --- Benchmark Info ---
    info = summary.get("benchmark_info", {})
    lines.append("=" * 70)
    lines.append("  BENCHMARK RESULTS")
    lines.append("=" * 70)
    info_rows = [
        ["Measurement ticks", info.get("measurement_ticks", "N/A")],
        ["Warmup ticks", info.get("warmup_ticks", "N/A")],
        ["Total documents inserted", f"{info.get('total_documents_inserted', 0):,}"],
        ["Elapsed seconds", info.get("elapsed_seconds", "N/A")],
        ["Overrun ticks", f"{info.get('overrun_ticks', 0)} ({info.get('overrun_pct', 0)}%)"],
    ]
    lines.append(tabulate(info_rows, tablefmt="simple"))
    lines.append("")

    # --- Throughput ---
    tp = summary.get("throughput", {})
    lines.append("  THROUGHPUT")
    lines.append("-" * 40)
    tp_rows = [
        ["Avg docs/sec (by ticks)", f"{tp.get('avg_docs_per_second', 0):,.0f}"],
        ["Effective docs/sec (by wall clock)", f"{tp.get('effective_docs_per_second', 0):,.0f}"],
    ]
    lines.append(tabulate(tp_rows, tablefmt="simple"))
    lines.append("")

    # --- Latency tables ---
    for label, key in [
        ("TICK LATENCY (ms) — time to insert all docs for 1 second of data", "tick_latency_ms"),
        ("BATCH LATENCY (ms) — time for a single insertMany call", "batch_latency_ms"),
    ]:
        data = summary.get(key, {})
        if not data:
            continue
        lines.append(f"  {label}")
        lines.append("-" * 70)
        headers = ["min", "p50", "p75", "p90", "p95", "p99", "p99.9", "max", "mean", "std"]
        values = [
            data.get("min", ""),
            data.get("p50", ""),
            data.get("p75", ""),
            data.get("p90", ""),
            data.get("p95", ""),
            data.get("p99", ""),
            data.get("p999", ""),
            data.get("max", ""),
            data.get("mean", ""),
            data.get("std", ""),
        ]
        lines.append(tabulate([values], headers=headers, tablefmt="simple", floatfmt=".2f"))
        lines.append("")

    return "\n".join(lines)
