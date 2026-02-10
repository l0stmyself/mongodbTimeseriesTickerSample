# MongoDB Time Series Benchmark — Ticker Data Ingestion

A benchmark tool to measure MongoDB Atlas time series collection ingestion performance
for high-throughput Indian equities exchange (NSE/BSE) ticker data.

**Target workload:** ~80,000 stocks × 1 tick/second = **80K documents/second** sustained.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                     EC2 Instance (Client)                          │
│                                                                     │
│  ┌──────────────┐    ┌─────────────────────────────────────────┐   │
│  │              │    │          Thread Pool (N workers)         │   │
│  │    Data      │    │  ┌────────┐ ┌────────┐     ┌────────┐  │   │
│  │  Generator   │───▶│  │Worker 1│ │Worker 2│ ... │Worker N│  │   │
│  │  (80K docs)  │    │  │ 5K docs│ │ 5K docs│     │ 5K docs│  │   │
│  │              │    │  └───┬────┘ └───┬────┘     └───┬────┘  │   │
│  └──────────────┘    └──────┼──────────┼──────────────┼───────┘   │
│                             │          │              │            │
│  ┌──────────────┐           │  insertMany(ordered=false)          │
│  │   Metrics    │◀──────────┼──────────┼──────────────┼───────    │
│  │  Collector   │           │          │              │            │
│  │ P90/95/99    │           │          │              │            │
│  └──────────────┘           │          │              │            │
└─────────────────────────────┼──────────┼──────────────┼───────────┘
                              │          │              │
                         VPC Peering / AWS PrivateLink
                              │          │              │
┌─────────────────────────────┼──────────┼──────────────┼───────────┐
│                    MongoDB Atlas (M40+)                             │
│                                                                     │
│  ┌─────────────────────────────────────────────────────────────┐   │
│  │            Time Series Collection: "ticks"                   │   │
│  │                                                               │   │
│  │  timeField:   "timestamp"                                     │   │
│  │  metaField:   "meta" → {symbol: "RELIANCE", exchange: "NSE"} │   │
│  │  granularity: "seconds" (bucket span ≤ 1 hour)                │   │
│  │                                                               │   │
│  │  Indexes:                                                     │   │
│  │    - meta.symbol (equality)                                   │   │
│  │    - meta.symbol + timestamp (range queries)                  │   │
│  │    - meta.exchange + timestamp (exchange-wide queries)        │   │
│  └─────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────┘
```

## Document Schema

Each tick document follows a **consistent field order** with **no empty fields** (best practice for compression):

```json
{
    "timestamp":  "2025-01-15T09:30:00.000Z",
    "meta": {
        "symbol":   "RELIANCE",
        "exchange": "NSE"
    },
    "open":       2450.50,
    "high":       2455.75,
    "low":        2448.20,
    "close":      2452.30,
    "prev_close": 2448.00,
    "volume":     125000,
    "turnover":   306537500.00,
    "trades":     5420,
    "change":     4.30,
    "pct_change": 0.18
}
```

## Best Practices Applied

Based on [MongoDB Time Series Best Practices](https://www.mongodb.com/docs/manual/core/timeseries/timeseries-best-practices/):

| Best Practice | Implementation |
|---|---|
| **Batch writes with `insertMany`** | Each worker calls `insertMany(ordered=False)` with up to 5K docs |
| **Sort by metaField in batches** | Documents within each batch are pre-sorted by `meta.symbol` |
| **Consistent field order** | Uses `OrderedDict` to guarantee field order across all 80K docs |
| **No empty fields/arrays** | All fields populated for every document |
| **Round numeric data** | Prices to 2 decimal places, volume/trades as integers |
| **Stable metaField** | `{symbol, exchange}` — identifiers that never change |
| **`seconds` granularity** | Matches 1-second ingestion interval; bucket span up to 1 hour |
| **Multiple writer clients** | Configurable thread pool (default: 16 workers) |
| **Secondary indexes** | On `meta.symbol`, `meta.symbol+timestamp`, `meta.exchange+timestamp` |

## Prerequisites

- **Python 3.11+**
- **MongoDB Atlas Cluster** (M40 or higher recommended for 80K docs/sec)
- **AWS EC2 Instance** in the same region as your Atlas cluster (see sizing guide below)

## Quick Start

### 1. Clone & install dependencies

```bash
cd mongodbTimeseriesBenchmark
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Configure

Edit `config.yaml` and set your MongoDB Atlas connection string:

```yaml
mongodb:
  uri: "mongodb+srv://myuser:mypass@mycluster.abcde.mongodb.net/?retryWrites=true&w=majority"
```

### 3. Run the benchmark

```bash
# Full benchmark with defaults (80K symbols, 16 workers, 5min duration)
python benchmark.py

# Quick test run
python benchmark.py --symbols 1000 --workers 4 --duration 30 --warmup 5

# Override via CLI
python benchmark.py --uri "mongodb+srv://..." --workers 32 --duration 600

# Without dropping the collection first
python benchmark.py --no-drop
```

### 4. View results

Results are saved to the `results/` directory:

- `summary_YYYYMMDD_HHMMSS.json` — Aggregate metrics (P50, P90, P95, P99, throughput)
- `detail_YYYYMMDD_HHMMSS.csv` — Per-tick latency detail

Console output example:

```
======================================================================
  BENCHMARK RESULTS
======================================================================
Measurement ticks           300
Warmup ticks                 30
Total documents inserted  24,000,000
Elapsed seconds             330.45
Overrun ticks               3 (1.00%)

  THROUGHPUT
----------------------------------------
Avg docs/sec (by ticks)       80,000
Effective docs/sec (by clock) 72,631

  TICK LATENCY (ms) — time to insert all docs for 1 second of data
----------------------------------------------------------------------
  min    p50    p75    p90    p95    p99   p99.9    max   mean    std
  320    485    530    620    710    890   1050    1200    502     95

  BATCH LATENCY (ms) — time for a single insertMany call
----------------------------------------------------------------------
  min    p50    p75    p90    p95    p99   p99.9    max   mean    std
   85    140    165    210    260    380    520     650    152     62
```

## AWS Infrastructure Recommendations

### EC2 Instance Selection

| Instance Type | vCPUs | RAM | Network | Use Case |
|---|---|---|---|---|
| `c5.4xlarge` | 16 | 32 GB | Up to 10 Gbps | Good starting point |
| `c5.9xlarge` | 36 | 72 GB | 10 Gbps | 80K symbols, 16-32 workers |
| `c5n.9xlarge` | 36 | 96 GB | 50 Gbps | Max network throughput |
| `c6i.8xlarge` | 32 | 64 GB | 12.5 Gbps | Latest gen, cost-effective |

**Key considerations:**
- **Same AWS region** as your MongoDB Atlas cluster (e.g., both in `ap-south-1` for India)
- **VPC Peering** or **AWS PrivateLink** between EC2 VPC and Atlas for lowest latency
- Compute-optimized instances (c5/c6i) are ideal since the workload is CPU-bound (data generation) + I/O-bound (network writes)

### MongoDB Atlas Cluster Sizing

| Tier | RAM | Storage | vCPUs | Expected Throughput |
|---|---|---|---|---|
| M40 | 16 GB | 128 GB | 4 | ~30-50K docs/sec |
| M50 | 32 GB | 256 GB | 8 | ~60-90K docs/sec |
| M60 | 64 GB | 512 GB | 16 | ~100-150K docs/sec |
| M80 | 128 GB | 1 TB | 32 | ~200K+ docs/sec |

**Recommendations:**
- Start with **M50** for 80K docs/sec target
- Enable **auto-scaling** for storage
- Use **NVMe storage** tier for lowest write latency
- Same region as EC2 (`ap-south-1` for Mumbai)

### Network Configuration

1. **VPC Peering** (recommended):
   - Create a VPC peering connection between your EC2 VPC and the Atlas VPC
   - Eliminates public internet traversal
   - Typically adds < 1 ms latency

2. **AWS PrivateLink** (alternative):
   - Available on Atlas M10+ dedicated clusters
   - Private endpoint within your VPC
   - No data transfer charges

## Tuning Guide

### Finding Optimal Workers

```bash
# Test with increasing worker counts
for w in 4 8 16 32 48 64; do
    echo "=== Testing with $w workers ==="
    python benchmark.py --workers $w --duration 60 --warmup 10
done
```

### Finding Optimal Batch Size

```bash
# Test with different batch sizes
for b in 1000 2500 5000 10000; do
    echo "=== Testing batch size $b ==="
    python benchmark.py --batch-size $b --duration 60 --warmup 10
done
```

### Key Metrics to Watch

- **P99 tick latency < 1000 ms**: You're keeping up with real-time (1 tick/sec)
- **Overrun % < 5%**: Most ticks complete within the 1-second window
- **P99 batch latency**: The bottleneck indicator for individual `insertMany` calls

### If You're Falling Behind (overrun > 10%)

1. **Increase workers** — more parallel `insertMany` calls
2. **Decrease batch size** — smaller payloads per call
3. **Upgrade Atlas tier** — more server-side write capacity
4. **Enable sharding** — shard by `meta` field for horizontal scaling
5. **Use a larger EC2 instance** — more CPU for data generation
6. **Check network** — ensure VPC peering is active, not going through public internet

## Project Structure

```
mongodbTimeseriesBenchmark/
├── benchmark.py              # Main entry point — CLI + benchmark loop
├── config.yaml               # All configuration (MongoDB, benchmark, output)
├── requirements.txt          # Python dependencies
├── README.md                 # This file
├── src/
│   ├── __init__.py
│   ├── collection_setup.py   # Creates time series collection + indexes
│   ├── data_generator.py     # Generates realistic NSE/BSE ticker data
│   └── metrics.py            # Latency recording + percentile computation
└── results/                  # Output directory (created automatically)
    ├── summary_*.json        # Aggregate metrics
    └── detail_*.csv          # Per-tick latency detail
```

## License

Internal benchmarking tool. Adjust as needed for your use case.
