# banking-stage-timing-harness

A standalone timing harness for measuring `BankingStage` latency against the
Alpenglow/Votor block-production budget.

---

## Background

Alpenglow replaces TowerBFT with Votor, a two-phase fast-finalization protocol.
Section 3.5 of the whitepaper (Table 10) defines the per-slot time budget:

| Symbol        | Value  | Meaning                                     |
|---------------|--------|---------------------------------------------|
| `Δ_block`     | 400 ms | Time allowed for a leader to produce a block |
| `Δ_timeout`   | 1200 ms| Skip-vote timer (3 × Δ_block)               |
| fast-final target | ~150 ms | Median finalization from §3.7 simulation |

The paper's §3.7 simulation explicitly excludes block-execution time from its
latency numbers — that budget is owned entirely by the banking stage. This
harness measures whether `BankingStage` honours that budget under load.

---

## What it measures

Two signals are collected on every iteration:

**1. Batch-to-first-entry latency** (primary)

Measures the wall-clock time from when a packet batch is handed to
`BankingStage` via `non_vote_sender` until the first non-empty entry appears on
the PoH `entry_receiver`. This is the end-to-end scheduling + execution +
PoH-record round-trip. A value exceeding `Δ_block` (400 ms) means a real leader
would miss the fast-finalization path.

**2. Scheduler wakeup jitter** (secondary, diagnostic)

On each iteration the loop calls `tokio::time::sleep(1ms)` and measures the
actual elapsed time. The excess over 1 ms is OS scheduling jitter on the tokio
reactor thread. High jitter correlates with CPU-scheduling problems and helps
distinguish that root cause from I/O stalls or allocator pauses (see Diagnosis
below).

---

## How it works

### Harness setup

`Harness::new()` mirrors the test infrastructure used throughout
`core/src/banking_stage.rs`:

1. **Genesis config** — `create_genesis_config_with_leader` followed by
   `ticks_per_slot *= 1024`. Scaling ticks keeps the PoH recorder in the same
   slot for the entire run; without this the recorder hits `MaxHeightReached`
   after one slot and stops accepting transactions.

2. **PoH recorder** — `create_test_recorder` (the same function used by
   `banking_stage` unit tests). Returns an `entry_receiver` that emits every
   `Entry` the banking stage commits.

3. **Banking channels** — `BankingTracer::new_disabled()` + `create_channels()`
   produces the three ingress channels (`non_vote`, `tpu_vote`, `gossip_vote`)
   that `BankingStage` consumes.

4. **BankingStage** — `BankingStage::new_num_threads` with
   `BlockProductionMethod::CentralSchedulerGreedy` and
   `SchedulerPacing::Disabled`. Pacing is disabled so the scheduler never
   artificially delays batches; all measured latency is real pipeline overhead.

### Measurement loop

```
for each iteration until DURATION_SECS elapsed:
    T0 = now()
    sleep(1ms)                            ← jitter sample
    send burst of TX_COUNT transactions
    poll entry_receiver until non-empty Entry or BUDGET_MS timeout
    record latency = now() - T0 (or budget+1ms on timeout)
```

All latency and jitter samples are collected into `Vec<Duration>` and sorted at
the end for percentile calculation.

### Jitter classification

After the run, `classify_jitter` maps the two p99 signals to one of three root
causes:

| Condition                              | Diagnosis                          |
|----------------------------------------|------------------------------------|
| latency p99 ≤ budget                   | No problem — within Votor budget   |
| latency p99 > budget AND jitter p99 > 5ms | CPU scheduling — try `SCHED_FIFO` or CPU pinning |
| latency p99 > budget AND p50 > 150ms   | I/O stalls — inspect `iostat -x` and blockstore write latency |
| latency p99 > budget, low jitter, low p50 | Allocator pauses — profile with `heaptrack` or tune jemalloc `dirty_decay_ms` |

---

## Usage

```bash
# Default: 500 tx/burst, 15-second run, 400ms budget
cargo run -p banking-stage-timing-harness

# Custom parameters via environment variables
TX_COUNT=1000 DURATION_SECS=30 BUDGET_MS=200 \
    cargo run -p banking-stage-timing-harness

# With tokio-console (attach in a second terminal)
cargo run -p banking-stage-timing-harness --features tokio-console
tokio-console
```

### Environment variables

| Variable        | Default | Description                              |
|-----------------|---------|------------------------------------------|
| `TX_COUNT`      | 500     | Transactions per burst                   |
| `DURATION_SECS` | 15      | How long to run                          |
| `BUDGET_MS`     | 400     | Votor Δ_block budget to measure against  |

---

## Sample output

```
banking-stage-timing-harness
  tx_count : 500
  duration : 15s
  budget   : 400ms

  Budget:        400 ms  (Alpenglow §3.5 Δ_block)
  Iterations:     180
  Violations:       3  (1.7%)

  Batch-to-first-entry latency:
    p50       12 ms
    p95       47 ms
    p99      390 ms
    max      420 ms  ← EXCEEDS BUDGET

  Scheduler jitter  [sleep(1ms) overrun]:
    p50     0.18 ms
    p99     1.20 ms
    max     2.40 ms

  Reference  fast-final target: 150 ms  skip-vote timeout: 1200 ms
  Diagnosis: None — within Votor budget
```

A `p99` above budget with low jitter and low `p50` points to infrequent
allocator pauses rather than systemic scheduling or I/O problems.

---

## Diagnosing latency problems

### CPU scheduling (`SCHED_FIFO` / CPU pinning)

Indicated by high jitter p99 (> 5 ms). The OS is preempting the tokio reactor
or banking worker threads.

```bash
# Pin to isolated CPUs (Linux)
sudo cset shield --cpu 2-5 --kthread on
sudo cset shield --exec cargo -- run -p banking-stage-timing-harness

# Or raise scheduler priority
sudo chrt -f 50 cargo run -p banking-stage-timing-harness
```

### I/O stalls (blockstore writes)

Indicated by elevated p50 latency (> 150 ms). Every committed entry requires a
RocksDB write; if the underlying device is slow or the write buffer is full,
every burst pays that cost.

```bash
# Watch blockstore device during a run
iostat -x 1

# Profile RocksDB write latency
ROCKSDB_LOG_LEVEL=info cargo run -p banking-stage-timing-harness
```

### Allocator pauses

Indicated by high p99 with normal p50 and normal jitter — random spikes with no
scheduling signal. jemalloc's background thread reclaims dirty pages in bursts;
tuning `dirty_decay_ms` spreads the cost.

```bash
# Profile allocations
cargo build -p banking-stage-timing-harness
heaptrack ./target/debug/banking-stage-timing-harness
heaptrack_gui heaptrack.banking-stage-timing-harness.*.zst

# Tune jemalloc decay (add to program env)
_RJEM_MALLOC_CONF=dirty_decay_ms:5000,muzzy_decay_ms:5000
```

### tokio-console

When built with `--features tokio-console`, the binary instruments the tokio
runtime. Attach `tokio-console` to see per-task wakeup latency on the
`BankingMgr` reactor thread. Note: `spawn_blocking` workers (`solCoWorker00`…)
run outside the async runtime and will not appear; use `perf` or `dtrace` for
those.

---

## Relationship to the paper

- §3.5 Table 10 — source of `VOTOR_BLOCK_BUDGET` (400 ms) and `VOTOR_TIMEOUT` (1200 ms)
- §3.7 Figure 13 — source of `VOTOR_FAST_FINAL_TARGET` (150 ms median finalization)
- §3.7 explicitly excludes block execution time from simulated latencies, which
  is the justification for treating `Δ_block` as the banking-stage budget
