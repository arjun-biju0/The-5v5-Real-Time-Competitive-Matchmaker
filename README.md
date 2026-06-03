# 5v5 Real-Time Competitive Matchmaker

A high-performance, multi-threaded 5v5 matchmaking engine written in Rust. Forms **200–700+ balanced matches/second** with sub-30ms average wait times.

---

## Quick Start

```bash
cargo build --release

# 600-player demo (20s)
./target/release/matchmaker

# 30-second load simulation
./target/release/simulate
```

> Only dependency: `rand = "0.8"`

---

## How It Works

A single **Ticker** thread snapshots and sorts the player pool every 10ms and publishes it to a shared `SnapshotBus`. Four **Worker** threads each own a non-overlapping MMR stripe and scan their slice of the snapshot for valid matches concurrently.

### MMR Window Relaxation

Players start with a tight ±150 MMR acceptance window that widens every 5 seconds, up to a maximum of ±600. This guarantees eventual placement for every player without a hard timeout.

```
allowed_window = min(150 + floor(wait_secs / 5) × 75, 600)
```

### Conflict-Free Claiming — `ClaimSet`

Each snapshot carries a `ClaimSet`: a per-player array of `AtomicU8`. Before touching the real pool, a worker atomically CAS-claims all 10 player slots. If any slot is already taken by another worker, it moves on. The `ClaimSet` is discarded with each new tick — no unclaim step needed. This reduces eviction conflicts to near zero.

### Optimal Team Splitting

After claiming 10 players, all **C(10,5) = 252** possible team assignments are evaluated using Gosper's hack (bitmask enumeration). The split minimising `|avg_A − avg_B|` is chosen — a brute-force optimum that runs in microseconds at this scale.

### Sharded Pool

The player pool is split across **16 mutex-guarded shards** keyed by player ID. Batch evictions acquire shards in a consistent order to prevent deadlock. Contention is ~16× lower than a single lock.

---

## Performance (30s Load Test)

```
Players Enqueued : 80060
Matches Formed   : 8000
Throughput       : 266.7 matches/s
Avg Wait         : 27ms
Avg Team Δ MMR   : 0.38 MMR
Remaining Pool   : 60
Claim Conflicts  : 189245
Evict Conflicts  : 0
```


---

## File Structure

```
src/
  main.rs      — core engine + 600-player demo
  simulate.rs  — 30s concurrent load test
Cargo.toml
```
