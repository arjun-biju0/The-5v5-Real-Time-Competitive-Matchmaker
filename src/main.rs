/// ============================================================
/// 5v5 Real-Time Competitive Matchmaker — main.rs  (v3)
/// ============================================================
/// All five original flaws fixed, plus the v2 conflict explosion
/// addressed with a Claimed-ID set per snapshot cycle.
///
/// Architecture:
///
///   Ticker thread  →  produces one sorted snapshot per TICK_MS
///                     and publishes it on the SnapshotBus.
///
///   SnapshotBus    →  also owns a per-snapshot ClaimSet: a shared
///                     bitfield workers use to atomically "reserve"
///                     player indices before paying the full eviction
///                     cost.  Claim succeeds with a single CAS; on
///                     the next tick the ClaimSet is wiped.
///
///   Workers        →  each owns a non-overlapping MMR stripe.
///                     On each tick they:
///                       1. Read the shared snapshot (Arc clone, O(1))
///                       2. Find a window in their stripe
///                       3. CAS-claim all 10 indices atomically
///                       4. Only then call evict_batch on the real pool
///
///   This eliminates the eviction-conflict stampede while keeping
///   workers fully independent and lock-free on the hot path.
///
/// Fixes retained from v2:
///   - Region / ping constraint
///   - Mutual-acceptance quality gate (vs. max-spread)
///   - Relaxation tier distribution in metrics (vs. wall-clock counter)
///   - Brute-force C(10,5)=252 optimal team split
/// ============================================================

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, AtomicUsize, AtomicU8, Ordering},
        Arc, RwLock,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use rand::Rng;

// ── tunables ────────────────────────────────────────────────
const MATCH_SIZE:       usize = 10;
const TEAM_SIZE:        usize = MATCH_SIZE / 2;
const BASE_MMR_WINDOW:  f64   = 150.0;
const MAX_MMR_WINDOW:   f64   = 600.0;
const RELAX_STEP:       f64   = 75.0;
const RELAX_EPOCH_SECS: f64   = 5.0;
const WORKER_THREADS:   usize = 4;
const TICK_MS:          u64   = 10;
const MONITOR_SECS:     u64   = 1;
const REGIONS:          u8    = 4;   // 0=NA 1=EU 2=APAC 3=SA
const MMR_MAX:          f64   = 3000.0;
// ────────────────────────────────────────────────────────────

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

// ── domain types ────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct Player {
    pub id:          u64,
    pub mmr:         f64,
    pub region:      u8,
    pub enqueued_at: u64,
}

impl Player {
    pub fn wait_secs(&self) -> f64 {
        (now_ms().saturating_sub(self.enqueued_at)) as f64 / 1_000.0
    }

    /// Per-player acceptance window, widens every RELAX_EPOCH_SECS.
    pub fn allowed_window(&self) -> f64 {
        let epochs = (self.wait_secs() / RELAX_EPOCH_SECS).floor();
        (BASE_MMR_WINDOW + epochs * RELAX_STEP).min(MAX_MMR_WINDOW)
    }

    pub fn relax_tier(&self) -> u8 {
        (self.wait_secs() / RELAX_EPOCH_SECS).floor().min(2.0) as u8
    }
}

#[derive(Debug)]
pub struct Match {
    pub id:            u64,
    pub team_a:        Vec<u64>,
    pub team_b:        Vec<u64>,
    pub avg_mmr:       f64,
    pub mmr_spread:    f64,
    pub balance_delta: f64,
    pub region:        u8,
}

// ── metrics (all atomic) ─────────────────────────────────────

#[derive(Default)]
pub struct Metrics {
    pub players_enqueued: AtomicU64,
    pub matches_formed:   AtomicU64,
    pub total_wait_ms:    AtomicU64,
    pub total_balance:    AtomicU64,
    pub pool_size:        AtomicUsize,
    pub tier0:            AtomicUsize,
    pub tier1:            AtomicUsize,
    pub tier2plus:        AtomicUsize,
    pub evict_conflicts:  AtomicU64,   // real pool evictions that failed
    pub claim_conflicts:  AtomicU64,   // CAS claim races (cheap, no rollback)
}

// ── sharded pool ─────────────────────────────────────────────

const SHARDS: usize = 16;
type Shard = std::sync::Mutex<HashMap<u64, Player>>;

pub struct PlayerPool {
    shards: Vec<Shard>,
}

impl PlayerPool {
    pub fn new() -> Self {
        Self { shards: (0..SHARDS).map(|_| std::sync::Mutex::new(HashMap::new())).collect() }
    }

    fn si(id: u64) -> usize { (id as usize) % SHARDS }

    pub fn insert(&self, p: Player) -> bool {
        let mut g = self.shards[Self::si(p.id)].lock().unwrap();
        if g.contains_key(&p.id) { return false; }
        g.insert(p.id, p);
        true
    }

    /// Evict a batch (consistent lock order, deadlock-free).
    pub fn evict_batch(&self, ids: &[u64]) -> Vec<Player> {
        let mut by_shard: Vec<(usize, u64)> =
            ids.iter().map(|&id| (Self::si(id), id)).collect();
        by_shard.sort_unstable_by_key(|&(s, _)| s);

        let mut out = Vec::with_capacity(ids.len());
        let mut i = 0;
        while i < by_shard.len() {
            let si = by_shard[i].0;
            let mut g = self.shards[si].lock().unwrap();
            while i < by_shard.len() && by_shard[i].0 == si {
                if let Some(p) = g.remove(&by_shard[i].1) { out.push(p); }
                i += 1;
            }
        }
        out
    }

    /// Full snapshot, sorted by (region, mmr).  Called only by the
    /// single Ticker thread — not by workers.
    pub fn snapshot_sorted(&self) -> Vec<Player> {
        let mut out = Vec::new();
        for s in &self.shards { out.extend(s.lock().unwrap().values().cloned()); }
        out.sort_unstable_by(|a, b| {
            a.region.cmp(&b.region)
                .then_with(|| a.mmr.partial_cmp(&b.mmr).unwrap())
        });
        out
    }

    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.lock().unwrap().len()).sum()
    }
}

// ── ClaimSet ──────────────────────────────────────────────────
//
// A per-snapshot array of atomic bytes — one per player position in
// the snapshot.  A worker atomically swaps 0→1 for all 10 indices in
// its chosen window; if any index is already 1 (taken by another worker
// on the *same* tick), it backs off and tries the next window.
//
// Because the ClaimSet is replaced on each new tick, there's no
// need to "unclaim" on rollback — stale claims simply vanish.
//
// Cost: 10 atomic byte CAS operations per match formed, vs. v2's
// 10 Mutex lock/unlock pairs + HashMap removals + re-inserts on failure.

pub struct ClaimSet {
    slots: Vec<AtomicU8>,
}

impl ClaimSet {
    pub fn new(n: usize) -> Self {
        Self { slots: (0..n).map(|_| AtomicU8::new(0)).collect() }
    }

    /// Try to claim all indices.  Returns true only if every index
    /// transitions 0→1 in this call.  On failure the already-set
    /// indices are left at 1 (they expire with the tick).
    pub fn try_claim(&self, indices: &[usize]) -> bool {
        for &i in indices {
            if self.slots[i].compare_exchange(0, 1, Ordering::AcqRel, Ordering::Relaxed).is_err() {
                return false;
            }
        }
        true
    }
}

// ── SnapshotBus ───────────────────────────────────────────────

pub struct TickData {
    pub players:  Arc<Vec<Player>>,
    pub claims:   Arc<ClaimSet>,
}

impl TickData {
    fn new(players: Vec<Player>) -> Self {
        let n = players.len();
        Self {
            claims:  Arc::new(ClaimSet::new(n)),
            players: Arc::new(players),
        }
    }
}

pub struct SnapshotBus {
    inner: RwLock<Arc<TickData>>,
}

impl SnapshotBus {
    pub fn new() -> Self {
        Self { inner: RwLock::new(Arc::new(TickData::new(Vec::new()))) }
    }

    pub fn publish(&self, players: Vec<Player>) {
        *self.inner.write().unwrap() = Arc::new(TickData::new(players));
    }

    pub fn read(&self) -> Arc<TickData> {
        Arc::clone(&*self.inner.read().unwrap())
    }
}

// ── mutual-acceptance quality gate ────────────────────────────
//
// Every player in the window must accept every other player.
// Because the slice is MMR-sorted, only endpoint checks are needed:
//   for each player p:  |p.mmr - lo| ≤ p.window  AND  |hi - p.mmr| ≤ p.window

fn mutually_accepted(window: &[Player]) -> bool {
    debug_assert_eq!(window.len(), MATCH_SIZE);
    let lo = window.first().unwrap().mmr;
    let hi = window.last().unwrap().mmr;
    window.iter().all(|p| {
        let w = p.allowed_window();
        (p.mmr - lo) <= w && (hi - p.mmr) <= w
    })
}

// ── window search (region-aware, stripe-partitioned) ──────────

fn find_window(
    tick:      &TickData,
    stripe_lo: f64,
    stripe_hi: f64,
    metrics:   &Metrics,
) -> Option<Vec<usize>> {
    let players = &tick.players;
    if players.len() < MATCH_SIZE { return None; }

    let start_search = players.partition_point(|p| p.mmr < stripe_lo);

    for start in start_search..=(players.len() - MATCH_SIZE) {
        let anchor = &players[start];
        if anchor.mmr >= stripe_hi { break; }

        let region = anchor.region;
        // Fast region check: if last player in window is different region, skip
        if players[start + MATCH_SIZE - 1].region != region { continue; }
        if players[start..start + MATCH_SIZE].iter().any(|p| p.region != region) { continue; }

        if !mutually_accepted(&players[start..start + MATCH_SIZE]) { continue; }

        // Attempt atomic claim of all 10 indices
        let indices: Vec<usize> = (start..start + MATCH_SIZE).collect();
        if tick.claims.try_claim(&indices) {
            return Some(indices);
        }
        // Another worker claimed some of these indices on this tick — try next
        metrics.claim_conflicts.fetch_add(1, Ordering::Relaxed);
    }
    None
}

// ── brute-force optimal team split  C(10,5)=252 ──────────────

fn split_teams_optimal(players: &[Player]) -> (Vec<u64>, Vec<u64>, f64) {
    assert_eq!(players.len(), MATCH_SIZE);
    let total: f64 = players.iter().map(|p| p.mmr).sum();
    let mut best_delta = f64::MAX;
    let mut best_mask: u16 = 0b0000011111;
    let mut mask = best_mask;
    loop {
        let sum_a: f64 = (0..MATCH_SIZE)
            .filter(|&i| mask & (1 << i) != 0)
            .map(|i| players[i].mmr)
            .sum();
        let delta = (sum_a - (total - sum_a)).abs() / TEAM_SIZE as f64;
        if delta < best_delta {
            best_delta = delta;
            best_mask = mask;
            if delta < 1e-9 { break; }
        }
        let c = mask & mask.wrapping_neg();
        let r = mask + c;
        let next = (((r ^ mask) >> 2) / c) | r;
        if next >= (1 << MATCH_SIZE) { break; }
        mask = next;
    }
    let a: Vec<u64> = (0..MATCH_SIZE).filter(|&i| best_mask&(1<<i)!=0).map(|i|players[i].id).collect();
    let b: Vec<u64> = (0..MATCH_SIZE).filter(|&i| best_mask&(1<<i)==0).map(|i|players[i].id).collect();
    (a, b, best_delta)
}

// ── worker thread ─────────────────────────────────────────────

fn worker_loop(
    pool:      Arc<PlayerPool>,
    bus:       Arc<SnapshotBus>,
    metrics:   Arc<Metrics>,
    match_tx:  std::sync::mpsc::Sender<Match>,
    worker_id: usize,
) {
    let stripe    = MMR_MAX / WORKER_THREADS as f64;
    let overlap   = MAX_MMR_WINDOW;              // slight overlap at boundaries
    let stripe_lo = worker_id as f64 * stripe;
    let stripe_hi = stripe_lo + stripe + overlap;

    let mut match_counter: u64 = (worker_id as u64) << 48;
    let mut rng = rand::thread_rng();
    let mut last_tick = Arc::as_ptr(&bus.read()) as usize; // detect tick change

    loop {
        let tick = bus.read();
        let tick_ptr = Arc::as_ptr(&tick) as usize;

        if tick.players.len() < MATCH_SIZE {
            thread::sleep(Duration::from_millis(5 + rng.gen_range(0..5)));
            continue;
        }

        // ① Find + claim a window (cheap: atomics only)
        let Some(indices) = find_window(&tick, stripe_lo, stripe_hi, &metrics) else {
            // No window available this tick — yield until next tick
            if tick_ptr == last_tick {
                thread::sleep(Duration::from_millis(TICK_MS / 2));
            }
            last_tick = tick_ptr;
            continue;
        };
        last_tick = tick_ptr;

        let candidate_ids: Vec<u64> = indices.iter().map(|&i| tick.players[i].id).collect();
        drop(tick); // release snapshot Arc

        // ② Evict from the real pool (should almost always succeed now)
        let evicted = pool.evict_batch(&candidate_ids);
        if evicted.len() < MATCH_SIZE {
            // Extremely rare: player disconnected between snapshot and eviction
            metrics.evict_conflicts.fetch_add(1, Ordering::Relaxed);
            for p in evicted { pool.insert(p); }
            continue;
        }

        // ③ Build match
        let mut players = evicted;
        players.sort_unstable_by(|a, b| a.mmr.partial_cmp(&b.mmr).unwrap());

        let region = players[0].region;
        let (team_a, team_b, balance_delta) = split_teams_optimal(&players);
        let avg_mmr    = players.iter().map(|p| p.mmr).sum::<f64>() / MATCH_SIZE as f64;
        let mmr_spread = players.last().unwrap().mmr - players.first().unwrap().mmr;
        let total_wait: u64 = players.iter()
            .map(|p| now_ms().saturating_sub(p.enqueued_at)).sum();

        match_counter += 1;
        let m = Match { id: match_counter, team_a, team_b, avg_mmr, mmr_spread, balance_delta, region };

        metrics.matches_formed.fetch_add(1, Ordering::Relaxed);
        metrics.total_wait_ms.fetch_add(total_wait, Ordering::Relaxed);
        metrics.total_balance.fetch_add((balance_delta * 1_000.0) as u64, Ordering::Relaxed);
        let _ = match_tx.send(m);
    }
}

// ── ticker thread ─────────────────────────────────────────────

fn ticker_loop(pool: Arc<PlayerPool>, bus: Arc<SnapshotBus>, metrics: Arc<Metrics>) {
    loop {
        let snap = pool.snapshot_sorted();

        let (mut t0, mut t1, mut t2) = (0usize, 0usize, 0usize);
        for p in &snap {
            match p.relax_tier() { 0 => t0+=1, 1 => t1+=1, _ => t2+=1 }
        }
        metrics.pool_size.store(snap.len(), Ordering::Relaxed);
        metrics.tier0.store(t0, Ordering::Relaxed);
        metrics.tier1.store(t1, Ordering::Relaxed);
        metrics.tier2plus.store(t2, Ordering::Relaxed);

        bus.publish(snap);
        thread::sleep(Duration::from_millis(TICK_MS));
    }
}

// ── monitor thread ────────────────────────────────────────────

fn monitor_loop(metrics: Arc<Metrics>) {
    let start = Instant::now();
    let mut last = (0u64, Instant::now());

    loop {
        thread::sleep(Duration::from_secs(MONITOR_SECS));

        let matches   = metrics.matches_formed.load(Ordering::Relaxed);
        let enqueued  = metrics.players_enqueued.load(Ordering::Relaxed);
        let pool_sz   = metrics.pool_size.load(Ordering::Relaxed);
        let tw        = metrics.total_wait_ms.load(Ordering::Relaxed);
        let tb        = metrics.total_balance.load(Ordering::Relaxed);
        let t0        = metrics.tier0.load(Ordering::Relaxed);
        let t1        = metrics.tier1.load(Ordering::Relaxed);
        let t2        = metrics.tier2plus.load(Ordering::Relaxed);
        let ev_conf   = metrics.evict_conflicts.load(Ordering::Relaxed);
        let cl_conf   = metrics.claim_conflicts.load(Ordering::Relaxed);

        let dt  = last.1.elapsed().as_secs_f64();
        let mps = (matches - last.0) as f64 / dt;
        let aw  = if matches > 0 { tw as f64 / (matches * MATCH_SIZE as u64) as f64 } else { 0.0 };
        let ab  = if matches > 0 { (tb as f64 / 1_000.0) / matches as f64 } else { 0.0 };

        println!(
            "[{:5.1}s] pool={:5}(t0={} t1={} t2+={}) | enq={:7} | matches={:6} ({:5.1}/s) \
             | wait={:4.0}ms | balΔ={:.2} | claim_conf={} evict_conf={}",
            start.elapsed().as_secs_f64(),
            pool_sz, t0, t1, t2,
            enqueued, matches, mps, aw, ab,
            cl_conf, ev_conf,
        );
        last = (matches, Instant::now());
    }
}

// ── main ──────────────────────────────────────────────────────

fn main() {
    println!("=== 5v5 Matchmaker v3 ===");
    println!("Workers={} | Tick={}ms | Regions={} | BaseWindow={:.0} | MaxWindow={:.0}",
        WORKER_THREADS, TICK_MS, REGIONS, BASE_MMR_WINDOW, MAX_MMR_WINDOW);
    println!("Quality gate: mutual acceptance (not max-spread)");
    println!("Team split  : brute-force C(10,5)=252\n");

    let pool    = Arc::new(PlayerPool::new());
    let bus     = Arc::new(SnapshotBus::new());
    let metrics = Arc::new(Metrics::default());
    let (tx, rx) = std::sync::mpsc::channel::<Match>();

    { let (p,b,m) = (Arc::clone(&pool), Arc::clone(&bus), Arc::clone(&metrics));
      thread::spawn(move || ticker_loop(p, b, m)); }

    for wid in 0..WORKER_THREADS {
        let (p,b,m,t) = (Arc::clone(&pool), Arc::clone(&bus), Arc::clone(&metrics), tx.clone());
        thread::spawn(move || worker_loop(p, b, m, t, wid));
    }

    { let m = Arc::clone(&metrics); thread::spawn(move || monitor_loop(m)); }

    let region_names = ["NA","EU","APAC","SA"];
    thread::spawn(move || {
        for m in rx {
            let r = region_names.get(m.region as usize).unwrap_or(&"??");
            println!("  ✓ Match#{} [{}] avg={:.0}MMR spread={:.0} balΔ={:.2} A={:?} B={:?}",
                m.id, r, m.avg_mmr, m.mmr_spread, m.balance_delta, m.team_a, m.team_b);
        }
    });

    // Demo: 600 players across 4 regions
    println!("[Demo] Injecting 600 players across 4 regions…");
    let mut rng = rand::thread_rng();
    for i in 0u64..600 {
        let region   = (i % REGIONS as u64) as u8;
        let base_mmr = 1000.0 + region as f64 * 200.0;
        let p = Player {
            id: i,
            mmr: base_mmr + rng.gen_range(-300.0..300.0_f64),
            region,
            enqueued_at: now_ms(),
        };
        if pool.insert(p) { metrics.players_enqueued.fetch_add(1, Ordering::Relaxed); }
        if i % 60 == 59 { thread::sleep(Duration::from_millis(20)); }
    }

    println!("[Demo] Running for 20 s…\n");
    thread::sleep(Duration::from_secs(20));

    let m = metrics.matches_formed.load(Ordering::Relaxed);
    println!("\n=== Final ===");
    println!("  Enqueued      : {}", metrics.players_enqueued.load(Ordering::Relaxed));
    println!("  Matched       : {} players ({} matches)", m * MATCH_SIZE as u64, m);
    println!("  Remaining     : {}", pool.len());
    println!("  Claim confl.  : {}", metrics.claim_conflicts.load(Ordering::Relaxed));
    println!("  Evict confl.  : {}", metrics.evict_conflicts.load(Ordering::Relaxed));
}
