/// ============================================================
/// 5v5 Matchmaker v3 — Simulation / Load-Test (simulate.rs)
/// ============================================================
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering},
        Arc, RwLock,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use rand::Rng;

const N_INJECTORS:      usize = 8;
const SIM_SECS:         u64   = 30;
const MATCH_SIZE:       usize = 10;
const TEAM_SIZE:        usize = MATCH_SIZE / 2;
const BASE_MMR_WINDOW:  f64   = 150.0;
const MAX_MMR_WINDOW:   f64   = 600.0;
const RELAX_STEP:       f64   = 75.0;
const RELAX_EPOCH_SECS: f64   = 5.0;
const WORKER_THREADS:   usize = 4;
const TICK_MS:          u64   = 10;
const REGIONS:          u8    = 4;
const MMR_MAX:          f64   = 3000.0;

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

#[derive(Clone)]
struct Player { id: u64, mmr: f64, region: u8, enqueued_at: u64 }
impl Player {
    fn wait_secs(&self)      -> f64 { (now_ms().saturating_sub(self.enqueued_at)) as f64/1_000.0 }
    fn allowed_window(&self) -> f64 { let e=(self.wait_secs()/RELAX_EPOCH_SECS).floor(); (BASE_MMR_WINDOW+e*RELAX_STEP).min(MAX_MMR_WINDOW) }
    fn relax_tier(&self)     -> u8  { (self.wait_secs()/RELAX_EPOCH_SECS).floor().min(2.0) as u8 }
}

#[derive(Default)]
struct Metrics {
    enqueued:      AtomicU64,
    matched:       AtomicU64,
    total_wait:    AtomicU64,
    total_bal:     AtomicU64,
    pool_sz:       AtomicUsize,
    tier0:         AtomicUsize,
    tier1:         AtomicUsize,
    tier2:         AtomicUsize,
    claim_conf:    AtomicU64,
    evict_conf:    AtomicU64,
}

const SHARDS: usize = 16;
type Shard = std::sync::Mutex<HashMap<u64, Player>>;
struct Pool { shards: Vec<Shard> }
impl Pool {
    fn new() -> Self { Self { shards: (0..SHARDS).map(|_| std::sync::Mutex::new(HashMap::new())).collect() } }
    fn si(id: u64) -> usize { (id as usize) % SHARDS }
    fn insert(&self, p: Player) -> bool {
        let mut g = self.shards[Self::si(p.id)].lock().unwrap();
        if g.contains_key(&p.id) { return false; }
        g.insert(p.id, p); true
    }
    fn evict_batch(&self, ids: &[u64]) -> Vec<Player> {
        let mut bs: Vec<(usize,u64)> = ids.iter().map(|&id|(Self::si(id),id)).collect();
        bs.sort_unstable_by_key(|&(s,_)| s);
        let mut out = Vec::with_capacity(ids.len());
        let mut i = 0;
        while i < bs.len() {
            let si = bs[i].0;
            let mut g = self.shards[si].lock().unwrap();
            while i < bs.len() && bs[i].0 == si {
                if let Some(p) = g.remove(&bs[i].1) { out.push(p); }
                i += 1;
            }
        }
        out
    }
    fn snapshot_sorted(&self) -> Vec<Player> {
        let mut out = Vec::new();
        for s in &self.shards { out.extend(s.lock().unwrap().values().cloned()); }
        out.sort_unstable_by(|a,b| a.region.cmp(&b.region).then_with(||a.mmr.partial_cmp(&b.mmr).unwrap()));
        out
    }
    fn len(&self) -> usize { self.shards.iter().map(|s| s.lock().unwrap().len()).sum() }
}

struct ClaimSet { slots: Vec<AtomicU8> }
impl ClaimSet {
    fn new(n: usize) -> Self { Self { slots: (0..n).map(|_| AtomicU8::new(0)).collect() } }
    fn try_claim(&self, indices: &[usize]) -> bool {
        for &i in indices {
            if self.slots[i].compare_exchange(0, 1, Ordering::AcqRel, Ordering::Relaxed).is_err() {
                return false;
            }
        }
        true
    }
}

struct TickData { players: Arc<Vec<Player>>, claims: Arc<ClaimSet> }
impl TickData {
    fn new(v: Vec<Player>) -> Self { let n=v.len(); Self { claims: Arc::new(ClaimSet::new(n)), players: Arc::new(v) } }
}

struct Bus { inner: RwLock<Arc<TickData>> }
impl Bus {
    fn new() -> Self { Self { inner: RwLock::new(Arc::new(TickData::new(Vec::new()))) } }
    fn publish(&self, v: Vec<Player>) { *self.inner.write().unwrap() = Arc::new(TickData::new(v)); }
    fn read(&self) -> Arc<TickData> { Arc::clone(&*self.inner.read().unwrap()) }
}

fn mutually_accepted(w: &[Player]) -> bool {
    let lo=w.first().unwrap().mmr; let hi=w.last().unwrap().mmr;
    w.iter().all(|p| { let ww=p.allowed_window(); (p.mmr-lo)<=ww && (hi-p.mmr)<=ww })
}

fn find_window(tick: &TickData, stripe_lo: f64, stripe_hi: f64, metrics: &Metrics) -> Option<Vec<usize>> {
    let players = &tick.players;
    if players.len() < MATCH_SIZE { return None; }
    let start_search = players.partition_point(|p| p.mmr < stripe_lo);
    for start in start_search..=(players.len()-MATCH_SIZE) {
        if players[start].mmr >= stripe_hi { break; }
        let region = players[start].region;
        if players[start+MATCH_SIZE-1].region != region { continue; }
        if players[start..start+MATCH_SIZE].iter().any(|p| p.region != region) { continue; }
        if !mutually_accepted(&players[start..start+MATCH_SIZE]) { continue; }
        let idx: Vec<usize> = (start..start+MATCH_SIZE).collect();
        if tick.claims.try_claim(&idx) { return Some(idx); }
        metrics.claim_conf.fetch_add(1, Ordering::Relaxed);
    }
    None
}

fn split_optimal(players: &[Player]) -> f64 {
    let total: f64 = players.iter().map(|p| p.mmr).sum();
    let mut best = f64::MAX;
    let mut mask: u16 = 0b0000011111;
    loop {
        let sa: f64 = (0..MATCH_SIZE).filter(|&i| mask&(1<<i)!=0).map(|i|players[i].mmr).sum();
        let d = (sa-(total-sa)).abs()/TEAM_SIZE as f64;
        if d < best { best=d; if d<1e-9 { break; } }
        let c=mask&mask.wrapping_neg(); let r=mask+c;
        let next=(((r^mask)>>2)/c)|r;
        if next>=(1<<MATCH_SIZE) { break; }
        mask=next;
    }
    best
}

fn ticker(pool: Arc<Pool>, bus: Arc<Bus>, metrics: Arc<Metrics>, done: Arc<AtomicBool>) {
    while !done.load(Ordering::Relaxed) {
        let snap = pool.snapshot_sorted();
        let (mut t0,mut t1,mut t2) = (0,0,0);
        for p in &snap { match p.relax_tier() { 0=>t0+=1, 1=>t1+=1, _=>t2+=1 } }
        metrics.pool_sz.store(snap.len(), Ordering::Relaxed);
        metrics.tier0.store(t0, Ordering::Relaxed);
        metrics.tier1.store(t1, Ordering::Relaxed);
        metrics.tier2.store(t2, Ordering::Relaxed);
        bus.publish(snap);
        thread::sleep(Duration::from_millis(TICK_MS));
    }
}

fn worker(pool: Arc<Pool>, bus: Arc<Bus>, metrics: Arc<Metrics>, done: Arc<AtomicBool>, wid: usize) {
    let stripe    = MMR_MAX / WORKER_THREADS as f64;
    let stripe_lo = wid as f64 * stripe;
    let stripe_hi = stripe_lo + stripe + MAX_MMR_WINDOW;
    let mut rng = rand::thread_rng();
    let mut last_tick_ptr = 0usize;

    while !done.load(Ordering::Relaxed) {
        let tick = bus.read();
        let tp   = Arc::as_ptr(&tick) as usize;
        if tick.players.len() < MATCH_SIZE { thread::sleep(Duration::from_millis(3+rng.gen_range(0..5))); continue; }
        let Some(idx) = find_window(&tick, stripe_lo, stripe_hi, &metrics) else {
            if tp == last_tick_ptr { thread::sleep(Duration::from_millis(TICK_MS/2)); }
            last_tick_ptr = tp; continue;
        };
        last_tick_ptr = tp;
        let ids: Vec<u64> = idx.iter().map(|&i| tick.players[i].id).collect();
        drop(tick);
        let ev = pool.evict_batch(&ids);
        if ev.len() < MATCH_SIZE {
            metrics.evict_conf.fetch_add(1, Ordering::Relaxed);
            for p in ev { pool.insert(p); }
            continue;
        }
        let mut se = ev;
        se.sort_unstable_by(|a,b| a.mmr.partial_cmp(&b.mmr).unwrap());
        let bd = split_optimal(&se);
        let tw: u64 = se.iter().map(|p| now_ms().saturating_sub(p.enqueued_at)).sum();
        metrics.matched.fetch_add(1, Ordering::Relaxed);
        metrics.total_wait.fetch_add(tw, Ordering::Relaxed);
        metrics.total_bal.fetch_add((bd*1_000.0) as u64, Ordering::Relaxed);
    }
}

fn injector(pool: Arc<Pool>, metrics: Arc<Metrics>, done: Arc<AtomicBool>, base: u64, rate: Arc<AtomicU64>) {
    let mut rng = rand::thread_rng();
    let mut next_id = base;
    while !done.load(Ordering::Relaxed) {
        let region = rng.gen_range(0..REGIONS);
        let base_mmr = 800.0 + region as f64 * 300.0;
        let p = Player { id: next_id, mmr: base_mmr+rng.gen_range(-250.0..250.0_f64), region, enqueued_at: now_ms() };
        if pool.insert(p) { metrics.enqueued.fetch_add(1, Ordering::Relaxed); }
        next_id += N_INJECTORS as u64;
        thread::sleep(Duration::from_millis(rate.load(Ordering::Relaxed)));
    }
}

fn main() {
    println!("╔══════════════════════════════════════════════════════════╗");
    println!("║   5v5 Matchmaker v3 — Simulation / Load-Test             ║");
    println!("║   shared snapshot + ClaimSet + MMR stripes + regions     ║");
    println!("╠══════════════════════════════════════════════════════════╣");
    println!("║ Injectors={} Workers={} Regions={} Duration={}s          ║",
        N_INJECTORS, WORKER_THREADS, REGIONS, SIM_SECS);
    println!("╚══════════════════════════════════════════════════════════╝\n");

    let pool    = Arc::new(Pool::new());
    let bus     = Arc::new(Bus::new());
    let metrics = Arc::new(Metrics::default());
    let done    = Arc::new(AtomicBool::new(false));
    let rate_ms = Arc::new(AtomicU64::new(10));

    { let (p,b,m,d)=(Arc::clone(&pool),Arc::clone(&bus),Arc::clone(&metrics),Arc::clone(&done));
      thread::spawn(move || ticker(p,b,m,d)); }

    for wid in 0..WORKER_THREADS {
        let (p,b,m,d)=(Arc::clone(&pool),Arc::clone(&bus),Arc::clone(&metrics),Arc::clone(&done));
        thread::spawn(move || worker(p,b,m,d,wid));
    }

    for i in 0..N_INJECTORS {
        let (p,m,d,r)=(Arc::clone(&pool),Arc::clone(&metrics),Arc::clone(&done),Arc::clone(&rate_ms));
        thread::spawn(move || injector(p,m,d,i as u64,r));
    }

    { let (r,d)=(Arc::clone(&rate_ms),Arc::clone(&done));
      thread::spawn(move || {
          let phases: &[u64] = &[10,2,1,5,15,3,1,8];
          let mut ph=0;
          while !d.load(Ordering::Relaxed) {
              let delay=phases[ph%phases.len()];
              r.store(delay, Ordering::Relaxed);
              println!("[Tide] injection delay → {}ms/player/thread", delay);
              ph+=1;
              thread::sleep(Duration::from_secs(4));
          }
      }); }

    let start  = Instant::now();
    let mut last = (0u64, Instant::now());

    while start.elapsed().as_secs() < SIM_SECS {
        thread::sleep(Duration::from_secs(2));
        let matches  = metrics.matched.load(Ordering::Relaxed);
        let enqueued = metrics.enqueued.load(Ordering::Relaxed);
        let pool_sz  = metrics.pool_sz.load(Ordering::Relaxed);
        let t0       = metrics.tier0.load(Ordering::Relaxed);
        let t1       = metrics.tier1.load(Ordering::Relaxed);
        let t2       = metrics.tier2.load(Ordering::Relaxed);
        let tw       = metrics.total_wait.load(Ordering::Relaxed);
        let tb       = metrics.total_bal.load(Ordering::Relaxed);
        let cc       = metrics.claim_conf.load(Ordering::Relaxed);
        let ec       = metrics.evict_conf.load(Ordering::Relaxed);
        let dt       = last.1.elapsed().as_secs_f64();
        let mps      = (matches-last.0) as f64/dt;
        let aw       = if matches>0 { tw as f64/(matches*MATCH_SIZE as u64) as f64 } else { 0.0 };
        let ab       = if matches>0 { (tb as f64/1_000.0)/matches as f64 } else { 0.0 };

        println!(
            "[{:4.0}s] pool={:6}(t0={} t1={} t2+={}) enq={:8} matches={:6} ({:5.1}/s) wait={:4.0}ms balΔ={:.2} cc={} ec={}",
            start.elapsed().as_secs_f64(), pool_sz, t0, t1, t2,
            enqueued, matches, mps, aw, ab, cc, ec
        );
        last = (matches, Instant::now());
    }

    done.store(true, Ordering::Relaxed);
    thread::sleep(Duration::from_millis(200));

    let matches  = metrics.matched.load(Ordering::Relaxed);
    let enqueued = metrics.enqueued.load(Ordering::Relaxed);
    let tw       = metrics.total_wait.load(Ordering::Relaxed);
    let tb       = metrics.total_bal.load(Ordering::Relaxed);

    println!("\n╔══════════════════════════════════════════════════════════╗");
    println!("║              SIMULATION RESULTS v3                      ║");
    println!("╠══════════════════════════════════════════════════════════╣");
    println!("║  Duration          : {}s", SIM_SECS);
    println!("║  Players Enqueued  : {}", enqueued);
    println!("║  Matches Formed    : {} ({} players)", matches, matches*MATCH_SIZE as u64);
    println!("║  Throughput        : {:.1} matches/s", matches as f64/SIM_SECS as f64);
    println!("║  Avg Wait          : {:.0}ms", if matches>0 { tw as f64/(matches*MATCH_SIZE as u64) as f64 } else { 0.0 });
    println!("║  Avg Balance Δ     : {:.2} MMR", if matches>0 { (tb as f64/1_000.0)/matches as f64 } else { 0.0 });
    println!("║  Remaining Pool    : {}", pool.len());
    println!("║  Claim Conflicts   : {}", metrics.claim_conf.load(Ordering::Relaxed));
    println!("║  Evict Conflicts   : {}", metrics.evict_conf.load(Ordering::Relaxed));
    println!("╚══════════════════════════════════════════════════════════╝");
}
