use std::fs::File;
use std::io::{BufWriter, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const NBINS: usize = 162;

const MANTISSAS: [u64; 20] = [
    100, 112, 126, 141, 158, 178, 200, 224, 251, 282, 316, 355, 398, 447, 501, 562, 631, 708, 794,
    891,
];

pub fn lat_bounds() -> Vec<u64> {
    let mut out = Vec::with_capacity(NBINS - 1);
    let mut pow = 10u64;
    for _ in 0..8 {
        for m in MANTISSAS {
            out.push(m * pow);
        }
        pow *= 10;
    }
    out.push(100_000_000_000);
    out
}

#[repr(align(128))]
#[derive(Default)]
pub struct Pad(pub AtomicU64);

pub struct ShardMetrics {
    pub accepted: Pad,
    pub processed: Pad,
    pub sales: Pad,
    pub rows: Pad,
    pub bytes: Pad,
    pub sched: Vec<AtomicU64>,
    pub ingest: Vec<AtomicU64>,
    pub max_sched: AtomicU64,
    pub max_ingest: AtomicU64,
}

impl ShardMetrics {
    fn new(rated: bool) -> ShardMetrics {
        let n = if rated { NBINS } else { 0 };
        ShardMetrics {
            accepted: Pad::default(),
            processed: Pad::default(),
            sales: Pad::default(),
            rows: Pad::default(),
            bytes: Pad::default(),
            sched: (0..n).map(|_| AtomicU64::new(0)).collect(),
            ingest: (0..n).map(|_| AtomicU64::new(0)).collect(),
            max_sched: AtomicU64::new(0),
            max_ingest: AtomicU64::new(0),
        }
    }

    pub fn add(c: &Pad, v: u64) {
        c.0.fetch_add(v, Ordering::Release);
    }

    pub fn record(&self, bounds: &[u64], sched_ns: u64, ingest_ns: u64) {
        if self.sched.is_empty() {
            return;
        }
        if sched_ns > self.max_sched.load(Ordering::Acquire) {
            self.max_sched.store(sched_ns, Ordering::Release);
        }
        if ingest_ns > self.max_ingest.load(Ordering::Acquire) {
            self.max_ingest.store(ingest_ns, Ordering::Release);
        }
        let bs = bounds.partition_point(|b| *b < sched_ns);
        let bi = bounds.partition_point(|b| *b < ingest_ns);
        self.sched[bs].fetch_add(1, Ordering::Release);
        self.ingest[bi].fetch_add(1, Ordering::Release);
    }
}

pub struct MetricsConfig {
    pub argv: Vec<String>,
    pub rate: Option<f64>,
    pub replicate: u32,
    pub total_events: u64,
    pub chunk: usize,
    pub groups: Vec<(usize, u64)>,
    pub speed: f64,
}

pub fn schedule_due(groups: &[(usize, u64)], speed: f64) -> Vec<(u64, u64)> {
    let speed = if speed > 0.0 { speed } else { 1.0 };
    let mut cum = 0u64;
    groups
        .iter()
        .map(|g| {
            cum += g.0 as u64;
            ((g.1 as f64 / speed) as u64, cum)
        })
        .collect()
}

pub fn due_total(due: &[(u64, u64)], tns: u64) -> u64 {
    let i = due.partition_point(|d| d.0 <= tns);
    if i == 0 {
        0
    } else {
        due[i - 1].1
    }
}

struct Out {
    w: BufWriter<File>,
    buf: Vec<u8>,
    seq: u64,
    last_t: u64,
    err: Option<String>,
}

pub struct Metrics {
    cfg: MetricsConfig,
    due: Vec<(u64, u64)>,
    bounds: Vec<u64>,
    shards: OnceLock<Vec<Arc<ShardMetrics>>>,
    start: OnceLock<Instant>,
    wall_ms: OnceLock<i64>,
    stop: AtomicBool,
    out: Mutex<Out>,
    handle: Mutex<Option<JoinHandle<()>>>,
    fin: Mutex<Option<Result<(), String>>>,
}

fn json_str(b: &mut Vec<u8>, s: &str) {
    b.push(b'"');
    for c in s.chars() {
        match c {
            '"' => b.extend_from_slice(b"\\\""),
            '\\' => b.extend_from_slice(b"\\\\"),
            '\n' => b.extend_from_slice(b"\\n"),
            '\r' => b.extend_from_slice(b"\\r"),
            '\t' => b.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                b.extend_from_slice(format!("\\u{:04x}", c as u32).as_bytes());
            }
            c => {
                let mut tmp = [0u8; 4];
                b.extend_from_slice(c.encode_utf8(&mut tmp).as_bytes());
            }
        }
    }
    b.push(b'"');
}

fn json_arr(b: &mut Vec<u8>, v: &[u64]) {
    b.push(b'[');
    for (i, x) in v.iter().enumerate() {
        if i > 0 {
            b.push(b',');
        }
        b.extend_from_slice(x.to_string().as_bytes());
    }
    b.push(b']');
}

fn rss_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines().find(|l| l.starts_with("VmRSS:")).and_then(|l| {
                l.split_whitespace()
                    .nth(1)
                    .and_then(|n| n.parse::<u64>().ok())
            })
        })
        .map_or(0, |kb| kb * 1024)
}

fn emit(o: &mut Out) {
    o.buf.push(b'\n');
    let r = o.w.write_all(&o.buf).and_then(|_| o.w.flush());
    if let Err(e) = r {
        if o.err.is_none() {
            o.err = Some(e.to_string());
        }
    }
    o.buf.clear();
}

impl Metrics {
    pub fn new(f: File, cfg: MetricsConfig) -> Arc<Metrics> {
        let due = schedule_due(&cfg.groups, cfg.speed);
        let m = Arc::new(Metrics {
            cfg,
            due,
            bounds: lat_bounds(),
            shards: OnceLock::new(),
            start: OnceLock::new(),
            wall_ms: OnceLock::new(),
            stop: AtomicBool::new(false),
            out: Mutex::new(Out {
                w: BufWriter::with_capacity(1 << 16, f),
                buf: Vec::new(),
                seq: 0,
                last_t: 0,
                err: None,
            }),
            handle: Mutex::new(None),
            fin: Mutex::new(None),
        });
        let m2 = m.clone();
        *m.handle.lock().unwrap() = Some(thread::spawn(move || m2.run()));
        m
    }

    pub fn bounds(&self) -> &[u64] {
        &self.bounds
    }

    pub fn scheduled(&self) -> bool {
        !self.cfg.groups.is_empty()
    }

    pub fn rated(&self) -> bool {
        self.cfg.rate.is_some() || self.scheduled()
    }

    pub fn attach(&self, n: usize) -> Vec<Arc<ShardMetrics>> {
        let v: Vec<Arc<ShardMetrics>> = (0..n)
            .map(|_| Arc::new(ShardMetrics::new(self.rated())))
            .collect();
        let _ = self.shards.set(v.clone());
        v
    }

    pub fn begin(&self, start: Instant) {
        if self.start.set(start).is_ok() {
            let wall = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as i64)
                - start.elapsed().as_millis() as i64;
            let _ = self.wall_ms.set(wall);
        }
    }

    fn run(&self) {
        let start = loop {
            if let Some(s) = self.start.get() {
                break *s;
            }
            if self.stop.load(Ordering::Acquire) {
                return;
            }
            thread::sleep(Duration::from_millis(1));
        };
        {
            let mut o = self.out.lock().unwrap();
            self.write_start(&mut o);
            self.write_tick(&mut o, start);
        }
        let mut k = 1u32;
        loop {
            let target = start + Duration::from_secs(k as u64);
            loop {
                if self.stop.load(Ordering::Acquire) {
                    return;
                }
                let now = Instant::now();
                if now >= target {
                    break;
                }
                let d = target - now;
                if d > Duration::from_micros(200) {
                    thread::sleep(d.min(Duration::from_millis(20)) - Duration::from_micros(100));
                } else {
                    std::hint::spin_loop();
                }
            }
            let mut o = self.out.lock().unwrap();
            self.write_tick(&mut o, start);
            k += 1;
        }
    }

    fn shard_list(&self) -> &[Arc<ShardMetrics>] {
        self.shards.get().map_or(&[], |v| v.as_slice())
    }

    fn write_start(&self, o: &mut Out) {
        let b = &mut o.buf;
        b.extend_from_slice(br#"{"v":1,"kind":"start","lang":"rust","runtime_version":"#);
        json_str(b, env!("STOCK_RUSTC_VERSION"));
        b.extend_from_slice(
            format!(
                ",\"wall_start_unix_ms\":{},\"interval_ns\":1000000000,\"shards\":{},\"replicate\":{},\"rate\":",
                self.wall_ms.get().copied().unwrap_or(0),
                self.shard_list().len(),
                self.cfg.replicate
            )
            .as_bytes(),
        );
        match self.cfg.rate {
            Some(r) => b.extend_from_slice(format!("{}", r).as_bytes()),
            None => b.extend_from_slice(b"null"),
        }
        if self.scheduled() {
            let sp = if self.cfg.speed > 0.0 {
                self.cfg.speed
            } else {
                1.0
            };
            b.extend_from_slice(
                format!(
                    ",\"schedule\":{{\"groups\":{},\"speed\":{},\"send\":\"group\"}},\"chunk\":null",
                    self.cfg.groups.len(),
                    sp
                )
                .as_bytes(),
            );
        } else {
            b.extend_from_slice(
                format!(",\"schedule\":null,\"chunk\":{}", self.cfg.chunk).as_bytes(),
            );
        }
        b.extend_from_slice(
            format!(
                ",\"total_events\":{},\"lat_bounds_ns\":",
                self.cfg.total_events
            )
            .as_bytes(),
        );
        json_arr(b, &self.bounds);
        b.extend_from_slice(b",\"argv\":[");
        for (i, a) in self.cfg.argv.iter().enumerate() {
            if i > 0 {
                b.push(b',');
            }
            json_str(b, a);
        }
        b.extend_from_slice(b"]}");
        emit(o);
    }

    fn write_tick(&self, o: &mut Out, start: Instant) {
        let sh = self.shard_list();
        let n = sh.len();
        let rated = self.rated();
        let mut sales = 0u64;
        let mut proc = vec![0u64; n];
        let mut sched = vec![0u64; NBINS];
        let mut ingest = vec![0u64; NBINS];
        let mut rows = 0u64;
        let mut bytes = 0u64;
        let mut acc = vec![0u64; n];
        for (i, s) in sh.iter().enumerate() {
            sales += s.sales.0.load(Ordering::Acquire);
            proc[i] = s.processed.0.load(Ordering::Acquire);
            if rated {
                for j in 0..NBINS {
                    sched[j] += s.sched[j].load(Ordering::Acquire);
                    ingest[j] += s.ingest[j].load(Ordering::Acquire);
                }
            }
            acc[i] = s.accepted.0.load(Ordering::Acquire);
            rows += s.rows.0.load(Ordering::Acquire);
            bytes += s.bytes.0.load(Ordering::Acquire);
        }
        let tns = start.elapsed().as_nanos() as u64;
        let acc_t: u64 = acc.iter().sum();
        let proc_t: u64 = proc.iter().sum();
        let queue: Vec<u64> = acc
            .iter()
            .zip(proc.iter())
            .map(|(a, p)| a.saturating_sub(*p))
            .collect();
        let seq = o.seq;
        o.seq += 1;
        let b = &mut o.buf;
        b.extend_from_slice(
            format!(
                r#"{{"v":1,"kind":"tick","seq":{},"t_ns":{},"due_total":"#,
                seq, tns
            )
            .as_bytes(),
        );
        if self.scheduled() {
            let due = due_total(&self.due, tns).min(self.cfg.total_events);
            b.extend_from_slice(due.to_string().as_bytes());
        } else {
            match self.cfg.rate {
                Some(r) => {
                    let due = ((tns as f64 * r / 1e9) as u64 + 1).min(self.cfg.total_events);
                    b.extend_from_slice(due.to_string().as_bytes());
                }
                None => b.extend_from_slice(b"null"),
            }
        }
        b.extend_from_slice(
            format!(
                ",\"accepted_total\":{},\"processed_total\":{},\"processed_sales_total\":{},\"shard_accepted_total\":",
                acc_t, proc_t, sales
            )
            .as_bytes(),
        );
        json_arr(b, &acc);
        b.extend_from_slice(b",\"shard_processed_total\":");
        json_arr(b, &proc);
        b.extend_from_slice(b",\"shard_queue_len\":");
        json_arr(b, &queue);
        b.extend_from_slice(
            format!(
                ",\"history_rows_total\":{},\"history_bytes_total\":{},\"lat_sched_hist\":",
                rows, bytes
            )
            .as_bytes(),
        );
        if rated {
            json_arr(b, &sched);
            b.extend_from_slice(b",\"lat_ingest_hist\":");
            json_arr(b, &ingest);
        } else {
            b.extend_from_slice(b"null,\"lat_ingest_hist\":null");
        }
        b.extend_from_slice(format!(",\"rt\":{{\"rss_bytes\":{}}}}}", rss_bytes()).as_bytes());
        emit(o);
        o.last_t = tns;
    }

    pub fn finish(&self, ok: bool) -> Result<(), String> {
        let mut fin = self.fin.lock().unwrap();
        if let Some(r) = fin.as_ref() {
            return r.clone();
        }
        self.begin(Instant::now());
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.lock().unwrap().take() {
            let _ = h.join();
        }
        let start = *self.start.get().unwrap();
        let mut o = self.out.lock().unwrap();
        if o.seq == 0 {
            self.write_start(&mut o);
        }
        self.write_tick(&mut o, start);
        let (mut ms, mut mi) = (0u64, 0u64);
        for s in self.shard_list() {
            ms = ms.max(s.max_sched.load(Ordering::Acquire));
            mi = mi.max(s.max_ingest.load(Ordering::Acquire));
        }
        let status = if !ok || o.err.is_some() {
            "error"
        } else {
            "ok"
        };
        let (t, ticks) = (o.last_t, o.seq);
        let rated = self.rated();
        let b = &mut o.buf;
        b.extend_from_slice(
            format!(
                r#"{{"v":1,"kind":"end","status":"{}","t_ns":{},"ticks":{},"#,
                status, t, ticks
            )
            .as_bytes(),
        );
        if rated {
            b.extend_from_slice(
                format!(r#""lat_sched_max_ns":{},"lat_ingest_max_ns":{}}}"#, ms, mi).as_bytes(),
            );
        } else {
            b.extend_from_slice(br#""lat_sched_max_ns":null,"lat_ingest_max_ns":null}"#);
        }
        emit(&mut o);
        let r = match o.err.clone() {
            Some(e) => Err(e),
            None => Ok(()),
        };
        *fin = Some(r.clone());
        r
    }
}
