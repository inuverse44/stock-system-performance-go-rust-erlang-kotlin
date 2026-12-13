use crate::event::{Event, StoredAt, Ts};
use crate::hash::{FxMap, FxSet};
use crate::metrics::{Metrics, ShardMetrics};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub const HIST_HEADER: &str = "seq\tstore\tjan\tevent_id\ttxn\tevent_type\tstrategy\taction\tdelta_milli\tevent_time\tcalc_time\tarrival_time\tstored_at\tbalance_after_milli\n";

#[derive(Default)]
struct Jan {
    rows: Vec<Row>,
    applied_ns: i64,
}

struct Row {
    calc: Ts,
    ord: u8,
    id: Arc<str>,
    qty: i64,
}

#[derive(Default)]
struct Txn {
    events: Vec<Event>,
    eff: Vec<bool>,
}

type Key = (u32, Arc<str>);

pub struct Shard {
    seen: FxSet<Key>,
    txns: FxMap<Key, Txn>,
    rows: FxMap<u32, FxMap<Arc<str>, Jan>>,
    has_store_row: FxMap<u32, FxSet<Arc<str>>>,
    seqs: FxMap<u32, u64>,
    out: Option<BufWriter<File>>,
    buf: Vec<u8>,
    pub latencies_ns: Vec<u64>,
    pub latencies_sched_ns: Vec<u64>,
    pub history_rows: u64,
    pub error: Option<String>,
    mx: Option<Arc<ShardMetrics>>,
    bounds: Vec<u64>,
    pend_rows: u64,
    pend_bytes: u64,
}

fn jan_mut<'a>(
    rows: &'a mut FxMap<u32, FxMap<Arc<str>, Jan>>,
    store: u32,
    jan: &Arc<str>,
) -> &'a mut Jan {
    let m = rows.entry(store).or_default();
    if !m.contains_key(&**jan) {
        m.insert(jan.clone(), Jan::default());
    }
    m.get_mut(&**jan).unwrap()
}

fn effective(events: &[Event]) -> Vec<bool> {
    let mut eff = vec![false; events.len()];
    let mut s2: Option<usize> = None;
    let mut s3: Option<usize> = None;
    let mut s4: Option<usize> = None;
    let mut s5: Option<usize> = None;
    for (i, e) in events.iter().enumerate() {
        match e.strategy {
            1 => eff[i] = true,
            2 => {
                if s2.is_none_or(|j| {
                    (&e.event_time, &*e.event_id) > (&events[j].event_time, &*events[j].event_id)
                }) {
                    s2 = Some(i);
                }
            }
            3 => {
                if s3.is_none_or(|j| {
                    (&e.event_time, &*e.event_id) > (&events[j].event_time, &*events[j].event_id)
                }) {
                    s3 = Some(i);
                }
            }
            4 => {
                if s4.is_none_or(|j| {
                    (e.priority, &e.event_time, &*e.event_id)
                        > (
                            events[j].priority,
                            &events[j].event_time,
                            &*events[j].event_id,
                        )
                }) {
                    s4 = Some(i);
                }
            }
            _ => {
                if s5.is_none_or(|j| {
                    (&e.event_time, &*e.event_id) > (&events[j].event_time, &*events[j].event_id)
                }) {
                    s5 = Some(i);
                }
            }
        }
    }
    if let Some(i) = s2 {
        eff[i] = true;
    }
    if let Some(i) = s3.or(s4).or(s5) {
        eff[i] = true;
    }
    eff
}

fn unix_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as i64)
}

fn order(e: &Event) -> u8 {
    if e.strategy == 2 {
        0
    } else {
        1
    }
}

fn row_pos(rows: &[Row], calc: &Ts, ord: u8, id: &str) -> usize {
    rows.partition_point(|r| (&r.calc, r.ord, &*r.id) < (calc, ord, id))
}

fn balance_of(rows: &[Row]) -> i64 {
    let mut total = 0i64;
    for r in rows.iter().rev() {
        if r.ord == 0 {
            return total + r.qty;
        }
        total += r.qty;
    }
    total
}

fn put_ts(buf: &mut Vec<u8>, t: &Ts) {
    buf.extend_from_slice(t);
    buf.push(b'\t');
}

impl Shard {
    pub fn new(out: Option<BufWriter<File>>) -> Shard {
        Shard {
            seen: FxSet::default(),
            txns: FxMap::default(),
            rows: FxMap::default(),
            has_store_row: FxMap::default(),
            seqs: FxMap::default(),
            out,
            buf: Vec::with_capacity(1 << 16),
            latencies_ns: Vec::new(),
            latencies_sched_ns: Vec::new(),
            history_rows: 0,
            error: None,
            mx: None,
            bounds: Vec::new(),
            pend_rows: 0,
            pend_bytes: 0,
        }
    }

    pub fn set_metrics(&mut self, mx: Arc<ShardMetrics>, m: &Metrics) {
        self.mx = Some(mx);
        self.bounds = m.bounds().to_vec();
    }

    pub fn counting(&self) -> bool {
        self.mx.is_some()
    }

    pub fn processed(&self, n: u64, sales: u64) {
        if let Some(mx) = &self.mx {
            ShardMetrics::add(&mx.processed, n);
            ShardMetrics::add(&mx.sales, sales);
        }
    }

    fn note(&mut self, r: std::io::Result<()>) {
        if let Err(e) = r {
            if self.error.is_none() {
                self.error = Some(e.to_string());
            }
        }
    }

    pub fn flush(&mut self) {
        let r = match self.out.as_mut() {
            Some(w) => w.flush(),
            None => Ok(()),
        };
        self.note(r);
    }

    pub fn sync(&mut self) {
        let r = match self.out.as_mut() {
            Some(w) => w.flush().and_then(|_| w.get_ref().sync_all()),
            None => Ok(()),
        };
        self.note(r);
    }

    pub fn ingest_timed(&mut self, e: Event, t_in: Instant, due: Instant) {
        self.one(e);
        let now = Instant::now();
        self.latencies_ns
            .push(now.saturating_duration_since(t_in).as_nanos() as u64);
        self.latencies_sched_ns
            .push(now.saturating_duration_since(due).as_nanos() as u64);
        if let Some(mx) = &self.mx {
            let li = now.saturating_duration_since(t_in).as_nanos() as u64;
            let ls = now.saturating_duration_since(due).as_nanos() as u64;
            mx.record(&self.bounds, ls, li);
        }
    }

    pub fn one(&mut self, e: Event) {
        let store = e.store;
        if !self.seen.insert((store, e.event_id.clone())) {
            return;
        }
        if e.stored_at == StoredAt::Store {
            let set = self.has_store_row.entry(store).or_default();
            if !set.contains(&*e.jan) {
                set.insert(e.jan.clone());
            }
        }
        let arrival = e.arrival_time;
        let st = self.txns.entry((store, e.txn.clone())).or_default();
        st.events.push(e);
        st.eff.push(false);
        let new = effective(&st.events);
        let mut cancelled: Vec<usize> = Vec::new();
        let mut applied: Vec<usize> = Vec::new();
        for (i, (&was, &now)) in st.eff.iter().zip(new.iter()).enumerate() {
            match (was, now) {
                (true, false) => cancelled.push(i),
                (false, true) => applied.push(i),
                _ => {}
            }
        }
        st.eff = new;
        let mut now_ns = 0i64;
        for &i in &cancelled {
            let x = &st.events[i];
            if x.stored_at == StoredAt::Store {
                if now_ns == 0 {
                    now_ns = unix_nanos();
                }
                let jan = jan_mut(&mut self.rows, store, &x.jan);
                let p = row_pos(&jan.rows, &x.calc_time, order(x), &x.event_id);
                if p < jan.rows.len() && *jan.rows[p].id == *x.event_id {
                    jan.rows.remove(p);
                }
                jan.applied_ns = now_ns;
            }
        }
        for &i in &applied {
            let x = &st.events[i];
            if x.stored_at == StoredAt::Store {
                if now_ns == 0 {
                    now_ns = unix_nanos();
                }
                let jan = jan_mut(&mut self.rows, store, &x.jan);
                let p = row_pos(&jan.rows, &x.calc_time, order(x), &x.event_id);
                jan.rows.insert(
                    p,
                    Row {
                        calc: x.calc_time,
                        ord: order(x),
                        id: x.event_id.clone(),
                        qty: x.qty_milli,
                    },
                );
                jan.applied_ns = now_ns;
            }
        }
        if self.out.is_none() {
            return;
        }
        let rows0 = self.history_rows;
        let len0 = self.buf.len();
        for (list, kind) in [(&cancelled, 0u8), (&applied, 1u8)] {
            for &i in list.iter() {
                let x = &st.events[i];
                let bal = self
                    .rows
                    .get(&store)
                    .and_then(|m| m.get(&*x.jan))
                    .map_or(0, |j| balance_of(&j.rows));
                let seq = self.seqs.entry(store).or_insert(0);
                *seq += 1;
                let (action, delta) = if kind == 0 {
                    ("cancel", -x.qty_milli)
                } else if x.strategy == 2 {
                    ("set", x.qty_milli)
                } else {
                    ("apply", x.qty_milli)
                };
                let b = &mut self.buf;
                let _ = write!(
                    b,
                    "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t",
                    seq, store, x.jan, x.event_id, x.txn, x.event_type, x.strategy, action, delta
                );
                put_ts(b, &x.event_time);
                put_ts(b, &x.calc_time);
                put_ts(b, &arrival);
                let _ = writeln!(b, "{}\t{}", x.stored_at.as_str(), bal);
                self.history_rows += 1;
            }
        }
        if self.mx.is_some() {
            self.pend_rows += self.history_rows - rows0;
            self.pend_bytes += (self.buf.len() - len0) as u64;
        }
        if self.buf.len() >= 1 << 15 {
            self.drain();
        }
    }

    fn drain(&mut self) {
        let r = match self.out.as_mut() {
            Some(w) => w.write_all(&self.buf),
            None => Ok(()),
        };
        self.buf.clear();
        self.note(r);
    }

    pub fn finish_batch(&mut self) {
        self.drain();
        if let Some(mx) = &self.mx {
            if self.pend_rows > 0 {
                ShardMetrics::add(&mx.rows, self.pend_rows);
                ShardMetrics::add(&mx.bytes, self.pend_bytes);
                self.pend_rows = 0;
                self.pend_bytes = 0;
            }
        }
    }

    pub fn balances(&self, at: &str) -> Vec<(u32, Arc<str>, i64)> {
        self.has_store_row
            .iter()
            .flat_map(|(&st, set)| {
                set.iter()
                    .map(move |j| (st, j.clone(), self.balance_one(st, j, at)))
            })
            .collect()
    }

    pub fn applied_at(&self, store: u32, jan: &Arc<str>) -> i64 {
        self.rows
            .get(&store)
            .and_then(|m| m.get(&**jan))
            .map_or(0, |j| j.applied_ns)
    }

    pub fn keys(&self) -> Vec<(u32, Arc<str>)> {
        self.has_store_row
            .iter()
            .flat_map(|(&st, set)| set.iter().map(move |j| (st, j.clone())))
            .collect()
    }

    pub fn balance_one(&self, store: u32, jan: &Arc<str>, at: &str) -> i64 {
        match self.rows.get(&store).and_then(|m| m.get(&**jan)) {
            Some(jan) => {
                let n = jan.rows.partition_point(|r| &r.calc[..] <= at.as_bytes());
                balance_of(&jan.rows[..n])
            }
            None => 0,
        }
    }
}
