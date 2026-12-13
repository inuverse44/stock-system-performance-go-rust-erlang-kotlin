use crate::engine::Engine;
use crate::event::Event;
use crate::metrics::Metrics;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub struct Opts<'a> {
    pub replicate: u32,
    pub shards: usize,
    pub rate: Option<f64>,
    pub out: &'a Path,
    pub at: &'a str,
    pub fsync: bool,
    pub queries: usize,
    pub chunk: usize,
    pub queue: usize,
    pub schedule: Option<&'a [(usize, u64)]>,
    pub speed: f64,
    pub metrics: Option<Arc<Metrics>>,
}

pub fn parse_schedule(text: &str) -> Result<Vec<(usize, u64)>, String> {
    let mut v = Vec::new();
    for (i, line) in text.lines().enumerate() {
        if i == 0 || line.is_empty() {
            continue;
        }
        let mut f = line.split('\t');
        let c = f.next().and_then(|x| x.parse::<usize>().ok());
        let o = f.next().and_then(|x| x.parse::<u64>().ok());
        match (c, o, f.next()) {
            (Some(c), Some(o), None) => v.push((c, o)),
            _ => return Err(format!("schedule line {}: want count and offset_ns", i + 1)),
        }
    }
    if v.is_empty() {
        return Err("schedule has no groups".to_string());
    }
    Ok(v)
}

fn pct(v: &[u64], p: f64) -> u64 {
    if v.is_empty() {
        return 0;
    }
    let i = ((v.len() as f64 - 1.0) * p).round() as usize;
    v[i]
}

pub fn run(events: Vec<Event>, o: &Opts) -> io::Result<String> {
    let k = o.replicate.max(1);
    let mut all = Vec::with_capacity(events.len() * k as usize);
    for e in &events {
        for r in 0..k {
            let mut c = e.clone();
            c.store = e.store + 10000 * r;
            all.push(c);
        }
    }
    drop(events);
    let total = all.len();
    let mut engine = Engine::with_queue(o.shards, Some(o.out), o.metrics.as_deref(), o.queue)?;
    let start = Instant::now();
    if let Some(m) = &o.metrics {
        m.begin(start);
    }
    let mut lags: Vec<u64> = Vec::new();
    let mut procs: Vec<u64> = Vec::new();
    let mut late = 0usize;
    if let Some(groups) = o.schedule {
        let covered: usize = groups.iter().map(|g| g.0).sum();
        if covered != total {
            return Err(io::Error::other(format!(
                "schedule covers {} events, input has {}",
                covered, total
            )));
        }
        let speed = if o.speed > 0.0 { o.speed } else { 1.0 };
        let mut it = all.into_iter();
        for (gi, g) in groups.iter().enumerate() {
            let due = start + Duration::from_nanos((g.1 as f64 / speed) as u64);
            loop {
                let now = Instant::now();
                let wait = due.saturating_duration_since(now);
                if wait.is_zero() {
                    break;
                }
                if wait > Duration::from_micros(200) {
                    std::thread::sleep(wait - Duration::from_micros(100));
                } else {
                    std::hint::spin_loop();
                }
            }
            let sent = Instant::now();
            let mut chunk = Vec::with_capacity(g.0);
            for _ in 0..g.0 {
                chunk.push((it.next().unwrap(), sent, due));
            }
            engine.dispatch_timed(chunk);
            engine.wait();
            let done = Instant::now();
            lags.push(done.saturating_duration_since(due).as_nanos() as u64);
            procs.push((done - sent).as_nanos() as u64);
            if let Some(next) = groups.get(gi + 1) {
                let next_due = start + Duration::from_nanos((next.1 as f64 / speed) as u64);
                if done > next_due {
                    late += 1;
                }
            }
        }
    } else {
        match o.rate {
            None => {
                engine.dispatch(all);
            }
            Some(rate) => {
                let mut it = all.into_iter();
                let mut i = 0usize;
                while i < total {
                    let now = Instant::now();
                    let due = (((now - start).as_secs_f64() * rate) as usize + 1).min(total);
                    if due <= i {
                        let next = start + Duration::from_secs_f64(i as f64 / rate);
                        let wait = next.saturating_duration_since(now);
                        if wait > Duration::from_micros(200) {
                            std::thread::sleep(wait - Duration::from_micros(100));
                        } else {
                            std::hint::spin_loop();
                        }
                        continue;
                    }
                    let take = (due - i).min(o.chunk.max(1));
                    let mut chunk = Vec::with_capacity(take);
                    for j in 0..take {
                        let d = start + Duration::from_secs_f64((i + j) as f64 / rate);
                        chunk.push((it.next().unwrap(), Instant::now(), d));
                    }
                    engine.dispatch_timed(chunk);
                    i += take;
                }
            }
        }
    }
    engine.wait();
    if o.fsync {
        engine.wait_sync();
    }
    let elapsed = start.elapsed();
    let n = engine.shards();
    let shards = engine.finish();
    crate::check_shards(&shards)?;
    let mut lat: Vec<u64> = shards
        .iter()
        .flat_map(|s| s.latencies_ns.iter().copied())
        .collect();
    lat.sort_unstable();
    let mut lat_s: Vec<u64> = shards
        .iter()
        .flat_map(|s| s.latencies_sched_ns.iter().copied())
        .collect();
    lat_s.sort_unstable();
    let rows: u64 = shards.iter().map(|s| s.history_rows).sum();
    if let Some(m) = &o.metrics {
        let _ = m.finish(true);
    }

    let mut keys: Vec<(usize, u32, std::sync::Arc<str>)> = Vec::new();
    for (si, s) in shards.iter().enumerate() {
        keys.extend(s.keys().into_iter().map(|(st, j)| (si, st, j)));
    }
    keys.sort_by(|a, b| (a.1, &*a.2).cmp(&(b.1, &*b.2)));
    let mut q: Vec<u64> = Vec::with_capacity(o.queries);
    let mut x: u64 = 0x2545_F491_4F6C_DD1D;
    let mut sink = 0i64;
    for _ in 0..o.queries.min(keys.len().max(1) * 1000) {
        if keys.is_empty() {
            break;
        }
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let kk = &keys[(x % keys.len() as u64) as usize];
        let t = Instant::now();
        sink = sink.wrapping_add(shards[kk.0].balance_one(kk.1, &kk.2, o.at));
        q.push(t.elapsed().as_nanos() as u64);
    }
    q.sort_unstable();
    let secs = elapsed.as_secs_f64();
    let lat_fmt = |v: &Vec<u64>| {
        if v.is_empty() {
            "null".to_string()
        } else {
            format!(
                "{{\"p50_us\":{:.1},\"p99_us\":{:.1},\"max_us\":{:.1}}}",
                pct(v, 0.5) as f64 / 1e3,
                pct(v, 0.99) as f64 / 1e3,
                *v.last().unwrap() as f64 / 1e3
            )
        }
    };
    let lat_json = lat_fmt(&lat);
    let lat_s_json = lat_fmt(&lat_s);
    lags.sort_unstable();
    procs.sort_unstable();
    let sched_json = if o.schedule.is_some() {
        format!(
            ",\"batches\":{},\"speed\":{},\"batch_late_count\":{},\"batch_lag_p50_us\":{:.1},\"batch_lag_max_us\":{:.1},\"batch_proc_p50_us\":{:.1},\"batch_proc_max_us\":{:.1}",
            lags.len(),
            o.speed,
            late,
            pct(&lags, 0.5) as f64 / 1e3,
            *lags.last().unwrap_or(&0) as f64 / 1e3,
            pct(&procs, 0.5) as f64 / 1e3,
            *procs.last().unwrap_or(&0) as f64 / 1e3
        )
    } else {
        String::new()
    };
    Ok(format!(
        "{{\"lang\":\"rust\",\"events\":{},\"replicate\":{},\"shards\":{},\"rate\":{},\"fsync\":{},\"elapsed_s\":{:.6},\"throughput_eps\":{:.0},\"history_rows\":{},\"ingest_latency\":{},\"ingest_latency_sched\":{},\"chunk\":{},\"query\":{{\"n\":{},\"p50_us\":{:.2},\"p99_us\":{:.2}}},\"checksum\":{}{}}}",
        total,
        k,
        n,
        o.rate.map_or("null".to_string(), |r| format!("{}", r)),
        o.fsync,
        secs,
        total as f64 / secs,
        rows,
        lat_json,
        lat_s_json,
        o.chunk,
        q.len(),
        pct(&q, 0.5) as f64 / 1e3,
        pct(&q, 0.99) as f64 / 1e3,
        sink,
        sched_json
    ))
}

#[cfg(test)]
mod schedule_tests {
    use super::parse_schedule;

    #[test]
    fn header_only_schedule_is_rejected() {
        let e = parse_schedule("count\toffset_ns\n").unwrap_err();
        assert_eq!(e, "schedule has no groups");
    }
}
