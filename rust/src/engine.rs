use crate::event::Event;
use crate::hash::FxMap;
use crate::metrics::{Metrics, ShardMetrics};
use crate::shard::{Shard, HIST_HEADER};
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::mpsc::{channel, sync_channel, Receiver, Sender, SyncSender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Instant;

pub const BATCH: usize = 2048;
pub const DEFAULT_QUEUE: usize = 256;

enum Msg {
    Batch(Vec<Event>),
    Timed(Vec<(Event, Instant, Instant)>),
    Sync(Sender<()>),
    Flush(Sender<()>),
}

pub struct Engine {
    txs: Vec<SyncSender<Msg>>,
    handles: Vec<JoinHandle<Shard>>,
    routes: FxMap<u32, usize>,
    mx: Vec<Arc<ShardMetrics>>,
}

fn worker(mut shard: Shard, rx: Receiver<Msg>) -> Shard {
    for m in rx {
        match m {
            Msg::Batch(v) => {
                let n = v.len() as u64;
                let counting = shard.counting();
                let mut sales = 0u64;
                for e in v {
                    if counting && e.strategy == 1 {
                        sales += 1;
                    }
                    shard.one(e);
                }
                shard.finish_batch();
                shard.processed(n, sales);
            }
            Msg::Timed(v) => {
                let n = v.len() as u64;
                let counting = shard.counting();
                let mut sales = 0u64;
                for (e, t, d) in v {
                    if counting && e.strategy == 1 {
                        sales += 1;
                    }
                    shard.ingest_timed(e, t, d);
                }
                shard.finish_batch();
                shard.processed(n, sales);
            }
            Msg::Flush(ack) => {
                shard.finish_batch();
                shard.flush();
                let _ = ack.send(());
            }
            Msg::Sync(ack) => {
                shard.finish_batch();
                shard.sync();
                let _ = ack.send(());
            }
        }
    }
    shard.finish_batch();
    shard.flush();
    shard
}

impl Engine {
    pub fn new(shards: usize, out: Option<&Path>) -> io::Result<Engine> {
        Engine::with_metrics(shards, out, None)
    }

    pub fn with_metrics(
        shards: usize,
        out: Option<&Path>,
        metrics: Option<&Metrics>,
    ) -> io::Result<Engine> {
        Engine::with_queue(shards, out, metrics, DEFAULT_QUEUE)
    }

    pub fn with_queue(
        shards: usize,
        out: Option<&Path>,
        metrics: Option<&Metrics>,
        queue: usize,
    ) -> io::Result<Engine> {
        let n = shards.max(1);
        let mx: Vec<Arc<ShardMetrics>> = metrics.map_or_else(Vec::new, |m| m.attach(n));
        if let Some(d) = out {
            fs::create_dir_all(d)?;
        }
        let mut txs = Vec::with_capacity(n);
        let mut handles = Vec::with_capacity(n);
        for i in 0..n {
            let w = match out {
                Some(d) => {
                    let f = File::create(d.join(format!("history-{}.tsv", i)))?;
                    let mut w = BufWriter::with_capacity(1 << 20, f);
                    w.write_all(HIST_HEADER.as_bytes())?;
                    Some(w)
                }
                None => None,
            };
            let (tx, rx) = sync_channel(queue.max(1));
            let has_out = w.is_some();
            let mut shard = Shard::new(w);
            if let (Some(m), Some(sm)) = (metrics, mx.get(i)) {
                shard.set_metrics(sm.clone(), m);
                if has_out {
                    ShardMetrics::add(&sm.bytes, HIST_HEADER.len() as u64);
                }
            }
            handles.push(thread::spawn(move || worker(shard, rx)));
            txs.push(tx);
        }
        Ok(Engine {
            txs,
            handles,
            routes: FxMap::default(),
            mx,
        })
    }

    pub fn shards(&self) -> usize {
        self.txs.len()
    }

    fn accept(&self, shard: usize, n: usize) {
        if let Some(m) = self.mx.get(shard) {
            ShardMetrics::add(&m.accepted, n as u64);
        }
    }

    fn route(&mut self, store: u32) -> usize {
        let n = self.txs.len();
        let next = self.routes.len();
        *self.routes.entry(store).or_insert(next % n)
    }

    pub fn dispatch(&mut self, events: Vec<Event>) {
        let n = self.txs.len();
        let mut bufs: Vec<Vec<Event>> = (0..n).map(|_| Vec::new()).collect();
        for e in events {
            let s = self.route(e.store);
            bufs[s].push(e);
            if bufs[s].len() >= BATCH {
                let b = std::mem::take(&mut bufs[s]);
                self.accept(s, b.len());
                let _ = self.txs[s].send(Msg::Batch(b));
            }
        }
        for (s, b) in bufs.into_iter().enumerate() {
            if !b.is_empty() {
                self.accept(s, b.len());
                let _ = self.txs[s].send(Msg::Batch(b));
            }
        }
    }

    pub fn dispatch_timed(&mut self, events: Vec<(Event, Instant, Instant)>) {
        let n = self.txs.len();
        let mut bufs: Vec<Vec<(Event, Instant, Instant)>> = (0..n).map(|_| Vec::new()).collect();
        for p in events {
            let s = self.route(p.0.store);
            bufs[s].push(p);
        }
        for (s, b) in bufs.into_iter().enumerate() {
            if !b.is_empty() {
                self.accept(s, b.len());
                let _ = self.txs[s].send(Msg::Timed(b));
            }
        }
    }

    fn barrier(&self, mk: fn(Sender<()>) -> Msg) {
        let mut acks = Vec::new();
        for tx in &self.txs {
            let (a, r) = channel();
            let _ = tx.send(mk(a));
            acks.push(r);
        }
        for r in acks {
            let _ = r.recv();
        }
    }

    pub fn wait(&self) {
        self.barrier(Msg::Flush);
    }

    pub fn wait_sync(&self) {
        self.barrier(Msg::Sync);
    }

    pub fn ingest(&mut self, events: Vec<Event>) {
        self.dispatch(events);
        self.wait();
    }

    pub fn finish(self) -> Vec<Shard> {
        drop(self.txs);
        self.handles
            .into_iter()
            .map(|h| h.join().expect("shard thread"))
            .collect()
    }
}
