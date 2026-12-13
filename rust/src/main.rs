use std::path::PathBuf;
use std::process::exit;
use stock_proto::bench;
use stock_proto::engine::Engine;
use stock_proto::event::{parse_events, valid_instant, Event};
use stock_proto::metrics::{Metrics, MetricsConfig};
use stock_proto::{check_shards, write_balance};

struct Args {
    ins: Vec<String>,
    out: Option<String>,
    at: Option<String>,
    shards: Option<usize>,
    replicate: u32,
    rate: Option<f64>,
    fsync: bool,
    chunk: usize,
    queue: usize,
    schedule: Option<String>,
    speed: f64,
    metrics_out: Option<String>,
}

fn die(msg: &str) -> ! {
    eprintln!("{}", msg);
    exit(2);
}

fn parse_args(argv: &[String]) -> Args {
    let mut a = Args {
        ins: vec![],
        out: None,
        at: None,
        shards: None,
        replicate: 1,
        rate: None,
        fsync: false,
        chunk: 4096,
        queue: stock_proto::engine::DEFAULT_QUEUE,
        schedule: None,
        speed: 1.0,
        metrics_out: None,
    };
    let mut i = 0;
    while i < argv.len() {
        let k = argv[i].as_str();
        if k == "--fsync" {
            a.fsync = true;
            i += 1;
            continue;
        }
        let v = match argv.get(i + 1) {
            Some(v) => v.clone(),
            None => die(&format!("missing value for {}", k)),
        };
        match k {
            "--in" => a.ins.push(v),
            "--out" => a.out = Some(v),
            "--at" => a.at = Some(v),
            "--shards" => a.shards = Some(v.parse().unwrap_or_else(|_| die("bad --shards"))),
            "--replicate" => a.replicate = v.parse().unwrap_or_else(|_| die("bad --replicate")),
            "--chunk" => a.chunk = v.parse().unwrap_or_else(|_| die("bad --chunk")),
            "--queue" => {
                a.queue = v
                    .parse()
                    .ok()
                    .filter(|q| *q >= 1)
                    .unwrap_or_else(|| die("bad --queue"))
            }
            "--schedule" => a.schedule = Some(v),
            "--metrics-out" => a.metrics_out = Some(v),
            "--speed" => a.speed = v.parse().unwrap_or_else(|_| die("bad --speed")),
            "--rate" => a.rate = Some(v.parse().unwrap_or_else(|_| die("bad --rate"))),
            _ => die(&format!("unknown option {}", k)),
        }
        i += 2;
    }
    a
}

fn load(path: &str) -> Vec<Event> {
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| die(&format!("{}: {}", path, e)));
    parse_events(&text).unwrap_or_else(|e| die(&format!("{}: {}", path, e)))
}

fn default_shards() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

fn main() {
    let argv: Vec<String> = std::env::args().collect();
    if argv.len() < 2 {
        die("usage: stock-proto ingest|balance|bench ...");
    }
    let a = parse_args(&argv[2..]);
    if a.ins.is_empty() {
        die("--in is required");
    }
    let shards = a.shards.unwrap_or_else(default_shards);
    match argv[1].as_str() {
        "ingest" => {
            let out = PathBuf::from(a.out.unwrap_or_else(|| die("--out is required")));
            let mut engine =
                Engine::new(shards, Some(&out)).unwrap_or_else(|e| die(&e.to_string()));
            for p in &a.ins {
                engine.ingest(load(p));
            }
            let sh = engine.finish();
            check_shards(&sh).unwrap_or_else(|e| die(&e.to_string()));
        }
        "balance" => {
            let at = a.at.unwrap_or_else(|| die("--at is required"));
            if !valid_instant(&at) {
                die("--at must look like 2026-11-16T14:59:59.000000000Z");
            }
            let out = PathBuf::from(a.out.unwrap_or_else(|| die("--out is required")));
            let mut engine = Engine::new(shards, None).unwrap_or_else(|e| die(&e.to_string()));
            for p in &a.ins {
                engine.ingest(load(p));
            }
            let sh = engine.finish();
            check_shards(&sh).unwrap_or_else(|e| die(&e.to_string()));
            write_balance(&sh, &at, &out).unwrap_or_else(|e| die(&e.to_string()));
        }
        "bench" => {
            let at =
                a.at.unwrap_or_else(|| "2026-11-16T14:59:59.000000000Z".to_string());
            let out = PathBuf::from(
                a.out
                    .unwrap_or_else(|| "/tmp/stock-proto/bench-out".to_string()),
            );
            let events = load(&a.ins[0]);
            let groups = a.schedule.as_ref().map(|p| {
                let t =
                    std::fs::read_to_string(p).unwrap_or_else(|e| die(&format!("{}: {}", p, e)));
                bench::parse_schedule(&t).unwrap_or_else(|e| die(&e))
            });
            let metrics = a.metrics_out.as_ref().map(|p| {
                if a.schedule.is_some() && a.rate.is_some() {
                    die("--metrics-out with --schedule cannot be combined with --rate");
                }
                let f = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(p)
                    .unwrap_or_else(|e| die(&e.to_string()));
                let chunk = match a.rate {
                    Some(_) => 1,
                    None => stock_proto::engine::BATCH,
                };
                Metrics::new(
                    f,
                    MetricsConfig {
                        argv: argv[1..].to_vec(),
                        rate: a.rate,
                        replicate: a.replicate.max(1),
                        total_events: events.len() as u64 * a.replicate.max(1) as u64,
                        chunk,
                        groups: groups.clone().unwrap_or_default(),
                        speed: a.speed,
                    },
                )
            });
            let chunk = if metrics.is_some() && a.rate.is_some() {
                1
            } else {
                a.chunk
            };
            let o = bench::Opts {
                metrics: metrics.clone(),
                schedule: groups.as_deref(),
                speed: a.speed,
                replicate: a.replicate,
                shards,
                rate: a.rate,
                out: &out,
                at: &at,
                fsync: a.fsync,
                queries: 10000,
                chunk,
                queue: a.queue,
            };
            let line = match bench::run(events, &o) {
                Ok(l) => l,
                Err(e) => {
                    if let Some(m) = &metrics {
                        let _ = m.finish(false);
                    }
                    die(&e.to_string());
                }
            };
            println!("{}", line);
            if let Some(m) = &metrics {
                if let Err(e) = m.finish(true) {
                    eprintln!("error: metrics-out: {}", e);
                    exit(2);
                }
            }
        }
        _ => die("unknown command"),
    }
}
