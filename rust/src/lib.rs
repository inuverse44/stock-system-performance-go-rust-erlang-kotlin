pub mod bench;
pub mod engine;
pub mod event;
pub mod hash;
pub mod metrics;
pub mod shard;

use event::fmt_qty;
use shard::Shard;
use std::io::{self, BufWriter, Write};
use std::path::Path;

pub fn write_balance(shards: &[Shard], at: &str, path: &Path) -> io::Result<()> {
    let mut all = Vec::new();
    for s in shards {
        all.extend(s.balances(at));
    }
    all.sort_by(|a, b| (a.0, &*a.1).cmp(&(b.0, &*b.1)));
    let mut w = BufWriter::new(std::fs::File::create(path)?);
    w.write_all(b"store,jan,as_of,qty\n")?;
    for (store, jan, q) in all {
        writeln!(w, "{},{},{},{}", store, jan, at, fmt_qty(q))?;
    }
    w.flush()
}

pub fn check_shards(shards: &[Shard]) -> io::Result<()> {
    for (i, s) in shards.iter().enumerate() {
        if let Some(e) = &s.error {
            return Err(io::Error::other(format!(
                "shard {}: write failed: {}",
                i, e
            )));
        }
    }
    Ok(())
}
