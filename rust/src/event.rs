use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

pub type Ts = [u8; 30];

pub const COLS: [&str; 13] = [
    "event_id",
    "store",
    "jan",
    "txn",
    "event_type",
    "strategy",
    "priority",
    "stored_at",
    "event_time",
    "arrival_time",
    "calc_time",
    "qty_milli",
    "expect_effective",
];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StoredAt {
    Store,
    Vendor,
    Center,
}

impl StoredAt {
    pub fn as_str(self) -> &'static str {
        match self {
            StoredAt::Store => "store",
            StoredAt::Vendor => "vendor",
            StoredAt::Center => "center",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Event {
    pub event_id: Arc<str>,
    pub store: u32,
    pub jan: Arc<str>,
    pub txn: Arc<str>,
    pub event_type: Arc<str>,
    pub strategy: u8,
    pub priority: i32,
    pub stored_at: StoredAt,
    pub event_time: Ts,
    pub arrival_time: Ts,
    pub calc_time: Ts,
    pub qty_milli: i64,
}

#[derive(Debug)]
pub struct ParseError(pub String);

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ParseError {}

fn err<T>(line: usize, what: &str) -> Result<T, ParseError> {
    Err(ParseError(format!("line {}: {}", line, what)))
}

fn ts(s: &str, line: usize) -> Result<Ts, ParseError> {
    let b = s.as_bytes();
    if b.len() != 30 || b[29] != b'Z' {
        return err(line, "bad timestamp");
    }
    let mut t = [0u8; 30];
    t.copy_from_slice(b);
    Ok(t)
}

fn intern(pool: &mut HashMap<String, Arc<str>>, s: &str) -> Arc<str> {
    if let Some(a) = pool.get(s) {
        return a.clone();
    }
    let a: Arc<str> = Arc::from(s);
    pool.insert(s.to_string(), a.clone());
    a
}

pub fn parse_events(text: &str) -> Result<Vec<Event>, ParseError> {
    let mut lines = text.split('\n');
    let header = lines.next().unwrap_or("");
    let cols: Vec<&str> = header.trim_end_matches('\r').split('\t').collect();
    if cols != COLS {
        return Err(ParseError("bad header".to_string()));
    }
    let mut jans = HashMap::new();
    let mut types = HashMap::new();
    let mut out = Vec::new();
    for (i, l) in lines.enumerate() {
        let n = i + 2;
        if l.trim().is_empty() {
            continue;
        }
        let f: Vec<&str> = l.split('\t').collect();
        if f.len() != COLS.len() {
            return err(n, "wrong column count");
        }
        let strategy: u8 = match f[5].parse() {
            Ok(v) if (1..=5).contains(&v) => v,
            _ => return err(n, "bad strategy"),
        };
        let stored_at = match f[7] {
            "store" => StoredAt::Store,
            "vendor" => StoredAt::Vendor,
            "center" => StoredAt::Center,
            _ => return err(n, "bad stored_at"),
        };
        let store = match f[1].parse() {
            Ok(v) => v,
            Err(_) => return err(n, "bad store"),
        };
        let priority = match f[6].parse() {
            Ok(v) => v,
            Err(_) => return err(n, "bad priority"),
        };
        let qty_milli = match f[11].parse() {
            Ok(v) => v,
            Err(_) => return err(n, "bad qty_milli"),
        };
        out.push(Event {
            event_id: Arc::from(f[0]),
            store,
            jan: intern(&mut jans, f[2]),
            txn: Arc::from(f[3]),
            event_type: intern(&mut types, f[4]),
            strategy,
            priority,
            stored_at,
            event_time: ts(f[8], n)?,
            arrival_time: ts(f[9], n)?,
            calc_time: ts(f[10], n)?,
            qty_milli,
        });
    }
    Ok(out)
}

pub fn fmt_qty(milli: i64) -> String {
    let sign = if milli < 0 { "-" } else { "" };
    let a = milli.unsigned_abs();
    format!("{}{}.{:03}", sign, a / 1000, a % 1000)
}

pub fn valid_instant(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 30 {
        return false;
    }
    b.iter().enumerate().all(|(i, &c)| match i {
        4 | 7 => c == b'-',
        10 => c == b'T',
        13 | 16 => c == b':',
        19 => c == b'.',
        29 => c == b'Z',
        _ => c.is_ascii_digit(),
    })
}
