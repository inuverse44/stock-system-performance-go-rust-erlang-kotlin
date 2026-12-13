use std::fs;
use std::path::{Path, PathBuf};
use stock_proto::engine::Engine;
use stock_proto::event::{parse_events, Event};
use stock_proto::write_balance;

fn testdata() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../testdata/c6")
}

fn tmp(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("stock-proto-test-{}-{}", std::process::id(), name));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

fn events() -> Vec<Event> {
    parse_events(&fs::read_to_string(testdata().join("events.tsv")).unwrap()).unwrap()
}

fn merged(dir: &Path, shards: usize) -> String {
    let mut header = String::new();
    let mut rows: Vec<(u32, u64, String)> = Vec::new();
    for i in 0..shards {
        let t = fs::read_to_string(dir.join(format!("history-{}.tsv", i))).unwrap();
        let mut it = t.split_inclusive('\n');
        header = it.next().unwrap().to_string();
        for l in it {
            let c: Vec<&str> = l.splitn(3, '\t').collect();
            rows.push((c[1].parse().unwrap(), c[0].parse().unwrap(), l.to_string()));
        }
    }
    rows.sort_by_key(|r| (r.0, r.1));
    let mut out = header;
    for r in rows {
        out.push_str(&r.2);
    }
    out
}

#[test]
fn history_matches_expected_for_any_shard_count() {
    let want = fs::read_to_string(testdata().join("expected_history.tsv")).unwrap();
    for n in [1usize, 2, 4] {
        let d = tmp(&format!("h{}", n));
        let mut e = Engine::new(n, Some(&d)).unwrap();
        e.ingest(events());
        e.finish();
        assert_eq!(merged(&d, n), want, "shards={}", n);
    }
}

#[test]
fn balances_match_expected() {
    for (name, at) in [
        ("end", "2026-11-16T23:59:59.000000000Z"),
        ("mid", "2026-11-16T12:30:00.000000000Z"),
    ] {
        let d = tmp(name);
        let mut e = Engine::new(3, None).unwrap();
        e.ingest(events());
        let sh = e.finish();
        let out = d.join("b.csv");
        write_balance(&sh, at, &out).unwrap();
        let want =
            fs::read_to_string(testdata().join(format!("expected_balance_{}.csv", name))).unwrap();
        assert_eq!(fs::read_to_string(&out).unwrap(), want);
    }
}

#[test]
fn second_ingest_of_same_input_adds_no_history() {
    let d = tmp("twice");
    let mut e = Engine::new(2, Some(&d)).unwrap();
    e.ingest(events());
    let once = merged(&d, 2);
    e.ingest(events());
    let twice = merged(&d, 2);
    e.finish();
    assert_eq!(once, twice);
}

#[test]
fn split_ingest_in_one_run_only_appends() {
    let all = events();
    let half = all.len() / 2;
    let d = tmp("split");
    let mut e = Engine::new(2, Some(&d)).unwrap();
    e.ingest(all[..half].to_vec());
    let first: Vec<Vec<u8>> = (0..2)
        .map(|i| fs::read(d.join(format!("history-{}.tsv", i))).unwrap())
        .collect();
    e.ingest(all[half..].to_vec());
    e.finish();
    for (i, f) in first.iter().enumerate() {
        let after = fs::read(d.join(format!("history-{}.tsv", i))).unwrap();
        assert!(after.starts_with(f), "shard {}", i);
    }
    let want = fs::read_to_string(testdata().join("expected_history.tsv")).unwrap();
    assert_eq!(merged(&d, 2), want);
}

#[cfg(target_os = "linux")]
#[test]
fn write_failure_is_reported() {
    let d = tmp("full");
    std::os::unix::fs::symlink("/dev/full", d.join("history-0.tsv")).unwrap();
    let mut e = Engine::new(1, Some(&d)).unwrap();
    e.ingest(events());
    let sh = e.finish();
    assert!(stock_proto::check_shards(&sh).is_err());
}

#[test]
fn bad_at_is_rejected() {
    let d = tmp("badat");
    let bin = env!("CARGO_BIN_EXE_stock-proto");
    let input = testdata().join("events.tsv");
    for at in [
        "2026-11-16T23:59:59Z",
        "garbage",
        "2026-11-16T23:59:59.000000000",
    ] {
        let st = std::process::Command::new(bin)
            .args(["balance", "--in"])
            .arg(&input)
            .args(["--at", at, "--out"])
            .arg(d.join("b.csv"))
            .status()
            .unwrap();
        assert!(!st.success(), "{}", at);
    }
    let ok = std::process::Command::new(bin)
        .args(["balance", "--in"])
        .arg(&input)
        .args(["--at", "2026-11-16T23:59:59.000000000Z", "--out"])
        .arg(d.join("b.csv"))
        .status()
        .unwrap();
    assert!(ok.success());
}

#[test]
fn stores_are_placed_in_first_seen_order() {
    let base = events();
    let d = tmp("route");
    let mut e = Engine::new(3, Some(&d)).unwrap();
    for store in [900u32, 5, 77, 12].iter() {
        let part: Vec<Event> = base
            .iter()
            .cloned()
            .map(|mut x| {
                x.store = *store;
                x
            })
            .collect();
        e.ingest(part);
    }
    e.finish();
    let stores_in = |i: usize| -> Vec<String> {
        let t = fs::read_to_string(d.join(format!("history-{}.tsv", i))).unwrap();
        let mut v: Vec<String> = t
            .lines()
            .skip(1)
            .map(|l| l.split('\t').nth(1).unwrap().to_string())
            .collect();
        v.dedup();
        v.sort();
        v.dedup();
        v
    };
    assert_eq!(stores_in(0), vec!["12", "900"]);
    assert_eq!(stores_in(1), vec!["5"]);
    assert_eq!(stores_in(2), vec!["77"]);
}

fn unix_nanos() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}

const APPLIED_HEADER: &str = "event_id\tstore\tjan\ttxn\tevent_type\tstrategy\tpriority\tstored_at\tevent_time\tarrival_time\tcalc_time\tqty_milli\texpect_effective\n";

fn apply_events(shard: &mut stock_proto::shard::Shard, rows: &str) {
    let evs = parse_events(&format!("{}{}", APPLIED_HEADER, rows)).unwrap();
    for e in evs {
        shard.one(e);
    }
}

#[test]
fn applied_at_is_last_apply_time() {
    let vendor_only = "v1#0\t101\t2001\tv1\torder\t5\t0\tvendor\t2026-11-16T10:00:00.000000000Z\t2026-11-17T00:00:01.000000000Z\t2026-11-16T10:00:00.000000000Z\t10000\t0\n";
    let first = "s1#0\t101\t2002\ts1\torder\t5\t0\tvendor\t2026-11-16T10:00:00.000000000Z\t2026-11-17T00:00:01.000000000Z\t2026-11-16T10:00:00.000000000Z\t10000\t0\ns1#1\t101\t2002\ts1\tASN\t4\t10\tstore\t2026-11-16T11:00:00.000000000Z\t2026-11-17T00:00:02.000000000Z\t2026-11-16T11:00:00.000000000Z\t10000\t1\n";
    let later = "s2#0\t101\t2002\ts2\torder\t5\t0\tvendor\t2026-11-16T12:00:00.000000000Z\t2026-11-17T00:00:03.000000000Z\t2026-11-16T12:00:00.000000000Z\t5000\t0\ns2#1\t101\t2002\ts2\tASN\t4\t10\tstore\t2026-11-16T13:00:00.000000000Z\t2026-11-17T00:00:04.000000000Z\t2026-11-16T13:00:00.000000000Z\t5000\t1\n";
    let mut sh = stock_proto::shard::Shard::new(None);
    let t0 = unix_nanos();
    apply_events(&mut sh, &format!("{}{}", vendor_only, first));
    let t1 = unix_nanos();
    let jan: std::sync::Arc<str> = std::sync::Arc::from("2002");
    let vendor_jan: std::sync::Arc<str> = std::sync::Arc::from("2001");
    let a1 = sh.applied_at(101, &jan);
    assert!(
        a1 >= t0 && a1 <= t1,
        "applied_at {} not in [{}, {}]",
        a1,
        t0,
        t1
    );
    assert_eq!(sh.applied_at(101, &vendor_jan), 0);
    assert_eq!(sh.applied_at(999, &jan), 0);
    apply_events(&mut sh, first);
    assert_eq!(sh.applied_at(101, &jan), a1);
    apply_events(&mut sh, later);
    assert!(sh.applied_at(101, &jan) > a1);
}
