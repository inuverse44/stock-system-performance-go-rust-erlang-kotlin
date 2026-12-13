use stock_proto::metrics::{lat_bounds, NBINS};

#[test]
fn bounds_match_the_spec() {
    let b = lat_bounds();
    assert_eq!(b.len(), NBINS - 1);
    assert_eq!(b[0], 1000);
    assert_eq!(b[1], 1120);
    assert_eq!(b[120], 1_000_000_000);
    assert_eq!(*b.last().unwrap(), 100_000_000_000);
    assert!(b.windows(2).all(|w| w[0] < w[1]));
}

#[test]
fn due_total_follows_the_schedule() {
    use stock_proto::metrics::{due_total, schedule_due};
    let due = schedule_due(&[(3, 0), (7, 1_000_000_000), (1, 2_000_000_000)], 4.0);
    assert_eq!(due, vec![(0, 3), (250_000_000, 10), (500_000_000, 11)]);
    assert_eq!(due_total(&due, 0), 3);
    assert_eq!(due_total(&due, 249_999_999), 3);
    assert_eq!(due_total(&due, 250_000_000), 10);
    assert_eq!(due_total(&due, 9_000_000_000), 11);
    assert_eq!(due_total(&[], 5), 0);
}
