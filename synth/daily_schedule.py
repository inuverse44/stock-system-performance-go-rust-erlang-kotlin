import argparse
import math
import sys

DAY_SECONDS = 86400


def weights(low, peak, min_hour):
    out = []
    for s in range(DAY_SECONDS):
        phase = 2 * math.pi * (s / 3600.0 - min_hour) / 24.0
        out.append(low + (peak - low) * (1 - math.cos(phase)) / 2)
    return out


def counts(events, low, peak, min_hour):
    w = weights(low, peak, min_hour)
    total = sum(w)
    out = []
    cum_w = 0.0
    done = 0
    for x in w:
        cum_w += x
        target = round(events * cum_w / total)
        out.append(target - done)
        done = target
    return out


def write(path, per_second):
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write("count\toffset_ns\n")
        for s, n in enumerate(per_second):
            if n > 0:
                f.write("%d\t%d\n" % (n, s * 1000000000))


def main(argv):
    p = argparse.ArgumentParser(description="Write a one-day arrival schedule with a daily cycle")
    p.add_argument("--events", type=int, required=True, help="number of events in the input file")
    p.add_argument("--out", required=True)
    p.add_argument("--low", type=float, default=2.0, help="arrivals per second at the quietest hour")
    p.add_argument("--peak", type=float, default=36.0, help="arrivals per second at the busiest hour")
    p.add_argument("--min-hour", type=float, default=6.0, help="hour of the day with the lowest rate")
    args = p.parse_args(argv)
    if args.events < 1 or args.low < 0 or args.peak < args.low or args.peak <= 0:
        raise SystemExit("need events >= 1 and 0 <= low <= peak and peak > 0")
    per_second = counts(args.events, args.low, args.peak, args.min_hour)
    write(args.out, per_second)
    sys.stderr.write("max per second %d, min per second %d, groups %d\n" % (max(per_second), min(per_second), sum(1 for n in per_second if n)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
