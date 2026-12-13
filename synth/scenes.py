import argparse
import os
import sys

SCENES = {
    "calm": {"base": [(300, 2)], "burst": None},
    "peak": {"base": [(600, 40)], "burst": None},
    "purchase": {"base": [(300, 2)], "burst": (60, 5000)},
    "overlap": {"base": [(300, 40)], "burst": (60, 5000)},
    "ramp": {"base": [(30, 10 * k) for k in range(1, 21)], "burst": None},
}

DOUBLING_START = 10


def doubling(steps, seconds):
    return {"base": [(seconds, DOUBLING_START * 2**k) for k in range(steps)], "burst": None}


def per_second(spec):
    out = []
    for seconds, rate in spec["base"]:
        out.extend([rate] * seconds)
    if spec["burst"]:
        at, size = spec["burst"]
        out[at] += size
    return out


def write(path, counts):
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write("count\toffset_ns\n")
        for s, n in enumerate(counts):
            if n > 0:
                f.write("%d\t%d\n" % (n, s * 1000000000))


def main(argv):
    p = argparse.ArgumentParser(description="Write the arrival schedules of the five test scenes")
    p.add_argument("--outdir", required=True)
    p.add_argument("--burst", type=int, default=5000, help="events in the purchase burst")
    p.add_argument("--doubling-steps", type=int, default=17, help="steps of the ramp-doubling scene")
    p.add_argument("--doubling-seconds", type=int, default=10, help="seconds per step of the ramp-doubling scene")
    args = p.parse_args(argv)
    if args.doubling_steps < 1 or args.doubling_seconds < 1:
        sys.stderr.write("--doubling-steps and --doubling-seconds must be at least 1\n")
        return 2
    os.makedirs(args.outdir, exist_ok=True)
    scenes = dict(SCENES)
    scenes["ramp-doubling"] = doubling(args.doubling_steps, args.doubling_seconds)
    for name, spec in scenes.items():
        spec = dict(spec)
        if spec["burst"]:
            spec["burst"] = (spec["burst"][0], args.burst)
        counts = per_second(spec)
        write(os.path.join(args.outdir, "schedule-%s.tsv" % name), counts)
        sys.stdout.write("%s\t%d\t%d\n" % (name, sum(counts), len(counts)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
