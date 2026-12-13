import argparse
import json
import sys

START = 10


def step_of(arrivals):
    if arrivals < START or arrivals % START:
        return None
    q = arrivals // START
    if q & (q - 1):
        return None
    return q.bit_length() - 1


def summarize(judge, share):
    secs = judge["per_second"]
    steps = {}
    prev_step = None
    first_below = None
    for s in secs:
        own = step_of(s["arrivals"])
        k = prev_step if prev_step is not None else own
        if own is not None:
            prev_step = own
        frac = s["fraction_within"]
        if k is None:
            continue
        st = steps.setdefault(k, {"step": k, "rate": START * 2**k, "seconds": 0, "applied": 0, "min_fraction": None, "seconds_below": 0})
        st["seconds"] += 1
        st["applied"] += s["applied"]
        if frac is not None and s["applied"] > 0:
            if st["min_fraction"] is None or frac < st["min_fraction"]:
                st["min_fraction"] = frac
            if frac < share:
                st["seconds_below"] += 1
                if first_below is None:
                    first_below = {"seq": s["seq"], "step": k, "rate": st["rate"], "fraction_within": frac}
    rows = [steps[k] for k in sorted(steps)]
    out = {"share": share, "steps": rows, "first_second_below_share": first_below}
    if first_below is None:
        out["limit"] = {"kind": "not_reached", "at_least": rows[-1]["rate"] if rows else None}
    else:
        k = first_below["step"]
        out["limit"] = {
            "kind": "range",
            "last_ok_rate": START * 2 ** (k - 1) if k > 0 else None,
            "first_below_rate": first_below["rate"],
        }
    out["note"] = "the limit is read as between the last step with every second within the limit and the first step in which a second fell below the share; events are applied about one second after they arrive, so a second counts in the step of the previous second that had arrivals, and the seconds after the last arrival count in the last step"
    return out


def main(argv):
    p = argparse.ArgumentParser(description="Read the limit and the shape of the lag from a ramp-doubling judge file")
    p.add_argument("judge", nargs="+")
    p.add_argument("--share", type=float, default=0.99)
    args = p.parse_args(argv)
    code = 0
    for path in args.judge:
        try:
            with open(path, encoding="utf-8") as f:
                j = json.loads(f.read().strip().splitlines()[-1])
            if "per_second" not in j:
                raise ValueError("no per_second")
            res = summarize(j, args.share)
            res["lang"] = j.get("lang")
            res["verdict"] = j.get("verdict")
        except (OSError, ValueError, IndexError) as e:
            res = {"file": path, "error": str(e)}
            code = 1
        sys.stdout.write(json.dumps(res, sort_keys=True) + "\n")
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
