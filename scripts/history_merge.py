import glob
import hashlib
import os
import sys


def shard_files(d):
    return sorted(glob.glob(os.path.join(d, "history-*.tsv")))


def merge(d, out):
    header = None
    rows = []
    for p in shard_files(d):
        with open(p, encoding="utf-8", newline="") as f:
            h = f.readline()
            if header is None:
                header = h
            elif h != header:
                raise SystemExit("header differs: %s" % p)
            for line in f:
                c = line.split("\t", 2)
                rows.append((int(c[1]), int(c[0]), line))
    if header is None:
        raise SystemExit("no history files in %s" % d)
    rows.sort(key=lambda r: (r[0], r[1]))
    with open(out, "w", encoding="utf-8", newline="") as w:
        w.write(header)
        for _, _, line in rows:
            w.write(line)


def prefix_check(first, second):
    a = shard_files(first)
    b = shard_files(second)
    if [os.path.basename(x) for x in a] != [os.path.basename(x) for x in b]:
        print("shard file names differ")
        return 1
    bad = 0
    for pa, pb in zip(a, b):
        da = open(pa, "rb").read()
        db = open(pb, "rb").read()[: len(da)]
        if hashlib.sha256(da).hexdigest() != hashlib.sha256(db).hexdigest():
            print("not a prefix: %s" % os.path.basename(pa))
            bad = 1
    return bad


def main(argv):
    if len(argv) == 4 and argv[1] == "--prefix-check":
        return prefix_check(argv[2], argv[3])
    if len(argv) == 3:
        merge(argv[1], argv[2])
        return 0
    sys.stderr.write("usage: history_merge.py <dir> <out> | --prefix-check <first> <second>\n")
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
