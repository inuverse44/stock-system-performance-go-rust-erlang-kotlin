MANTISSAS = [100, 112, 126, 141, 158, 178, 200, 224, 251, 282, 316, 355, 398, 447, 501, 562, 631, 708, 794, 891]
BOUNDS = [m * 10 ** e for e in range(1, 9) for m in MANTISSAS] + [100000000000]
NBINS = len(BOUNDS) + 1


def bin_of(v):
    if v <= BOUNDS[0]:
        return 0
    lo, hi = 0, len(BOUNDS)
    while lo < hi:
        mid = (lo + hi) // 2
        if BOUNDS[mid] >= v:
            hi = mid
        else:
            lo = mid + 1
    return lo


def bound_index_at_most(ns):
    idx = -1
    for i, b in enumerate(BOUNDS):
        if b <= ns:
            idx = i
    return idx
