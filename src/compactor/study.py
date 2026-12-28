"""Replay real and hostile workloads under every rule, and save the results."""

from __future__ import annotations

import json
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

from .measure import cost_from
from .model import Cost, Table, best
from .policy import EveryFiles, EveryHours, Never, Rent, replay
from .trace import load, sized, split

COUNTS = (5, 10, 20, 50, 100, 200)
HOURS = (1, 6, 24)
RULES = (
    "never",
    *(f"{n} files" for n in COUNTS),
    *(f"{h} hours" for h in HOURS),
    "rent",
)
SIZES = (0.2, 2.0, 20.0)  # typical MB per write: assumed, as the log does not say
WINDOW = 60
_tables: dict[tuple[str, float], tuple[list[Table], list[Table]]] = {}


def make(name: str):
    n, _, kind = name.partition(" ")
    if kind == "files":
        return EveryFiles(int(n))
    if kind == "hours":
        return EveryHours(float(n))
    return Rent() if name == "rent" else Never()


def _start(traces: dict[str, str]) -> None:
    for name, path in traces.items():
        raw = load(Path(path))
        for mb in SIZES:
            _tables[name, mb] = split(sized(raw, mb))


def _bill(job) -> tuple:
    which, part, number, rule, cost = job
    b = replay(_tables[which][part][number], make(rule), cost)
    return b.reading, b.merging, b.merges


def _windows(which: tuple[str, float]) -> list[Table]:
    out = []
    for t in _tables[which][1]:
        for a in range(0, min(len(t) - WINDOW + 1, 1200), 300):
            if t.reads[a : a + WINDOW].any():
                out.append(t.cut(a, a + WINDOW))
    return out


def _against_best(job) -> list[list[float]]:
    which, first, step, cost = job
    return [[best(w, cost), *(replay(w, make(r), cost).total for r in RULES)]
            for w in _windows(which)[first::step]]  # fmt: skip


def shifts(cost: Cost, seed: int = 0) -> dict[str, Table]:
    """Workloads that change in the middle. 1 MB per write, one write an hour."""
    rng = np.random.default_rng(seed)
    n = 90
    third = np.arange(n) // 30
    plans = {
        "steady": np.full(n, 8),
        "readers leave": np.where(third == 0, 24, 0),
        "readers arrive": np.where(third == 2, 24, 0),
        "one busy hour a day": np.where(np.arange(n) % 24 == 9, 190, 0),
    }
    return {k: Table(np.ones(n), rng.poisson(v), np.arange(n, dtype=float), k)
            for k, v in plans.items()}  # fmt: skip


def hostile(cost: Cost, rule: str, n: int = WINDOW) -> Table:
    """Reads come only until the rule merges, and then stop until files have piled up again."""
    reads = np.zeros(n, int)
    size = np.full(n, 1.0)
    for i in range(1, n):
        t = Table(size, reads, np.arange(n, dtype=float))
        if i % 6:
            continue
        before = replay(t.cut(0, i + 1), make(rule), cost).merges
        low, high = 0, 1 << 14
        while high - low > 1:
            mid = (low + high) // 2
            reads[i] = mid
            more = replay(t.cut(0, i + 1), make(rule), cost).merges > before
            low, high = (low, mid) if more else (mid, high)
        reads[i] = high if high < 1 << 14 else 40
    return Table(size, reads, np.arange(n, dtype=float), "hostile")


def _stories(tables: list[Table], tuned: str, cost: Cost, n: int = 120) -> list[dict]:
    """Files after every write, for the typical table of each kind.

    Typical means the middle one by reads per write, so the choice is not made by hand.
    """
    long = [t.cut(0, n) for t in tables if len(t) >= n]
    kinds = (("Hardly read", 0, 0.5), ("Read now and then", 0.5, 5), ("Read a lot", 5, np.inf))
    out = []
    for kind, low, high in kinds:
        some = sorted(
            (t for t in long if low < t.reads.mean() <= high), key=lambda t: t.reads.sum()
        )
        t = some[len(some) // 2]
        rules = {}
        for rule in (tuned, "rent"):
            frames = []
            bill = replay(t, make(rule), cost, lambda pool, b, frames=frames: frames.append(
                [round(b.reading, 2), round(b.merging, 2),
                 [round(s, 2) * (1 if f else -1) for s, f in
                  zip(pool.size, pool.fresh, strict=True)]]))  # fmt: skip
            rules[rule] = {"frames": frames, "merges": bill.merges}
        out.append({"kind": kind, "of": len(some), "reads": t.reads.tolist(), "rules": rules})
    return out


def run(built_on: Path, unseen: Path, costs: Path, out: Path, workers: int = 7) -> dict:
    """`built_on` is the trace the rule was designed with; `unseen` was scored once, afterwards."""
    began = time.time()
    measured = json.loads(costs.read_text(encoding="utf-8"))
    fast, slow = (cost_from(m) for m in measured["delays"])
    traces = {"unseen": str(unseen), "built on": str(built_on)}
    main = ("unseen", 2.0)
    settings = [(main, slow), (("unseen", 0.2), slow), (("unseen", 20.0), slow), (main, fast),
                (("built on", 2.0), slow)]  # fmt: skip
    _start(traces)
    with ProcessPoolExecutor(workers, initializer=_start, initargs=(traces,)) as pool:
        jobs, where = [], []
        for s, (which, cost) in enumerate(settings):
            for part in (0, 1):
                for i, t in enumerate(_tables[which][part]):
                    for r, rule in enumerate(RULES):
                        jobs.append((which, part, i, rule, cost))
                        where.append((s, part, i, r, len(t)))
        order = sorted(range(len(jobs)), key=lambda k: -where[k][4])  # longest first
        big = [k for k in order if where[k][4] > 3000]
        small = [k for k in order if where[k][4] <= 3000]
        near = [pool.submit(_against_best, (main, k, 42, slow)) for k in range(42)]
        bills = dict(zip(big, pool.map(_bill, [jobs[k] for k in big]), strict=True))
        bills |= zip(small, pool.map(_bill, [jobs[k] for k in small], chunksize=64), strict=True)
        near = np.array([row for f in near for row in f.result()])
        near = near[near[:, 0] > 0]  # with only full files there is nothing to decide

    totals = {(s, p): np.zeros((len(_tables[w][p]), len(RULES), 3))
              for s, (w, _) in enumerate(settings) for p in (0, 1)}  # fmt: skip
    for k, (s, part, i, r, _) in enumerate(where):
        totals[s, part][i, r] = bills[k]
    fixed = [r for r, name in enumerate(RULES) if name not in ("never", "rent")]
    result = {"rules": RULES, "measured": measured, "settings": []}
    for s, (which, cost) in enumerate(settings):
        month = totals[s, 0][..., :2].sum((0, 2))
        tuned, rest = min(fixed, key=lambda r: month[r]), totals[s, 1]
        tables = _tables[which][1]
        result["settings"].append({
            "trace": which[0], "mb": which[1],
            "delay": measured["delays"][0 if cost is fast else 1]["delay"],
            "tuned": RULES[tuned],
            "tables": len(tables), "writes": sum(map(len, tables)),
            "queries": int(sum(t.reads.sum() for t in tables)),
            "reading": np.round(rest[..., 0].sum(0), 1).tolist(),
            "merging": np.round(rest[..., 1].sum(0), 1).tolist(),
            "merges": rest[..., 2].sum(0).astype(int).tolist(),
            **_clusters(rest[..., :2].sum(-1), tuned, fixed, tables),
            "by_use": _by_use(rest, tuned, tables),
        })  # fmt: skip
    result["near_best"] = {
        "windows": len(near),
        "writes": WINDOW,
        "total": np.round(near[:, 1:].sum(0) / near[:, 0].sum(), 3).tolist(),
        "worst": np.round((near[:, 1:] / near[:, :1]).max(0), 2).tolist(),
    }
    result["shifts"] = []
    tuned = result["settings"][0]["tuned"]
    for name, t in {**shifts(slow), "made to hurt the rule": None}.items():
        row = {"name": name}
        for rule in ("never", tuned, "rent"):
            w = t if t is not None else hostile(slow, "rent")
            row[rule] = round(replay(w, make(rule), slow).total / best(w, slow), 2)
        result["shifts"].append(row)
    result["stories"] = _stories(_tables[main][1], tuned, slow)
    result["seconds"] = round(time.time() - began)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, allow_nan=False), encoding="utf-8")
    return result


def _clusters(total: np.ndarray, tuned: int, fixed: list[int], tables: list[Table]) -> dict:
    names = np.array([t.name.split("/")[0] for t in tables])
    rent, never = RULES.index("rent"), RULES.index("never")
    each = np.array([total[names == c].sum(0) for c in np.unique(names)])
    rng = np.random.default_rng(0)
    draws = each[rng.integers(0, len(each), (4000, len(each)))].sum(1)
    saved = 1 - draws[:, rent] / draws[:, tuned]
    return {
        "clusters": [[round(float(v), 1) for v in row[[never, tuned, rent]]] for row in each],
        # Against the fixed rule that happened to be best on the very days that are scored.
        "saved_on_luckiest": round(
            float(1 - total[:, rent].sum() / total[:, fixed].sum(0).min()), 4
        ),
        "saved": round(float(1 - each[:, rent].sum() / each[:, tuned].sum()), 4),
        "saved_range": np.round(np.percentile(saved, [2.5, 97.5]), 4).tolist(),
        "cheaper_in": int((each[:, rent] < each[:, tuned] - 1e-9).sum()),
    }


def _by_use(rest: np.ndarray, tuned: int, tables: list[Table]) -> list[dict]:
    """Where the saving comes from: tables grouped by reads per write."""
    rent = RULES.index("rent")
    use = np.array([t.reads.sum() / len(t) for t in tables])
    out = []
    for name, low, high in (("never read", -1, 0), ("fewer than 1 read per write", 0, 1),
                            ("1 to 10", 1, 10), ("more than 10", 10, np.inf)):  # fmt: skip
        k = (use > low) & (use <= high)
        out.append({"use": name, "tables": int(k.sum()),
                    "tuned": np.round(rest[k, tuned, :2].sum(0), 1).tolist(),
                    "rent": np.round(rest[k, rent, :2].sum(0), 1).tolist()})  # fmt: skip
    return out
