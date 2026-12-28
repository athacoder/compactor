"""What small files cost, what rewriting costs, and the cheapest schedule in hindsight.

All costs are seconds of compute. A read pays `open` for every small file of the table. Files near
the target size are full: they are what a table should be made of, so nobody is charged for them. A
merge turns some files into one of at most `target` MB, for `fixed + open * files + per_mb * MB`.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import cache

import numpy as np

FULL = 0.75  # share of the target from which a file is left alone, as in Iceberg


@dataclass(frozen=True)
class Cost:
    open: float = 0.006
    fixed: float = 0.5
    per_mb: float = 0.02
    target: float = 128.0

    def merge(self, files: int, megabytes: float) -> float:
        return self.fixed + self.open * files + self.per_mb * megabytes


@dataclass(frozen=True)
class Table:
    """`reads[i]` queries arrive after write `i` and before write `i + 1`."""

    size: np.ndarray  # MB added by each write
    reads: np.ndarray
    hour: np.ndarray  # when each write happened
    name: str = ""

    def __len__(self) -> int:
        return len(self.size)

    def cut(self, first: int, last: int) -> Table:
        s = slice(first, last)
        return Table(self.size[s], self.reads[s], self.hour[s], self.name)


def best(table: Table, cost: Cost) -> float:
    """Cheapest total in hindsight, if merges take neighbouring files. Time grows as n^4."""
    n = len(table)
    total = np.concatenate([[0], np.cumsum(table.size)])
    # keep[i][j]: least cost so far of holding writes i..j-1 as one file. The best time for a merge
    # is right after a write, before its reads, so only those moments are looked at.
    inf = np.inf
    keep = np.full((n + 1, n + 1), inf)
    small = total[None, :] - total[:, None] < FULL * cost.target
    for t in range(1, n + 1):
        keep[t - 1, t] = 0.0
        # Cheapest way to hold writes i..j-1 as any number of files, each paying `open` to be read
        # by a merge. Only stretches that end by now exist.
        for width in range(2, t + 1):
            i = np.arange(0, t - width + 1)
            j = i + width
            size = total[j] - total[i]
            fits = size <= cost.target + 1e-9
            if not fits.any():
                break
            # Splits are made of existing files: hold[i][k] + keep[k][j], built by increasing width.
            if width == 2:
                hold = keep + cost.open
            for m in range(1, width):
                k = i + m
                hold[i, j] = np.minimum(hold[i, j], hold[i, k] + keep[k, j] + cost.open)
            merged = np.where(fits, hold[i, j] + cost.fixed + cost.per_mb * size, inf)
            better = merged < keep[i, j]
            keep[i[better], j[better]] = merged[better]
        keep = keep + small * cost.open * table.reads[t - 1]
    total_cost = np.full(n + 1, inf)
    total_cost[0] = 0
    for j in range(1, n + 1):
        total_cost[j] = (total_cost[:j] + keep[:j, j]).min()
    return float(total_cost[n])


def brute(table: Table, cost: Cost) -> float:
    """Tries every merge of any files at every moment. For tests, up to about 6 writes."""
    n = len(table)

    def splits(files):
        yield files, 0.0
        for mask in range(1, 1 << len(files)):
            group = [f for i, f in enumerate(files) if mask >> i & 1]
            if len(group) < 2 or sum(group) > cost.target + 1e-9:
                continue
            rest = [f for i, f in enumerate(files) if not mask >> i & 1]
            for after, paid in splits(tuple(rest)):
                new = tuple(sorted((*after, sum(group))))
                yield new, paid + cost.merge(len(group), sum(group))

    @cache
    def go(t: int, files: tuple[float, ...]) -> float:
        if t == n:
            return 0.0
        now = tuple(sorted((*files, float(table.size[t]))))
        return min(
            paid
            + cost.open * sum(f < FULL * cost.target for f in after) * table.reads[t]
            + go(t + 1, after)
            for after, paid in splits(now)
        )

    return go(0, ())
