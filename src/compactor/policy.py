"""Rules that decide when to merge which files, and a replay that adds up what they cost."""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass, field

import numpy as np

from .model import FULL, Cost, Table

NEVER = 1 << 60


@dataclass
class Bill:
    reading: float = 0.0
    merging: float = 0.0
    merges: int = 0
    files_left: int = 0

    @property
    def total(self) -> float:
        return self.reading + self.merging


@dataclass
class Pool:
    """The small files of one table: size in MB, and the read count when each was made."""

    size: list[float] = field(default_factory=list)
    born: list[int] = field(default_factory=list)
    fresh: list[bool] = field(default_factory=list)  # never merged so far
    look_at: int = 0  # the read count before which there is no need to look again
    book: Book = field(default_factory=lambda: Book())


@dataclass
class Book:
    """What past merges have spared the queries, less what was spent ahead of payment."""

    gone: int = 0  # files that queries no longer open
    since: int = 0  # the read counts at which they went, added up
    spent: float = 0.0

    def credit(self, cost: Cost, seen: int) -> float:
        return cost.open * (self.gone * seen - self.since) - self.spent

    def merged(self, files: int, seen: int, unpaid: float) -> None:
        self.gone += files - 1
        self.since += (files - 1) * seen
        self.spent += max(0.0, unpaid)


def pack(size: list[float], chosen: Iterable[int], target: float) -> list[list[int]]:
    """Fill outputs of at most `target` one after another, in order of arrival.

    Neighbours in time stay together, so queries for one day still open few files. Groups of one
    are dropped.
    """
    out, group, used = [], [], 0.0
    for i in chosen:
        if used + size[i] > target + 1e-9:
            out.append(group)
            group, used = [], 0.0
        group.append(i)
        used += size[i]
    out.append(group)
    return [g for g in out if len(g) > 1]


class Never:
    def after_write(self, pool, cost, hour):
        return []

    def after_reads(self, pool, cost, seen, more):
        return None


@dataclass
class EveryFiles(Never):
    """Merge every small file once there are `count` of them, as Delta and Iceberg do."""

    count: int

    def after_write(self, pool, cost, hour):
        n = len(pool.size)
        return pack(pool.size, range(n), cost.target) if n >= self.count else []


@dataclass
class EveryHours(Never):
    """A nightly or hourly job: merge every small file, if there are at least five."""

    hours: float
    last: float = -np.inf

    def after_write(self, pool, cost, hour):
        # A replay only looks at writes, so the job runs at the first write after it was due.
        if hour // self.hours == self.last:
            return []
        first, self.last = self.last == -np.inf, hour // self.hours
        n = len(pool.size)
        return pack(pool.size, range(n), cost.target) if not first and n >= 5 else []


@dataclass
class Rent(Never):
    """Every read charges each small file `open`. Merge a group once it has paid for the merge.

    A file's own share of a merge is `open + per_mb * size`. A file merged before joins only when it
    has paid that share again.

    A fresh file has to be rewritten once anyway if the table stays in use, so waiting for its share
    only wastes time. Whether the table stays in use is a guess, and the rule guesses only with
    credit: what earlier merges of this table have already spared its queries.
    """

    trust: bool = True

    def plan(self, pool, cost, seen) -> tuple[list[list[int]], int]:
        """Groups to merge now, and how many reads until the next one will have paid."""
        paid = [cost.open * (seen - b) for b in pool.born]
        share = [cost.open + cost.per_mb * s for s in pool.size]
        chosen = [i for i, f in enumerate(pool.fresh) if f or paid[i] >= share[i]]
        credit = pool.book.credit(cost, seen) if self.trust else 0.0
        # An old file joining changes the groups, so look again then.
        joins = [math.ceil((share[i] - paid[i]) / cost.open - 1e-9)
                 for i, f in enumerate(pool.fresh) if not f and paid[i] < share[i]]  # fmt: skip
        due, wait = [], min(joins, default=NEVER)
        for g in pack(pool.size, chosen, cost.target):
            unpaid = price_left(pool, cost, seen, g)
            if sum(pool.size[i] for i in g) >= FULL * cost.target:
                free = NEVER  # a full file is never merged again, so waiting gains nothing
            else:
                free = sum(share[i] for i in g if pool.fresh[i])
            if unpaid <= min(credit, free):
                credit -= max(0.0, unpaid)
                due.append(g)
                continue
            # With every read the rent grows by a fixed amount, and so does the credit.
            rent = cost.open * (len(g) - 1)
            spared = cost.open * pool.book.gone if self.trust else 0.0
            reads = max((unpaid - free) / rent, (unpaid - credit) / (rent + spared))
            wait = min(wait, max(1, math.ceil(reads - 1e-9)))
        return due, wait

    def after_reads(self, pool, cost, seen, more):
        """How many of the next `more` reads to let pass, and what to merge then."""
        passed = max(0, pool.look_at - seen)
        while passed < more:
            due, wait = self.plan(pool, cost, seen + passed)
            if due and passed:
                return passed, due
            passed += min(1 if due else wait, more - passed)
        due, wait = self.plan(pool, cost, seen + more)
        if due:
            return more, due
        # New files can make a group ready sooner, so look again before the wait is over, but
        # not after every read if there are thousands of files to go through.
        pool.look_at = seen + more + min(wait, 1 + len(pool.size) // 500)
        return None


def price_left(pool: Pool, cost: Cost, seen: int, g: list[int]) -> float:
    """Price of merging a group, less the rent it paid beyond that of one file."""
    paid = [cost.open * (seen - pool.born[i]) for i in g]
    return cost.merge(len(g), sum(pool.size[i] for i in g)) - (sum(paid) - max(paid))


def replay(table: Table, rule, cost: Cost, watch=None) -> Bill:
    bill, pool, seen, full = Bill(), Pool(), 0, 0
    enough = FULL * cost.target

    def add(size, fresh):
        nonlocal full
        if size >= enough:
            full += 1
        else:
            pool.size.append(size)
            pool.born.append(seen)
            pool.fresh.append(fresh)

    def merge(groups):
        gone, made = set(), []
        for g in groups:
            size = sum(pool.size[i] for i in g)
            bill.merging += cost.merge(len(g), size)
            pool.book.merged(len(g), seen, price_left(pool, cost, seen, g))
            bill.merges += 1
            gone.update(g)
            made.append(size)
        for name in ("size", "born", "fresh"):
            setattr(pool, name, [x for i, x in enumerate(getattr(pool, name)) if i not in gone])
        for size in made:
            add(size, False)

    for size, reads, hour in zip(table.size.tolist(), table.reads.tolist(), table.hour.tolist(),
                                 strict=True):  # fmt: skip
        add(size, True)
        if groups := rule.after_write(pool, cost, hour):
            merge(groups)
        while reads:
            step = rule.after_reads(pool, cost, seen, reads)
            k = step[0] if step else reads
            bill.reading += cost.open * len(pool.size) * k
            seen += k
            reads -= k
            if step:
                merge(step[1])
        if watch:
            watch(pool, bill)
    bill.files_left = len(pool.size) + full
    return bill
