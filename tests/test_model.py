import numpy as np
import pytest

from compactor.model import Cost, Table, best, brute
from compactor.policy import Book, EveryFiles, EveryHours, Never, Pool, Rent, pack, replay

COST = Cost(open=1, fixed=3, per_mb=0.1, target=100)


def table(size, reads):
    return Table(np.array(size, float), np.array(reads), np.arange(len(size), dtype=float))


def random_table(rng, n, most=6):
    return table(np.ones(n), rng.integers(0, most, n))


@pytest.mark.parametrize("target", [1e9, 7])
def test_solver_equals_trying_everything(target):
    rng = np.random.default_rng(0)
    for k in range(60):
        cost = Cost(1, [0.5, 2, 8][k % 3], [0, 0.1, 1][k // 3 % 3], target)
        t = random_table(rng, rng.integers(1, 6))
        assert best(t, cost) == pytest.approx(brute(t, cost))


def test_no_rule_beats_the_solver():
    rng = np.random.default_rng(1)
    for _ in range(40):
        t = random_table(rng, 30, 9)
        low = best(t, COST)
        for rule in (Never(), EveryFiles(5), EveryHours(6), Rent(), Rent(trust=False)):
            assert replay(t, rule, COST).total >= low - 1e-9


def test_bill_by_hand():
    # 3 files, 2 reads each time: 2 + 4 + 6 opened. Merging at the third write: 3 + 3 + 0.3.
    t = table([1, 1, 1], [2, 2, 2])
    assert replay(t, Never(), COST).total == 12
    b = replay(t, EveryFiles(3), COST)
    assert (b.reading, b.merging, b.files_left) == (2 + 4 + 2, pytest.approx(6.3), 1)


def test_rent_merges_on_the_read_that_pays_for_it():
    # Two files: price 3 + 2 + 0.2 = 5.2, one unit of rent per read, so after the sixth.
    before, after = (replay(table([1, 1], [0, n]), Rent(), COST).merges for n in (5, 6))
    assert (before, after) == (0, 1)


def test_a_table_nobody_reads_is_never_merged():
    t = table(np.ones(500), np.zeros(500, int))
    assert replay(t, Rent(), COST).total == 0
    assert replay(t, EveryFiles(20), COST).total > 0


def test_credit_comes_only_from_past_merges():
    book = Book()
    assert book.credit(COST, 100) == 0
    book.merged(5, 100, unpaid=3)
    assert book.credit(COST, 100) == -3
    assert book.credit(COST, 110) == 4 * 10 - 3


def test_waits_are_exact():
    """Skipping ahead must give the same bill as looking after every single read."""
    rng = np.random.default_rng(2)

    class OneByOne(Rent):
        def after_reads(self, pool, cost, seen, more):
            for k in range(1, more + 1):
                if due := self.plan(pool, cost, seen + k)[0]:
                    return k, due
            return None

    for _ in range(40):
        t = Table(rng.exponential(12, 40), rng.integers(0, 40, 40), np.arange(40.0))
        a, b = replay(t, Rent(), COST), replay(t, OneByOne(), COST)
        assert a.total == pytest.approx(b.total, rel=0.01)


def test_rent_stays_close_to_the_best_even_when_the_workload_turns():
    rng = np.random.default_rng(3)
    for _ in range(60):
        reads = rng.integers(0, 40, 40) * (np.arange(40) // 10 % 2 == rng.integers(0, 2))
        t = table(rng.exponential(3, 40), reads)
        if reads.any():
            assert replay(t, Rent(), COST).total <= 2.5 * best(t, COST)


def test_pack_respects_the_target_and_loses_nothing():
    size = np.random.default_rng(4).uniform(1, 60, 50).tolist()
    groups = pack(size, range(50), 100)
    assert all(sum(size[i] for i in g) <= 100 and len(g) > 1 for g in groups)
    flat = [i for g in groups for i in g]
    assert flat == sorted(set(flat)) and pack(size, [], 100) == []


def test_full_files_are_left_alone():
    t = table([80] * 6, [50] * 6)
    for rule in (EveryFiles(2), Rent()):
        assert replay(t, rule, COST).total == 0
    assert Pool().size == []
