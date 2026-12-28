import threading
import time

import pyarrow as pa
import pytest
from pyiceberg.expressions import EqualTo

from compactor import worker
from compactor.model import Cost
from compactor.worker import live, local_catalog, merge, tend

CHEAP = Cost(open=1, fixed=3, per_mb=0.1)


def rows(first, n=10, day="mon"):
    return pa.table({"id": pa.array(range(first, first + n), pa.int64()), "day": [day] * n})


@pytest.fixture
def catalog(tmp_path):
    c = local_catalog(tmp_path)
    c.create_namespace("n")
    return c


@pytest.fixture
def table(catalog):
    t = catalog.create_table("n.t", rows(0).schema)
    for i in range(6):
        t.append(rows(i * 10))
    return t


def ids(t):
    t.refresh()
    return sorted(t.scan().to_arrow()["id"].to_pylist())


def test_merge_keeps_every_row_and_counts(table):
    out = merge(table, list(live(table).values()))
    assert out.files == 6 and len(out.new) == 1 and len(live(table)) == 1
    assert ids(table) == list(range(60))
    assert table.current_snapshot().summary["total-records"] == "60"


def test_rows_added_while_merging_are_kept(table, catalog):
    other = catalog.load_table("n.t")
    out = merge(table, list(live(table).values()), before_commit=lambda: other.append(rows(100)))
    assert out.new and ids(table) == [*range(60), *range(100, 110)]


def test_rows_deleted_while_merging_do_not_come_back(table, catalog):
    other = catalog.load_table("n.t")
    before = set(live(table))
    out = merge(
        table, list(live(table).values()), before_commit=lambda: other.delete(EqualTo("id", 15))
    )
    assert not out.new and 15 not in ids(table) and len(ids(table)) == 59
    assert len(before & live(table).keys()) == 5  # nothing else was touched


def test_a_new_pending_delete_stops_the_merge(table):
    tasks = list(live(table).values())
    now = live(table)
    assert worker._unchanged(tasks, now)
    now[tasks[2].file.file_path].delete_files.add(tasks[0].file)
    assert not worker._unchanged(tasks, now)


def test_a_crash_before_the_commit_changes_nothing(table):
    snapshot = table.current_snapshot().snapshot_id

    def crash():
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        merge(table, list(live(table).values()), before_commit=crash)
    table.refresh()
    assert table.current_snapshot().snapshot_id == snapshot and ids(table) == list(range(60))


def test_writers_and_merges_at_the_same_time_lose_nothing(table, catalog):
    failed = []

    def write():
        mine = catalog.load_table("n.t")
        for i in range(12):
            for _ in range(20):
                try:
                    mine.append(rows(1000 + i * 10))
                    break
                except Exception:
                    mine.refresh()
            else:
                failed.append(i)

    thread = threading.Thread(target=write)
    thread.start()
    done = 0
    while thread.is_alive():
        table.refresh()
        done += bool(merge(table, list(live(table).values())).new)
    thread.join()
    assert not failed and done > 0
    assert ids(table) == [*range(60), *range(1000, 1120)]


def queries(n):
    """`n` queries at this moment."""
    time.sleep(0.005)  # snapshots carry whole milliseconds
    now = [time.time()] * n
    time.sleep(0.005)
    return now


def test_it_waits_until_reads_have_paid(table):
    # Six files: the merge costs 3 + 6 and a bit, and each read wastes 5.
    log = queries(1)
    assert tend(table, CHEAP, log) == [] and len(live(table)) == 6
    log += queries(1)
    assert [m.files for m in tend(table, CHEAP, log)] == [6]
    assert tend(table, CHEAP, log + queries(50)) == [] and ids(table) == list(range(60))


def test_old_reads_are_not_charged_to_new_files(table):
    log = queries(1)
    for i in range(3):
        table.append(rows(100 + i * 10))
    assert tend(table, CHEAP, log) == []


def test_credit_survives_a_restart(table, catalog):
    """A table that has gained from a merge may merge early; a new one has to pay in full."""
    log = queries(2)
    assert tend(table, CHEAP, log)[0].new
    log += queries(40)
    new = catalog.create_table("n.new", rows(0).schema)
    for t in (table, new):
        for i in range(5):
            t.append(rows(200 + i * 10))
    log += queries(1)  # rent 4: covers the fixed 3, not the 8 and a bit of the whole merge
    assert tend(new, CHEAP, log[-1:]) == []
    fresh = catalog.load_table("n.t")
    # The five new files, and the merged one, which 41 reads have paid for again.
    assert [m.files for m in tend(fresh, CHEAP, log)] == [6]


def test_partitions_are_never_mixed(catalog):
    t = catalog.create_table("n.p", rows(0).schema)
    with t.update_spec() as spec:
        spec.add_identity("day")
    for i in range(8):
        t.append(rows(i * 10, day="mon" if i % 2 else "tue"))
    assert [m.files for m in tend(t, CHEAP, queries(10))] == [4, 4]
    assert len(live(t)) == 2 and ids(t) == list(range(80))
    assert t.scan(EqualTo("day", "mon")).to_arrow().num_rows == 40


def test_an_empty_table_is_fine(catalog):
    assert tend(catalog.create_table("n.e", rows(0).schema), CHEAP, queries(3)) == []
