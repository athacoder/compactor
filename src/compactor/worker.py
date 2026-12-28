"""Merges files of a real Iceberg table without changing its rows, while others write to it."""

from __future__ import annotations

import json
import time
from bisect import bisect_left
from collections import defaultdict
from dataclasses import dataclass, field
from itertools import groupby
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.io.pyarrow import ArrowScan, _dataframe_to_data_files
from pyiceberg.table import FileScanTask, Table

from .model import FULL, Cost
from .policy import Book, Pool, Rent, price_left

MB = 1 << 20
NOTE = "compactor"  # snapshot property: spec, partition, files merged, price not yet paid


@dataclass
class Merge:
    files: int
    megabytes: float
    seconds: float = 0.0
    new: list[str] = field(default_factory=list)  # empty if the files had changed underneath


def local_catalog(folder: Path) -> SqlCatalog:
    """A catalog in one SQLite file, with its tables in the folder beside it."""
    folder.mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "local",
        uri=f"sqlite:///{(folder / 'catalog.db').as_posix()}",
        warehouse=(folder / "tables").resolve().as_uri(),
        # The default file reader does not understand Windows drive letters.
        **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"},
    )


def live(table: Table) -> dict[str, FileScanTask]:
    return {t.file.file_path: t for t in table.scan().plan_files()}


def merge(table: Table, tasks: list[FileScanTask], note: str = "", before_commit=None) -> Merge:
    """Rewrite files of one partition as one, and swap them in a single commit.

    A crash before the commit leaves the table as it was, plus a file nobody refers to.
    """
    began = time.perf_counter()
    out = Merge(len(tasks), sum(t.file.file_size_in_bytes for t in tasks) / MB)
    scan = ArrowScan(table.metadata, table.io, table.schema(), AlwaysTrue(), case_sensitive=True)
    new = list(_dataframe_to_data_files(table.metadata, scan.to_table(tasks), table.io))
    if before_commit:
        before_commit()
    if _swap(table, tasks, new, note):
        out.new = [f.file_path for f in new]
    else:
        for f in new:
            table.io.delete(f.file_path)
    out.seconds = time.perf_counter() - began
    return out


def _unchanged(tasks: list[FileScanTask], now: dict[str, FileScanTask]) -> bool:
    """Files still in the table, with the same pending deletes as when they were read.

    Iceberg applies a delete only to files older than it. The merged file is newer, so a delete that
    arrived during the merge would be lost and its rows would come back.
    """
    return all(
        (t := now.get(old.file.file_path)) is not None
        and {d.file_path for d in t.delete_files} == {d.file_path for d in old.delete_files}
        for old in tasks
    )


def _swap(table: Table, tasks: list[FileScanTask], new: list, note: str, tries: int = 6) -> bool:
    properties = {NOTE: note} if note else {}
    for n in range(tries):
        table.refresh()
        if not _unchanged(tasks, live(table)):
            return False
        try:
            with (
                table.transaction() as tx,
                tx.update_snapshot(snapshot_properties=properties).overwrite() as snap,
            ):
                for t in tasks:
                    snap.delete_data_file(t.file)
                for f in new:
                    snap.append_data_file(f)
            return True
        except (CommitFailedException, ValidationException):
            time.sleep(0.05 * 2**n)
    return False


def tend(table: Table, cost: Cost, reads: list[float]) -> list[Merge]:
    """Merge what the queries have paid for. `reads` are the times of all queries, in seconds.

    Nothing is remembered between calls. When a file was made, whether it came from a merge, and
    what earlier merges earned are all read from the table's own snapshots.
    """
    table.refresh()
    reads = sorted(reads)
    made = {s.snapshot_id: s for s in table.metadata.snapshots}
    oldest = min((s.timestamp_ms for s in made.values()), default=0)

    def seen_at(snapshot_id) -> int:
        when = made[snapshot_id].timestamp_ms if snapshot_id in made else oldest
        return bisect_left(reads, when / 1000)

    books: dict[tuple, Book] = defaultdict(Book)
    ours = {}
    for s in made.values():
        note = s.summary.additional_properties if s.summary else {}
        if NOTE in note:
            spec, partition, files, unpaid = json.loads(note[NOTE])
            books[spec, partition].merged(files, seen_at(s.snapshot_id), unpaid)
            ours[s.snapshot_id] = True

    adder = {
        entry.data_file.file_path: entry.snapshot_id
        for manifest in (table.current_snapshot().manifests(table.io) if made else [])
        for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True)
    }
    out, rule = [], Rent()
    enough = FULL * cost.target * MB
    small = [t for t in live(table).values() if t.file.file_size_in_bytes < enough]
    small.sort(key=lambda t: (_partition(t), seen_at(adder[t.file.file_path])))
    for name, part in groupby(small, _partition):
        files = list(part)
        added = [adder[t.file.file_path] for t in files]
        pool = Pool(
            [t.file.file_size_in_bytes / MB for t in files],
            [seen_at(a) for a in added],
            [a not in ours for a in added],
            book=books[name],
        )
        for group in rule.plan(pool, cost, len(reads))[0]:
            unpaid = max(0.0, price_left(pool, cost, len(reads), group))
            note = json.dumps([*name, len(group), round(unpaid, 4)])
            out.append(merge(table, [files[i] for i in group], note))
    return out


def _partition(task: FileScanTask) -> tuple[int, str]:
    return task.file.spec_id, repr(task.file.partition)
