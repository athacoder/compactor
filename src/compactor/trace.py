"""Turns Amazon's Redset query log into reads and writes per table."""

from __future__ import annotations

from pathlib import Path

import duckdb
import numpy as np

from .model import Table

PREFIX = "https://redshift-downloads.s3.amazonaws.com/"
SPLIT = 30 * 24.0  # hours: rules are tuned on the first 30 days


def fetch(out: Path, kind: str, smallest: int, largest: int) -> int:
    """Read the needed columns of mid-sized clusters from Amazon's public bucket."""
    import re
    import urllib.request

    listing = (
        urllib.request.urlopen(
            f"{PREFIX}?list-type=2&prefix=redset/{kind}/parts/&max-keys=1000", timeout=30
        )
        .read()
        .decode()
    )
    found = re.findall(r"<Key>([^<]+\.parquet)</Key>.*?<Size>(\d+)</Size>", listing)
    urls = [PREFIX + key for key, size in found if smallest < int(size) < largest]
    out.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(
        "COPY (SELECT instance_id, arrival_timestamp, query_type, read_table_ids, write_table_ids, "
        "was_aborted, was_cached FROM read_parquet(?) ORDER BY instance_id, arrival_timestamp) "
        f"TO '{out.as_posix()}' (COMPRESSION zstd)",
        [urls],
    )
    return len(urls)


def load(path: Path, least_writes: int = 20) -> list[Table]:
    """Tables with enough appends. Sizes are not in the log, so every write gets size 1.

    A read is any finished, uncached query that lists the table, apart from upkeep commands. Updates
    and deletes add a file too, as they do in Iceberg when changes are merged on read.
    """
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    rows = con.execute(
        """
        WITH q AS (
            SELECT row_number() OVER () AS id, *,
                epoch(arrival_timestamp - TIMESTAMP '2024-03-01') / 3600 AS hour
            FROM read_parquet(?)
            WHERE was_aborted = 0 AND was_cached = 0 AND query_type NOT IN ('analyze', 'vacuum')
        ), e AS (
            SELECT id, instance_id AS c, hour, 0 AS w,
                unnest(string_split(read_table_ids, ',')) AS t
            FROM q WHERE read_table_ids <> ''
            UNION ALL
            SELECT id, instance_id, hour, 1, unnest(string_split(write_table_ids, ','))
            FROM q WHERE write_table_ids <> ''
                AND query_type IN ('insert', 'copy', 'update', 'delete')
        )
        SELECT c || '/' || trim(t) AS name, hour, w FROM e
        QUALIFY sum(w) OVER (PARTITION BY c, trim(t)) >= ?
        ORDER BY name, hour, id, w
        """,
        [str(path), least_writes],
    ).fetchnumpy()
    name, hour, w = rows["name"], rows["hour"], rows["w"].astype(bool)
    edges = np.flatnonzero(np.concatenate([[True], name[1:] != name[:-1], [True]]))
    out = []
    for a, b in zip(edges[:-1], edges[1:], strict=True):
        writes = np.flatnonzero(w[a:b])
        # Reads before the first write are of data that was already there.
        reads = np.diff(np.append(writes, b - a)) - 1
        out.append(Table(np.ones(len(writes)), reads, hour[a:b][writes], str(name[a])))
    return out


def sized(tables: list[Table], typical_mb: float, seed: int = 0) -> list[Table]:
    """Give each table a usual write size (spread tenfold each way), and each write its own."""
    out = []
    for t in tables:
        # Seeded by name, so a table keeps its sizes whichever tables are studied with it.
        rng = np.random.default_rng([seed, *t.name.encode()])
        usual = typical_mb * np.exp(rng.normal(0, 1.2))
        size = usual * np.exp(rng.normal(0, 0.7, len(t)))
        out.append(Table(np.clip(size, 0.005, 128.0), t.reads, t.hour, t.name))
    return out


def split(tables: list[Table], hour: float = SPLIT) -> tuple[list[Table], list[Table]]:
    first, second = [], []
    for t in tables:
        k = int(np.searchsorted(t.hour, hour))
        if k:
            first.append(t.cut(0, k))
        if k < len(t):
            second.append(t.cut(k, len(t)))
    return first, second
