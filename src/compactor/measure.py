"""Measure what opening and merging files cost, on real Iceberg tables behind a slow store."""

from __future__ import annotations

import json
import statistics
import tempfile
import time
import urllib.request
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

import duckdb
import numpy as np

from .model import Cost, Table
from .policy import EveryFiles, Never, Rent, replay
from .store import SlowStore
from .worker import MB, live, local_catalog, merge, tend

RATE = 90  # MB a second on one connection, the top of what AWS reports for S3
DELAYS = (0.03, 0.1)  # seconds before the first byte
HOPS = 6  # requests one after another in a commit: 3 metadata files read, 3 written


def rows(n: int, first: int = 0):
    return duckdb.sql(
        f"SELECT range AS id, hash(range) % 1000 AS shop, random() AS price, "
        f"md5(range::VARCHAR) AS note FROM range({first}, {first + n})"
    ).to_arrow_table()


def _urls(url: str, folder: Path, paths: list[str]) -> list[str]:
    return [
        f"{url}/{Path(url2pathname(urlparse(p).path)).relative_to(folder).as_posix()}"
        for p in paths
    ]


def query(url: str, folder: Path, paths: list[str]) -> float:
    """Seconds for one query over these files through the slow store, on 8 threads."""
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs; SET threads = 8")
    urls = _urls(url, folder, paths)
    began = time.perf_counter()
    con.execute("SELECT shop % 10, sum(price) FROM read_parquet(?) GROUP BY 1", [urls]).fetchall()
    took = time.perf_counter() - began
    con.close()
    return took


def fetch_and_send(url: str, folder: Path, paths: list[str], out: Path) -> float:
    """Seconds to read whole files, write them as one, and send that one back."""
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs; SET threads = 8")
    urls = _urls(url, folder, paths)
    began = time.perf_counter()
    con.execute(f"COPY (FROM read_parquet(?)) TO '{out.as_posix()}' (FORMAT parquet)", [urls])
    con.close()
    urllib.request.urlopen(
        urllib.request.Request(f"{url}/sent.parquet", data=out.read_bytes(), method="PUT")
    ).read()
    return time.perf_counter() - began


def line(x: list[list[float]], y: list[float]) -> np.ndarray:
    a = np.column_stack([np.ones(len(y)), np.array(x, float)])
    return np.linalg.lstsq(a, np.array(y), rcond=None)[0]


def costs(delay: float, repeats: int = 3) -> dict:
    counts, sizes = (4, 32, 96, 192), (2, 16, 64)
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        folder = Path(tmp).resolve()
        catalog = local_catalog(folder)
        catalog.create_namespace("m")
        store = SlowStore(folder, delay, RATE)
        reads, merges, commits = [], [], []
        with store.running() as url:
            for n in counts:
                t = catalog.create_table(f"m.n{n}", rows(1).schema)
                for i in range(n):
                    t.append(rows(400_000 // n, i * 400_000 // n))
                paths = list(live(t))
                took = statistics.median(query(url, folder, paths) for _ in range(repeats))
                reads.append((n, took))
                merges.append((n, _size(t), _merge(url, folder, paths, repeats)))
                if n <= 32:
                    began = time.perf_counter()
                    done = merge(t, list(live(t).values()))
                    commits.append(time.perf_counter() - began)
                    assert done.new
            for mb in sizes:
                t = catalog.create_table(f"m.s{mb}", rows(1).schema)
                for i in range(4):
                    t.append(rows(int(mb * 5600), i))
                merges.append((4, _size(t), _merge(url, folder, list(live(t)), repeats)))
    a, b = line([[n] for n, _ in reads], [s for _, s in reads])
    fixed, each, per_mb = line([[n, mb] for n, mb, _ in merges], [s for *_, s in merges])
    return {
        "delay": delay,
        "open": round(float(b), 5),
        "fixed": round(float(fixed) + HOPS * delay, 3),
        "open_in_merge": round(float(each), 5),
        "per_mb": round(float(per_mb), 4),
        "reads": [(n, round(s, 3)) for n, s in reads],
        "merges": [(n, round(mb, 1), round(s, 3)) for n, mb, s in merges],
        "local_merge_seconds": [round(c, 3) for c in commits],
    }


def _size(t) -> float:
    return sum(f.file.file_size_in_bytes for f in live(t).values()) / MB


def _merge(url, folder, paths, repeats) -> float:
    return statistics.median(
        fetch_and_send(url, folder, paths, folder / "out.parquet") for _ in range(repeats)
    )


def cost_from(m: dict) -> Cost:
    return Cost(open=m["open"], fixed=m["fixed"], per_mb=m["per_mb"])


def rehearsal(cost: Cost, delay: float, writes: int = 40, seed: int = 0) -> list[dict]:
    """Play one small workload on real tables, and compare query time with what the model says."""
    rng = np.random.default_rng(seed)
    reads = rng.poisson(6, writes)
    size = 0.15
    plan = Table(np.full(writes, size), reads, np.arange(writes, dtype=float))
    out = []
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        folder = Path(tmp).resolve()
        catalog = local_catalog(folder)
        catalog.create_namespace("m")
        with SlowStore(folder, delay, RATE).running() as url:
            for name, rule in (("never", Never()), ("20 files", EveryFiles(20)), ("rent", Rent())):
                t = catalog.create_table(f"m.{name.replace(' ', '_')}", rows(1).schema)
                asked, spent, merges = [], 0.0, 0
                for i, r in enumerate(reads.tolist()):
                    t.refresh()
                    t.append(rows(3000, i * 3000))
                    if name == "20 files" and len(live(t)) >= 20:
                        merge(t, list(live(t).values()))
                        merges += 1
                    took = 0.0  # one timing stands for all queries that see the same files
                    for _ in range(r):
                        took = took or query(url, folder, list(live(t)))
                        spent += took
                        asked.append(time.time())
                        if name == "rent" and (done := tend(t, cost, asked)):
                            merges += len(done)
                            took = 0.0
                left = len(live(t))
                total = t.scan().to_arrow().num_rows
                said = replay(plan, rule, cost)
                out.append({"rule": name, "queries": int(reads.sum()), "seconds": round(spent, 2),
                            "opening_by_model": round(said.reading, 2), "merges": merges,
                            "merges_by_model": said.merges, "files_left": left,
                            "rows_ok": total == writes * 3000})  # fmt: skip
    return out


def run(out: Path) -> dict:
    result = {"rate_mb_s": RATE, "delays": [costs(d) for d in DELAYS]}
    slow = result["delays"][-1]
    result["rehearsal"] = rehearsal(cost_from(slow), slow["delay"])
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=1), encoding="utf-8")
    return result
