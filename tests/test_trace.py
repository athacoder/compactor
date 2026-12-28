import duckdb
import numpy as np

from compactor.trace import load, sized, split


def log(tmp_path):
    path = tmp_path / "log.parquet"
    duckdb.sql(f"""
        COPY (SELECT 7 AS instance_id, k AS query_type, a AS was_aborted, c AS was_cached,
            TIMESTAMP '2024-03-01' + INTERVAL (h) HOUR AS arrival_timestamp,
            r AS read_table_ids, w AS write_table_ids
        FROM (VALUES
            (1, 'select', '1', NULL, 0, 0),    -- before the first write: not counted
            (2, 'insert', '2', '1', 0, 0),
            (3, 'select', '1,2', NULL, 0, 0),
            (4, 'select', '1', NULL, 1, 0),    -- aborted
            (5, 'select', '1', NULL, 0, 1),    -- answered from the cache
            (6, 'analyze', '1', NULL, 0, 0),   -- upkeep
            (7, 'delete', '1', '1', 0, 0),     -- reads the table, then adds a file
            (8, 'unload', '1', '99', 0, 0),
            (900, 'copy', NULL, '1', 0, 0)
        ) AS t(h, k, r, w, a, c)) TO '{path.as_posix()}' (FORMAT parquet)""")
    return path


def test_reads_are_counted_between_writes(tmp_path):
    (t,) = load(log(tmp_path), least_writes=1)
    assert t.name == "7/1" and t.hour.tolist() == [2, 7, 900]
    assert t.reads.tolist() == [2, 1, 0]


def test_split_and_sizes(tmp_path):
    tables = sized(load(log(tmp_path), 1), 2.0)
    again = sized(load(log(tmp_path), 1), 2.0)
    assert (tables[0].size == again[0].size).all() and (tables[0].size > 0).all()
    first, rest = split(tables)
    assert (len(first[0]), len(rest[0])) == (2, 1)
    assert np.concatenate([first[0].size, rest[0].size]).tolist() == tables[0].size.tolist()
