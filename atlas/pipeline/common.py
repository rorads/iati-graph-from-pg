"""Shared paths and DuckDB set-up. Data lives outside the repo (default ~/data/iati)."""
import os, pathlib, duckdb
D = pathlib.Path(os.environ.get("IATI_DATA", pathlib.Path.home() / "data/iati"))
PQ, OUT = D / "pq", D / "out"
OUT.mkdir(parents=True, exist_ok=True)

def connect():
    c = duckdb.connect()
    c.execute(f"set memory_limit='8GB'; set temp_directory='{D}/tmp'; set preserve_insertion_order=false")
    for d in (PQ, OUT):
        for f in d.glob("*.parquet"):
            c.execute(f"create or replace view \"{f.stem}\" as select * from '{f}'")
    c.execute("""create or replace view t as select * replace(try_cast(value_usd as double) as value_usd),
        try_cast(left(transactiondate_isodate,4) as int) y from "transaction" """)
    return c

def save(c, sql, name):
    c.execute(f"copy ({sql}) to '{OUT}/{name}.parquet' (format parquet, compression zstd)")
    c.execute(f"create or replace view \"{name}\" as select * from '{OUT}/{name}.parquet'")
    return c.execute(f"select count(*) from {name}").fetchall()[0][0]
