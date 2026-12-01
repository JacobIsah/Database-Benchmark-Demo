"""SQLite vs DuckDB vs PostgreSQL on the same laptop, same CSV, same questions.

Usage (from benchmark/):
    .venv\\Scripts\\python.exe databases\\run_dbs.py <sqlite|duckdb|postgres> <csv> [--runs 3] [--lookups 1000] [--updates 10000]

Prints one JSON object with every timing (seconds) and the size on disk (MB).
Rounds:
  load      import the whole CSV with each database's own bulk loader (sqlite3 .import, DuckDB COPY, Postgres COPY)
  size      size on disk after loading (before any index)
  monthly   revenue by month and category over every row
  top10     top 10 customers by spend
  index     build an index on order_id
  lookup    find single orders by order_id (random IDs, one query each)
  update    update rows one at a time (by order_id) in one transaction
Each query round runs `--runs` times; the median is reported. Default settings everywhere.
Postgres runs as a private local instance (benchmark/databases/pgdata, port 5544, trust auth), started by start_pg.ps1.
"""
import argparse
import json
import os
import random
import statistics
import subprocess
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
WORK = HERE / "work"
SQLITE_EXE = r"C:\Users\isahj\anaconda3\Library\bin\sqlite3.exe"
PG_DSN = "host=localhost port=5544 user=bench dbname=postgres"

COLS = "order_id BIGINT, order_date DATE, customer_id BIGINT, city TEXT, category TEXT, quantity INTEGER, unit_price DOUBLE PRECISION"
SQLITE_COLS = "order_id INTEGER, order_date TEXT, customer_id INTEGER, city TEXT, category TEXT, quantity INTEGER, unit_price REAL"
MONTH = {"sqlite": "substr(order_date, 1, 7)", "duckdb": "strftime(order_date, '%Y-%m')", "postgres": "to_char(order_date, 'YYYY-MM')"}


def q_monthly(db: str) -> str:
    return (f"SELECT {MONTH[db]} AS month, category, SUM(quantity * unit_price) AS revenue "
            f"FROM sales GROUP BY 1, 2 ORDER BY 1, 2")


Q_TOP10 = "SELECT customer_id, SUM(quantity * unit_price) AS spend FROM sales GROUP BY customer_id ORDER BY spend DESC LIMIT 10"


def timed(fn):
    t = time.perf_counter()
    out = fn()
    return time.perf_counter() - t, out


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("db", choices=["sqlite", "duckdb", "postgres"])
    p.add_argument("csv")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--lookups", type=int, default=1000)
    p.add_argument("--updates", type=int, default=10000)
    a = p.parse_args()
    csv = str(Path(a.csv).resolve())
    WORK.mkdir(exist_ok=True)
    res: dict = {"db": a.db, "csv": csv, "csv_mb": round(os.path.getsize(csv) / 1e6, 1), "runs": a.runs}

    # ---------- connect + load ----------
    if a.db == "sqlite":
        import sqlite3
        path = WORK / "sales.sqlite"
        path.unlink(missing_ok=True)
        con = sqlite3.connect(path)
        con.execute(f"CREATE TABLE sales ({SQLITE_COLS})")
        con.commit()
        con.close()
        cmds = f".mode csv\n.import --skip 1 \"{csv.replace(chr(92), '/')}\" sales\n"
        res["load_s"], _ = timed(lambda: subprocess.run([SQLITE_EXE, str(path)], input=cmds, text=True, check=True))
        con = sqlite3.connect(path, isolation_level=None)  # explicit transactions, like the other two
        size = lambda: os.path.getsize(path)  # noqa: E731
        q = lambda sql, params=(): con.execute(sql, params).fetchall()  # noqa: E731
        ph = "?"
        begin, commit = (lambda: con.execute("BEGIN")), (lambda: con.execute("COMMIT"))
    elif a.db == "duckdb":
        import duckdb
        path = WORK / "sales.duckdb"
        path.unlink(missing_ok=True)
        con = duckdb.connect(str(path))
        con.execute(f"CREATE TABLE sales ({COLS.replace('DOUBLE PRECISION', 'DOUBLE')})")
        res["load_s"], _ = timed(lambda: con.execute(f"COPY sales FROM '{csv}' (HEADER)"))
        con.execute("CHECKPOINT")
        size = lambda: os.path.getsize(path)  # noqa: E731
        q = lambda sql, params=(): con.execute(sql, params).fetchall()  # noqa: E731
        ph = "?"
        begin, commit = (lambda: con.execute("BEGIN TRANSACTION")), (lambda: con.execute("COMMIT"))
    else:
        import psycopg
        con = psycopg.connect(PG_DSN, autocommit=True)
        con.execute("DROP TABLE IF EXISTS sales")
        con.execute(f"CREATE TABLE sales ({COLS})")
        res["load_s"], _ = timed(lambda: con.execute(f"COPY sales FROM '{csv}' WITH (FORMAT csv, HEADER true)"))
        con.execute("VACUUM ANALYZE sales")
        size = lambda: con.execute("SELECT pg_total_relation_size('sales')").fetchone()[0]  # noqa: E731

        def q(sql, params=()):
            cur = con.execute(sql, params)
            return cur.fetchall() if cur.description else []
        ph = "%s"
        begin, commit = (lambda: con.execute("BEGIN")), (lambda: con.execute("COMMIT"))

    res["rows"] = q("SELECT COUNT(*) FROM sales")[0][0]
    res["size_mb"] = round(size() / 1e6, 1)

    # ---------- analytics ----------
    for name, sql in (("monthly", q_monthly(a.db)), ("top10", Q_TOP10)):
        times, out = [], None
        for _ in range(a.runs):
            t, out = timed(lambda: q(sql))
            times.append(t)
        res[f"{name}_s"] = statistics.median(times)
        res[f"{name}_all_s"] = [round(x, 3) for x in times]
        res[f"{name}_rows"] = len(out)
        if name == "top10":
            res["top10_first"] = [str(out[0][0]), round(float(out[0][1]), 2)]

    # ---------- index + point lookups + updates (the "app" workload) ----------
    res["index_s"], _ = timed(lambda: q("CREATE INDEX idx_order_id ON sales(order_id)"))
    rng = random.Random(42)
    n = res["rows"]
    ids = [rng.randint(1, n) for _ in range(a.lookups)]
    lk = []
    for _ in range(a.runs):
        t, _ = timed(lambda: [q(f"SELECT * FROM sales WHERE order_id = {ph}", (i,)) for i in ids])
        lk.append(t)
    res["lookup_total_s"] = statistics.median(lk)
    res["lookup_ms_each"] = res["lookup_total_s"] / a.lookups * 1000
    up_ids = [rng.randint(1, n) for _ in range(a.updates)]
    ups = []
    for _ in range(a.runs):
        def run_updates():
            begin()
            for i in up_ids:
                q(f"UPDATE sales SET quantity = quantity + 1 WHERE order_id = {ph}", (i,))
            commit()
        t, _ = timed(run_updates)
        ups.append(t)
    res["update_total_s"] = statistics.median(ups)
    res["update_ms_each"] = res["update_total_s"] / a.updates * 1000
    if a.db == "duckdb":
        con.execute("CHECKPOINT")  # write the index to disk before measuring
    res["size_with_index_mb"] = round(size() / 1e6, 1)

    for k, v in list(res.items()):
        if isinstance(v, float):
            res[k] = round(v, 4)
    print(json.dumps(res))


if __name__ == "__main__":
    main()