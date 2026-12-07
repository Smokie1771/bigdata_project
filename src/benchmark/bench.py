"""Measurements behind the technical choices (run in the Kubernetes Job k8s/50-job-benchmark.yaml).

A. Engine: pandas vs DuckDB vs Spark local[2], same aggregation (route ranking), raw data x1, x10, x100.
   The x10/x100 files replicate every row with renamed departure stations, so the number of routes grows too.
B. Storage format: CSV vs Parquet (zstd) - size and DuckDB scan time.
C. Spark configuration: spark.sql.shuffle.partitions 200 (default) vs 4.
Each measurement runs in its own subprocess (an out-of-memory kill only loses that measurement);
the median of REPS runs is kept. Results: stdout + s3://<bucket>/sncf-tgv/benchmarks/results.json
"""
import csv
import json
import os
import resource
import socket
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone

REPS = int(os.environ.get("REPS", "3"))
SCALES = [int(x) for x in os.environ.get("SCALES", "1,10,100").split(",")]
WORK = "/tmp/bench"
BUCKET = os.environ.get("BUCKET") or os.environ.get("KUBERNETES_NAMESPACE")
SRC = f"s3://{BUCKET}/sncf-tgv/bronze/ingest_date={os.environ.get('INGEST_DATE')}/regularite_mensuelle_tgv.csv"

QUERY = """
SELECT gare_depart, gare_arrivee, COUNT(*) AS n,
       SUM(nb_train_retard_sup_15) / SUM(nb_train_prevu - nb_annulation) AS taux,
       SUM(CASE WHEN date < '2020' THEN nb_train_retard_sup_15 END)
         / SUM(CASE WHEN date < '2020' THEN nb_train_prevu - nb_annulation END) AS t1819
FROM t
WHERE nb_train_prevu > 0 AND nb_annulation <= nb_train_prevu
  AND nb_train_retard_arrivee <= nb_train_prevu - nb_annulation
GROUP BY gare_depart, gare_arrivee
"""


def log(msg):
    print(f"[{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}] [bench] {msg}", flush=True)


# ------------------------------------------------------------------ child processes: one measurement each
MEM_CAP_MB = int(os.environ.get("MEM_CAP_MB", "900"))


def child(engine, path, extra):
    t0 = time.perf_counter()
    if engine == "pandas":
        # Address-space cap: pandas raises MemoryError instead of triggering the cgroup OOM killer, which
        # kills every process of the container (memory.oom.group) and therefore the whole benchmark.
        resource.setrlimit(resource.RLIMIT_AS, (MEM_CAP_MB << 20, MEM_CAP_MB << 20))
        import pandas as pd
        t = pd.read_csv(path, sep=";", low_memory=False)
        t1 = time.perf_counter()
        v = t[(t.nb_train_prevu > 0) & (t.nb_annulation <= t.nb_train_prevu)
              & (t.nb_train_retard_arrivee <= t.nb_train_prevu - t.nb_annulation)].copy()
        v["circ"] = v.nb_train_prevu - v.nb_annulation
        old = v.date < "2020"
        v["r_old"] = v.nb_train_retard_sup_15.where(old)
        v["c_old"] = v.circ.where(old)
        g = v.groupby(["gare_depart", "gare_arrivee"]).agg(
            n=("circ", "size"), r=("nb_train_retard_sup_15", "sum"), c=("circ", "sum"),
            ro=("r_old", "sum"), co=("c_old", "sum"))
        g["taux"] = g.r / g.c
        rows = len(g)
    elif engine.startswith("duckdb"):
        import duckdb
        con = duckdb.connect()
        con.execute(f"SET memory_limit = '{MEM_CAP_MB}MB'")  # DuckDB spills to disk beyond this limit
        src = (f"read_parquet('{path}')" if path.endswith(".parquet")
               else f"read_csv('{path}', delim=';', header=true, quote='\"', escape='\"', strict_mode=false)")
        t1 = time.perf_counter()
        rows = len(con.execute(QUERY.replace("FROM t", f"FROM {src}")).fetchall())
    elif engine == "spark":
        from pyspark.sql import SparkSession
        spark = (SparkSession.builder.master("local[2]").config("spark.driver.memory", "640m")
                 .config("spark.sql.shuffle.partitions", extra or "200").config("spark.ui.enabled", "false")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        t1 = time.perf_counter()
        df = spark.read.option("header", True).option("sep", ";").option("multiLine", True) \
            .option("escape", '"').option("inferSchema", True).csv(path)
        df.createOrReplaceTempView("t")
        rows = len(spark.sql(QUERY).collect())
        spark.stop()
    t2 = time.perf_counter()
    print(json.dumps({"total_s": t2 - t0, "compute_s": t2 - t1, "rows": rows,
                      "maxrss_mb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024}))


def measure(engine, path, extra=""):
    runs = []
    for _ in range(REPS):
        # One BLAS thread: OpenBLAS otherwise reserves per-thread buffers that exceed the address-space cap
        env = dict(os.environ, OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
        p = subprocess.run([sys.executable, __file__, "child", engine, path, extra],
                           capture_output=True, text=True, timeout=1800, env=env)
        if p.returncode != 0:
            reason = ("OOM-killed" if p.returncode in (-9, 137) else
                      f"MemoryError (> {MEM_CAP_MB} MB)" if "MemoryError" in p.stderr else f"exit {p.returncode}")
            log(f"{engine} {os.path.basename(path)} {extra}: FAILED ({reason}) {p.stderr.strip()[-200:]}")
            return {"status": reason}
        runs.append(json.loads(p.stdout.strip().splitlines()[-1]))
    med = {k: statistics.median(r[k] for r in runs) for k in ("total_s", "compute_s", "maxrss_mb")}
    med.update(status="ok", rows=runs[0]["rows"], reps=REPS)
    log(f"{engine:13s} {os.path.basename(path):24s} {extra:4s} total={med['total_s']:7.2f}s "
        f"compute={med['compute_s']:7.2f}s rss={med['maxrss_mb']:6.0f}MB groups={med['rows']}")
    return med


# ------------------------------------------------------------------ data preparation
def scaled_csv(base, k):
    out = f"{WORK}/regularite_x{k}.csv"
    if k == 1:
        return base
    with open(base, newline="", encoding="utf-8-sig") as f:
        rows = list(csv.reader(f, delimiter=";"))
    header, body = rows[0], rows[1:]
    i = header.index("gare_depart")
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(header)
        for c in range(k):
            for r in body:
                if c:
                    r = r.copy(); r[i] = f"{r[i]} #{c}"
                w.writerow(r)
    return out


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "child":
        return child(sys.argv[2], sys.argv[3], sys.argv[4] if len(sys.argv) > 4 else "")
    log(f"namespace={os.environ.get('KUBERNETES_NAMESPACE')} pod={socket.gethostname()} cpu_limit=1 mem_limit=1280Mi")
    os.makedirs(WORK, exist_ok=True)
    base = f"{WORK}/regularite_x1.csv"
    subprocess.run(["aws", "s3", "cp", SRC, base, "--only-show-errors"], check=True)
    results = {"generated_at": datetime.now(timezone.utc).isoformat(), "namespace": os.environ.get("KUBERNETES_NAMESPACE"),
               "reps": REPS, "engines": [], "formats": [], "spark_partitions": []}

    log("A. engines (median of %d runs)" % REPS)
    for k in SCALES:
        path = scaled_csv(base, k)
        size = os.path.getsize(path) / 1e6
        log(f"scale x{k}: {size:.1f} MB")
        for engine in ["pandas", "duckdb", "spark"]:
            results["engines"].append({"scale": k, "size_mb": round(size, 1), "engine": engine, **measure(engine, path)})

    log("B. storage format (scale x10, DuckDB)")
    import duckdb
    csv10 = scaled_csv(base, 10)
    pq10 = f"{WORK}/regularite_x10.parquet"
    duckdb.execute(f"COPY (SELECT * FROM read_csv('{csv10}', delim=';', header=true, quote='\"', escape='\"', "
                   f"strict_mode=false)) TO '{pq10}' (FORMAT parquet, COMPRESSION zstd)")
    for fmt, p in [("csv", csv10), ("parquet_zstd", pq10)]:
        results["formats"].append({"format": fmt, "size_mb": round(os.path.getsize(p) / 1e6, 2),
                                   **measure("duckdb", p)})

    log("C. Spark shuffle partitions (scale x1)")
    for parts in ["200", "4"]:
        results["spark_partitions"].append({"shuffle_partitions": int(parts), **measure("spark", base, parts)})

    with open(f"{WORK}/results.json", "w") as f:
        json.dump(results, f, indent=1)
    subprocess.run(["aws", "s3", "cp", f"{WORK}/results.json",
                    f"s3://{BUCKET}/sncf-tgv/benchmarks/results.json", "--only-show-errors"], check=True)
    log(f"results written to s3://{BUCKET}/sncf-tgv/benchmarks/results.json")


if __name__ == "__main__":
    main()
