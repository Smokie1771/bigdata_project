"""Independent verification of the gold results.

1. Re-implementation: DuckDB recomputes the route ranking and the network rates directly from the RAW bronze CSV
   in S3, with its own SQL (no code shared with the Spark jobs), then compares with the Spark gold exports.
2. External check: the SNCF open data portal (Opendatasoft API) computes the same sums server side, on its own copy
   of the data; they must equal the sums of our bronze file (ingestion fidelity + arithmetic).
Writes s3://<bucket>/sncf-tgv/verification/report.json and exits with 1 if a check fails.
"""
import json
import os
import socket
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import duckdb

BUCKET = os.environ.get("BUCKET") or os.environ["KUBERNETES_NAMESPACE"]
ROOT = f"s3://{BUCKET}/sncf-tgv"
BRONZE = f"{ROOT}/bronze/ingest_date={os.environ['INGEST_DATE']}/regularite_mensuelle_tgv.csv"
ODS = "https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/regularite-mensuelle-tgv-aqst/records"
TOL = 1e-9
checks = []


def log(msg):
    print(f"[{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}] [verify] {msg}", flush=True)


def check(name, ok, detail):
    checks.append({"check": name, "status": "PASS" if ok else "FAIL", "detail": detail})
    log(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")


log(f"namespace={os.environ.get('KUBERNETES_NAMESPACE')} pod={socket.gethostname()} duckdb={duckdb.__version__}")
con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
endpoint = (os.environ.get("AWS_ENDPOINT_URL") or os.environ["AWS_S3_ENDPOINT"]).replace("https://", "")
con.execute(f"""CREATE SECRET s3 (TYPE s3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
    SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}', SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}',
    ENDPOINT '{endpoint}', URL_STYLE 'path', REGION '{os.environ.get("AWS_DEFAULT_REGION", "us-east-1")}')""")

# ---------------------------------------------------------------- 1. independent recomputation from raw
con.execute(f"""
CREATE TABLE raw AS SELECT * FROM read_csv('{BRONZE}', delim=';', header=true, quote='"', escape='"',
                                           strict_mode=false, sample_size=-1)""")
n_raw = con.execute("SELECT COUNT(*) FROM raw").fetchone()[0]
log(f"bronze rows read by DuckDB: {n_raw}")
con.execute(r"""
CREATE MACRO norm(s) AS trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(
    upper(strip_accents(s)), '[-''’()]', ' ', 'g'), '\bSAINTE\b', 'STE', 'g'), '\bSAINT\b', 'ST', 'g'), '\s+', ' ', 'g'));
CREATE TABLE clean AS
SELECT norm(gare_depart) AS dep, norm(gare_arrivee) AS arr, service,
       CAST(substr(CAST(date AS VARCHAR), 1, 4) AS INT) AS yr, CAST(date AS VARCHAR) AS ym,
       nb_train_prevu - nb_annulation AS circ, nb_train_retard_sup_15 AS r15, nb_annulation, nb_train_prevu
FROM raw
WHERE nb_train_prevu > 0 AND nb_annulation <= nb_train_prevu
  AND nb_train_retard_arrivee <= nb_train_prevu - nb_annulation
  AND nb_train_depart_retard <= nb_train_prevu - nb_annulation;
CREATE TABLE ddb_rank AS
SELECT dep, arr, COUNT(DISTINCT ym) AS n_mois, SUM(circ) AS circ, SUM(r15) / SUM(circ) AS taux,
       SUM(r15) FILTER (yr IN (2018, 2019)) / SUM(circ) FILTER (yr IN (2018, 2019)) AS t1819,
       SUM(r15) FILTER (yr IN (2024, 2025)) / SUM(circ) FILTER (yr IN (2024, 2025)) AS t2425
FROM clean WHERE yr BETWEEN 2018 AND 2025 GROUP BY dep, arr;
""")
n_excl = n_raw - con.execute("SELECT COUNT(*) FROM clean").fetchone()[0]

con.execute(f"CREATE TABLE spark_rank AS SELECT * FROM read_csv('{ROOT}/gold/exports/route_ranking_csv/*.csv', header=true)")
con.execute(f"CREATE TABLE spark_net AS SELECT * FROM read_csv('{ROOT}/gold/exports/network_year_csv/*.csv', header=true)")

n_spark, n_ddb = (con.execute("SELECT COUNT(*) FROM spark_rank").fetchone()[0],
                  con.execute("SELECT COUNT(*) FROM ddb_rank").fetchone()[0])
check("same_number_of_routes", n_spark == n_ddb, f"spark={n_spark} duckdb={n_ddb}")
check("rows_excluded_by_blocking_rules", True, f"duckdb excludes {n_excl} raw rows")

diff = con.execute("""
SELECT COUNT(*) AS joined,
       MAX(ABS(s.taux_retard_15 - d.taux)) AS max_diff_taux,
       MAX(ABS(s.taux_2018_2019 - d.t1819)) AS max_diff_1819,
       MAX(ABS(s.taux_2024_2025 - d.t2425)) AS max_diff_2425,
       SUM(CASE WHEN s.trains_circules <> d.circ OR s.n_mois <> d.n_mois THEN 1 ELSE 0 END) AS count_mismatch
FROM spark_rank s JOIN ddb_rank d ON s.gare_depart = d.dep AND s.gare_arrivee = d.arr""").fetchone()
check("all_routes_join", diff[0] == n_ddb, f"{diff[0]} routes matched on (departure, arrival)")
check("route_rate_2018_2025_equal", diff[1] < TOL, f"max |spark - duckdb| = {diff[1]:.2e}")
check("route_rate_2018_2019_equal", (diff[2] or 0) < TOL, f"max abs diff = {diff[2]:.2e}")
check("route_rate_2024_2025_equal", (diff[3] or 0) < TOL, f"max abs diff = {diff[3]:.2e}")
check("train_counts_equal", diff[4] == 0, f"{diff[4]} routes with different trains/months")

top_spark = [r[0] for r in con.execute(
    "SELECT route FROM spark_rank WHERE eligible ORDER BY rang, route LIMIT 10").fetchall()]
top_ddb = [r[0] for r in con.execute("""
    SELECT dep || ' -> ' || arr FROM ddb_rank
    WHERE n_mois >= 48 AND t1819 IS NOT NULL AND t2425 IS NOT NULL ORDER BY taux DESC, 1 LIMIT 10""").fetchall()]
check("top10_ranking_identical", top_spark == top_ddb, f"top 3 = {top_spark[:3]}")

net = con.execute("""
WITH d AS (SELECT yr, service, SUM(r15) / SUM(circ) AS t FROM clean GROUP BY ALL)
SELECT COUNT(*), MAX(ABS(d.t - s.taux_retard_15_pondere)) FROM d JOIN spark_net s ON s.year = d.yr AND s.service = d.service
""").fetchone()
check("network_year_rates_equal", net[1] < TOL, f"{net[0]} (year, service) cells, max abs diff = {net[1]:.2e}")

# ---------------------------------------------------------------- 2. external check against the SNCF API
def ods_sum(where):
    q = urllib.parse.urlencode({
        "select": "sum(nb_train_prevu) as prevu, sum(nb_annulation) as annul, sum(nb_train_retard_sup_15) as r15, count(*) as n",
        "where": where})
    with urllib.request.urlopen(f"{ODS}?{q}", timeout=60) as r:
        return json.load(r)["results"][0]


top = con.execute("""SELECT s.route, r.gare_depart, r.gare_arrivee FROM spark_rank s
    JOIN (SELECT DISTINCT gare_depart, gare_arrivee, norm(gare_depart) dep, norm(gare_arrivee) arr FROM raw) r
    ON r.dep = s.gare_depart AND r.arr = s.gare_arrivee WHERE s.rang = 1""").fetchone()
slices = [("network_2024", 'year(date) = 2024', "substr(CAST(date AS VARCHAR),1,4) = '2024'"),
          (f"route_1_{top[0]}", f'gare_depart = "{top[1]}" AND gare_arrivee = "{top[2]}"',
           f"gare_depart = '{top[1]}' AND gare_arrivee = '{top[2]}'")]
for name, ods_where, sql_where in slices:
    api = ods_sum(ods_where)
    loc = con.execute(f"""SELECT SUM(nb_train_prevu), SUM(nb_annulation), SUM(nb_train_retard_sup_15), COUNT(*)
                          FROM raw WHERE {sql_where}""").fetchone()
    ok = tuple(int(api[k]) for k in ("prevu", "annul", "r15", "n")) == tuple(int(x) for x in loc)
    check(f"sncf_api_{name}", ok, f"api={api} bronze={loc}")

# ---------------------------------------------------------------- report
con.execute("CREATE TABLE report (generated_at VARCHAR, namespace VARCHAR, bronze VARCHAR, "
            "check_name VARCHAR, status VARCHAR, detail VARCHAR)")
now = datetime.now(timezone.utc).isoformat()
con.executemany("INSERT INTO report VALUES (?, ?, ?, ?, ?, ?)",
                [[now, os.environ.get("KUBERNETES_NAMESPACE"), BRONZE, c["check"], c["status"], c["detail"]]
                 for c in checks])
con.execute(f"COPY report TO '{ROOT}/verification/report.json' (FORMAT json, ARRAY true)")
failed = [c for c in checks if c["status"] == "FAIL"]
log(f"{len(checks) - len(failed)}/{len(checks)} checks passed -> {ROOT}/verification/report.json")
sys.exit(1 if failed else 0)
