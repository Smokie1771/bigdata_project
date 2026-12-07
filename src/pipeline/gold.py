"""Silver -> Gold (Spark SQL).

Research question: which TGV routes have the highest share of trains arriving more than 15 minutes late
over 2018-2025, has punctuality worsened between 2018-2019 and 2024-2025, and which cause dominates?

Rates are weighted by the number of trains (SUM(late) / SUM(running)), never averages of monthly percentages.
A route is (departure, arrival): the National and International rows of a split month are summed.
Outputs (Iceberg, namespace lake.gold) and CSV/Parquet exports in s3://<bucket>/sncf-tgv/gold/exports/:
  - route_year     one row per (route, year)
  - route_ranking  one row per route: the final dataset answering the question
  - network_year   one row per (year, service), with the weighted and the naive rate side by side
  - findings       key figures quoted in the report
"""
import time

from common import CATALOG, ROOT, log, spark_session

STEP = "gold"
CAUSES = ["externe", "infra", "gestion_trafic", "materiel_roulant", "gestion_gare", "prise_en_charge_voyageurs"]


def main() -> None:
    t0 = time.time()
    spark = spark_session("gold")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.gold")
    s = f"{CATALOG}.silver"

    cause_sums = ",\n".join(
        f"SUM(cause_{k} * nb_train_retard_arrivee) / NULLIF(SUM(CASE WHEN cause_{k} IS NOT NULL "
        f"THEN nb_train_retard_arrivee END), 0) AS cause_{k}" for k in CAUSES)

    route_year = spark.sql(f"""
        SELECT route, MAX_BY(service, nb_train_circule) AS service, gare_depart, gare_arrivee, year,
               year = 2026 AS partial_year,
               COUNT(DISTINCT month)                      AS n_mois,
               SUM(nb_train_prevu)                        AS trains_prevus,
               SUM(nb_annulation)                         AS trains_annules,
               SUM(nb_train_circule)                      AS trains_circules,
               SUM(nb_train_retard_sup_15)                AS trains_retard_15,
               SUM(nb_train_retard_sup_15) / SUM(nb_train_circule) AS taux_retard_15,
               SUM(nb_annulation) / SUM(nb_train_prevu)   AS taux_annulation,
               SUM(retard_moyen_tous_trains_arrivee * nb_train_circule) / SUM(nb_train_circule)
                                                          AS retard_moyen_arrivee_min,
               SUM(duree_moyenne_min * nb_train_circule) / SUM(nb_train_circule) AS duree_moyenne_min,
               {cause_sums}
        FROM {s}.regularite
        WHERE is_valid
        GROUP BY route, gare_depart, gare_arrivee, year
    """)
    route_year.writeTo(f"{CATALOG}.gold.route_year").createOrReplace()
    log(STEP, f"lake.gold.route_year: {spark.table(f'{CATALOG}.gold.route_year').count()} rows")

    # Final dataset: one row per route over the complete years 2018-2025
    cause_case = " ".join(f"WHEN greatest_cause = cause_{k} THEN '{k}'" for k in CAUSES)
    spark.sql(f"""
        WITH valid AS (
            SELECT * FROM {s}.regularite WHERE is_valid AND year BETWEEN 2018 AND 2025
        ), agg AS (
            SELECT route, MAX_BY(service, nb_train_circule) AS service, gare_depart, gare_arrivee,
                   COUNT(DISTINCT month) AS n_mois,
                   SUM(nb_train_circule) AS trains_circules,
                   SUM(nb_train_retard_sup_15) AS trains_retard_15,
                   SUM(nb_train_retard_sup_15) / SUM(nb_train_circule) AS taux_retard_15,
                   SUM(CASE WHEN year IN (2018, 2019) THEN nb_train_retard_sup_15 END)
                     / SUM(CASE WHEN year IN (2018, 2019) THEN nb_train_circule END) AS taux_2018_2019,
                   SUM(CASE WHEN year IN (2024, 2025) THEN nb_train_retard_sup_15 END)
                     / SUM(CASE WHEN year IN (2024, 2025) THEN nb_train_circule END) AS taux_2024_2025,
                   SUM(nb_annulation) / SUM(nb_train_prevu) AS taux_annulation,
                   SUM(duree_moyenne_min * nb_train_circule) / SUM(nb_train_circule) AS duree_moyenne_min,
                   {cause_sums}
            FROM valid
            GROUP BY route, gare_depart, gare_arrivee
        ), geo AS (
            SELECT a.*,
                   2 * 6371 * ASIN(SQRT(POWER(SIN(RADIANS(d2.lat - d1.lat) / 2), 2)
                       + COS(RADIANS(d1.lat)) * COS(RADIANS(d2.lat))
                         * POWER(SIN(RADIANS(d2.lon - d1.lon) / 2), 2))) AS distance_km,
                   GREATEST({", ".join(f"COALESCE(cause_{k}, -1)" for k in CAUSES)}) AS greatest_cause
            FROM agg a
            LEFT JOIN {s}.stations d1 ON d1.station = a.gare_depart
            LEFT JOIN {s}.stations d2 ON d2.station = a.gare_arrivee
        )
        SELECT route, service, gare_depart, gare_arrivee,
               ROUND(distance_km, 1) AS distance_km, ROUND(duree_moyenne_min, 1) AS duree_moyenne_min,
               n_mois, trains_circules, trains_retard_15,
               taux_retard_15, taux_2018_2019, taux_2024_2025,
               (taux_2024_2025 - taux_2018_2019) * 100 AS evolution_pts,
               taux_annulation,
               CASE WHEN greatest_cause < 0 THEN NULL {cause_case} END AS cause_principale,
               NULLIF(greatest_cause, -1) AS part_cause_principale,
               n_mois >= 48 AND taux_2018_2019 IS NOT NULL AND taux_2024_2025 IS NOT NULL AS eligible,
               {", ".join(f"cause_{k}" for k in CAUSES)}
        FROM geo
    """).createOrReplaceTempView("ranking_base")
    ranking = spark.sql("""
        SELECT *, CASE WHEN eligible THEN RANK() OVER (PARTITION BY eligible ORDER BY taux_retard_15 DESC) END AS rang
        FROM ranking_base
    """)
    ranking.writeTo(f"{CATALOG}.gold.route_ranking").createOrReplace()

    network = spark.sql(f"""
        SELECT year, service,
               SUM(nb_train_circule) AS trains_circules,
               SUM(nb_train_retard_sup_15) AS trains_retard_15,
               SUM(nb_train_retard_sup_15) / SUM(nb_train_circule) AS taux_retard_15_pondere,
               AVG(nb_train_retard_sup_15 / nb_train_circule) AS taux_retard_15_moyenne_naive,
               SUM(nb_annulation) / SUM(nb_train_prevu) AS taux_annulation
        FROM {s}.regularite WHERE is_valid
        GROUP BY year, service
    """)
    network.writeTo(f"{CATALOG}.gold.network_year").createOrReplace()

    # Key findings quoted in the report
    g = f"{CATALOG}.gold"
    findings = spark.sql(f"""
        SELECT 'taux_retard_15_reseau_2018_2019' AS indicateur,
               SUM(CASE WHEN year IN (2018,2019) THEN trains_retard_15 END)
                 / SUM(CASE WHEN year IN (2018,2019) THEN trains_circules END) AS valeur FROM {g}.network_year
        UNION ALL
        SELECT 'taux_retard_15_reseau_2024_2025',
               SUM(CASE WHEN year IN (2024,2025) THEN trains_retard_15 END)
                 / SUM(CASE WHEN year IN (2024,2025) THEN trains_circules END) FROM {g}.network_year
        UNION ALL SELECT 'routes_eligibles', COUNT(*) FROM {g}.route_ranking WHERE eligible
        UNION ALL SELECT 'routes_degradees_plus_2pts', COUNT(*) FROM {g}.route_ranking WHERE eligible AND evolution_pts > 2
        UNION ALL SELECT 'routes_ameliorees_plus_2pts', COUNT(*) FROM {g}.route_ranking WHERE eligible AND evolution_pts < -2
        UNION ALL SELECT 'corr_taux_distance_km', CORR(taux_retard_15, distance_km) FROM {g}.route_ranking WHERE eligible
        UNION ALL SELECT 'corr_taux_duree_min', CORR(taux_retard_15, duree_moyenne_min) FROM {g}.route_ranking WHERE eligible
        UNION ALL SELECT 'routes_avec_distance', COUNT(*) FROM {g}.route_ranking WHERE eligible AND distance_km IS NOT NULL
    """)
    findings.writeTo(f"{g}.findings").createOrReplace()

    # Exports for consumers that do not speak Iceberg (and for the independent DuckDB verification)
    for t in ["route_ranking", "route_year", "network_year", "findings"]:
        tbl = spark.table(f"{g}.{t}").coalesce(1)
        tbl.write.mode("overwrite").option("header", True).csv(f"{ROOT}/gold/exports/{t}_csv")
        tbl.write.mode("overwrite").parquet(f"{ROOT}/gold/exports/{t}_parquet")

    log(STEP, "top 10 routes, share of trains > 15 min late (2018-2025, weighted by trains):")
    spark.sql(f"""
        SELECT rang, route, ROUND(distance_km) AS km, trains_circules,
               ROUND(taux_retard_15 * 100, 2) AS pct_15, ROUND(taux_2018_2019 * 100, 2) AS pct_1819,
               ROUND(taux_2024_2025 * 100, 2) AS pct_2425, ROUND(evolution_pts, 2) AS evol_pts,
               cause_principale, ROUND(part_cause_principale, 1) AS pct_cause
        FROM {g}.route_ranking WHERE eligible ORDER BY rang LIMIT 10
    """).show(truncate=False)
    log(STEP, "network, weighted vs naive rate:")
    spark.sql(f"""SELECT year, service, trains_circules, ROUND(taux_retard_15_pondere*100,2) AS pondere,
                  ROUND(taux_retard_15_moyenne_naive*100,2) AS naive FROM {g}.network_year ORDER BY service, year""").show(30)
    spark.table(f"{g}.findings").show(truncate=False)
    log(STEP, f"done in {time.time() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
