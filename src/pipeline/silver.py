"""Bronze -> Silver (PySpark).

Reads the raw CSV files of one ingest_date, types and cleans them, applies the data quality rules and
writes Iceberg tables in the `lake.silver` namespace:
  - lake.silver.regularite      one row per (month, departure station, arrival station), typed, with quality flags
  - lake.silver.gares           SNCF passenger stations with parsed coordinates
  - lake.silver.stations        stations of the punctuality file matched to coordinates (exact / alias / unmatched)
  - lake.silver.quality_issues  one row per quality rule: number of affected rows, action, example
Rows are flagged, never silently dropped: the gold layer decides what to exclude (is_valid).
"""
import time

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import BRONZE, CATALOG, log, spark_session

STEP = "silver"
INT_COLS = ["duree_moyenne", "nb_train_prevu", "nb_annulation", "nb_train_depart_retard",
            "nb_train_retard_arrivee", "nb_train_retard_sup_15", "nb_train_retard_sup_30",
            "nb_train_retard_sup_60"]
DBL_COLS = ["retard_moyen_depart", "retard_moyen_tous_trains_depart", "retard_moyen_arrivee",
            "retard_moyen_tous_trains_arrivee", "retard_moyen_trains_retard_sup15"]
CAUSES = ["externe", "infra", "gestion_trafic", "materiel_roulant", "gestion_gare", "prise_en_charge_voyageurs"]

ACCENTS_FROM = "ÀÂÄÁÇÉÈÊËÍÎÏÓÔÖÚÙÛÜŸàâäáçéèêëíîïóôöúùûüÿ"
ACCENTS_TO = "AAAACEEEEIIIOOOUUUUYaaaaceeeeiiiooouuuuy"


def normalize_station(col):
    """Canonical station key: upper case, no accent, no punctuation, SAINT -> ST, single spaces."""
    c = F.upper(F.translate(col, ACCENTS_FROM, ACCENTS_TO))
    c = F.regexp_replace(c, r"[-'’()]", " ")
    c = F.regexp_replace(c, r"\bSAINTE\b", "STE")
    c = F.regexp_replace(c, r"\bSAINT\b", "ST")
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def read_csv(spark, name: str) -> DataFrame:
    df = (spark.read.option("header", True).option("sep", ";").option("multiLine", True)
          .option("quote", '"').option("escape", '"').option("encoding", "UTF-8")
          .option("inferSchema", False).csv(f"{BRONZE}/{name}"))
    # The SNCF exports start with a UTF-8 BOM: the first column is read as "﻿date".
    renamed = [c.replace("﻿", "").strip() for c in df.columns]
    bom = [c for c in df.columns if "﻿" in c]
    if bom:
        log(STEP, f"{name}: UTF-8 BOM removed from header column {bom[0]!r}")
    return df.toDF(*renamed)


def main() -> None:
    t0 = time.time()
    spark = spark_session("silver")
    issues = []  # (rule, severity, rows, action, example)

    # ------------------------------------------------------------------ punctuality file
    raw = read_csv(spark, "regularite_mensuelle_tgv.csv").cache()
    n_raw = raw.count()
    n_lines = spark.read.text(f"{BRONZE}/regularite_mensuelle_tgv.csv").count() - 1
    log(STEP, f"regularite: {n_raw} records, {n_lines} physical lines (multi-line comments)")
    if n_lines != n_raw:
        with_nl = raw.filter(F.col("commentaires_retard_arrivee").contains("\n")).count()
        issues.append(("multiline_comments", "parsing", with_nl,
                       "multiLine=True CSV parsing (a line-based reader would see "
                       f"{n_lines} rows instead of {n_raw})", "commentaires_retard_arrivee"))

    # Typing with try_cast: a value that cannot be parsed becomes NULL and is counted, it never fails the job
    num = {c: "INT" for c in INT_COLS} | {c: "DOUBLE" for c in DBL_COLS + [f"prct_cause_{k}" for k in CAUSES]}
    df = raw.withColumn("month", F.expr("try_to_date(concat(date, '-01'), 'yyyy-MM-dd')"))
    failed = F.col("month").isNull()
    for c, t in num.items():
        df = df.withColumn(f"_{c}", F.expr(f"try_cast({c} AS {t})"))
        failed = failed | (F.col(c).isNotNull() & F.col(f"_{c}").isNull())
    n_bad = df.filter(failed).count()
    issues.append(("type_cast_failure", "blocking", n_bad, "value set to NULL", "-"))
    log(STEP, f"rows with an unparsable date or number: {n_bad}")
    for c in num:
        df = df.drop(c).withColumnRenamed(f"_{c}", c)

    # Station names: keep the raw value, add a normalized key (ST/SAINT, accents, spaces)
    df = (df.withColumn("gare_depart_raw", F.col("gare_depart"))
            .withColumn("gare_arrivee_raw", F.col("gare_arrivee"))
            .withColumn("gare_depart", normalize_station(F.col("gare_depart")))
            .withColumn("gare_arrivee", normalize_station(F.col("gare_arrivee"))))
    renamed_st = df.filter((F.col("gare_depart") != F.col("gare_depart_raw")) |
                           (F.col("gare_arrivee") != F.col("gare_arrivee_raw"))).count()
    issues.append(("station_name_variants", "warning", renamed_st,
                   "normalized key (SAINT->ST, accents, punctuation)", "SAINT ETIENNE ... vs ST MALO"))

    # Since 2025-07 some routes are published as two rows, one per service (National / International),
    # each one with its own trains. They are NOT duplicates: deduplicating on (month, route) would drop
    # real traffic. The business key includes the service; the gold layer sums both rows per route.
    od = Window.partitionBy("month", "gare_depart", "gare_arrivee")
    split = df.withColumn("_n", F.count(F.lit(1)).over(od)).filter("_n > 1")
    n_split = split.count()
    ex = split.select(F.concat_ws(" ", "date", "gare_depart_raw", F.lit("->"), "gare_arrivee_raw")).limit(1).collect()
    issues.append(("route_split_by_service", "warning", n_split,
                   "kept: rows summed per route in gold (not duplicates)", ex[0][0] if ex else "-"))
    w = Window.partitionBy("month", "service", "gare_depart", "gare_arrivee").orderBy(F.col("nb_train_prevu").desc())
    df = df.withColumn("_rn", F.row_number().over(w))
    n_dup = df.filter(F.col("_rn") > 1).count()
    issues.append(("duplicate_business_key", "blocking", n_dup, "deduplicated on (month, service, route)", "-"))
    df = df.filter(F.col("_rn") == 1).drop("_rn")

    circ = F.col("nb_train_prevu") - F.col("nb_annulation")
    cause_sum = sum(F.coalesce(F.col(f"prct_cause_{k}"), F.lit(0.0)) for k in CAUSES)
    df = df.withColumn("nb_train_circule", circ).withColumn("_cause_sum", cause_sum)

    rules = [
        # name, severity, condition, action
        ("no_scheduled_train", "blocking", F.col("nb_train_prevu") <= 0, "excluded from rates"),
        ("cancellations_gt_scheduled", "blocking", F.col("nb_annulation") > F.col("nb_train_prevu"), "excluded from rates"),
        ("late_gt_running_trains", "blocking",
         (F.col("nb_train_retard_arrivee") > circ) | (F.col("nb_train_depart_retard") > circ), "excluded from rates"),
        ("late15_gt_late_arrival", "warning", F.col("nb_train_retard_sup_15") > F.col("nb_train_retard_arrivee"),
         "kept (indicator >15 min is self-consistent), flagged"),
        ("non_monotonic_delay_buckets", "warning",
         (F.col("nb_train_retard_sup_15") < F.col("nb_train_retard_sup_30")) |
         (F.col("nb_train_retard_sup_30") < F.col("nb_train_retard_sup_60")),
         "kept, >30/>60 buckets not used in gold"),
        ("negative_average_delay", "warning",
         (F.col("retard_moyen_arrivee") < 0) | (F.col("retard_moyen_depart") < 0) |
         (F.col("retard_moyen_tous_trains_arrivee") < 0) | (F.col("retard_moyen_tous_trains_depart") < 0),
         "kept (early arrivals), flagged"),
        ("causes_all_zero", "warning", F.col("_cause_sum") == 0, "causes set to NULL"),
        ("causes_sum_not_100", "warning", (F.col("_cause_sum") > 0) & (F.abs(F.col("_cause_sum") - 100) > 1),
         "causes renormalized to 100 %"),
        ("copied_column_sup15", "warning",
         F.col("retard_moyen_trains_retard_sup15") == F.col("retard_moyen_tous_trains_arrivee"),
         "retard_moyen_trains_retard_sup15 set to NULL"),
    ]
    flags = F.array_compact(F.array(*[F.when(cond, F.lit(name)) for name, _, cond, _ in rules]))
    blocking = [name for name, sev, _, _ in rules if sev == "blocking"]
    df = df.withColumn("quality_flags", flags).withColumn(
        "is_valid", ~F.arrays_overlap(F.col("quality_flags"), F.array(*[F.lit(b) for b in blocking])))
    df = df.cache()

    for name, sev, cond, action in rules:
        hit = df.filter(cond)
        n = hit.count()
        ex = hit.select(F.concat_ws(" ", F.col("date"), F.col("gare_depart_raw"), F.lit("->"),
                                    F.col("gare_arrivee_raw"))).limit(1).collect()
        issues.append((name, sev, n, action, ex[0][0] if ex else "-"))

    # Apply the corrections that are not exclusions
    for k in CAUSES:
        df = df.withColumn(f"cause_{k}", F.when(F.col("_cause_sum") > 0,
                                                F.col(f"prct_cause_{k}") * 100.0 / F.col("_cause_sum")))
    df = df.withColumn("retard_moyen_trains_retard_sup15",
                       F.when(F.col("retard_moyen_trains_retard_sup15") != F.col("retard_moyen_tous_trains_arrivee"),
                              F.col("retard_moyen_trains_retard_sup15")))

    silver = df.select(
        "month", F.year("month").alias("year"), "service",
        "gare_depart", "gare_arrivee", "gare_depart_raw", "gare_arrivee_raw",
        F.concat_ws(" -> ", "gare_depart", "gare_arrivee").alias("route"),
        F.col("duree_moyenne").alias("duree_moyenne_min"),
        "nb_train_prevu", "nb_annulation", "nb_train_circule",
        "nb_train_depart_retard", "nb_train_retard_arrivee",
        "nb_train_retard_sup_15", "nb_train_retard_sup_30", "nb_train_retard_sup_60",
        "retard_moyen_depart", "retard_moyen_tous_trains_depart",
        "retard_moyen_arrivee", "retard_moyen_tous_trains_arrivee", "retard_moyen_trains_retard_sup15",
        *[f"cause_{k}" for k in CAUSES],
        F.col("commentaires_retard_arrivee").isNotNull().alias("has_comment"),
        "quality_flags", "is_valid",
    )

    # ------------------------------------------------------------------ stations reference
    gares = read_csv(spark, "gares_voyageurs.csv")
    pos = F.split(F.col("position_geographique"), r",\s*")
    gares = gares.select(
        "nom", normalize_station(F.col("nom")).alias("nom_norm"), "segment_drg", "codeinsee", "codes_uic",
        F.expr("try_cast(trim(split(position_geographique, ',')[0]) AS DOUBLE)").alias("lat"),
        F.expr("try_cast(trim(split(position_geographique, ',')[1]) AS DOUBLE)").alias("lon"),
    )
    out_of_range = gares.filter(~F.col("lat").between(41, 52) | ~F.col("lon").between(-5.5, 10)).count()
    issues.append(("station_coords_outside_metropole", "info", out_of_range, "kept (overseas/border)", "-"))
    collisions = gares.groupBy("nom_norm").count().filter("count > 1").count()
    issues.append(("station_key_collision", "warning", collisions, "first station kept per key", "-"))
    gares = gares.dropDuplicates(["nom_norm"])

    aliases = (spark.read.option("header", True).option("sep", ";").csv(f"{BRONZE}/station_aliases.csv")
               .select(normalize_station(F.col("station_regularite")).alias("station"),
                       normalize_station(F.col("station_referentiel")).alias("alias_norm")))
    stations = (silver.select(F.col("gare_depart").alias("station"), "service")
                .union(silver.select(F.col("gare_arrivee").alias("station"), "service"))
                .groupBy("station").agg(F.min("service").alias("first_service")))
    g = gares.select("nom_norm", "nom", "lat", "lon")
    stations = (stations
                .join(g.withColumnRenamed("nom_norm", "station"), "station", "left")
                .join(aliases, "station", "left")
                .join(g.select(F.col("nom_norm").alias("alias_norm"), F.col("nom").alias("nom_a"),
                               F.col("lat").alias("lat_a"), F.col("lon").alias("lon_a")), "alias_norm", "left")
                .select("station",
                        F.coalesce("nom", "nom_a").alias("gare_referentiel"),
                        F.coalesce("lat", "lat_a").alias("lat"), F.coalesce("lon", "lon_a").alias("lon"),
                        F.when(F.col("nom").isNotNull(), "exact_normalized")
                         .when(F.col("nom_a").isNotNull(), "alias_table").otherwise("unmatched").alias("match_method")))
    stations = stations.cache()
    for m, n in stations.groupBy("match_method").count().collect():
        log(STEP, f"stations matched by {m}: {n}")
    unmatched = [r.station for r in stations.filter("match_method = 'unmatched'").orderBy("station").collect()]
    issues.append(("station_without_coordinates", "warning", len(unmatched),
                   "no distance computed (foreign stations / pseudo-station ITALIE)", ", ".join(unmatched)))

    # ------------------------------------------------------------------ write Iceberg tables
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.silver")
    silver.writeTo(f"{CATALOG}.silver.regularite").createOrReplace()
    gares.writeTo(f"{CATALOG}.silver.gares").createOrReplace()
    stations.writeTo(f"{CATALOG}.silver.stations").createOrReplace()
    q = spark.createDataFrame(issues, "rule string, severity string, rows_affected long, action string, example string")
    q.writeTo(f"{CATALOG}.silver.quality_issues").createOrReplace()

    n_valid = spark.table(f"{CATALOG}.silver.regularite").filter("is_valid").count()
    n_silver = spark.table(f"{CATALOG}.silver.regularite").count()
    assert n_silver == n_raw - n_dup, "silver must keep every raw record (minus duplicates)"
    log(STEP, f"lake.silver.regularite: {n_silver} rows ({n_valid} valid, {n_silver - n_valid} excluded by blocking rules)")
    log(STEP, "data quality report:")
    q.orderBy(F.desc("rows_affected")).show(truncate=70)
    spark.sql(f"SELECT snapshot_id, operation, committed_at FROM {CATALOG}.silver.regularite.snapshots").show(truncate=False)
    log(STEP, f"done in {time.time() - t0:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
