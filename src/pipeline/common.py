"""Shared helpers for the Spark jobs: SparkSession with S3A + Iceberg, paths, logging."""
import os
import socket
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
BUCKET = os.environ.get("BUCKET") or os.environ["KUBERNETES_NAMESPACE"]
ROOT = f"s3a://{BUCKET}/sncf-tgv"
INGEST_DATE = os.environ.get("INGEST_DATE", "")
BRONZE = f"{ROOT}/bronze/ingest_date={INGEST_DATE}"
CATALOG = "lake"  # Iceberg catalog of type "hadoop": a directory in the bucket, no server needed


def log(step: str, msg: str) -> None:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{now}] [{step}] {msg}", flush=True)


def endpoint() -> str:
    url = os.environ.get("AWS_ENDPOINT_URL") or f"https://{os.environ['AWS_S3_ENDPOINT']}"
    return url if url.startswith("http") else f"https://{url}"


def spark_session(app: str) -> SparkSession:
    if not INGEST_DATE:
        raise SystemExit("INGEST_DATE must be set (bronze partition to read)")
    log(app, f"namespace={os.environ.get('KUBERNETES_NAMESPACE')} pod={socket.gethostname()} bronze={BRONZE}")
    t0 = time.time()
    spark = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "640m"))
        # 3 MB of input: 200 shuffle partitions are pointless; measured gain of 4 vs 200 is small (bench, part C)
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.session.timeZone", "UTC")
        # S3 (SeaweedFS) with Onyxia temporary STS credentials
        .config("spark.hadoop.fs.s3a.endpoint", endpoint())
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Iceberg tables in s3://<bucket>/sncf-tgv/warehouse
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", f"{ROOT}/warehouse")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    log(app, f"SparkSession ready in {time.time() - t0:.1f}s (Spark {spark.version}, master {spark.sparkContext.master})")
    return spark
