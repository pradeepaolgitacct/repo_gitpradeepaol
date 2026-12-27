"""
Flight DW - metadata-driven BRONZE ingestion pipeline
=====================================================

Ingests the three flight-domain source datasets into raw bronze Delta tables:

    <catalog>.bronze.airports_bronze       <- airport-codes-na.txt  (TSV, header row)
    <catalog>.bronze.departuredelays_bronze <- departuredelays.csv   (CSV, header row)
    <catalog>.bronze.airlines_bronze        <- airlines/part-*      (headerless CSV, 31 BTS cols)

    <catalog> is environment-isolated and passed as a parameter:
    DAB dev target -> flight_dev, DAB prod target -> flight_prod.

Design principles
-----------------
* METADATA-DRIVEN: every dataset is described by one dict in DATASETS.
  The same metadata drives the bronze table DDL, the Auto Loader read and
  the post-ingest validation. Adding a 4th entity = adding one dict.
* Bronze keeps everything as raw STRING; casting / cleaning belongs to silver.
* Schema drift: an explicit fixed schema + rescuedDataColumn, so anything
  that does not match the declared schema lands in `_rescue_data` instead of
  failing the pipeline or silently evolving the table.
* Ingestion metadata on every row: `_ingested_at`, `_source_file`,
  `_source_file_mtime` (plus `_rescue_data` for drift evidence).

Prerequisites (run the ddl notebook container cell first)
---------------------------------------------------------
* Catalog `flight_dev` or `flight_prod` (one per environment, created by the
  ddl notebook / job task 1), schema `<catalog>.bronze` and volume
  `<catalog>.bronze.checkpoints`. The samples volumes are read-only, so Auto
  Loader checkpoints must live in our own catalog. preflight() fails fast with
  a clear message if they are missing.

How to run
----------
* As a DAB job Python task (the normal path): the job passes
  `--catalog flight_dev` (dev target) or `--catalog flight_prod` (prod target).
* As a notebook cell:  %run ./bronze.py  (defaults to --catalog flight_dev)
* Optional entity filter: pass airports / departuredelays / airlines after the
  options to ingest a subset.

Idempotency
-----------
CREATE TABLE IF NOT EXISTS everywhere + Auto Loader checkpoints: re-running
the file only picks up files not yet ingested. The first run backfills all
existing files, then completes (trigger availableNow).
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime, timezone
# --------------------------------------------------------------------------- #
# Configuration: the metadata that drives everything below
# --------------------------------------------------------------------------- #

# Environment isolation: one catalog per DAB target (dev -> flight_dev,
# prod -> flight_prod). Passed in via --catalog so the same code deploys to
# both targets with fully isolated containers.
DEFAULT_CATALOG = "flight_dev"
SCHEMA = "bronze"

RESCUE_COL = "_rescue_data"

# Ingestion metadata appended to every bronze table, in table column order:
# (column name, column type, expression evaluated against the source DataFrame)
INGEST_META_COLS = (
    ("_ingested_at", "TIMESTAMP", F.current_timestamp()),
    ("_source_file", "STRING", F.col("_metadata.file_path")),
    ("_source_file_mtime", "TIMESTAMP", F.col("_metadata.file_modification_time")),
)

DATASETS = [
    {
        "entity": "airports",
        "source_path": "/Volumes/samples/databricks/datasets/flights/airport-codes-na.txt",
        "table_name": "airports_bronze",  # resolved to {catalog}.bronze.<table_name> at runtime
        "comment": "Raw bronze copy of airport-codes-na.txt (TSV with header)",
        "format": "csv",
        # header row present; tab-separated
        "reader_options": {"header": "true", "delimiter": "\t"},
        "reconcile_source": True,
        "columns": [
            ("City", "STRING"),
            ("State", "STRING"),
            ("Country", "STRING"),
            ("IATA", "STRING"),
        ],
    },
    {
        "entity": "departuredelays",
        "source_path": "/Volumes/samples/databricks/datasets/flights/departuredelays.csv",
        "table_name": "departuredelays_bronze",  # resolved to {catalog}.bronze.<table_name> at runtime
        "comment": "Raw bronze copy of departuredelays.csv (CSV with header)",
        "format": "csv",
        # header row present: date,delay,distance,origin,destination
        "reader_options": {"header": "true"},
        "reconcile_source": True,
        "columns": [
            ("date", "STRING"),  # MMDDHHMM, no year
            ("delay", "STRING"),
            ("distance", "STRING"),
            ("origin", "STRING"),
            ("destination", "STRING"),
        ],
    },
    {
        "entity": "airlines",
        # glob keeps README.md and _SUCCESS out of ingestion (Auto Loader would
        # otherwise try to parse README.md as a CSV row and rescue it)
        "source_path": "/Volumes/samples/databricks/datasets/airlines/part-*",
        "table_name": "airlines_bronze",  # resolved to {catalog}.bronze.<table_name> at runtime
        "comment": "Raw bronze copy of airlines/ BTS part files (headerless CSV, 31 BTS columns)",
        "format": "csv",
        # headerless: the 31 BTS column names live HERE, not in the files
        "reader_options": {},
        "columns": [
            ("Year", "STRING"), ("Month", "STRING"), ("DayofMonth", "STRING"),
            ("DayOfWeek", "STRING"), ("DepTime", "STRING"), ("CRSDepTime", "STRING"),
            ("ArrTime", "STRING"), ("CRSArrTime", "STRING"), ("UniqueCarrier", "STRING"),
            ("FlightNum", "STRING"), ("TailNum", "STRING"), ("ActualElapsedTime", "STRING"),
            ("CRSElapsedTime", "STRING"), ("AirTime", "STRING"), ("ArrDelay", "STRING"),
            ("DepDelay", "STRING"), ("Origin", "STRING"), ("Dest", "STRING"),
            ("Distance", "STRING"), ("TaxiIn", "STRING"), ("TaxiOut", "STRING"),
            ("Cancelled", "STRING"), ("CancellationCode", "STRING"), ("Diverted", "STRING"),
            ("CarrierDelay", "STRING"), ("WeatherDelay", "STRING"), ("NASDelay", "STRING"),
            ("SecurityDelay", "STRING"), ("LateAircraftDelay", "STRING"),
            ("IsArrDelayed", "STRING"), ("IsDepDelayed", "STRING"),
        ],
    },
]


# --------------------------------------------------------------------------- #
# Pipeline steps
# --------------------------------------------------------------------------- #

def get_spark() -> SparkSession:
    """Works as a notebook cell, a job task or a plain script."""
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def preflight(spark: SparkSession, catalog: str) -> None:
    """Fail fast if the containers from the ddl notebook are missing."""
    checks = (
        (f"DESCRIBE SCHEMA {catalog}.{SCHEMA}", f"schema {catalog}.{SCHEMA}"),
        (f"DESCRIBE VOLUME {catalog}.{SCHEMA}.checkpoints", "checkpoints volume"),
        (f"DESCRIBE VOLUME {catalog}.{SCHEMA}.schemas", "schemas volume")
    )
    for sql, what in checks:
        try:
            spark.sql(sql)
        except Exception:
            raise RuntimeError(
                f"Preflight failed: {what} not found. "
                f"Run the ddl notebook (container DDL cell) first - it is idempotent."
            ) from None


def ensure_bronze_table(spark: SparkSession, ds: dict, catalog: str) -> None:
    """Create the bronze Delta table from the same metadata (idempotent)."""
    business = ", ".join(f"`{name}` {dtype}" for name, dtype in ds["columns"])
    meta = ", ".join(f"`{name}` {dtype}" for name, dtype, _ in INGEST_META_COLS)
    target = f"{catalog}.{SCHEMA}.{ds['table_name']}"
    ddl = (
        f"CREATE TABLE IF NOT EXISTS {target} ("
        f"{business}, `{RESCUE_COL}` STRING, {meta}) "
        f"COMMENT '{ds['comment']}'"
    )
    spark.sql(ddl)


def ingest(spark: SparkSession, ds: dict, catalog: str) -> None:
    """Auto Loader (cloud_files) one-shot ingestion: backfill existing files,
    then stop. Checkpointed, so re-runs only pick up NEW files."""
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", ds["format"])
        # frozen schema: drift is captured in _rescue_data, never evolves the table
        .option("cloudFiles.schemaEvolutionMode", "none")
        .option("cloudFiles.rescuedDataColumn", RESCUE_COL)
        # schema log in our own volume (samples volumes are read-only)
        .option("cloudFiles.schemaLocation", f"/Volumes/{catalog}/{SCHEMA}/schemas/autoloader/{ds['entity']}")
    )
    if ds["reader_options"]:
        reader = reader.options(**ds["reader_options"])

    # explicit fixed schema via .schema() -> no inference, stable raw-STRING bronze
    df = reader.schema(_schema_ddl(ds)).load(ds["source_path"])

    # select order matches the table column order exactly
    out = df.select(
        *[F.col(name) for name, _ in ds["columns"]],
        F.col(RESCUE_COL),
        *[expr.alias(name) for name, _, expr in INGEST_META_COLS],
    )

    query = (
        out.writeStream.outputMode("append")
        .option("checkpointLocation", f"/Volumes/{catalog}/{SCHEMA}/checkpoints/{ds['entity']}")
        .trigger(availableNow=True)  # process what exists, then terminate
        .toTable(f"{catalog}.{SCHEMA}.{ds['table_name']}")
    )
    query.awaitTermination()


def validate(spark: SparkSession, ds: dict, catalog: str) -> dict:
    """Post-ingest summary: row count, drifted (rescued) rows, distinct source files."""
    row = (
        spark.table(f"{catalog}.{SCHEMA}.{ds['table_name']}")
        .agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.when(F.col(RESCUE_COL).isNotNull(), 1).otherwise(0)).alias("rescued"),
            F.countDistinct("_source_file").alias("source_files")
        )
        .collect()[0]
    )
    print(
        f"[{ds['entity']}] {catalog}.{SCHEMA}.{ds['table_name']}: "
        f"{row['rows']} rows, {row['rescued']} rescued rows (schema drift), "
        f"{row['source_files']} source files"
    )
    return {
        "rows": row["rows"] or 0,
        "rescued": row["rescued"] or 0,
        "files": row["source_files"] or 0,
    }
def job_identity(spark: SparkSession, pipeline_id: str = "", run_id: str = "") -> dict:
    """Job/run identifiers, preferring values passed by the job's task
    parameters ({{job.id}} / {{job.run_id}}). Falls back to Spark conf tags
    (classic job clusters only). Empty strings when run interactively."""
    ident = {"pipeline_id": pipeline_id or "", "run_id": run_id or ""}
    if ident["pipeline_id"] and ident["run_id"]:
        return ident
    try:
        ident["pipeline_id"] = ident["pipeline_id"] or spark.conf.get("spark.databricks.jobId", "")
    except Exception:
        pass
    try:
        ident["run_id"] = ident["run_id"] or spark.conf.get("spark.databricks.jobRunId", "")
    except Exception:
        pass
    return ident
def count_source_rows(spark: SparkSession, ds: dict) -> int:
    """Reconciliation: total rows in the SOURCE dataset. Full scan — enable
    per dataset via 'reconcile_source' (heavy for airlines' 1.2B rows)."""
    reader = spark.read.format(ds["format"])
    if ds.get("reader_options"):
        reader = reader.options(**ds["reader_options"])
    return reader.load(ds["source_path"]).count()

def ensure_audit_table(spark: SparkSession, catalog: str) -> None:
    """Append-only audit log: one row per entity per pipeline run."""
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {catalog}.dq_results.bronze_ingestion_log ("
        "run_ts TIMESTAMP, "
        "pipeline_id STRING COMMENT 'job (workflow) id - joinable to system.lakeflow.job_run_timeline', "
        "run_id STRING COMMENT 'job run id - unique per execution', "
        "catalog STRING, "
        "entity STRING, "
        "target_table STRING, "
        "rows BIGINT COMMENT 'total rows currently in the bronze table (cumulative)', "
        "rescued_rows BIGINT COMMENT 'rows carrying _rescue_data (schema drift, kept in table)', "
        "source_files BIGINT COMMENT 'distinct source files ingested so far', "
        "target_success_rows BIGINT COMMENT 'rows - rescued_rows', "
        "source_total_rows BIGINT COMMENT 'source row count; NULL = not reconciled this run', "
        "status STRING"
        ") COMMENT 'Audit log of bronze ingestion validation metrics'"
    )


def write_audit_row(spark: SparkSession, ds: dict, catalog: str, metrics: dict,
                    pipeline_id: str = "", run_id: str = "") -> None:
    ident = job_identity(spark, pipeline_id, run_id)
    source_rows = count_source_rows(spark, ds) if ds.get("reconcile_source") else None
    entry = spark.createDataFrame(
        [(
            datetime.now(timezone.utc), ident["pipeline_id"], ident["run_id"],
            catalog, ds["entity"], f"{catalog}.{SCHEMA}.{ds['table_name']}",
            metrics["rows"], metrics["rescued"], metrics["files"],
            metrics["rows"] - metrics["rescued"], source_rows, "SUCCESS",
        )],
        schema=("run_ts TIMESTAMP, pipeline_id STRING, run_id STRING, catalog STRING, "
                "entity STRING, target_table STRING, rows BIGINT, rescued_rows BIGINT, "
                "source_files BIGINT, target_success_rows BIGINT, source_total_rows BIGINT, "
                "status STRING"),
    )
    entry.write.mode("append").saveAsTable(f"{catalog}.dq_results.bronze_ingestion_log")


def _schema_ddl(ds: dict) -> str:
    """'Name STRING, ...' DDL string for cloudFiles.schema."""
    return ", ".join(f"{name} {dtype}" for name, dtype in ds["columns"])


# --------------------------------------------------------------------------- #
# Driver
# --------------------------------------------------------------------------- #

def main(catalog: str = DEFAULT_CATALOG, selected: list = None,
         pipeline_id: str = "", run_id: str = "") -> None:
    spark = get_spark()
    preflight(spark, catalog)
    ensure_audit_table(spark, catalog)

    selected = set(selected) if selected else {ds["entity"] for ds in DATASETS}
    for ds in DATASETS:
        if ds["entity"] not in selected:
            continue
        print(f"=== ingesting {ds['entity']} into {catalog}.{SCHEMA}.{ds['table_name']} ===")
        ensure_bronze_table(spark, ds, catalog)
        ingest(spark, ds, catalog)
        write_audit_row(spark, ds, catalog, validate(spark, ds, catalog), pipeline_id, run_id)
    print(f"Bronze pipeline finished (catalog: {catalog}).")


def _parse_args(argv: list) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Flight DW metadata-driven bronze ingestion"
    )
    parser.add_argument(
        "--catalog",
        default=DEFAULT_CATALOG,
        help="environment catalog: flight_dev (default) or flight_prod",
    )
    parser.add_argument(
        "entities",
        nargs="*",
        help="optional subset of entities: airports departuredelays airlines",
    )
    parser.add_argument(
        "--pipeline-id",
        default="",
        help="job id, passed by the bundle via {{job.id}}",
    )
    parser.add_argument(
        "--run-id",
        default="",
        help="job run id, passed by the bundle via {{job.run_id}}",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = _parse_args(sys.argv[1:])
    main(args.catalog, args.entities or None, args.pipeline_id, args.run_id)
