"""Stage: the same cleaning as stage 2, done with PySpark instead of Pandas.

Why Spark here: stage 2 cleans 280 rows in one Pandas process. This stage does the
same work through Spark's DataFrame API, which is the shape the project needs once
the data no longer fits on one machine.

Two Windows notes worth knowing:

* Spark 4 needs Java 17 or 21. If the machine has an older Java (or none), this
  stage stops with a plain message instead of a Java stack trace.
* Spark's Hadoop file writer needs winutils.exe on Windows. We never write with
  Spark: we read the raw rows, clean them, and hand the result back to our own
  JsonlWriter. Reads do not need winutils, so the first run works without it.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import statistics
import subprocess
import sys
from collections import Counter
from pathlib import Path
from typing import Optional

from .base import BaseStage, StageError
from .schema import (CANONICAL_FIELDS, KNOWN_LIFECYCLES, SchemaError,
                     normalize_record, round_price)

#: Struct type the Python UDF returns. Must match CANONICAL_FIELDS.
CANONICAL_STRUCT = (
    "struct<part_number:string,manufacturer:string,category:string,"
    "lifecycle:string,price_usd:double,source:string>"
)

#: Spark 4 runs on Java 17 or 21. Anything older fails at session start.
MIN_JAVA_MAJOR = 17

ROOT = Path(__file__).resolve().parents[2]


def _java_major(version_text: str) -> Optional[int]:
    """Read the major version out of `java -version` output.

    'openjdk version "17.0.21.1" 2026-11-17' -> 17
    'java version "11.0.30"'                 -> 11
    'java version "1.8.0_402"'               -> 8
    """
    match = re.search(r'version "(\d+)(?:\.(\d+))?', version_text or "")
    if not match:
        return None
    major = int(match.group(1))
    if major == 1 and match.group(2):
        return int(match.group(2))
    return major


def _java_major_version() -> Optional[int]:
    """Run `java -version` and return its major version, or None if there is no Java."""
    java = None
    java_home = os.environ.get("JAVA_HOME")
    if java_home:
        candidate = Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")
        if candidate.is_file():
            java = str(candidate)
    if java is None:
        java = shutil.which("java")
    if java is None:
        return None
    try:
        completed = subprocess.run([java, "-version"], capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.SubprocessError):
        return None
    return _java_major((completed.stderr or "") + (completed.stdout or ""))


def _normalize_payload(payload):
    """Map one raw JSON row (a string) into the canonical dict, or None if it cannot be mapped.

    This runs inside Spark as a Python UDF, so it keeps to json and pipeline.schema.
    The annotations are left off on purpose: PySpark reads them and warns that it
    cannot turn them into a Spark type, and the type is given to the UDF anyway.
    """
    try:
        raw = json.loads(payload)
    except (TypeError, ValueError):
        return None
    if not isinstance(raw, dict):
        return None
    # Spark's JSON inference fills missing columns with null, so drop them: a null
    # "part_number" must not hide a real "Part No." coming from the HTML page.
    raw = {key: value for key, value in raw.items() if value is not None}
    try:
        return normalize_record(raw, raw.get("_source"))
    except SchemaError:
        return None


class SparkCleanStage(BaseStage):
    """Normalize and clean the raw rows with Spark, reporting the same counts as Pandas."""

    name = "spark_clean"

    def __init__(
        self,
        report_path: Optional[str] = None,
        master: str = "local[2]",
        driver_memory: str = "1g",
        shuffle_partitions: int = 2,
        warehouse_dir: Optional[str] = None,
    ) -> None:
        super().__init__()
        self.report_path = Path(report_path) if report_path else None
        self.master = master
        self.driver_memory = driver_memory
        self.shuffle_partitions = int(shuffle_partitions)
        self.warehouse_dir = (Path(warehouse_dir) if warehouse_dir
                              else ROOT / "data" / ".spark-warehouse")
        self.report: dict = {}
        self.spark_version: Optional[str] = None
        self.raw_rows = 0
        self.skipped = 0

    # -- setup ---------------------------------------------------------------

    def _import_pyspark(self) -> str:
        try:
            import pyspark
        except ImportError as exc:
            raise StageError(
                "pyspark is not installed in this environment (%s). Run: "
                ".\\.venv\\Scripts\\python.exe -m pip install -r requirements.txt" % exc
            ) from exc
        return pyspark.__version__

    def _require_java(self) -> int:
        major = _java_major_version()
        if major is None:
            raise StageError(
                "no Java found, and Spark 4 needs Java 17 or 21. Install it with: "
                "winget install --id EclipseAdoptium.Temurin.17.JDK -e , then open a new "
                "terminal and check java -version"
            )
        if major < MIN_JAVA_MAJOR:
            raise StageError(
                "Spark 4 needs Java 17 or 21, but the java on this machine is version %d. "
                "Install Temurin 17 (winget install --id EclipseAdoptium.Temurin.17.JDK -e) "
                "and make sure JAVA_HOME points at it." % major
            )
        return major

    def _session(self):
        from pyspark.sql import SparkSession

        # The Python workers Spark starts are separate processes: they need the same
        # interpreter and import path as this one, or the UDF cannot import
        # pipeline.schema on Windows.
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
        src_dir = str(Path(__file__).resolve().parents[1])
        current = os.environ.get("PYTHONPATH", "")
        if src_dir not in current.split(os.pathsep):
            os.environ["PYTHONPATH"] = src_dir + (os.pathsep + current if current else "")

        self.warehouse_dir.mkdir(parents=True, exist_ok=True)
        spark = (
            SparkSession.builder.appName("component-pipeline")
            .master(self.master)
            .config("spark.ui.enabled", "false")
            .config("spark.driver.memory", self.driver_memory)
            .config("spark.sql.shuffle.partitions", str(self.shuffle_partitions))
            .config("spark.sql.warehouse.dir", str(self.warehouse_dir))
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        self.spark_version = spark.version
        self.log.info("spark %s ready (master %s)", spark.version, self.master)
        return spark

    # -- the work ------------------------------------------------------------

    def run(self, records: list) -> list:
        if not isinstance(records, list):
            raise ValueError("SparkCleanStage expects a list of records, got %r"
                             % type(records).__name__)
        self._import_pyspark()
        self._require_java()
        spark = self._session()
        try:
            rows = self._clean(spark, records)
        except StageError:
            raise
        except Exception as exc:
            raise StageError(
                "Spark failed: %s. Check that java -version shows 17 or 21, and see "
                "docs/stage3-explained-ar.pdf if it keeps failing." % exc
            ) from exc
        finally:
            spark.stop()
        return rows

    def _clean(self, spark, records: list) -> list:
        from pyspark.sql import Window, functions as F

        self.raw_rows = len(records)
        payloads = [(index, json.dumps(record, ensure_ascii=False))
                    for index, record in enumerate(records)]
        raw = spark.createDataFrame(payloads, ["row_id", "payload"])

        # The schema mapping is the same function the Pandas path uses, wrapped in a UDF.
        normalize_udf = F.udf(_normalize_payload, CANONICAL_STRUCT)
        frame = (raw.select(F.col("row_id"), normalize_udf("payload").alias("record"))
                    .select("row_id", "record.*")
                    .filter(F.col("part_number").isNotNull())
                    .cache())
        rows_in = frame.count()
        self.skipped = self.raw_rows - rows_in

        # Check 1: one row per part number, keeping the row that already has a price.
        # row_number over a window instead of dropDuplicates, so the winner is defined.
        window = Window.partitionBy("part_number").orderBy(
            F.col("price_usd").isNull().asc(), F.col("row_id").asc()
        )
        deduped = (frame.withColumn("position", F.row_number().over(window))
                        .filter(F.col("position") == 1)
                        .drop("position", "row_id"))
        duplicates_removed = rows_in - deduped.count()

        # Check 2: missing, zero or negative price -> median of the same category.
        invalid = F.col("price_usd").isNull() | (F.col("price_usd") <= 0)
        price_imputed = deduped.filter(invalid).count()
        if price_imputed:
            collected = (deduped.filter(F.col("price_usd").isNotNull() & (F.col("price_usd") > 0))
                               .groupBy("category")
                               .agg(F.collect_list("price_usd").alias("values"))
                               .collect())
            # With this many rows we take the exact median, so the Spark output matches
            # the Pandas output to the cent. On real volumes you would use
            # percentile_approx instead of collecting.
            medians = {row["category"]: float(statistics.median(row["values"]))
                       for row in collected}
            everything = [value for row in collected for value in row["values"]]
            overall = float(statistics.median(everything)) if everything else None
            if medians:
                medians_df = spark.createDataFrame(sorted(medians.items()),
                                                   ["category", "category_median"])
                deduped = deduped.join(medians_df, on="category", how="left")
                deduped = (deduped
                           .withColumn("price_usd",
                                       F.when(invalid,
                                              F.coalesce(F.col("category_median"),
                                                         F.lit(overall)))
                                        .otherwise(F.col("price_usd")))
                           .drop("category_median"))
            else:
                deduped = deduped.withColumn("price_usd", F.lit(overall))

        # Check 3: lifecycle values the warehouse does not allow.
        unknown = ~F.col("lifecycle").isin(list(KNOWN_LIFECYCLES))
        lifecycle_unknown = deduped.filter(unknown).count()
        deduped = deduped.withColumn(
            "lifecycle", F.when(unknown, F.lit("Unknown")).otherwise(F.col("lifecycle"))
        )

        # No F.round() here on purpose: Spark's round() is HALF_UP and would turn an
        # imputed median of 11.745 into 11.75, while the Pandas stage writes 11.74.
        # Rounding happens once, below, with the shared round_price() helper.
        final = (deduped.select(*CANONICAL_FIELDS)
                        .orderBy("category", "part_number"))

        rows = []
        for row in final.collect():
            record = row.asDict()
            record["price_usd"] = round_price(record["price_usd"])
            rows.append(record)

        self.report = {
            "rows_in": int(rows_in),
            "duplicates_removed": int(duplicates_removed),
            "price_imputed": int(price_imputed),
            "lifecycle_unknown": int(lifecycle_unknown),
            "rows_out": len(rows),
            "by_source": dict(Counter(record["source"] for record in rows)),
        }
        self._write_report()
        self.log.info("quality report: %s", json.dumps(self.report, ensure_ascii=False))
        return rows

    def _write_report(self) -> None:
        if self.report_path is None:
            return
        self.report_path.parent.mkdir(parents=True, exist_ok=True)
        self.report_path.write_text(
            json.dumps(self.report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
        self.log.info("wrote quality report to %s", self.report_path)

    def summary(self) -> Optional[str]:
        if not self.report:
            return None
        return ("spark %s: %d in, %d duplicates removed, %d prices filled, "
                "%d unknown lifecycle, %d out" % (
                    self.spark_version or "?",
                    self.report["rows_in"], self.report["duplicates_removed"],
                    self.report["price_imputed"], self.report["lifecycle_unknown"],
                    self.report["rows_out"]))
