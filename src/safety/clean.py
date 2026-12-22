"""Spark job: one FDA quarter -> typed Delta tables.

Lake tables, each partitioned by quarter:
    case_versions      one row per report version, with outcomes folded in
    case_drugs         drugs as written on the report, with the reporter's role for each
    case_reactions     distinct reactions (MedDRA preferred terms)
    case_indications   why each drug was taken
    deleted_cases      cases the FDA has withdrawn
"""
import json
import logging
import re
import shutil
import tempfile
import zipfile
from pathlib import Path

from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .config import LAKE, LANDING
from .contracts import check_header, check_rows
from .spark import replace_quarter

log = logging.getLogger(__name__)
YEARS_PER_UNIT = {"DEC": 10.0, "YR": 1.0, "MON": 1 / 12, "WK": 1 / 52.18, "DY": 1 / 365.25, "HR": 1 / 8766}


def unpack(zip_path: Path, folder: Path) -> dict[str, Path]:
    """Extract the text files we use. Returns table name -> path."""
    out = {}
    with zipfile.ZipFile(zip_path) as z:
        for name in z.namelist():
            m = re.search(r"(DEMO|DRUG|REAC|OUTC|INDI|DELETE)\w*\.txt$", name, re.IGNORECASE)
            if m:
                target = folder / f"{m.group(1).upper()}.txt"
                with z.open(name) as src, open(target, "wb") as dst:
                    shutil.copyfileobj(src, dst)
                out[m.group(1).upper()] = target
    return out


def read_table(spark: SparkSession, table: str, path: Path) -> DataFrame:
    with open(path, encoding="utf-8", errors="replace") as f:
        columns = check_header(table, f.readline())
    schema = T.StructType([T.StructField(c, T.StringType()) for c in columns])
    # Quotes are ordinary characters in these files, so quoting has to be switched off.
    df = (spark.read.schema(schema).option("sep", "$").option("header", True).option("quote", "")
          .option("escape", "").option("enforceSchema", True).csv(str(path)))
    return df.select([F.when(F.trim(c) != "", F.trim(c)).alias(c) for c in columns])


def full_date(col: str):
    """Reports often give only a year or a month. Those become null instead of a made-up day."""
    return F.when(F.col(col).rlike(r"^(19|20)\d{6}$"), F.try_to_timestamp(col, F.lit("yyyyMMdd")).cast("date"))


def case_versions(demo: DataFrame, outcomes: DataFrame) -> DataFrame:
    unit = F.create_map(*[F.lit(x) for kv in YEARS_PER_UNIT.items() for x in kv])
    age = F.expr("try_cast(age AS double)") * F.element_at(unit, F.col("age_cod"))
    serious = outcomes.groupBy("primaryid").agg(
        F.lit(True).alias("is_serious"),
        F.max((F.col("outc_cod") == "DE")).alias("is_death"),
        F.max(F.col("outc_cod").isin("HO", "LT")).alias("is_hospital_or_life_threatening"))
    return demo.join(serious, "primaryid", "left").select(
        F.col("primaryid").cast("long"), F.col("caseid").cast("long"), F.col("caseversion").cast("int").alias("version"),
        full_date("event_dt").alias("event_date"), full_date("init_fda_dt").alias("first_received"),
        full_date("fda_dt").alias("received"), F.col("rept_cod").alias("report_type"),
        F.when(F.col("sex").isin("F", "M"), F.col("sex")).alias("sex"),
        F.when(age.between(0, 120), F.round(age, 1)).alias("age_years"),
        F.col("occr_country").alias("country"), F.col("occp_cod").alias("reporter"),
        *[F.coalesce(c, F.lit(False)).alias(c) for c in ("is_serious", "is_death", "is_hospital_or_life_threatening")]
    ).where("primaryid IS NOT NULL AND caseid IS NOT NULL").dropDuplicates(["primaryid"])


def run_quarter(spark: SparkSession, zip_path: Path, quarter: str, lake: Path, min_rows: dict | None = None) -> dict:
    with tempfile.TemporaryDirectory(dir=zip_path.parent) as tmp:
        files = unpack(zip_path, Path(tmp))
        raw = {t: read_table(spark, t, files[t]) for t in ("DEMO", "DRUG", "REAC", "OUTC", "INDI")}
        rows = {t: df.count() for t, df in raw.items()}
        for t, n in rows.items():
            check_rows(t, n, min_rows)
        q = F.lit(quarter).alias("quarter")
        pid = F.col("primaryid").cast("long").alias("primaryid")

        tables = {
            "case_versions": case_versions(raw["DEMO"], raw["OUTC"]).select("*", q),
            "case_drugs": raw["DRUG"].select(pid, F.col("drug_seq").cast("int").alias("drug_seq"),
                                             F.col("role_cod").alias("role"), F.upper("drugname").alias("drug_name"),
                                             F.upper("prod_ai").alias("active_ingredient"), q),
            "case_reactions": raw["REAC"].where("pt IS NOT NULL").select(pid, F.col("pt").alias("reaction"), q).distinct(),
            "case_indications": raw["INDI"].where("indi_pt IS NOT NULL").select(
                pid, F.col("indi_drug_seq").cast("int").alias("drug_seq"), F.col("indi_pt").alias("indication"), q).distinct(),
        }
        if "DELETE" in files:
            ids = spark.read.text(str(files["DELETE"])).select(F.expr("try_cast(trim(value) AS long)").alias("caseid"))
        else:
            ids = spark.createDataFrame([], "caseid long")
        tables["deleted_cases"] = ids.where("caseid IS NOT NULL").select("caseid", q).distinct()
        for name, df in tables.items():
            replace_quarter(df.coalesce(4), str(lake / name), quarter)
    log.info("%s %s", quarter, rows)
    return rows


def pending(spark: SparkSession, manifest: dict, lake: Path) -> list[str]:
    """Quarters whose file has not been loaded, or has changed since it was."""
    path = str(lake / "loaded_files")
    done = {}
    if DeltaTable.isDeltaTable(spark, path):
        done = {r.quarter: r.sha256 for r in spark.read.format("delta").load(path).collect()}
    return [q for q in sorted(manifest) if done.get(q) != manifest[q]["sha256"]]


def run(spark: SparkSession, landing: Path = LANDING, lake: Path = LAKE, min_rows: dict | None = None) -> list[str]:
    manifest = json.loads((landing / "manifest.json").read_text())
    todo = pending(spark, manifest, lake)
    for q in todo:
        rows = run_quarter(spark, landing / f"{q}.zip", q, lake, min_rows)
        # Written last, so a quarter that failed halfway is picked up again next time.
        done = spark.createDataFrame([(manifest[q]["sha256"], rows["DEMO"], rows["DRUG"], rows["REAC"], q)],
                                     "sha256 string, reports long, drugs long, reactions long, quarter string")
        replace_quarter(done.coalesce(1), str(lake / "loaded_files"), q)
    log.info("%d quarters loaded", len(todo))
    return todo
