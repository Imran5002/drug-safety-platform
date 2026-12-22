"""Copy the lake's result tables to PostgreSQL.

Each table is written next to the live one and swapped in with a rename. All swaps share one
transaction, so readers see either the previous load or the new one, never a mixture.
"""
import logging
from contextlib import closing
from pathlib import Path

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import LAKE, pg

log = logging.getLogger(__name__)
TABLES = ["pair_counts", "ingredient_counts", "reaction_counts", "case_counts", "indication_counts", "funnel",
          "drug_name_map", "case_versions", "cases"]


def run(spark: SparkSession, lake: Path = LAKE) -> dict:
    cfg = pg()
    with closing(psycopg2.connect(**cfg)) as conn, conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS raw; CREATE SCHEMA IF NOT EXISTS raw_next;")
    url = f"jdbc:postgresql://{cfg['host']}:{cfg['port']}/{cfg['dbname']}?reWriteBatchedInserts=true"
    sent = {}
    for t in TABLES:
        df = spark.read.format("delta").load(str(lake / t))
        if t == "drug_name_map":
            df = df.withColumn("ingredients", F.array_join("ingredients", "|"))
        (df.write.format("jdbc").mode("overwrite")
         .options(url=url, dbtable=f"raw_next.{t}", user=cfg["user"], password=cfg["password"],
                  driver="org.postgresql.Driver", batchsize=10000, numPartitions=4).save())
        sent[t] = df.count()
        log.info("%s: %d rows", t, sent[t])
    with closing(psycopg2.connect(**cfg)) as conn, conn, conn.cursor() as cur:
        for t in TABLES:
            cur.execute(f"DROP TABLE IF EXISTS raw.{t} CASCADE; ALTER TABLE raw_next.{t} SET SCHEMA raw; ANALYZE raw.{t};")
    return sent
