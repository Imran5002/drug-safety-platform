"""One place to create the Spark session and to write Delta partitions."""
import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession

PG_DRIVER = "org.postgresql:postgresql:42.7.4"


def session(app: str = "safety") -> SparkSession:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    builder = (
        SparkSession.builder.appName(app).master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "32"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.databricks.delta.snapshotPartitions", "4")   # default 50 is slow for small tables
        .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder, extra_packages=[PG_DRIVER]).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def replace_quarter(df: DataFrame, path: str, quarter: str) -> None:
    """Swap one quarter in a single Delta commit. Running it twice gives the same table."""
    (df.write.format("delta").mode("overwrite").partitionBy("quarter")
     .option("replaceWhere", f"quarter = '{quarter}'").save(path))


def replace_table(df: DataFrame, path: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
