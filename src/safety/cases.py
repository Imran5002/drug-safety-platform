"""Spark job: decide which reports count, then count drug-reaction pairs.

Four things would distort the numbers if left alone:
    old versions     a case is re-sent every time it is updated; only the latest version counts
    withdrawn cases  the FDA lists case numbers to delete with each quarter
    duplicates       one event reported by several companies arrives under different case numbers
    long lists       a report naming 50 suspect drugs says little about any one of them, yet pairs each
                     with every reaction
"""
import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import LAKE, MAX_SUSPECTS, MIN_PAIR_CASES, SUSPECT_ROLES
from .spark import replace_table

log = logging.getLogger(__name__)


def latest_versions(versions: DataFrame) -> DataFrame:
    w = Window.partitionBy("caseid").orderBy(F.desc("version"), F.desc("received"), F.desc("quarter"))
    return versions.withColumn("_n", F.row_number().over(w)).where("_n = 1").drop("_n")


def withdrawn(cases: DataFrame, deleted: DataFrame) -> DataFrame:
    """Cases deleted in or after the quarter of their latest version. A later resubmission stands."""
    last = deleted.groupBy("caseid").agg(F.max("quarter").alias("deleted_quarter"))
    return cases.join(last, "caseid").where("deleted_quarter >= quarter").select("caseid")


def duplicate_groups(cases: DataFrame, drugs: DataFrame, reactions: DataFrame) -> DataFrame:
    """Cases that agree on event date, age, sex, country, every suspect drug and every reaction.

    All of the first four must be filled in: matching on blanks would merge unrelated reports.
    Keeps the case with the lowest number and marks the others.
    """
    sets = (drugs.groupBy("caseid").agg(F.sort_array(F.collect_set("ingredient")).alias("drug_set"))
            .join(reactions.groupBy("caseid").agg(F.sort_array(F.collect_set("reaction")).alias("reaction_set")), "caseid"))
    full = cases.where("event_date IS NOT NULL AND age_years IS NOT NULL AND sex IS NOT NULL AND country IS NOT NULL")
    w = Window.partitionBy("event_date", F.floor("age_years"), "sex", "country", "drug_hash", "reaction_hash").orderBy("caseid")
    return (full.join(sets, "caseid")
            .withColumn("drug_hash", F.xxhash64("drug_set")).withColumn("reaction_hash", F.xxhash64("reaction_set"))
            .withColumn("duplicate_of", F.first("caseid").over(w))
            .where("duplicate_of <> caseid").select("caseid", "duplicate_of"))


def run(spark: SparkSession, lake: Path = LAKE, min_pair_cases: int = MIN_PAIR_CASES) -> dict:
    def read(name):
        return spark.read.format("delta").load(str(lake / name))

    versions = read("case_versions")
    latest = latest_versions(versions)
    gone = withdrawn(latest, read("deleted_cases")).withColumn("is_withdrawn", F.lit(True))
    latest = latest.join(gone, "caseid", "left").fillna(False, ["is_withdrawn"])
    # primaryid can appear in more than one quarter, so child rows are matched on both
    ids = latest.where("NOT is_withdrawn").select("primaryid", "quarter", "caseid")

    names = read("drug_name_map").select("drug_name", "active_ingredient", "ingredients")
    drugs = read("case_drugs").where(F.col("role").isin(SUSPECT_ROLES)).join(ids, ["primaryid", "quarter"])
    drugs = (drugs.join(names, drugs.drug_name.eqNullSafe(names.drug_name)
                        & drugs.active_ingredient.eqNullSafe(names.active_ingredient))
             .select("caseid", "drug_seq", F.explode("ingredients").alias("ingredient")))
    replace_table(drugs.select("caseid", "ingredient").distinct(), str(lake / "suspect_ingredients"))
    replace_table(read("case_reactions").join(ids, ["primaryid", "quarter"]).select("caseid", "reaction").distinct(),
                  str(lake / "current_reactions"))
    suspects, reactions = read("suspect_ingredients"), read("current_reactions")

    dups = duplicate_groups(latest.where("NOT is_withdrawn"), suspects, reactions)
    cases = latest.join(dups, "caseid", "left").withColumn(
        "is_counted", ~F.col("is_withdrawn") & F.col("duplicate_of").isNull())
    # Only cases with at least one resolved suspect drug and one reaction can support a pair
    suspects_per_case = suspects.groupBy("caseid").agg(F.count("*").cast("int").alias("suspect_count"))
    usable = suspects_per_case.join(reactions.select("caseid").distinct(), "caseid").withColumn("is_usable", F.lit(True))
    cases = cases.join(usable, "caseid", "left").fillna(False, ["is_usable"]).fillna(0, ["suspect_count"])
    cases = cases.withColumn("has_too_many_suspects", F.col("is_counted") & (F.col("suspect_count") > MAX_SUSPECTS))
    cases = cases.withColumn("is_counted", F.col("is_counted") & F.col("is_usable") & ~F.col("has_too_many_suspects"))
    cases = cases.withColumn("report_quarter", F.concat(F.year("first_received"), F.lit("Q"), F.quarter("first_received")))
    replace_table(cases, str(lake / "cases"))

    counted = read("cases").where("is_counted").select("caseid", "report_quarter", "is_serious", "is_death")
    by_drug = suspects.join(counted, "caseid")
    by_reaction = reactions.join(counted.select("caseid", "report_quarter"), "caseid")
    n = F.count("*").alias("cases")
    pairs = by_drug.join(reactions, "caseid").groupBy("ingredient", "reaction", "report_quarter").agg(
        n, F.sum(F.col("is_serious").cast("int")).alias("serious_cases"), F.sum(F.col("is_death").cast("int")).alias("death_cases"))
    w = Window.partitionBy("ingredient", "reaction")
    pairs = pairs.withColumn("t", F.sum("cases").over(w)).where(F.col("t") >= min_pair_cases).drop("t")
    replace_table(pairs, str(lake / "pair_counts"))
    replace_table(by_drug.groupBy("ingredient", "report_quarter").agg(n), str(lake / "ingredient_counts"))
    replace_table(by_reaction.groupBy("reaction", "report_quarter").agg(n), str(lake / "reaction_counts"))
    replace_table(counted.groupBy("report_quarter").agg(n), str(lake / "case_counts"))

    # What each suspect drug was taken for, to spot "reactions" that are really the disease
    inds = (read("case_indications").join(ids, ["primaryid", "quarter"]).join(drugs, ["caseid", "drug_seq"])
            .join(counted.select("caseid"), "caseid").select("caseid", "ingredient", "indication").distinct())
    replace_table(inds.groupBy("ingredient", "indication").agg(n).where("cases >= 3"), str(lake / "indication_counts"))

    total, latest_n = versions.count(), latest.count()
    c = read("cases").agg(F.sum(F.col("is_withdrawn").cast("long")), F.count("duplicate_of"),
                          F.sum(F.col("has_too_many_suspects").cast("long")),
                          F.sum((~F.col("is_usable") & ~F.col("is_withdrawn") & F.col("duplicate_of").isNull()).cast("long")),
                          F.sum(F.col("is_counted").cast("long"))).first()
    stats = {"report_versions": total, "distinct_cases": latest_n, "withdrawn": c[0], "duplicates": c[1],
             "too_many_suspects": c[2], "no_usable_drug_or_reaction": c[3], "counted": c[4]}
    replace_table(spark.createDataFrame([(i, k, int(v or 0)) for i, (k, v) in enumerate(stats.items())],
                                        "step int, name string, cases long").coalesce(1), str(lake / "funnel"))
    log.info("%s", stats)
    return stats
