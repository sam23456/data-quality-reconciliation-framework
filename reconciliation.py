# reconciliation.py
# Source-vs-target reconciliation: row counts and sums per load window.
# Flags mismatches for review; supports idempotent re-runs.

from pyspark.sql import DataFrame, functions as F
from typing import Dict, List


def reconcile(source_df: DataFrame, target_df: DataFrame, key_col: str, date_col: str) -> Dict:
    """Reconcile source vs target on row count and sum of key per business date."""
    src = source_df.groupBy(date_col).agg(
        F.count("*").alias("src_count"),
        F.sum(key_col.cast("double")).alias("src_sum"),
    )
    tgt = target_df.groupBy(date_col).agg(
        F.count("*").alias("tgt_count"),
        F.sum(key_col.cast("double")).alias("tgt_sum"),
    )

    joined = src.join(tgt, on=date_col, how="full_outer").withColumn(
        "count_match",
        F.col("src_count") == F.col("tgt_count"),
    ).withColumn(
        "sum_match",
        F.col("src_sum") == F.col("tgt_sum"),
    )

    mismatches = joined.filter(~F.col("count_match") | ~F.col("sum_match"))
    report = {
        "total_dates": joined.count(),
        "mismatched_dates": mismatches.count(),
        "mismatches": mismatches.toPandas().to_dict("records"),
    }
    return report


def idempotent_merge(target_table: str, new_df: DataFrame, business_keys: List[str]) -> None:
    """Merge new data into Delta target using business keys — safe to re-run."""
    from delta.tables import DeltaTable

    delta_target = DeltaTable.forName(target_table)
    merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in business_keys])

    (
        delta_target.alias("target")
        .merge(new_df.alias("source"), merge_condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
