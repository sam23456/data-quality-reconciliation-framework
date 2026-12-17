# quality_rules.py
# Reusable data-quality rule engine for the Automated Data Quality & Reconciliation Framework.
# Runs schema/null/range/uniqueness checks per table and returns a machine-readable report.

from pyspark.sql import DataFrame, functions as F
from typing import List, Dict


class QualityEngine:
    def __init__(self, spark, rule_config: Dict):
        self.spark = spark
        self.rules = rule_config

    def validate(self, df: DataFrame, table: str) -> Dict:
        """Run all quality rules for a table; return pass/fail report."""
        report = {"table": table, "checks": [], "status": "PASS"}
        for rule in self.rules.get(table, []):
            check = self._apply_rule(df, rule)
            report["checks"].append(check)
            if not check["passed"]:
                report["status"] = "FAIL"
        return report

    def _apply_rule(self, df: DataFrame, rule: Dict) -> Dict:
        col = rule["column"]
        rule_type = rule["type"]
        total = df.count()
        if rule_type == "not_null":
            bad = df.filter(F.col(col).isNull()).count()
        elif rule_type == "positive":
            bad = df.filter((F.col(col).isNotNull()) & (F.col(col) <= 0)).count()
        elif rule_type == "unique":
            bad = total - df.select(col).distinct().count()
        else:
            bad = 0
        passed = bad == 0
        return {
            "rule": rule_type,
            "column": col,
            "bad_rows": int(bad),
            "passed": passed,
        }

    def quarantine(self, df: DataFrame, failed_rules: List[Dict]) -> DataFrame:
        """Attach reject reasons and return bad-rows DataFrame."""
        reason_exprs = []
        for r in failed_rules:
            cond = self._condition(df, r)
            reason_exprs.append(F.when(~cond, F.lit(r["type"])).otherwise(F.lit("")))
        reasons = F.lit("; ").join(reason_exprs)
        return (
            df.filter(F.size(F.array_remove(F.split(reasons, "; "), "")) > 0)
            .withColumn("reject_reason", reasons)
        )

    def _condition(self, df: DataFrame, rule: Dict):
        col = F.col(rule["column"])
        if rule["type"] == "not_null":
            return col.isNotNull()
        if rule["type"] == "positive":
            return col.isNotNull() & (col > 0)
        return col.isNotNull()


# Example rule config (YAML equivalent shown as dict)
EXAMPLE_RULE_CONFIG = {
    "orders": [
        {"type": "not_null", "column": "order_id"},
        {"type": "positive", "column": "quantity"},
        {"type": "unique", "column": "order_id"},
    ],
    "customers": [
        {"type": "not_null", "column": "customer_id"},
        {"type": "unique", "column": "customer_id"},
    ],
}
