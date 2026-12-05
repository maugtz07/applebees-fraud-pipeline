"""
Gold: each branch compared with the whole chain.

Comparing employees with their own branch finds nothing when the whole branch behaves
the same way. This table compares every branch with the median branch of the chain,
using the same robust z-score as the employee risk score.
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


def conf(key, default=None):
    value = spark.conf.get(key, default)
    if value is None:
        raise ValueError(f"Missing pipeline configuration key: {key}")
    return value


YELLOW_Z = float(conf("branch_yellow_z", "2.0"))
RED_Z = float(conf("branch_red_z", "3.5"))
TIP_MIN_BILL = float(conf("tip_min_bill", "10"))


def after_quality_gate(df):
    gate = spark.read.table("quality_gate").select(F.lit(1).alias("_quality_gate_passed"))
    return df.crossJoin(gate).drop("_quality_gate_passed")


def add_chain_z(df, metric, z_name, median_name, floor, higher_is_riskier=True):
    """Add the chain median of `metric` (across branches) and each branch's robust z-score."""
    median = df.agg(F.percentile_approx(metric, 0.5).alias(median_name))
    with_median = df.crossJoin(median)
    spread = with_median.agg(
        F.percentile_approx(F.abs(F.col(metric) - F.col(median_name)), 0.5).alias("_mad")
    )
    direction = 1.0 if higher_is_riskier else -1.0
    return (
        with_median.crossJoin(spread)
        .withColumn(
            z_name,
            F.round(
                direction * (F.col(metric) - F.col(median_name))
                / F.greatest(F.lit(1.4826) * F.col("_mad"), F.lit(floor)),
                2,
            ),
        )
        .drop("_mad")
    )


@dp.materialized_view(
    name="gold_branch_vs_chain",
    comment="One row per branch: discount, void and tip behavior vs. the median branch, with color and reasons.",
)
def gold_branch_vs_chain():
    checks = (
        spark.read.table("gold_ticket_features").filter("HasItems")
        .groupBy("LocationId")
        .agg(
            F.count("*").alias("Checks"),
            F.countDistinct("CheckOwnerEmployeeId").alias("Employees"),
            F.sum(F.col("HasDiscount").cast("int")).alias("ChecksWithDiscount"),
            F.sum("DiscountAmount").alias("DiscountAmount"),
            F.sum("GrossSales").alias("GrossSales"),
            F.sum("NetSales").alias("NetSales"),
            F.sum("VoidCount").alias("VoidCount"),
            F.sum("DiscountCount").alias("DiscountUses"),
            F.sum("SelfApprovedDiscountCount").alias("SelfApprovedUses"),
        )
        .withColumn("PctChecksWithDiscount", F.round(100 * F.col("ChecksWithDiscount") / F.col("Checks"), 1))
        .withColumn(
            "PctDiscountOfGross",
            F.when(F.col("GrossSales") > 0, F.round(100 * F.col("DiscountAmount") / F.col("GrossSales"), 2)),
        )
        .withColumn("VoidsPer100Checks", F.round(100 * F.col("VoidCount") / F.col("Checks"), 1))
        .withColumn(
            "PctSelfApprovedDiscounts",
            F.when(F.col("DiscountUses") > 0, F.round(100 * F.col("SelfApprovedUses") / F.col("DiscountUses"), 2))
            .otherwise(F.lit(0.0)),
        )
    )

    card = (
        spark.read.table("silver_payments")
        .filter(F.coalesce(F.col("IsCreditCard").cast("boolean"), F.lit(False)))
        .filter(F.col("BillAmount") >= TIP_MIN_BILL)
        .groupBy("LocationId")
        .agg(
            F.count("*").alias("CardPayments"),
            F.round(100 * F.avg((F.col("TipAmount") > 0).cast("int")), 1).alias("PctWithTip"),
            F.round(
                F.percentile_approx(F.when(F.col("TipAmount") > 0, 100 * F.col("TipAmount") / F.col("BillAmount")), 0.5),
                1,
            ).alias("MedianTipPct"),
        )
    )

    branches = (
        checks.join(card, "LocationId", "left")
        .join(spark.read.table("silver_locations").select("LocationId", "LocationName"), "LocationId", "left")
    )
    branches = add_chain_z(branches, "PctDiscountOfGross", "ZDiscountDepth", "ChainMedianDiscountPctOfGross", floor=0.3)
    branches = add_chain_z(branches, "PctChecksWithDiscount", "ZDiscountFrequency", "ChainMedianDiscountPct", floor=1.0)
    branches = add_chain_z(branches, "VoidsPer100Checks", "ZVoids", "ChainMedianVoidsPer100", floor=1.0)
    branches = add_chain_z(branches, "PctWithTip", "ZTipFrequency", "ChainMedianTipPct", floor=2.0, higher_is_riskier=False)

    z_cols = ["ZDiscountDepth", "ZDiscountFrequency", "ZVoids", "ZTipFrequency"]
    max_z = F.greatest(*[F.coalesce(F.col(z), F.lit(0.0)) for z in z_cols])

    reasons = F.concat_ws(
        " · ",
        F.when(F.col("ZDiscountDepth") >= YELLOW_Z, F.format_string(
            "Discounts at %.2f%% of list price vs. %.2f%% for the chain",
            F.col("PctDiscountOfGross"), F.col("ChainMedianDiscountPctOfGross"))),
        F.when(F.col("ZDiscountFrequency") >= YELLOW_Z, F.format_string(
            "Discounts on %.1f%% of checks vs. %.1f%% for the chain",
            F.col("PctChecksWithDiscount"), F.col("ChainMedianDiscountPct"))),
        F.when(F.col("ZVoids") >= YELLOW_Z, F.format_string(
            "%.1f voids per 100 checks vs. %.1f for the chain",
            F.col("VoidsPer100Checks"), F.col("ChainMedianVoidsPer100"))),
        F.when(F.col("ZTipFrequency") >= YELLOW_Z, F.format_string(
            "Tip on %.1f%% of card payments vs. %.1f%% for the chain",
            F.col("PctWithTip"), F.col("ChainMedianTipPct"))),
    )

    level_order = F.when(F.col("BranchRiskLevel") == "RED", 0).when(F.col("BranchRiskLevel") == "YELLOW", 1).otherwise(2)
    result = (
        branches
        .withColumn("MaxZ", F.round(max_z, 2))
        .withColumn(
            "BranchRiskLevel",
            F.when(max_z >= RED_Z, F.lit("RED")).when(max_z >= YELLOW_Z, F.lit("YELLOW")).otherwise(F.lit("GREEN")),
        )
        .withColumn("BranchReasons", F.when(F.length(reasons) > 0, reasons))
        .withColumn("PriorityRank", F.row_number().over(Window.orderBy(level_order, F.desc("MaxZ"), "LocationId")))
    )
    return after_quality_gate(result)
