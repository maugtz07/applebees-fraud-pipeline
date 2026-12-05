"""
Gold: one explainable risk score and traffic-light color per employee.

Three detection methods feed the score:
  1. Peer comparison  - each metric is compared with the employee's own location.
  2. Anomaly model    - a robust z-score per metric: (value - location median) / (1.4826 * MAD).
                        Medians and MAD (median absolute deviation) are not pulled by extreme values,
                        so one outlier cannot hide another.
  3. Fixed rules      - self-approving most of one's own discounts is flagged regardless of peers.

The two tip metrics (how often a tip is recorded, and how often it is about 10%) usually move
together, so they count as one tip signal: the larger of the two z-scores.

Colors:
  RED     - a fixed rule is broken, or one signal is extreme (z >= risk_red_z)
  YELLOW  - one signal clearly deviates from peers (z >= risk_yellow_z)

Restaurant data has long tails: many unusual values are normal. The default thresholds were
calibrated on the historical data so that red is about 3% of employees and yellow about 5%,
an amount managers can review.
  GREEN   - in line with peers
  NOT RANKED - the location has too few comparable employees

RiskReasons explains every color in plain words. A color is a reason to review, not proof of fraud.
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


def conf(key, default=None):
    value = spark.conf.get(key, default)
    if value is None:
        raise ValueError(f"Missing pipeline configuration key: {key}")
    return value


EMP_KEY = ["LocationId", "EmployeeId"]
YELLOW_Z = float(conf("risk_yellow_z", "5.0"))
RED_Z = float(conf("risk_red_z", "10.0"))
SELF_APPROVAL_PCT = float(conf("risk_self_approval_pct", "50"))
SELF_APPROVAL_MIN_USES = int(conf("risk_self_approval_min_uses", "10"))
POINTS_PER_Z = 2.5    # each z unit adds 2.5 points
MAX_Z_COUNTED = 10    # a single signal adds at most 25 points
SELF_APPROVAL_POINTS = 25


def after_quality_gate(df):
    gate = spark.read.table("quality_gate").select(F.lit(1).alias("_quality_gate_passed"))
    return df.crossJoin(gate).drop("_quality_gate_passed")


def add_robust_z(df, metric, z_name, median_name, floor, higher_is_riskier=True):
    """Add the location median of `metric` and a robust z-score of each employee against it.

    `floor` is the smallest spread allowed, so a location where almost everyone has the
    same value does not turn a tiny difference into a huge score.
    """
    medians = df.groupBy("LocationId").agg(F.percentile_approx(metric, 0.5).alias(median_name))
    with_median = df.join(medians, "LocationId", "left")
    spreads = with_median.groupBy("LocationId").agg(
        F.percentile_approx(F.abs(F.col(metric) - F.col(median_name)), 0.5).alias("_mad")
    )
    direction = 1.0 if higher_is_riskier else -1.0
    return (
        with_median.join(spreads, "LocationId", "left")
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


def points(z):
    return F.least(F.greatest(F.coalesce(z, F.lit(0.0)), F.lit(0.0)), F.lit(float(MAX_Z_COUNTED))) * POINTS_PER_Z


@dp.materialized_view(
    name="gold_employee_risk_score",
    comment="One row per employee: risk score (0-100), traffic-light color and the reasons behind it.",
)
@dp.expect("risk_score_in_range", "RiskScore BETWEEN 0 AND 100")
def gold_employee_risk_score():
    discounts = spark.read.table("gold_emp_discount_vs_location").select(
        "LocationId", "LocationName", "EmployeeId", "Checks", "EmployeesInLocation", "IsRankable",
        "PctChecksWithDiscount", "DiscountUses", "SelfApprovedUses",
        F.col("PctSelfApproved").alias("PctSelfApprovedDiscounts"),
        "DiscountAmount", "TopDiscountName", "PctTopDiscount",
    )
    voids = spark.read.table("gold_emp_voids_vs_location").select(
        *EMP_KEY, "VoidCount", "VoidAmount", "VoidsPer100Checks",
    )
    tips = spark.read.table("gold_emp_tip_vs_location").select(
        *EMP_KEY, "CardPayments", "PctWithTip", "MedianTipPct", "PctTipsNear10",
    )

    base = discounts.join(voids, EMP_KEY, "left").join(tips, EMP_KEY, "left")
    base = add_robust_z(base, "PctChecksWithDiscount", "ZDiscount", "LocationMedianDiscountPct", floor=2.0)
    base = add_robust_z(base, "VoidsPer100Checks", "ZVoids", "LocationMedianVoidsPer100", floor=2.0)
    base = add_robust_z(base, "PctWithTip", "ZTipFrequency", "LocationMedianTipPct", floor=3.0, higher_is_riskier=False)
    base = add_robust_z(base, "PctTipsNear10", "ZTipNear10", "LocationMedianTipsNear10Pct", floor=2.0)

    self_approval = (
        (F.coalesce(F.col("PctSelfApprovedDiscounts"), F.lit(0.0)) >= SELF_APPROVAL_PCT)
        & (F.coalesce(F.col("SelfApprovedUses"), F.lit(0)) >= SELF_APPROVAL_MIN_USES)
    )
    base = base.withColumn("ZTip", F.greatest(F.col("ZTipFrequency"), F.col("ZTipNear10")))
    z_cols = ["ZDiscount", "ZVoids", "ZTip"]
    max_z = F.greatest(*[F.coalesce(F.col(z), F.lit(0.0)) for z in z_cols])

    reasons = F.concat_ws(
        " · ",
        F.when(self_approval, F.format_string(
            "Approves own discounts: %d uses (%.0f%% of their discounts)",
            F.col("SelfApprovedUses").cast("int"), F.col("PctSelfApprovedDiscounts"))),
        F.when(F.col("ZDiscount") >= YELLOW_Z, F.format_string(
            "Discounts on %.1f%% of checks vs. %.1f%% at the location",
            F.col("PctChecksWithDiscount"), F.col("LocationMedianDiscountPct"))),
        F.when(F.col("ZVoids") >= YELLOW_Z, F.format_string(
            "%.1f voids per 100 checks vs. %.1f at the location",
            F.col("VoidsPer100Checks"), F.col("LocationMedianVoidsPer100"))),
        F.when(F.col("ZTipFrequency") >= YELLOW_Z, F.format_string(
            "Tip on %.1f%% of card payments vs. %.1f%% at the location",
            F.col("PctWithTip"), F.col("LocationMedianTipPct"))),
        F.when(F.col("ZTipNear10") >= YELLOW_Z, F.format_string(
            "%.1f%% of tips are about 10%% vs. %.1f%% at the location",
            F.col("PctTipsNear10"), F.col("LocationMedianTipsNear10Pct"))),
    )

    top_signal = (
        F.when(self_approval, F.lit("Self-approval"))
        .when(max_z < YELLOW_Z, F.lit(None).cast("string"))
        .when(F.coalesce(F.col("ZDiscount"), F.lit(0.0)) == max_z, F.lit("Discounts"))
        .when(F.coalesce(F.col("ZVoids"), F.lit(0.0)) == max_z, F.lit("Voids"))
        .otherwise(F.lit("Tips"))
    )

    raw_score = sum(points(F.col(z)) for z in z_cols) + F.when(self_approval, F.lit(float(SELF_APPROVAL_POINTS))).otherwise(F.lit(0.0))

    scored = (
        base
        .withColumn("IsSelfApprovalRule", self_approval)
        .withColumn("MaxZ", F.round(max_z, 2))
        .withColumn("RiskScore", F.least(F.round(raw_score).cast("int"), F.lit(100)))
        .withColumn(
            "RiskLevel",
            F.when(~F.col("IsRankable"), F.lit("NOT RANKED"))
            .when(self_approval | (max_z >= RED_Z), F.lit("RED"))
            .when(max_z >= YELLOW_Z, F.lit("YELLOW"))
            .otherwise(F.lit("GREEN")),
        )
        .withColumn("TopSignal", top_signal)
        .withColumn("RiskReasons", F.when(F.length(reasons) > 0, reasons))
        .withColumn(
            "RecommendedAction",
            F.when(F.col("RiskLevel") == "RED", F.lit("Manager review this week; PIN rules active for this employee"))
            .when(F.col("RiskLevel") == "YELLOW", F.lit("Watch in the daily audit report; surprise cash count if it repeats"))
            .when(F.col("RiskLevel") == "GREEN", F.lit("No action"))
            .otherwise(F.lit("Compare with the chain instead of the location")),
        )
    )

    level_order = F.when(F.col("RiskLevel") == "RED", 0).when(F.col("RiskLevel") == "YELLOW", 1) \
        .when(F.col("RiskLevel") == "GREEN", 2).otherwise(3)
    ranked = scored.withColumn(
        "PriorityRank",
        F.row_number().over(Window.orderBy(level_order, F.desc("RiskScore"), F.desc("MaxZ"), "LocationId", "EmployeeId")),
    )
    return after_quality_gate(ranked)
