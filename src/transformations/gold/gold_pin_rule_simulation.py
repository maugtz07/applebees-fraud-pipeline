"""
Gold: the agent's PIN rules, replayed on historical data.

Answers "how often would the register have asked for a PIN?" before the rules are
switched on. Counters use the operating day (BusinessDate), so a night shift does not
reset at midnight. Every threshold comes from the pipeline configuration.

Rules simulated
  1. Void rule       - the first `pin_void_free_per_day` voids of an employee's day are allowed;
                       each further void needs the server's and the manager's PIN.
  2. Discount limit  - a check with more than `pin_discount_limit_usd` dollars of discounts
                       needs the manager's PIN.
  3. Team rule       - an employee with at least `pin_team_min_checks` checks in the day whose
                       discount rate is `pin_team_multiplier` times the rest of the team's triggers
                       a manager alert for that day.

The defaults were calibrated on the historical data: allowing 8 voids per employee and day and
a $50 discount limit gives about 3 PIN requests per branch per day. The first proposal (2 voids,
50% of list price) would have asked for about 14.

Discount times are not recorded in the source data, so the team rule is evaluated per day,
not at the exact moment the alert would fire.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


def conf(key, default=None):
    value = spark.conf.get(key, default)
    if value is None:
        raise ValueError(f"Missing pipeline configuration key: {key}")
    return value


DAY_KEY = ["LocationId", "EmployeeId", "BusinessDate"]
VOID_FREE_PER_DAY = int(conf("pin_void_free_per_day", "8"))
DISCOUNT_LIMIT_USD = float(conf("pin_discount_limit_usd", "50"))
TEAM_MULTIPLIER = float(conf("pin_team_multiplier", "2"))
TEAM_MIN_CHECKS = int(conf("pin_team_min_checks", "10"))


def after_quality_gate(df):
    gate = spark.read.table("quality_gate").select(F.lit(1).alias("_quality_gate_passed"))
    return df.crossJoin(gate).drop("_quality_gate_passed")


@dp.materialized_view(
    name="gold_pin_simulation_daily",
    comment="One row per employee and operating day: how many PIN requests and alerts the agent's rules would have produced.",
)
def gold_pin_simulation_daily():
    voids = (
        spark.read.table("silver_voids")
        .groupBy(*DAY_KEY)
        .agg(F.count("*").alias("VoidCount"), F.sum("Amount").alias("VoidAmount"))
    )

    checks = (
        spark.read.table("gold_ticket_features").filter("HasItems")
        .withColumn("EmployeeId", F.col("CheckOwnerEmployeeId"))
        .withColumn(
            "IsAboveDiscountLimit",
            F.col("DiscountAmount") > DISCOUNT_LIMIT_USD,
        )
        .groupBy(*DAY_KEY)
        .agg(
            F.count("*").alias("Checks"),
            F.sum(F.col("HasDiscount").cast("int")).alias("DiscountedChecks"),
            F.sum(F.col("IsAboveDiscountLimit").cast("int")).alias("AboveLimitDiscountChecks"),
        )
    )

    team = checks.groupBy("LocationId", "BusinessDate").agg(
        F.sum("Checks").alias("LocationChecks"),
        F.sum("DiscountedChecks").alias("LocationDiscountedChecks"),
    )

    daily = (
        checks.join(voids, DAY_KEY, "full_outer")
        .fillna(0, ["Checks", "DiscountedChecks", "AboveLimitDiscountChecks", "VoidCount", "VoidAmount"])
        .join(team, ["LocationId", "BusinessDate"], "left")
        .fillna(0, ["LocationChecks", "LocationDiscountedChecks"])
        .withColumn("RestOfTeamChecks", F.col("LocationChecks") - F.col("Checks"))
        .withColumn(
            "EmployeeDiscountRate",
            F.when(F.col("Checks") > 0, F.round(100 * F.col("DiscountedChecks") / F.col("Checks"), 1)),
        )
        .withColumn(
            "RestOfTeamDiscountRate",
            F.when(
                F.col("RestOfTeamChecks") > 0,
                F.round(100 * (F.col("LocationDiscountedChecks") - F.col("DiscountedChecks")) / F.col("RestOfTeamChecks"), 1),
            ),
        )
        # Rule 1: voids beyond the free allowance need two PINs
        .withColumn("VoidPinRequests", F.greatest(F.col("VoidCount") - VOID_FREE_PER_DAY, F.lit(0)))
        .withColumn("IsVoidRuleTriggered", F.col("VoidPinRequests") > 0)
        # Rule 2: every check above the discount limit needs the manager's PIN
        .withColumn("DiscountLimitPinRequests", F.col("AboveLimitDiscountChecks"))
        # Rule 3: discount rate far above the rest of the team that day
        .withColumn(
            "IsTeamRuleAlert",
            (F.col("Checks") >= TEAM_MIN_CHECKS)
            & (F.col("DiscountedChecks") >= 2)
            & F.col("RestOfTeamDiscountRate").isNotNull()
            & (F.col("EmployeeDiscountRate") >= TEAM_MULTIPLIER * F.col("RestOfTeamDiscountRate")),
        )
        .withColumn("IsTeamRuleAlert", F.coalesce(F.col("IsTeamRuleAlert"), F.lit(False)))
        .withColumn(
            "TotalPinRequests",
            F.col("VoidPinRequests") + F.col("DiscountLimitPinRequests"),
        )
        .drop("LocationChecks", "LocationDiscountedChecks")
    )
    return after_quality_gate(daily)


@dp.materialized_view(
    name="gold_pin_simulation_summary",
    comment="One row per branch: how often each PIN rule would have fired over the whole period.",
)
def gold_pin_simulation_summary():
    daily = spark.read.table("gold_pin_simulation_daily")
    locations = spark.read.table("silver_locations").select("LocationId", "LocationName")
    summary = (
        daily.groupBy("LocationId")
        .agg(
            F.countDistinct("BusinessDate").alias("OperatingDays"),
            F.count("*").alias("EmployeeDays"),
            F.sum("Checks").alias("Checks"),
            F.sum("VoidCount").alias("Voids"),
            F.sum("VoidPinRequests").alias("VoidPinRequests"),
            F.sum(F.col("IsVoidRuleTriggered").cast("int")).alias("EmployeeDaysWithVoidPin"),
            F.sum("DiscountLimitPinRequests").alias("DiscountLimitPinRequests"),
            F.sum(F.col("IsTeamRuleAlert").cast("int")).alias("TeamRuleAlerts"),
            F.sum("TotalPinRequests").alias("TotalPinRequests"),
        )
        .withColumn("PinRequestsPerDay", F.round(F.col("TotalPinRequests") / F.col("OperatingDays"), 2))
        .withColumn("PinRequestsPer100Checks", F.round(100 * F.col("TotalPinRequests") / F.col("Checks"), 2))
        .withColumn(
            "PctEmployeeDaysWithVoidPin",
            F.round(100 * F.col("EmployeeDaysWithVoidPin") / F.col("EmployeeDays"), 1),
        )
        .join(locations, "LocationId", "left")
    )
    return after_quality_gate(summary)
