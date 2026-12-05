# Operations dashboard

The dashboard is the manager's daily view: who to review first, why, and what the PIN rules would have done. It is a Databricks AI/BI dashboard built on the gold tables, so it refreshes every time the pipeline runs.

All queries below assume the default schema `workspace.fraud_ldp`. Change it if `databricks.yml` points to another schema.

## Pages and widgets

| Page | Widget | Dataset |
| --- | --- | --- |
| Overview | Counters: employees in red, yellow and green | `risk_summary` |
| Overview | Counters: total PIN requests, team-rule alerts | `pin_chain_totals` |
| Overview | Counter: quality gate status | `quality_status` |
| Employees | Table: ranked review list with reasons and action | `employee_review_list` |
| Employees | Bar chart: employees by color per branch | `risk_by_branch` |
| Branches | Table: branches vs. chain with reasons | `branch_review_list` |
| PIN rules | Table: PIN requests per branch and per day | `pin_by_branch` |

Filters: branch (`LocationName`) and risk level (`RiskLevel`), applied to every page.

## Datasets

### risk_summary

```sql
SELECT RiskLevel, COUNT(*) AS Employees
FROM workspace.fraud_ldp.gold_employee_risk_score
GROUP BY RiskLevel
```

### employee_review_list

```sql
SELECT PriorityRank, RiskLevel, RiskScore, LocationName, EmployeeId,
       TopSignal, RiskReasons, RecommendedAction,
       Checks, PctChecksWithDiscount, VoidsPer100Checks, PctWithTip
FROM workspace.fraud_ldp.gold_employee_risk_score
WHERE RiskLevel IN ('RED', 'YELLOW')
ORDER BY PriorityRank
```

### risk_by_branch

```sql
SELECT LocationName, RiskLevel, COUNT(*) AS Employees
FROM workspace.fraud_ldp.gold_employee_risk_score
WHERE RiskLevel <> 'NOT RANKED'
GROUP BY LocationName, RiskLevel
```

### branch_review_list

```sql
SELECT PriorityRank, BranchRiskLevel, LocationName, BranchReasons,
       PctDiscountOfGross, ChainMedianDiscountPctOfGross,
       PctWithTip, ChainMedianTipPct,
       VoidsPer100Checks, ChainMedianVoidsPer100
FROM workspace.fraud_ldp.gold_branch_vs_chain
ORDER BY PriorityRank
```

### pin_chain_totals

```sql
SELECT SUM(TotalPinRequests)          AS TotalPinRequests,
       SUM(VoidPinRequests)           AS VoidPinRequests,
       SUM(DiscountLimitPinRequests)  AS DiscountLimitPinRequests,
       SUM(TeamRuleAlerts)            AS TeamRuleAlerts,
       ROUND(100 * SUM(TotalPinRequests) / SUM(Checks), 2) AS PinRequestsPer100Checks
FROM workspace.fraud_ldp.gold_pin_simulation_summary
```

### pin_by_branch

```sql
SELECT LocationName, OperatingDays, Checks, VoidPinRequests, DiscountLimitPinRequests,
       TeamRuleAlerts, PinRequestsPerDay, PinRequestsPer100Checks
FROM workspace.fraud_ldp.gold_pin_simulation_summary
ORDER BY PinRequestsPerDay DESC
```

### quality_status

```sql
SELECT checked_at, duplicate_check_keys, missing_checks, pct_unreconciled_checks,
       pct_self_approved_discounts, pct_checks_without_items
FROM workspace.fraud_ldp.quality_gate
```

## Building it

1. In Databricks: **Dashboards → Create dashboard**.
2. In the **Data** tab, add one dataset per query above (**Create from SQL**), using the dataset names shown.
3. In the **Canvas** tab, add the widgets from the table and pick each one's dataset.
4. Color rule for `RiskLevel` and `BranchRiskLevel`: RED → red, YELLOW → amber, GREEN → green.
5. **Publish** the dashboard.

## Keeping it in the repository

Export the dashboard (**⋮ → Export → JSON**, or `databricks bundle generate dashboard --existing-id <id>`) and save it as `resources/dashboards/fraud_operations.lvdash.json`. Then add `resources/dashboards/fraud_operations.dashboard.yml`:

```yaml
resources:
  dashboards:
    fraud_operations_dashboard:
      display_name: Applebee's Fraud Operations
      file_path: ./fraud_operations.lvdash.json
      warehouse_id: <your SQL warehouse id>
```

and add `resources/dashboards/*.yml` to the `include` list in `databricks.yml`. The next **Deploy** creates the dashboard from the file.
