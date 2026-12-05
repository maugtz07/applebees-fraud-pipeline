# AI agent (Databricks Genie)

The agent lets a manager ask in plain words why someone was flagged and get an answer backed by the gold tables. It is a Databricks Genie space: Genie turns each question into SQL over the tables below, runs it and explains the result.

The PIN rules themselves run as data rules in the pipeline (`gold_pin_simulation_daily`). The agent explains them; it does not change any check.

## Tables to add to the space

| Table | What it answers |
| --- | --- |
| `gold_employee_risk_score` | Who is red or yellow, the score, the reasons, the recommended action |
| `gold_branch_vs_chain` | Which branches differ from the chain and why |
| `gold_pin_simulation_daily` | PIN requests and team-rule alerts per employee and day |
| `gold_pin_simulation_summary` | PIN requests per branch for the whole period |
| `gold_emp_discount_vs_location` | Discount detail per employee, including the most-used discount type |
| `gold_emp_tip_vs_location` | Tip detail per employee (card payments only) |
| `gold_emp_voids_vs_location` | Void detail per employee |
| `gold_ticket_features` | Check-level detail when a manager wants examples |

## General instructions (paste into the space)

```
You help restaurant managers review possible internal fraud at Applebee's locations.

- Every employee is compared with the employees of their own location. RiskLevel RED means a fixed rule
  was broken or one signal is extreme; YELLOW means a clear deviation; GREEN means in line with peers;
  NOT RANKED means the location has too few comparable employees.
- Always explain a flag with the RiskReasons or BranchReasons column, in plain words, and give the
  location median next to the employee's value.
- A flag is a candidate for review, never proof of fraud. Never call an employee a thief or say fraud
  was confirmed.
- Tips are analyzed on card payments of $10 or more only, because cash never records a tip.
- PUNCHHOLO and GC BONUS are automatic loyalty and gift-card discounts; EMP discounts are employee
  discounts. They are not suspicious by themselves.
- PIN numbers come from a simulation on historical data: say "would have required" not "required".
- Answer in the language of the question.
```

## Sample questions

1. Which employees are red, and why?
2. Why was employee 156179 flagged?
3. Which branches look different from the chain?
4. Why was Crestwood flagged?
5. How many PIN requests would the void rule have created per day in the whole chain?
6. Which branch would get the most PIN requests?
7. Show the top 10 employees by risk score with their location median.
8. Which discount type does the highest-risk employee in Florence use most?

## Example SQL (add as trusted assets)

Why an employee was flagged:

```sql
SELECT LocationName, EmployeeId, RiskLevel, RiskScore, RiskReasons, RecommendedAction
FROM gold_employee_risk_score
WHERE EmployeeId = :employee_id
```

PIN requests per day for the chain:

```sql
SELECT ROUND(SUM(TotalPinRequests) / COUNT(DISTINCT BusinessDate), 1) AS PinRequestsPerDay,
       ROUND(SUM(VoidPinRequests) / COUNT(DISTINCT BusinessDate), 1)  AS VoidPinRequestsPerDay
FROM gold_pin_simulation_daily
```

## Setting it up

1. In Databricks: **Genie → New** (Genie space).
2. Add the tables listed above from `workspace.fraud_ldp`.
3. Paste the general instructions.
4. Add the sample questions and the example SQL.
5. Ask each sample question once and check the answer against the dashboard.
