# Applebee's / RMH Fraud Detection Agent

Internal fraud in a restaurant rarely looks like a robbery. It looks like a void here, a discount there, a tip that never gets recorded, repeated over weeks and hidden among millions of checks. Today it is found in monthly audits, after the money is gone.

This project detects it from the point-of-sale data itself. A Lakeflow Declarative Pipeline in Databricks turns raw exports into validated tables, gives every employee and every branch an explainable risk score with a traffic-light color, and replays PIN rules on historical data to show how often the register would have stopped a suspicious action. A dashboard and a Genie agent put the results in front of managers.

It was built on 115 days of data from 127 locations (2.1M checks, 28.6M item lines, about 10 GB of JSON). Nothing in the code is tied to that dataset: paths, schema, business rules, quality tolerances and risk thresholds all come from the pipeline configuration.

## Repository layout

```
applebees-fraud-pipeline/
├── databricks.yml                         # bundle: variables (catalog, schema, data path)
├── resources/
│   ├── jobs/
│   │   └── fraud_detection.job.yml        # job that refreshes the pipeline
│   └── pipelines/
│       └── fraud_detection.pipeline.yml   # pipeline definition and configuration
├── src/
│   └── transformations/
│       ├── bronze/    # raw data as delivered
│       ├── silver/    # clean, flat tables
│       ├── quality/   # quality gate and exceptions
│       └── gold/      # fraud features, risk score, branch vs. chain, PIN simulation
└── docs/
    ├── dashboard.md       # operations dashboard: pages, widgets and SQL
    └── ai_agent_genie.md  # Genie agent: tables, instructions and sample questions
```

`resources/` says how the pipeline and job run. `src/transformations/` holds the logic for every table. `docs/` explains the two tools managers use on top of the tables.

## How it works

```
raw JSON files (Volume)
      │
      ▼
bronze   bronze_checks (Auto Loader, incremental) + 3 catalog tables
      │
      ▼
silver   checks · items_sold · voids · discounts · payments · taxes
         locations · revenue_centers · items_catalog · check_totals
      │
      ▼
quality  quality_gate  ──  a hard rule fails → the update stops, gold is not built
         quality_exceptions
      │
      ▼
gold     ticket_features
         emp_discount_vs_location · emp_tip_vs_location · emp_voids_vs_location
         employee_risk_score · branch_vs_chain
         pin_simulation_daily · pin_simulation_summary
      │
      ▼
         Operations dashboard · Genie agent
```

Databricks works out the order from the code: each table reads the tables it needs and the pipeline graph is drawn from those reads. Every gold table reads `quality_gate`, so gold only refreshes when the hard quality rules pass.

## The solution

### Risk score and traffic light (`gold_employee_risk_score`)

Every employee with at least 100 checks is compared with the employees of their own location on four metrics: share of checks with a discount, voids per 100 checks, share of card payments with a tip, and share of tips that are about 10%.

Three detection methods feed the score:

| Method | How it works |
| --- | --- |
| Peer comparison | each metric is compared with the median of the employee's own location |
| Anomaly model | a robust z-score per metric: (value − location median) / (1.4826 × MAD). Median and MAD are not pulled by extreme values, so one outlier cannot hide another |
| Fixed rule | approving at least 50% of one's own discounts (10 uses or more) is flagged regardless of peers |

The two tip metrics usually move together, so they count as one tip signal (the larger of the two z-scores). That leaves three signals: discounts, voids and tips.

| Color | Meaning | Recommended action |
| --- | --- | --- |
| RED | a fixed rule is broken or one signal has z ≥ 10 | manager review this week; PIN rules active |
| YELLOW | one signal has z ≥ 5 | watch in the daily audit report; surprise cash count if it repeats |
| GREEN | in line with peers | no action |
| NOT RANKED | the location has fewer than 8 comparable employees | compare with the chain instead |

`RiskScore` (0–100) adds 2.5 points per z unit on each signal (at most 25 per signal) and 25 points for the fixed rule. `RiskReasons` explains every color in plain words, for example *"Discounts on 89.8% of checks vs. 13.1% at the location"*. `PriorityRank` orders the review list.

**Calibration.** Restaurant data has long tails: many unusual values are normal. With textbook thresholds (z ≥ 2 and z ≥ 3.5) the first run flagged 26% of employees, more than any manager can review. The thresholds were raised until the review list was manageable:

| Threshold (z) | Employees flagged | Share |
| --- | --- | --- |
| 2 | 681 | 26.4% |
| 3 | 393 | 15.3% |
| 5 | 205 | 8.0% |
| 8 | 94 | 3.6% |
| 10 | 68 | 2.6% |

With yellow at 5 and red at 10, about 68 employees are red (about one per two branches) and 137 more are yellow. Self-approval cases are red at any threshold.

### Branch vs. chain (`gold_branch_vs_chain`)

Comparing employees with their own branch finds nothing when the whole branch behaves the same way. This table compares every branch with the median branch of the chain on discount depth (% of list price), discount frequency, voids per 100 checks and tip frequency, with the same robust z-score, color and reasons.

### PIN rules replayed on history (`gold_pin_simulation_daily`, `gold_pin_simulation_summary`)

Before any rule is switched on in the register, the pipeline replays it on the historical data. Counters use the operating day (`BusinessDate`), so night shifts do not reset at midnight.

| Rule | Simulated as |
| --- | --- |
| Void rule | the first 8 voids of an employee's day are allowed; each further void needs the server's and the manager's PIN |
| Discount limit | a check with more than $50 of discounts needs the manager's PIN |
| Team rule | an employee with 10+ checks in the day whose discount rate is 2× the rest of the team's gets a manager alert |

The summary shows, per branch, how many PIN requests each rule would have produced per day and per 100 checks, which is how the thresholds were calibrated. The first proposal (PIN from the 3rd void of the day, and for discounts above 50% of list price) would have stopped the register about 14 times per branch per day:

| Voids allowed per day | PIN requests per branch per day | Employee-days affected |
| --- | --- | --- |
| 2 | 7.53 | 17.8% |
| 3 | 6.17 | 13.9% |
| 5 | 4.27 | 8.4% |
| 8 | 2.69 | 4.7% |
| 10 | 2.03 | 3.2% |

| Discount limit | PIN requests per branch per day |
| --- | --- |
| above 50% of list price | 6.32 |
| above $20 | 2.35 |
| above $30 | 0.99 |
| above $50 | 0.26 |

With 8 voids and a $50 limit, the register asks for about 3 PINs per branch per day. Discount times are not in the source data, so the team rule is evaluated per day.

### Audit trail (design)

The proposal includes a tamper-evident log of every action on a check (open, discount, tip, close), each record linked to the previous one so that editing history breaks the chain. The source data has no action-level timestamps for discounts and tips, so this is a design for the point-of-sale integration and is not simulated here.

### Dashboard and agent

- **Operations dashboard**: counters by color, the ranked review list with reasons, branches vs. chain and PIN simulation. See [`docs/dashboard.md`](docs/dashboard.md).
- **Genie agent**: managers ask "Why was this branch flagged?" and get an answer from the gold tables, in plain words. See [`docs/ai_agent_genie.md`](docs/ai_agent_genie.md).

## Modeling decisions

- Every check-level table uses the key `LocationId + BusinessDate + CheckId`. The source `Id` repeats across locations and days, so it can't be used alone.
- Silver never deletes rows. Unusual records are flagged (`HasItems`, `IsNegativeSoldPrice`, `IsSelfApproved`, ...) and counted by expectations.
- The source stores tips as negative `Gratuity`. Silver adds `TipAmount = ABS(Gratuity)` and `BillAmount = Amount - TipAmount`, and keeps the original column.
- Cash payments never record a tip, so tip metrics use card payments of $10 or more only. Under $10, a $3 tip on a $5 check is already 60%.
- Check-level and item-level discounts live in one table with a `Level` column, so they add up without double counting.
- PUNCHHOLO and GC BONUS (loyalty and gift-card programs) are treated as automatic discounts, not as discounts without a manager. This is inferred from the names and should be confirmed with Operations.
- Bronze keeps `_source_file` and `_ingested_at` on every row, so any number can be traced back to its file.

## Data quality

Quality is enforced with pipeline expectations. Results for every run appear in the pipeline's **Data quality** tab and in its event log.

**Hard rules** (`quality_gate`, the update fails if any is broken)

| Rule | Checks that |
| --- | --- |
| `check_key_is_unique` | no two checks share the composite key |
| `no_*_lost` | silver has exactly as many checks, items, voids, discounts, payments and taxes as the arrays in bronze |
| `check_totals_complete` | the check totals table covers every check before reconciliation is measured |
| `reconciliation_within_tolerance` | the share of checks where payments + gratuity ≠ items + tax − check discount stays under `dq_max_pct_unreconciled_checks` |
| key columns not null | enforced on every silver fact table |

**Soft rules** (logged as warnings, the run continues)

| Rule | Default tolerance |
| --- | --- |
| `self_approval_within_tolerance` | ≤ 1% of discounts |
| `checks_without_items_within_tolerance` | ≤ 2% of checks |
| `negative_prices_within_tolerance` | ≤ 0.1% of item lines |
| `no_missing_business_days` | no gaps between the first and last day |
| row-level rules on silver | manual discounts have a manager, cash has no tip, no positive gratuity, and so on |

`quality_exceptions` lists the exact records behind each rule (unreconciled checks, self-approved discounts, negative prices, ...) with their check key.

The first version of this project used fixed counts from the exploratory analysis as thresholds (for example, exactly 78 unreconciled checks). Those numbers only make sense for one dataset, so they were replaced with percentages.

## Running it

**Option A, from the bundle (pipeline and job created from the YAML files)**

1. In Databricks, create a Git folder from this repository (Workspace → Create → Git folder).
2. Open the folder, open the deployments panel and click **Deploy**. Alternatively, with the Databricks CLI: `databricks bundle deploy`.
3. Run the job `applebees_fraud_detection_job`, or the pipeline `applebees_fraud_detection` directly.
4. Build the dashboard and the Genie space from the guides in `docs/`.

**Option B, from the UI**

1. Jobs & Pipelines → Create → ETL pipeline.
2. Source code: the `src/transformations` folder of this repository. Root folder: `src`.
3. Default catalog `workspace`, schema `fraud_ldp`, serverless compute.
4. Add the keys listed under `configuration` in `resources/pipelines/fraud_detection.pipeline.yml`.
5. Run the pipeline.

## Running on Databricks Free Edition

Each source file holds a full day of checks as a single ~90 MB line of JSON. Serverless compute on Free Edition has little memory, so three settings in `fraud_detection.pipeline.yml` keep ingestion stable:

| Setting | Why |
| --- | --- |
| `spark.databricks.photon.jsonScan.enabled: "false"` | Photon's JSON reader reserves more memory than serverless gives it; the standard Spark reader is used instead |
| `json_multiline: "true"` | parses each file as a stream instead of copying the whole 90 MB line into memory |
| `checks_max_files_per_batch: "1"` and `spark.databricks.cloudFiles.schemaInference.sampleSize.numFiles: "3"` | Auto Loader reads one file per batch and works out the schema from three files, not all of them |

On larger compute these can be relaxed. Auto Loader keeps its progress, so if a run stops halfway, the next run continues from the last file it finished.

When a table is created for the first time, a table that reads it in the same run can see an empty version. If a run fails with `TABLE_DOES_NOT_EXIST` on a `__materialization_...` table, or a new gold table comes out empty, run the pipeline once more.

## Using it with another dataset

The input has to follow the same export format: one JSON record per check with the nested arrays `ItemsSold`, `Discounts`, `Payments`, `Voids` and `Tax`, plus the location, revenue center and item catalogs. Beyond that, change only the configuration:

| Key | What it controls | Default |
| --- | --- | --- |
| `source_root` | Volume with the raw files | `/Volumes/workspace/default/applebeesdataset` |
| `source_checks_dir` | folder with the check files | `facts/checks` |
| `source_locations_dir`, `source_revenue_centers_dir`, `source_items_dir` | catalog folders | `dimensions/...` |
| `json_multiline` | `true` reads each file as one JSON document (this dataset: one array per day); `false` for one JSON record per line | `true` |
| `checks_max_files_per_batch` | how many check files Auto Loader reads per batch; raise it on larger compute | `1` |
| `automatic_discount_names` | discounts the system applies without a manager | `PUNCHHOLO,GC BONUS` |
| `void_category_aliases` | spelling variants of void categories to merge (JSON) | `{"SERV ERR": "SERVER ERR", ...}` |
| `dq_max_pct_*` | quality tolerances, in percent | see above |
| `min_checks_per_employee` | minimum checks before an employee is compared | `100` |
| `min_employees_per_location` | minimum employees for a location to be ranked | `8` |
| `tip_min_bill` | smallest bill used in tip percentages | `10` |
| `risk_yellow_z`, `risk_red_z` | robust z-score for yellow and red (employees) | `5.0`, `10.0` |
| `branch_yellow_z`, `branch_red_z` | robust z-score for yellow and red (branches vs. chain) | `2.0`, `3.5` |
| `risk_self_approval_pct`, `risk_self_approval_min_uses` | fixed self-approval rule | `50`, `10` |
| `pin_void_free_per_day` | voids allowed per employee and day before a PIN is needed | `8` |
| `pin_discount_limit_usd` | discount amount on one check that needs a manager PIN | `50` |
| `pin_team_multiplier`, `pin_team_min_checks` | team rule: rate vs. the rest of the team, minimum checks in the day | `2`, `10` |

Point `catalog`/`schema` in `databricks.yml` at a new schema to keep each dataset's tables apart. New files dropped into the same folder are picked up on the next run without reprocessing the old ones.

## Reference results (Applebee's / RMH, Apr 28 – Aug 20, 2026)

| Measure | Value |
| --- | --- |
| Checks | 2,142,846 |
| Item lines | 28,558,925 |
| Net sales | $84,294,596 |
| Discounts (check + item) | $3,023,168 |
| Tips | $8,834,790 |
| Checks that don't reconcile | 78 (0.004%) |
| Self-approved discounts | 661 (0.13%) |
| Quality gate | all hard rules pass |

The risk score marks employees and branches whose behavior is far from their peers. They are candidates for review, not accusations.
