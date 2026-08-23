# Bank Customer Churn ETL Pipeline

End-to-end ETL and analytics pipeline built with **PySpark** and **Spark SQL**
on **Databricks**. Extracts raw customer data, transforms it into an
analytics-ready dataset with engineered churn features, loads it into a
**Delta Lake** table, and analyzes it with 15+ Spark SQL queries to surface
what actually drives customer churn.

## Overview

This project processes 10,000+ bank customer records to identify churn
patterns and quantify risk across customer segments. It follows a standard
**Extract → Transform → Load → Analyze** flow, all inside a single Databricks
notebook, and answers concrete business questions rather than just producing
summary statistics.

## Key Insights

| Finding | Result |
|---|---|
| Overall churn rate | **20.37%** (2,037 of 10,000 customers) |
| Highest-risk segment | Customers holding 3+ products ("Over-Leveraged") churn at **85.9%** |
| Lowest-risk segment | Well-engaged customers (2 products, active) churn at **5.6%** — a 15x gap |
| Strongest single predictor | Ages 46–55 churn **148% above** the overall average |
| Geography × gender gap | German female customers churn at **37.6%** vs. **12.7%** for French males |

All figures above are pulled directly from the notebook's Spark SQL output —
see `Bank_Credit_Card_Analysis.ipynb` to reproduce them.

## Tech Stack

- **PySpark** — data cleaning, transformation, validation, and feature engineering
- **Spark SQL** — aggregations, CTEs, window functions (`RANK`, `NTILE`,
  `DENSE_RANK`), `PIVOT`, subqueries
- **Delta Lake** — persisted table format for the transformed dataset
- **Databricks** — notebook execution environment
- **Pandas** — initial CSV ingestion from the source URL

## Pipeline Architecture

```
GitHub-hosted CSV (raw source)
        │  pandas.read_csv → spark.createDataFrame
        ▼
   EXTRACT
        │
        ▼
   TRANSFORM (PySpark)
   ├─ Drop redundant RowNumber column
   ├─ Trim whitespace, standardize casing (Country, Gender)
   ├─ Mask Surname → CustomerLabel (PII handling)
   └─ Feature engineering:
        AgeGroup · CreditScoreBand · BalanceBand
        TenureGroup · SalaryBand · ProductEngagement
        IsActiveMemberFlag · ChurnedFlag
        ▼
   LOAD
        │  df.write.format("delta").saveAsTable(...)
        ▼
   Delta Table → Temp View
        ▼
   ANALYZE (Spark SQL)
   ├─ Churn aggregations by country, gender, age, credit band, tenure
   ├─ Subqueries — high-value at-risk customer identification
   ├─ Window functions — RANK, NTILE, DENSE_RANK, running totals
   ├─ CTEs — multi-step segmentation and composite risk scoring
   └─ PIVOT — age group × country churn-rate matrix
```

## Dataset

10,000 customer records, 13 source columns, no nulls or duplicates. Fields
include demographic data (`Age`, `Gender`, `Country`), account details
(`Balance`, `Tenure`, `NumOfProducts`, `EstimatedSalary`, `CreditScore`), and
the churn label (`Exited`). Source: GitHub-hosted CSV, loaded at runtime.

## Repository Structure

```
.
├── Bank_Credit_Card_Analysis.ipynb   # main ETL + Spark SQL analysis notebook
└── README.md
```

## How to Run

1. Import `Bank_Credit_Card_Analysis.ipynb` into a Databricks workspace.
2. Attach it to a cluster with a Spark runtime that supports Delta Lake
   (Databricks Runtime 10.4+ recommended).
3. Run all cells top to bottom — the notebook pulls the source CSV directly
   from GitHub, so no manual upload is required.
4. Explore the Spark SQL cells at the bottom for the full set of churn
   analysis queries, or swap in the `credit_card_customers` temp view for
   your own.

## Sample Query

```sql
-- Which age groups over- or under-index against the overall churn rate?
WITH overall AS (
  SELECT AVG(Exited) AS overall_churn_rate FROM credit_card_customers
),
agegroup_churn AS (
  SELECT AgeGroup, AVG(Exited) AS group_churn_rate, COUNT(*) AS customers
  FROM credit_card_customers
  GROUP BY AgeGroup
)
SELECT a.AgeGroup, a.customers,
       ROUND(a.group_churn_rate * 100, 2) AS group_churn_rate_pct,
       ROUND((a.group_churn_rate / o.overall_churn_rate - 1) * 100, 1) AS pct_over_under_index
FROM agegroup_churn a
CROSS JOIN overall o
ORDER BY pct_over_under_index DESC;
```

## Future Improvements

- Orchestrate the pipeline as a Databricks Job / Airflow DAG instead of a
  single manually-run notebook.
- Add a data-quality gate that quarantines invalid records instead of
  assuming clean input.
- Extend the Silver-level feature set into a churn-prediction ML model.
- Parameterize the notebook to run against new data drops on a schedule.
