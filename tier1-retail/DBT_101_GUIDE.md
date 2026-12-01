# dbt 101 on Snowflake: from a 10 TB retail schema to a tested refined layer

Hands-on workshop, about 2 hours. You will use Cortex Code (CoCo) to understand an unfamiliar schema, propose a dbt project, and build it with the practices a team should follow from day one.

**Data:** `SNOWFLAKE_SAMPLE_DATA.TPCDS_SF10TCL` (TPC-DS, 10 TB scale: 24 tables, 7 facts, 17 dimensions, a retailer selling through stores, catalog, and web).
**Reference project:** `workshop/dbt101/tpcds_refined` (finished, tested answer key). Build your own first, then compare.

---

## Step 0: Get the data and set up your sandbox (15 min)

### 0.1 Get the sample data

Check whether you already have it:

```sql
SHOW DATABASES LIKE 'SNOWFLAKE_SAMPLE_DATA';
```

If it is missing, add it from Snowflake Marketplace in Snowsight (search for "TPC-DS", pick the **TPC-DS 10 TB** standard table listing, select **Get**). Give the database the name `SNOWFLAKE_SAMPLE_DATA` and choose the role you will work with. If you use a different name, change `database:` in `models/staging/_sources.yml`.

Then confirm it works and see how big it is:

```sql
SELECT table_name, row_count
FROM SNOWFLAKE_SAMPLE_DATA.INFORMATION_SCHEMA.TABLES
WHERE table_schema = 'TPCDS_SF10TCL'
ORDER BY row_count DESC;
```

You should see 24 tables. `STORE_SALES` has about 28.8 billion rows, `CATALOG_SALES` 14.4 billion, `WEB_SALES` 7.2 billion.

### 0.2 Know the cost before you start

This is a 10 TB data set. Treat every query on a fact table as something that needs a date filter.

- Never `SELECT *` or `COUNT(*)` a fact table without a date filter. The facts are clustered on the sold-date key, so a one-week filter prunes to a few percent of the data.
- Use an `XSMALL` warehouse with 60-second auto-suspend. Everything in this workshop runs on one.
- Build only a small date window (default: 2002-01-01 to 2002-01-07, about 112 million sales lines). The project enforces this with the `start_date` and `end_date` variables.

Reference timings: building and testing the whole project on that window takes about 50 seconds on an XSMALL warehouse. A full session of repeated builds used roughly 0.2 credits.

### 0.3 Create your working database and warehouse

Run as a role that can create databases (for example `ACCOUNTADMIN` in a trial or personal sandbox).

```sql
CREATE DATABASE IF NOT EXISTS DBT101_WORKSHOP;
CREATE SCHEMA IF NOT EXISTS DBT101_WORKSHOP.DBT_DEV;

CREATE WAREHOUSE IF NOT EXISTS DBT101_XS_WH
  WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;

-- Guardrail: notify at 75%, suspend at 100% of a small quota
CREATE OR REPLACE RESOURCE MONITOR DBT101_RM
  WITH CREDIT_QUOTA = 5 FREQUENCY = MONTHLY START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 75 PERCENT DO NOTIFY ON 100 PERCENT DO SUSPEND;
ALTER WAREHOUSE DBT101_XS_WH SET RESOURCE_MONITOR = DBT101_RM;
```

The reference project's `dbt_projects_profiles.yml` points at `DBT101_XS_WH` and role `ACCOUNTADMIN`. Change the role if needed before you deploy.

If you work under a role other than `ACCOUNTADMIN`, grant it imported privileges on the sample database and the privileges to create objects in `DBT101_WORKSHOP`.

**Checkpoint:** a one-week count returns in seconds.

```sql
USE WAREHOUSE DBT101_XS_WH;
SELECT COUNT(*) FROM SNOWFLAKE_SAMPLE_DATA.TPCDS_SF10TCL.STORE_SALES
WHERE ss_sold_date_sk BETWEEN 2452276 AND 2452282;   -- 2002-01-01 to 2002-01-07
```

### 0.4 Tell CoCo the rules (optional but recommended)

Put a short `AGENTS.md` in your project folder so the agent follows the same rules every session. A starter is in the reference repo; the key lines for this workshop:

```
Build only in DBT101_WORKSHOP.DBT_DEV using warehouse DBT101_XS_WH.
Never query a TPCDS fact table without a date filter on its sold/returned date key.
Layer models staging, then marts. Cast every mart column explicitly.
Show a plan and wait for approval before writing files.
```

---

## Part 1: Understand the schema (25 min)

Goal: know what is in the schema and how the tables relate before writing any model.

### 1.1 Let the metadata do the work

TPC-DS in Snowflake has its primary and foreign keys declared (24 primary keys, 105 foreign keys). They are not enforced, but they document intent. List them:

```sql
SHOW IMPORTED KEYS IN SCHEMA SNOWFLAKE_SAMPLE_DATA.TPCDS_SF10TCL;

SELECT "fk_table_name" AS child, COUNT(*) AS foreign_keys
FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
GROUP BY 1 ORDER BY 2 DESC;
```

### 1.2 Ask CoCo to analyze it

Use these prompts in order.

1. > Look at every table in SNOWFLAKE_SAMPLE_DATA.TPCDS_SF10TCL. Use row counts, column names, and declared primary and foreign keys. Classify each table as fact or dimension, name its grain, and describe the business process it records. Do not run any query on a fact table without a date filter.
2. > Draw the relationships as a diagram: which facts join to which dimensions, and on which keys. Group the three sales channels (store, catalog, web) and their return tables.
3. > Which dimensions are shared by all channels (conformed)? Which are specific to one channel?
4. > What data quality risks do you see in this schema? Look at nullable foreign keys, surrogate vs business keys, and anything that would make joins drop or duplicate rows. Check with small, date-filtered queries.

### 1.3 Answer key

| Group | Tables |
| --- | --- |
| Sales facts | `STORE_SALES`, `CATALOG_SALES`, `WEB_SALES` |
| Return facts | `STORE_RETURNS`, `CATALOG_RETURNS`, `WEB_RETURNS` |
| Snapshot fact | `INVENTORY` |
| Conformed dimensions (shared) | `DATE_DIM`, `TIME_DIM`, `ITEM`, `CUSTOMER`, `CUSTOMER_ADDRESS`, `CUSTOMER_DEMOGRAPHICS`, `HOUSEHOLD_DEMOGRAPHICS`, `PROMOTION`, `REASON` |
| Channel dimensions | `STORE` (store), `CALL_CENTER` and `CATALOG_PAGE` (catalog), `WEB_SITE` and `WEB_PAGE` (web), `WAREHOUSE`, `SHIP_MODE`, `INCOME_BAND` |

What a good analysis should notice:

- **Star schema with surrogate keys.** Every join is on an integer `_SK` column. Business keys (`_ID`) are strings kept for traceability.
- **Fact grain is a ticket line**, not a ticket: `STORE_SALES` is unique on `(ss_ticket_number, ss_item_sk)`. Returns reference the sale on the same two columns.
- **The date key is the performance lever.** Facts are clustered on the sold/returned date key. Any fact query must filter on it.
- **Foreign keys are nullable.** For example, store sales with no `ss_store_sk` exist (we found about one such group per day). Inner joins drop them silently.
- **Dimensions are very uneven.** `CUSTOMER` is 65 million rows, `STORE` is 1,500, `DATE_DIM` is 73,049 (1900 to 2100). Do not treat every dimension as small.
- **Customer attributes are split** across `CUSTOMER`, `CUSTOMER_ADDRESS`, and `CUSTOMER_DEMOGRAPHICS`, which is a natural place to build one refined customer dimension.

**Checkpoint:** you can explain, in two sentences, how a store sale, a return, an item, and a date connect.

---

## Part 2: Propose a dbt project (25 min)

Goal: a plan you agree with before any file is written.

### 2.1 Prompt

> Propose a dbt project that builds a refined (star schema) layer for the STORE channel of TPCDS_SF10TCL: sales, returns, and the dimensions they need. Use sources, staging, and marts. For every model give the grain, materialization, key columns, and tests. Include a daily store performance mart. Because the fact tables are huge, design for a configurable date window and incremental builds. Show the plan and do not write files yet.

Review the plan out loud. Push back at least once (for example: "why is this a table and not a view?" or "where does that business rule live?").

### 2.2 Answer key (the reference project)

```
tpcds_refined/
  dbt_project.yml
  dbt_projects_profiles.yml
  macros/
    date_window.sql         in_date_window(): restricts a fact to the start/end date vars
    business_rules.sql      price_band(), age_band(), safe_divide()  (one rule, one place)
  models/
    staging/                views, rename and light cleanup only
      _sources.yml          8 source tables
      stg_date, stg_item, stg_customer, stg_customer_address,
      stg_customer_demographics, stg_store, stg_store_sales, stg_store_returns
    marts/                  tables, explicit casts, tests
      dim_date, dim_item, dim_store, dim_customer
      fct_store_sales          incremental merge, grain (ticket_number, item_sk)
      fct_store_returns        incremental merge, grain (ticket_number, item_sk)
      mart_daily_store_performance   grain (date, store)
      _marts.yml            tests
  tests/
    assert_unique_sales_grain.sql
    assert_sales_match_source.sql
```

| Model | Grain | Materialization | Why |
| --- | --- | --- | --- |
| `stg_*` | Same as source | View | Free to build, always current, no storage |
| `dim_date`, `dim_item`, `dim_store`, `dim_customer` | One row per surrogate key | Table | Joined often, read many times |
| `fct_store_sales`, `fct_store_returns` | One row per ticket line | Incremental (merge) | Huge sources, window-based loads, safe to rerun |
| `mart_daily_store_performance` | One row per store per day | Table | Small, what dashboards read |

Design decisions worth discussing:

- Why staging models are views while the facts are incremental.
- Why the date window is a variable instead of a hardcoded filter.
- Why web and catalog channels follow the same pattern and are left as an exercise.

**Checkpoint:** the group agrees on the plan and the grain of each model.

---

## Part 3: Build it with best practices (45 min)

Ask CoCo to build the plan, then check the result against this list. Each item says what to look for and where it appears in the reference project.

### 3.1 Prompt

> Build the approved plan in a dbt project folder. Deploy it as a dbt project object in DBT101_WORKSHOP.DBT_DEV, then build for the default window and report test results. Put each business rule in one macro, cast every mart column explicitly, and use the start_date and end_date variables for all fact windows.

### 3.2 Best practice checklist

| # | Practice | What to check | Reference |
| --- | --- | --- | --- |
| 1 | **Layer your models** | Staging renames and casts only. Business logic lives in marts or intermediates | `models/staging`, `models/marts` |
| 2 | **Window the huge tables** | Every fact model filters on the date key through one macro. Window comes from vars, not literals | `macros/date_window.sql`, `dbt_project.yml` vars |
| 3 | **One rule, one place** | Price band, age band, safe divide are macros, not repeated `CASE` blocks | `macros/business_rules.sql` |
| 4 | **Declare the grain** | Each model has a comment and a uniqueness test on its grain | `fct_store_sales.sql`, `assert_unique_sales_grain.sql` |
| 5 | **Cast explicitly in marts** | Types are set, so downstream tools and comparisons are stable | every `models/marts/*.sql` |
| 6 | **Incremental with a real key** | `merge` on the grain columns, so reruns do not duplicate | `fct_store_sales.sql` config |
| 7 | **Test the relationships** | Facts to dimensions with `relationships`, keys with `not_null` and `unique` | `models/marts/_marts.yml` |
| 8 | **Prove it matches the source** | A singular test compares row count and net paid to the source for the window | `tests/assert_sales_match_source.sql` |
| 9 | **Work in dev, on a small warehouse** | Dev schema, XS warehouse, resource monitor | Step 0.3, `dbt_projects_profiles.yml` |
| 10 | **Treat test failures as findings** | Investigate before silencing a test | see 3.3 |

### 3.3 Two things that will happen to you

**A test fails on real data.** Build the project as written and `not_null_mart_daily_store_performance_store_sk` fails with 7 rows, one per day. The cause is a source rule: some sales have no store. Decide on purpose what to do (exclude them from a store mart, or map them to an "unknown store" row) and document it. The reference project excludes them and says so in a comment. Do not just delete the test.

**A cast silently changes the math.** In Snowflake, `::` binds tighter than `/`. This line casts only the denominator:

```sql
sum(a) / nullif(sum(b), 0)::number(9,4)      -- wrong: casts the divisor
(sum(a) / nullif(sum(b), 0))::number(9,4)    -- right
```

It surfaced here as `Number out of representable range` on a rate column. A macro that returns an expression must wrap it in parentheses, which is what `safe_divide()` does.

**Checkpoint:** `dbt build` finishes with 38 passing results: 15 models (8 staging views, 7 marts) and 23 tests.

---

## Part 4: Run, verify, and extend (20 min)

### 4.1 Deploy and run

```bash
cd workshop/dbt101/tpcds_refined
snow dbt deploy tpcds_refined --source . --database DBT101_WORKSHOP --schema DBT_DEV
snow dbt execute --database DBT101_WORKSHOP --schema DBT_DEV tpcds_refined build
```

Always pass `--database` and `--schema` on deploy, and use `--full-refresh` after changing incremental logic.

Change the window without editing a file:

```bash
snow dbt execute --database DBT101_WORKSHOP --schema DBT_DEV tpcds_refined build \
  --vars '{"start_date":"2002-02-01","end_date":"2002-02-07"}'
```

With incremental merge, a new window adds rows and a rerun of the same window changes nothing.

### 4.2 Look at the result

```sql
SELECT date_day, COUNT(*) AS stores, SUM(net_sales) AS net_sales, AVG(return_rate) AS avg_return_rate
FROM DBT101_WORKSHOP.DBT_DEV.MART_DAILY_STORE_PERFORMANCE
GROUP BY 1 ORDER BY 1;
```

The reference build produces 5,250 store-day rows for 2002-01-01 to 2002-01-07 (dimension `dim_customer` has all 65 million customers).

### 4.3 What it cost

```sql
SELECT ROUND(SUM(credits_used), 3) AS credits
FROM TABLE(DBT101_WORKSHOP.INFORMATION_SCHEMA.WAREHOUSE_METERING_HISTORY(
  DATE_RANGE_START => DATEADD(hour, -2, CURRENT_TIMESTAMP()), WAREHOUSE_NAME => 'DBT101_XS_WH'));
```

CoCo's own token usage is in `SNOWFLAKE.ACCOUNT_USAGE.SNOWFLAKE_COCO_USAGE_HISTORY` (up to an hour behind).

### 4.4 Stretch exercises

1. Add the **web channel**: `stg_web_sales`, `fct_web_sales`, and a `mart_daily_channel_performance` that unions store and web.
2. Add a `dim_customer` test that checks `age_band` coverage, and decide how to handle null birth years.
3. Schedule the build with a Snowflake task running `EXECUTE DBT PROJECT`.
4. Ask CoCo to review your project against the checklist in 3.2 and list gaps.
5. Generate docs and lineage with `docs generate` on the deployed project.
