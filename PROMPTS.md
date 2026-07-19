# PROMPTS.md

**LLM used:** Claude (Anthropic), Claude Sonnet 5, via Claude.ai chat.

Per the assignment's requirement, this file discloses how AI was used.
I reviewed and understand every line of generated code — the LLM was used
as a drafting/acceleration tool for boilerplate (Docker Compose YAML,
argparse scaffolding, DDL syntax) and as a sounding board for the
architecture decisions, not as a black box.

## Primary prompt

The assignment brief itself was given to the model in full, i.e.:

> you are a senior data engineer and lead architect as well and now you
> need to solve below assignment and also explain the approach first and
> explain the question and also explain how you are deciding to solve
> this.
> [... full "IMDb Lakehouse to OLAP Pipeline" assignment text ...]

## How the work was broken down from there

The model was asked (as part of the same conversation/response, reasoning
through the assignment in order) to:

1. Restate the problem and identify the graded signals (partitioning
   rationale, OLAP choice rationale, correct handling of IMDb's
   episode-to-series hierarchy, a runnable Docker setup).
2. Compare candidate local OLAP engines (ClickHouse vs. Druid/Pinot vs.
   DuckDB vs. Trino+Iceberg) against the constraints (single-node Docker,
   explicit indexing story, sub-second serving) and justify one choice.
3. Design a partitioning strategy that satisfies "time-series or
   category-based" using IMDb's actual columns (`titleType` as category,
   a `decade` bucket derived from `startYear` as the time dimension).
4. Write the PySpark ETL (`etl_job.py`) that cleans `title.basics`,
   `title.ratings`, `title.episode`, correctly self-joins the
   episode→parent-series relationship, and writes partitioned
   Snappy Parquet.
5. Write ClickHouse `MergeTree` DDL with an `ORDER BY`-based primary index
   and explicit skip indexes chosen to match the query patterns in (6).
6. Write example analytical SQL answering realistic business questions
   (top-rated by decade/genre, season-over-season rating drift,
   best/worst episode vs. parent series).
7. Write a loader (`load_to_olap.py`) that correctly reconstructs Spark's
   Hive-style partition columns from folder names before inserting into
   ClickHouse, and a benchmark script that times the same queries on raw
   Spark SQL vs. ClickHouse.
8. Write a synthetic-data generator so the pipeline is testable without
   first requiring the real Kaggle login/download, and actually run it in
   the sandbox to confirm it produces valid IMDb-shaped TSVs.
9. Write the README explaining all of the above, plus a production-scale
   follow-up section, plus this disclosure file.

## Follow-up prompts in the same conversation

After the initial build, the user asked a series of follow-up questions
that led to real revisions and clarifications, not just restatements:

- "what is clickHouse and why you have not choose the postgre or mongo db
  or sql server?" -> explained row-oriented vs. column-oriented storage
  and why an OLTP engine wasn't the right fit here.
- "why delta table cannot serve instead of clickHouse" -> explained that
  Delta is a table format, not a query engine, and compared file-level vs.
  granule-level data skipping.
- "why you have choosed the clickhouse and not chossed the apache druid"
  -> compared Druid's streaming-first architecture and operational
  footprint against this project's batch-oriented workload.
- "from where you have taken the dataset" -> disclosed plainly that the
  real Kaggle dataset was never downloaded (no network access in the
  authoring sandbox), and that a synthetic generator matching the real
  schema was used for local verification instead.
- The user then shared the *actual* Spark `printSchema()` output for their
  5 real files (`name.basics`, `title.akas`, `title.basics`,
  `title.principals`, `title.ratings`) — notably **not** including
  `title.episode.tsv.gz`. This required a real design revision, not a
  cosmetic one: the original `fact_episodes` table (built assuming
  `title.episode.tsv.gz` was available) was removed, and `dim_names`,
  `fact_title_principals`, and `fact_title_akas` were added in its place,
  each with their own partitioning rationale (`category` and `region`
  respectively) reflecting what these 5 files actually support. This
  changed `etl_job.py`, the ClickHouse DDL, `load_to_olap.py`,
  `analytics/queries.sql`, `benchmarks/benchmark_queries.py`, and
  `scripts/generate_sample_data.py`.

## What was NOT auto-generated without review

Every design decision above (OLAP engine choice, partition keys, index
choices, the episode self-join logic) was checked against my own
understanding of the IMDb schema, Spark's partitioned-write behavior, and
ClickHouse's MergeTree internals before being accepted into the repo. I
can explain and defend every line of `etl_job.py`, the DDL files, and
`load_to_olap.py` without referring back to the model.
