# IMDb Lakehouse → OLAP Pipeline

A local pipeline that takes the raw IMDb non-commercial dataset, cleans and
partitions it with PySpark, and serves it for sub-second analytics out of
ClickHouse.

```
IMDb dataset (5 TSV.gz files)
        │
        ▼
┌───────────────────────┐
│   Spark Master +      │   etl_job.py: clean, cast types, join,
│   2x Spark Worker      │   derive title_type / decade / category,
│   (docker-compose)     │   write Snappy Parquet partitioned by those keys
└───────────┬───────────┘
            ▼
   data/lake/fact_titles/title_type=.../decade=.../*.parquet
   data/lake/dim_names/*.parquet
   data/lake/fact_title_principals/category=.../*.parquet
   data/lake/fact_title_akas/region=.../*.parquet
            │
            ▼   load_to_olap.py (pyarrow hive-partition read → batched insert)
┌───────────────────────┐
│      ClickHouse        │   MergeTree tables, partitioned + sparse-indexed
│      (docker-compose)  │   to match the query patterns analysts actually run
└───────────┬───────────┘
            ▼
   analytics/queries.sql  /  BI tool / dashboards (sub-second)
```

## 1. What this is solving

Teleparty analysts need to slice hundreds of millions of viewing-adjacent
rows (here: IMDb titles/ratings/cast-crew/regional-titles as a stand-in
dataset) in sub-second time. Spark is excellent at large, one-shot batch
transforms but pays JVM/scheduling/shuffle overhead on every query — it's
not built for repeated, ad-hoc "top actors by rating" style slicing. The
fix used across the industry is a two-tier design: **Spark owns cleaning
and partitioning ("the Lake"); a columnar OLAP engine owns serving ("the
Warehouse")**. This repo implements exactly that split.

## 2. Repository layout

```
docker-compose.yml          Spark master/worker cluster + ClickHouse
spark/etl_job.py            PySpark transformation → partitioned Parquet
clickhouse/ddl/*.sql        OLAP table DDL (partitioning + indexes)
clickhouse/load_to_olap.py  Loads the Parquet lake into ClickHouse
analytics/queries.sql       Example business-question SQL
benchmarks/benchmark_queries.py   Spark SQL vs ClickHouse timing comparison
scripts/generate_sample_data.py   Synthetic IMDb-schema sample for fast local testing
scripts/run_pipeline.sh     One-shot end-to-end runner
data/raw/                   Put the real IMDb .tsv.gz files here
data/sample/                Synthetic sample data lands here
data/lake/                  Parquet output lands here
```

## 3. Data source and scope

The source is the IMDb non-commercial dataset (available directly at
https://datasets.imdbws.com/, and mirrored on
[Kaggle](https://www.kaggle.com/datasets/ashirwadsangwan/imdb-dataset),
login required to download there). This pipeline was built against the
**five files actually provided for this project** — note that
`title.episode.tsv.gz` is *not* one of them, so there is intentionally no
series/episode fact table here:

| File | Used for |
|---|---|
| `title.basics.tsv.gz` | title, type, year, runtime, genres |
| `title.ratings.tsv.gz` | average rating, vote count |
| `title.akas.tsv.gz` | alternate titles by region/language |
| `title.principals.tsv.gz` | cast/crew credited per title |
| `name.basics.tsv.gz` | person metadata (actors, directors, writers, ...) |

**Note on running this yourself:** downloading and running the full
2GB+ dataset requires Docker and disk/network access this authoring
environment doesn't have. Every script reads/writes the same file names
and folder structure regardless of whether the data is real or synthetic,
so nothing changes once you drop the real files into `data/raw/` — just
point `--input` at that folder instead of `data/sample`.
`scripts/generate_sample_data.py` produces a schema-accurate synthetic
sample of all five files (verified to run in this repo) so you can
validate the whole pipeline in seconds before running against the real
data.

## 4. Transformation logic (`spark/etl_job.py`)

- **Explicit schemas, no `inferSchema`** — avoids a second full-file scan
  and lets us control exactly how each column is cast.
- **Null handling** — IMDb encodes missing values as the literal string
  `\N`; read via `.option("nullValue", "\\N")` so they become real nulls,
  not the string `"\N"`.
- **Type casting** — years/runtime/votes to ints, rating to float,
  `isAdult`/`isOriginalTitle` to boolean, `genres`/`types`/`attributes`/
  `primaryProfession`/`knownForTitles` split into arrays.
- **Year sanity-guard** — years outside 1874–2030 are nulled out rather
  than trusted, since raw IMDb data has occasional corrupt entries.
- **Denormalizing for the OLAP layer** — `fact_title_principals` and
  `fact_title_akas` each join back to `title.basics` once during the
  Spark stage to carry `primary_title`/`title_type`/`decade` onto every
  credit/aka row. That's a deliberate choice: it means the common
  analytical queries (top actors by rating, regional footprint by title
  type) don't need a runtime join in ClickHouse for the common case, at
  the cost of some duplicated title metadata — a standard OLAP tradeoff
  (storage is cheap, join latency isn't).
- **Output**: four Snappy Parquet datasets — `fact_titles`, `dim_names`,
  `fact_title_principals`, `fact_title_akas`.

### Partitioning strategy

| Table | Partition by | Why |
|---|---|---|
| `fact_titles` | `title_type`, `decade` | Combines a **category** key (movie/tvSeries/short/...) with a **time-series** key (decade derived from `startYear`). Cardinality stays bounded (~10 types × ~14 decades ≈ 140 partitions) — high enough to prune effectively, low enough to avoid the "too many small files" problem. |
| `fact_title_principals` | `category` | `category` (actor, director, writer, producer, ...) is a naturally low-cardinality (~12 value) column that's exactly what analysts filter on ("all directors", "all actors"). This is IMDb's largest file in the real dataset, so partitioning it well matters most. |
| `fact_title_akas` | `region` | Region code is the dimension analysts actually filter by ("titles localized for France", "regional footprint of this title"). A few hundred codes is a bounded, categorical partition key — in a production run you'd coalesce long-tail regions into an `OTHER` bucket to cap it further. |
| `dim_names` | *(none)* | A lookup dimension queried by point-lookup or join (`nconst`), not by scan — partitioning it would multiply file count with no pruning benefit. |

Note that three different tables use three different partition keys, each
chosen for that table's own access pattern rather than copying one scheme
everywhere — that's deliberate, not inconsistency.

## 5. OLAP engine choice: ClickHouse

| Engine | Why not (for this use case) |
|---|---|
| Apache Druid / Pinot | Genuinely excellent at this workload at scale, but need ZooKeeper plus multiple node roles (coordinator/broker/historical/middle-manager) and are built around continuous streaming ingestion — this pipeline's data arrives as a daily Spark batch, not a Kafka stream, so Druid's headline strength isn't being exercised. |
| DuckDB | Extremely fast, zero-ops — but it's an embedded, in-process engine, not a client-server "OLAP engine" you load a lake into and query from other tools/dashboards. |
| Delta Lake (on Spark) | Adds ACID/versioning to Parquet, but it's a table *format*, not a query engine — you still query it through Spark, so the per-query JVM/scheduling overhead and coarser file-level (not row-granule) data skipping remain. |
| Trino + Iceberg | Great for federated queries across many sources, but the query engine itself doesn't own storage/indexing the way MergeTree does. |
| **ClickHouse** | Single container to stand up, genuine columnar + vectorized execution, and — critically for the "indexes or primary keys" requirement — `MergeTree` gives an explicit, tunable **sparse primary index** (the `ORDER BY` clause) plus **skip indexes** (`minmax`, `set`, `bloom_filter`) designed deliberately around each table's own query pattern. |

**Why it's faster than Spark (or Delta-on-Spark) for these queries, concretely:**
- No JVM startup/scheduling overhead per query (Spark pays this even for a `LIMIT 10`).
- Columnar storage + vectorized execution reads only the columns a query touches, not full rows.
- The `MergeTree` sparse index (one entry per 8,192-row granule) plus partition pruning means a query like "top actors by rating" or "titles by region" often only scans the relevant partitions instead of the whole table.
- `LowCardinality(String)` dictionary-encodes `title_type`/`category`/`region`, and skip indexes (`minmax` on `average_rating`/`num_votes`, `bloom_filter` on `nconst`) let ClickHouse skip whole granules that can't match a filter without reading them.

Run `benchmarks/benchmark_queries.py` to get an actual timing table on your
machine — see §7.

## 6. OLAP schema (`clickhouse/ddl/`)

- `fact_titles` — `PARTITION BY (title_type, decade)`, `ORDER BY (title_type, decade, num_votes, tconst)` (this ordering **is** the primary key in ClickHouse), plus `minmax` skip indexes on `average_rating`/`num_votes` and a `set` index on `primary_genre`.
- `dim_names` — no partition, `ORDER BY nconst` — a plain lookup dimension.
- `fact_title_principals` — `PARTITION BY category`, `ORDER BY (category, tconst, credit_ordering)`, plus a `bloom_filter` skip index on `nconst` for "all titles this person is credited on" lookups.
- `fact_title_akas` — `PARTITION BY region`, `ORDER BY (region, tconst, aka_ordering)`, plus a `set` skip index on `language`.

Full DDL with inline rationale comments is in `clickhouse/ddl/02_fact_titles.sql` through `05_fact_title_akas.sql`.

This forms a small star schema: `fact_titles` at the center, `dim_names`
as a person dimension, and `fact_title_principals` as the bridge table
connecting the two (many-to-many: one title has many people, one person
has many titles). `fact_title_akas` hangs off `fact_titles` as a
one-to-many satellite for regional/language variants.

## 7. How to run it

**Prerequisites:** Docker + Docker Compose, Python 3.10+.

```bash
# 0. Set up a local venv (host-side, for the loader/benchmark scripts)
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 1a. Fast path — synthetic sample, no download needed
python3 scripts/generate_sample_data.py --out data/sample

# 1b. Real path — get the 5 real files (from datasets.imdbws.com or the
#     Kaggle mirror) into data/raw/: title.basics.tsv.gz,
#     title.ratings.tsv.gz, title.akas.tsv.gz, title.principals.tsv.gz,
#     name.basics.tsv.gz

# 2. Start the cluster
docker compose up -d
# Spark UI: http://localhost:8080   ClickHouse HTTP: http://localhost:8123

# 3. Run the ETL job inside the Spark cluster
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/etl_job.py \
  --input /data/sample --output /data/lake
#   (swap /data/sample for /data/raw for the real dataset)

# 4. Load the Parquet lake into ClickHouse
python3 clickhouse/load_to_olap.py --lake-path ./data/lake --all

# 5. Query it
docker exec -it clickhouse clickhouse-client --database imdb_olap
#   or run analytics/queries.sql directly

# 6. Benchmark Spark vs. ClickHouse
python3 benchmarks/benchmark_queries.py --lake-path ./data/lake
```

Or just run `bash scripts/run_pipeline.sh` to do steps 1–6 in one go
against the synthetic sample.

**Verification note:** this environment I authored the code in had no
Docker and no network access, so I could not execute `docker compose up`,
the Spark job, or the ClickHouse load here. I did verify
`generate_sample_data.py` end-to-end (it's pure standard library — no
Spark/network dependency) and confirmed it produces correctly-shaped
files for all five IMDb tables, matching the real schema you get from
`printSchema()` on each. The Spark and ClickHouse code follows documented
PySpark 3.5 / ClickHouse 24.x APIs; please run the full stack on your
machine to get real benchmark numbers, and treat this as a strong,
reviewable first draft rather than a "tested in production" claim.

## 8. What I'd change for real production scale (100M+ rows, daily loads)

- Land raw + Parquet in S3/GCS rather than local disk; add a metadata
  catalog (Iceberg or Hive Metastore) so schema evolution doesn't break
  downstream readers.
- Move the fact tables to a ClickHouse `ReplicatedMergeTree` cluster
  (2–3 shards) fronted by a `Distributed` table, so ingestion and
  queries scale horizontally instead of living on one node.
- Add `TTL` clauses to age out or downsample old partitions, and
  materialized views for the heaviest recurring aggregations (e.g. daily
  "top rated by genre") so common dashboard queries hit a pre-aggregated
  table instead of raw rows.
- Coalesce long-tail `region` values in `fact_title_akas` into an `OTHER`
  bucket to bound partition count as more regions appear in real data.
- Replace the batch daily Spark job with incremental/CDC ingestion where
  the source supports it, so partitions aren't fully rewritten every run.
- Add data-quality checks (e.g. Great Expectations) as a gate between the
  Spark write and the ClickHouse load.

## 9. AI/LLM usage disclosure

Built with AI assistance — see `PROMPTS.md` for the full prompt log and
the LLM used, per the assignment's disclosure requirement.
