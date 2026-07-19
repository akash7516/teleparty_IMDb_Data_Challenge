"""
load_to_olap.py
-----------------
Loads the partitioned Parquet lake produced by spark/etl_job.py into
ClickHouse.

What it does:
  1. Applies the DDL in clickhouse/ddl/*.sql (idempotent -- CREATE ... IF NOT
     EXISTS -- so it's safe to re-run).
  2. Opens each Parquet dataset with pyarrow's Hive-style partition
     discovery. This matters: when Spark writes with `.partitionBy(...)`,
     the partition column values (title_type, decade) live ONLY in the
     directory names (e.g. title_type=movie/decade=1990/part-...parquet),
     not inside the Parquet file bytes themselves. `partitioning="hive"`
     tells pyarrow to reconstruct those columns from the folder structure.
  3. Streams the data into ClickHouse in batches via the native Python
     client, rather than loading the whole dataset into memory at once.

Usage:
    pip install -r requirements.txt
    python clickhouse/load_to_olap.py --lake-path ./data/lake --all
    python clickhouse/load_to_olap.py --lake-path ./data/lake --table fact_titles
"""
import argparse
import os
import time

import clickhouse_connect
import pandas as pd
import pyarrow.dataset as ds

DDL_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ddl")

# Column order here MUST match the column order in the corresponding
# CREATE TABLE statement, since we insert positionally.
TABLE_CONFIG = {
    "fact_titles": {
        "lake_subdir": "fact_titles",
        "columns": [
            "tconst", "title_type", "primary_title", "original_title", "is_adult",
            "start_year", "end_year", "runtime_minutes", "genres", "primary_genre",
            "average_rating", "num_votes", "decade", "ingestion_date",
        ],
        "int_cols": ["start_year", "end_year", "runtime_minutes", "num_votes", "decade"],
        "bool_cols": ["is_adult"],
    },
    "dim_names": {
        "lake_subdir": "dim_names",
        "columns": [
            "nconst", "primary_name", "birth_year", "death_year",
            "primary_profession", "known_for_titles",
        ],
        "int_cols": ["birth_year", "death_year"],
        "bool_cols": [],
    },
    "fact_title_principals": {
        "lake_subdir": "fact_title_principals",
        "columns": [
            "tconst", "credit_ordering", "nconst", "category", "job", "characters",
            "primary_title", "title_type", "decade",
        ],
        "int_cols": ["credit_ordering", "decade"],
        "bool_cols": [],
    },
    "fact_title_akas": {
        "lake_subdir": "fact_title_akas",
        "columns": [
            "tconst", "aka_ordering", "aka_title", "region", "language", "types",
            "attributes", "is_original_title", "original_primary_title", "title_type",
        ],
        "int_cols": ["aka_ordering"],
        "bool_cols": ["is_original_title"],
    },
}


def get_client():
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
        port=int(os.environ.get("CLICKHOUSE_HTTP_PORT", 8123)),
        username=os.environ.get("CLICKHOUSE_USER", "default"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", ""),
    )


def apply_ddl(client):
    for fname in sorted(os.listdir(DDL_DIR)):
        if not fname.endswith(".sql"):
            continue
        sql_text = open(os.path.join(DDL_DIR, fname)).read()
        for stmt in filter(None, (s.strip() for s in sql_text.split(";"))):
            client.command(stmt)
        print(f"[DDL] applied {fname}")


def _coerce(df, cfg):
    """Parquet -> pandas leaves nullable ints as float64 (NaN for null),
    which ClickHouse's Nullable(UIntXX) columns reject. Convert to pandas'
    nullable Int64 dtype, then swap NaN/pd.NA for real None so the client
    inserts SQL NULL instead of erroring."""
    for col in cfg["int_cols"]:
        df[col] = pd.array(df[col], dtype="Int64")
    for col in cfg["bool_cols"]:
        df[col] = df[col].fillna(False).astype(int)
    return df.where(pd.notnull(df), None)


def load_table(client, lake_path, table_name, database, batch_size=100_000):
    cfg = TABLE_CONFIG[table_name]
    full_path = os.path.join(lake_path, cfg["lake_subdir"])
    dataset = ds.dataset(full_path, format="parquet", partitioning="hive")

    print(f"[LOAD] scanning {full_path} ...")
    total, t0 = 0, time.time()
    for batch in dataset.to_batches(batch_size=batch_size):
        df = batch.to_pandas()
        df = df[cfg["columns"]]
        df = _coerce(df, cfg)
        client.insert_df(f"{database}.{table_name}", df)
        total += len(df)
        print(f"  ... {total:,} rows inserted", end="\r")

    elapsed = time.time() - t0
    print(f"\n[LOAD] {table_name}: {total:,} rows in {elapsed:.1f}s "
          f"({total / elapsed:,.0f} rows/sec)" if elapsed > 0 else f"\n[LOAD] {table_name}: {total:,} rows")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake-path", default="./data/lake")
    parser.add_argument("--database", default="imdb_olap")
    parser.add_argument("--table", choices=list(TABLE_CONFIG.keys()))
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--skip-ddl", action="store_true")
    args = parser.parse_args()

    if not args.table and not args.all:
        raise SystemExit("Pass --table <name> or --all")

    client = get_client()
    if not args.skip_ddl:
        apply_ddl(client)

    tables = list(TABLE_CONFIG.keys()) if args.all else [args.table]
    for t in tables:
        load_table(client, args.lake_path, t, args.database)


if __name__ == "__main__":
    main()
