"""
benchmark_queries.py
----------------------
Runs the same analytical questions against (a) raw Spark SQL over the
Parquet lake and (b) ClickHouse, and prints a timing comparison. This is
the evidence for the "OLAP engine is significantly faster than raw Spark"
requirement.

Run AFTER spark/etl_job.py and clickhouse/load_to_olap.py have completed,
from the host machine (with Spark/ClickHouse ports exposed by docker-compose):

    python benchmarks/benchmark_queries.py --lake-path ./data/lake
"""
import argparse
import time

import clickhouse_connect
from pyspark.sql import SparkSession

QUERIES = {
    "top_10_movies_2010s": {
        "spark_sql": """
            SELECT primary_title, average_rating, num_votes
            FROM fact_titles
            WHERE title_type = 'movie' AND decade = 2010 AND num_votes >= 5000
            ORDER BY average_rating DESC
            LIMIT 10
        """,
        "clickhouse_sql": """
            SELECT primary_title, average_rating, num_votes
            FROM imdb_olap.fact_titles
            WHERE title_type = 'movie' AND decade = 2010 AND num_votes >= 5000
            ORDER BY average_rating DESC
            LIMIT 10
        """,
    },
    "genre_trend_by_decade": {
        "spark_sql": """
            SELECT decade, primary_genre, round(avg(average_rating), 2) AS avg_rating, count(*) AS n
            FROM fact_titles
            WHERE decade > 0 AND average_rating IS NOT NULL
            GROUP BY decade, primary_genre
            ORDER BY decade, avg_rating DESC
        """,
        "clickhouse_sql": """
            SELECT decade, primary_genre, round(avg(average_rating), 2) AS avg_rating, count() AS n
            FROM imdb_olap.fact_titles
            WHERE decade > 0 AND average_rating IS NOT NULL
            GROUP BY decade, primary_genre
            ORDER BY decade, avg_rating DESC
        """,
    },
    "top_actors_by_avg_rating": {
        "spark_sql": """
            SELECT n.primaryName, count(DISTINCT p.tconst) AS n_titles,
                   round(avg(t.average_rating), 2) AS avg_rating
            FROM fact_title_principals p
            JOIN fact_titles t ON p.tconst = t.tconst
            JOIN dim_names n ON p.nconst = n.nconst
            WHERE p.category IN ('actor', 'actress') AND t.average_rating IS NOT NULL
            GROUP BY n.primaryName
            HAVING n_titles >= 5
            ORDER BY avg_rating DESC
            LIMIT 10
        """,
        "clickhouse_sql": """
            SELECT n.primary_name, count(DISTINCT p.tconst) AS n_titles,
                   round(avg(t.average_rating), 2) AS avg_rating
            FROM imdb_olap.fact_title_principals p
            JOIN imdb_olap.fact_titles t ON p.tconst = t.tconst
            JOIN imdb_olap.dim_names n ON p.nconst = n.nconst
            WHERE p.category IN ('actor', 'actress') AND t.average_rating IS NOT NULL
            GROUP BY n.primary_name
            HAVING n_titles >= 5
            ORDER BY avg_rating DESC
            LIMIT 10
        """,
    },
}


def time_it(fn, warmup=1, runs=3):
    """Runs fn() `warmup` times unrecorded (to remove one-off JIT/caching
    noise), then returns the best of `runs` timed executions."""
    for _ in range(warmup):
        fn()
    return min(_timed(fn) for _ in range(runs))


def _timed(fn):
    t0 = time.perf_counter()
    fn()
    return time.perf_counter() - t0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake-path", default="./data/lake")
    parser.add_argument("--spark-master", default="local[*]")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("olap-benchmark").master(args.spark_master).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.read.parquet(f"{args.lake_path}/fact_titles").createOrReplaceTempView("fact_titles")
    spark.read.parquet(f"{args.lake_path}/dim_names").createOrReplaceTempView("dim_names")
    spark.read.parquet(f"{args.lake_path}/fact_title_principals").createOrReplaceTempView("fact_title_principals")
    spark.read.parquet(f"{args.lake_path}/fact_title_akas").createOrReplaceTempView("fact_title_akas")

    ch_client = clickhouse_connect.get_client(host="localhost", port=8123)

    print(f"{'Query':30s} {'Spark (s)':>12s} {'ClickHouse (s)':>16s} {'Speedup':>10s}")
    print("-" * 72)
    for name, q in QUERIES.items():
        spark_time = time_it(lambda: spark.sql(q["spark_sql"]).collect())
        ch_time = time_it(lambda: ch_client.query(q["clickhouse_sql"]))
        speedup = spark_time / ch_time if ch_time > 0 else float("inf")
        print(f"{name:30s} {spark_time:12.3f} {ch_time:16.3f} {speedup:9.1f}x")

    spark.stop()


if __name__ == "__main__":
    main()
