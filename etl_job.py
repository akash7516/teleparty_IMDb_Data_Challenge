"""
etl_job.py
-----------
PySpark ETL job that transforms the five raw IMDb non-commercial dataset
files actually available in this project into four analytics-ready,
Snappy-compressed, partitioned Parquet datasets:

    Input files:
        title.basics.tsv.gz        -> title metadata
        title.ratings.tsv.gz       -> rating + vote count per title
        title.akas.tsv.gz          -> alternate titles by region/language
        title.principals.tsv.gz    -> cast/crew appearances per title
        name.basics.tsv.gz         -> person (cast/crew) metadata

    Output datasets:
        fact_titles              one row per title (basics + ratings),
                                  partitioned by (title_type, decade)
        dim_names                one row per person, unpartitioned
                                  (a lookup dimension, not a scan-heavy fact)
        fact_title_principals    one row per (title, person, credited role),
                                  partitioned by category (actor, director, ...)
        fact_title_akas          one row per alternate title,
                                  partitioned by region

Note: title.episode.tsv.gz is NOT part of this dataset, so there is no
series/episode fact table here -- the schema below matches what these five
source files actually contain.

Run inside the Spark cluster:

    docker exec spark-master spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark-apps/etl_job.py \
        --input /data/sample --output /data/lake

Run locally (no cluster, e.g. for a quick sanity check):

    spark-submit spark/etl_job.py --input data/sample --output data/lake
"""

import argparse

from pyspark.sql import SparkSession, functions as F, types as T


# ---------------------------------------------------------------------------
# Explicit schemas. We deliberately avoid inferSchema=True:
#   - it forces Spark to scan each file twice (costly at multi-GB scale)
#   - IMDb ships nulls as the literal string "\N", handled via `nullValue`
#     rather than trusting type inference to guess it right per column
# ---------------------------------------------------------------------------
TITLE_BASICS_SCHEMA = T.StructType([
    T.StructField("tconst", T.StringType(), False),
    T.StructField("titleType", T.StringType(), True),
    T.StructField("primaryTitle", T.StringType(), True),
    T.StructField("originalTitle", T.StringType(), True),
    T.StructField("isAdult", T.StringType(), True),
    T.StructField("startYear", T.StringType(), True),
    T.StructField("endYear", T.StringType(), True),
    T.StructField("runtimeMinutes", T.StringType(), True),
    T.StructField("genres", T.StringType(), True),
])

TITLE_RATINGS_SCHEMA = T.StructType([
    T.StructField("tconst", T.StringType(), False),
    T.StructField("averageRating", T.StringType(), True),
    T.StructField("numVotes", T.StringType(), True),
])

TITLE_AKAS_SCHEMA = T.StructType([
    T.StructField("titleId", T.StringType(), False),
    T.StructField("ordering", T.StringType(), True),
    T.StructField("title", T.StringType(), True),
    T.StructField("region", T.StringType(), True),
    T.StructField("language", T.StringType(), True),
    T.StructField("types", T.StringType(), True),
    T.StructField("attributes", T.StringType(), True),
    T.StructField("isOriginalTitle", T.StringType(), True),
])

TITLE_PRINCIPALS_SCHEMA = T.StructType([
    T.StructField("tconst", T.StringType(), False),
    T.StructField("ordering", T.StringType(), True),
    T.StructField("nconst", T.StringType(), True),
    T.StructField("category", T.StringType(), True),
    T.StructField("job", T.StringType(), True),
    T.StructField("characters", T.StringType(), True),
])

NAME_BASICS_SCHEMA = T.StructType([
    T.StructField("nconst", T.StringType(), False),
    T.StructField("primaryName", T.StringType(), True),
    T.StructField("birthYear", T.StringType(), True),
    T.StructField("deathYear", T.StringType(), True),
    T.StructField("primaryProfession", T.StringType(), True),
    T.StructField("knownForTitles", T.StringType(), True),
])


def read_tsv(spark, path, schema):
    return (
        spark.read.option("sep", "\t")
        .option("header", True)
        .option("nullValue", "\\N")
        .schema(schema)
        .csv(path)
    )


# ---------------------------------------------------------------------------
# Cleaning
# ---------------------------------------------------------------------------

def clean_title_basics(df):
    return (
        df.dropDuplicates(["tconst"])
        .filter(F.col("tconst").isNotNull() & F.col("titleType").isNotNull())
        .withColumn("isAdult", (F.col("isAdult") == "1").cast("boolean"))
        .withColumn("startYear", F.col("startYear").cast("int"))
        .withColumn("endYear", F.col("endYear").cast("int"))
        .withColumn("runtimeMinutes", F.col("runtimeMinutes").cast("int"))
        .withColumn(
            "genres",
            F.when(F.col("genres").isNotNull(), F.split(F.col("genres"), ","))
             .otherwise(F.array()),
        )
        .withColumn("primary_genre", F.coalesce(F.col("genres")[0], F.lit("Unknown")))
        # guard against corrupt / placeholder years outside a sane range
        .withColumn(
            "startYear",
            F.when((F.col("startYear") >= 1874) & (F.col("startYear") <= 2030), F.col("startYear")),
        )
        .withColumn(
            "decade",
            F.when(F.col("startYear").isNotNull(), (F.floor(F.col("startYear") / 10) * 10).cast("int"))
             .otherwise(F.lit(0)),  # 0 = unknown / unreleased bucket
        )
    )


def clean_title_ratings(df):
    return (
        df.dropDuplicates(["tconst"])
        .withColumn("averageRating", F.col("averageRating").cast("float"))
        .withColumn("numVotes", F.col("numVotes").cast("int"))
        .filter(F.col("numVotes").isNotNull() & (F.col("numVotes") > 0))
    )


def clean_title_akas(df):
    return (
        df.filter(F.col("titleId").isNotNull())
        .withColumn("ordering", F.col("ordering").cast("int"))
        .withColumn("isOriginalTitle", (F.col("isOriginalTitle") == "1").cast("boolean"))
        # types/attributes CAN carry multiple comma-separated values per IMDb's
        # own docs, even though in practice it's usually one -- split defensively
        .withColumn(
            "types",
            F.when(F.col("types").isNotNull(), F.split(F.col("types"), ",")).otherwise(F.array()),
        )
        .withColumn(
            "attributes",
            F.when(F.col("attributes").isNotNull(), F.split(F.col("attributes"), ",")).otherwise(F.array()),
        )
        .withColumn("region", F.coalesce(F.col("region"), F.lit("UNK")))
    )


def clean_title_principals(df):
    return (
        df.filter(F.col("tconst").isNotNull() & F.col("nconst").isNotNull())
        .withColumn("ordering", F.col("ordering").cast("int"))
        .withColumn("category", F.coalesce(F.col("category"), F.lit("unknown")))
    )


def clean_name_basics(df):
    return (
        df.dropDuplicates(["nconst"])
        .filter(F.col("nconst").isNotNull())
        .withColumn("birthYear", F.col("birthYear").cast("int"))
        .withColumn("deathYear", F.col("deathYear").cast("int"))
        .withColumn(
            "primaryProfession",
            F.when(F.col("primaryProfession").isNotNull(), F.split(F.col("primaryProfession"), ","))
             .otherwise(F.array()),
        )
        .withColumn(
            "knownForTitles",
            F.when(F.col("knownForTitles").isNotNull(), F.split(F.col("knownForTitles"), ","))
             .otherwise(F.array()),
        )
    )


# ---------------------------------------------------------------------------
# Fact / dimension builders
# ---------------------------------------------------------------------------

def build_fact_titles(basics, ratings):
    return (
        basics.join(ratings, on="tconst", how="left")
        .select(
            "tconst",
            F.col("titleType").alias("title_type"),
            F.col("primaryTitle").alias("primary_title"),
            F.col("originalTitle").alias("original_title"),
            F.col("isAdult").alias("is_adult"),
            F.col("startYear").alias("start_year"),
            F.col("endYear").alias("end_year"),
            F.col("runtimeMinutes").alias("runtime_minutes"),
            "genres",
            "primary_genre",
            F.col("averageRating").alias("average_rating"),
            F.col("numVotes").alias("num_votes"),
            "decade",
        )
        .withColumn("ingestion_date", F.current_date())
    )


def build_dim_names(names):
    return names.select(
        "nconst",
        F.col("primaryName").alias("primary_name"),
        F.col("birthYear").alias("birth_year"),
        F.col("deathYear").alias("death_year"),
        F.col("primaryProfession").alias("primary_profession"),
        F.col("knownForTitles").alias("known_for_titles"),
    )


def build_fact_title_principals(principals, basics):
    """Denormalizes a bit of title context (title, type, decade) onto each
    credit row so common queries -- 'top actors by rated titles',
    'most-credited directors by decade' -- don't need a runtime join back
    to fact_titles for the common case."""
    title_ctx = basics.select(
        "tconst",
        F.col("primaryTitle").alias("primary_title"),
        F.col("titleType").alias("title_type"),
        "decade",
    )
    return (
        principals.join(title_ctx, on="tconst", how="inner")
        .select(
            "tconst",
            F.col("ordering").alias("credit_ordering"),
            "nconst",
            "category",
            "job",
            "characters",
            "primary_title",
            "title_type",
            "decade",
        )
    )


def build_fact_title_akas(akas, basics):
    title_ctx = basics.select(
        F.col("tconst"),
        F.col("primaryTitle").alias("original_primary_title"),
        F.col("titleType").alias("title_type"),
    )
    return (
        akas.join(title_ctx, akas.titleId == title_ctx.tconst, "inner")
        .select(
            F.col("titleId").alias("tconst"),
            F.col("ordering").alias("aka_ordering"),
            F.col("title").alias("aka_title"),
            "region",
            "language",
            "types",
            "attributes",
            F.col("isOriginalTitle").alias("is_original_title"),
            "original_primary_title",
            "title_type",
        )
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="Dir with the 5 raw IMDb .tsv(.gz) files")
    parser.add_argument("--output", required=True, help="Output dir for the Parquet lake")
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("imdb-lakehouse-etl")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    basics_raw = read_tsv(spark, f"{args.input}/title.basics.tsv.gz", TITLE_BASICS_SCHEMA)
    ratings_raw = read_tsv(spark, f"{args.input}/title.ratings.tsv.gz", TITLE_RATINGS_SCHEMA)
    akas_raw = read_tsv(spark, f"{args.input}/title.akas.tsv.gz", TITLE_AKAS_SCHEMA)
    principals_raw = read_tsv(spark, f"{args.input}/title.principals.tsv.gz", TITLE_PRINCIPALS_SCHEMA)
    names_raw = read_tsv(spark, f"{args.input}/name.basics.tsv.gz", NAME_BASICS_SCHEMA)

    basics = clean_title_basics(basics_raw).cache()
    ratings = clean_title_ratings(ratings_raw)
    akas = clean_title_akas(akas_raw)
    principals = clean_title_principals(principals_raw)
    names = clean_name_basics(names_raw)

    fact_titles = build_fact_titles(basics, ratings)
    dim_names = build_dim_names(names)
    fact_title_principals = build_fact_title_principals(principals, basics)
    fact_title_akas = build_fact_title_akas(akas, basics)

    print(f"fact_titles rows:            {fact_titles.count():,}")
    print(f"dim_names rows:               {dim_names.count():,}")
    print(f"fact_title_principals rows:   {fact_title_principals.count():,}")
    print(f"fact_title_akas rows:         {fact_title_akas.count():,}")

    (
        fact_titles.write.mode("overwrite")
        .partitionBy("title_type", "decade")
        .option("compression", "snappy")
        .parquet(f"{args.output}/fact_titles")
    )

    (
        dim_names.write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(f"{args.output}/dim_names")
    )

    (
        fact_title_principals.write.mode("overwrite")
        .partitionBy("category")
        .option("compression", "snappy")
        .parquet(f"{args.output}/fact_title_principals")
    )

    (
        fact_title_akas.write.mode("overwrite")
        .partitionBy("region")
        .option("compression", "snappy")
        .parquet(f"{args.output}/fact_title_akas")
    )

    print("ETL job completed successfully.")
    spark.stop()


if __name__ == "__main__":
    main()
