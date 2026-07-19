-- fact_titles: one row per IMDb title (movie / short / tvSeries / tvEpisode / ...)
--
-- PARTITION BY (title_type, decade)
--   Mirrors the Spark output partitioning. Keeps ClickHouse from having to
--   scan irrelevant title types or eras for the vast majority of analyst
--   queries ("top movies of the 90s", "tvSeries ratings trend"), and keeps
--   partition count bounded (~10 title types x ~14 decades).
--
-- ORDER BY (title_type, decade, num_votes, tconst)
--   In MergeTree this IS the primary key: it defines the sparse index
--   (one entry per index_granularity=8192 rows) that ClickHouse binary-
--   searches before it even opens a column file. Because it's a prefix of
--   the query patterns above, most WHERE title_type=... AND decade=...
--   queries skip straight to the relevant granules instead of scanning.
--
-- Explicit skip indexes (minmax / set) are added on top of the primary key
-- for columns that are filtered but aren't part of the sort order, so
-- ClickHouse can still prune granules for things like "average_rating > 8".

CREATE TABLE IF NOT EXISTS imdb_olap.fact_titles
(
    tconst          String,
    title_type      LowCardinality(String),
    primary_title   String,
    original_title  String,
    is_adult        UInt8,
    start_year      Nullable(UInt16),
    end_year        Nullable(UInt16),
    runtime_minutes Nullable(UInt16),
    genres          Array(LowCardinality(String)),
    primary_genre   LowCardinality(String),
    average_rating  Nullable(Float32),
    num_votes       Nullable(UInt32),
    decade          UInt16,
    ingestion_date  Date,

    INDEX idx_rating average_rating TYPE minmax GRANULARITY 4,
    INDEX idx_votes  num_votes      TYPE minmax GRANULARITY 4,
    INDEX idx_genre  primary_genre  TYPE set(0) GRANULARITY 4
)
ENGINE = MergeTree
PARTITION BY (title_type, decade)
ORDER BY (title_type, decade, num_votes, tconst)
SETTINGS index_granularity = 8192;
