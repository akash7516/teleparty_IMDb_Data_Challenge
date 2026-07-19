-- fact_title_principals: one row per (title, person, credited role).
-- This is the bridge between fact_titles and dim_names, and typically the
-- largest of the four tables (title.principals.tsv is IMDb's biggest file).
--
-- PARTITION BY category
--   `category` (actor, actress, director, writer, producer, composer,
--   cinematographer, editor, self, archive_footage, ...) is a naturally
--   low-cardinality (~12 value) categorical column, and it's exactly the
--   dimension analysts filter on ("all directors", "all actors") -- a
--   textbook fit for category-based partitioning, distinct from the
--   time-based partitioning used on fact_titles.
--
-- ORDER BY (category, tconst, credit_ordering)
--   Keeps "all credits for one title, in credit order" and "all credits in
--   one role category" both cheap. A skip index on nconst supports the
--   other common access pattern -- "all titles a given person is credited
--   on" -- without making nconst part of the primary key (which would hurt
--   the title-first access pattern above).

CREATE TABLE IF NOT EXISTS imdb_olap.fact_title_principals
(
    tconst           String,
    credit_ordering  Nullable(UInt16),
    nconst           String,
    category         LowCardinality(String),
    job              Nullable(String),
    characters       Nullable(String),
    primary_title    String,
    title_type       LowCardinality(String),
    decade           UInt16,

    INDEX idx_nconst nconst TYPE bloom_filter GRANULARITY 4
)
ENGINE = MergeTree
PARTITION BY category
ORDER BY (category, tconst, credit_ordering)
SETTINGS index_granularity = 8192;
