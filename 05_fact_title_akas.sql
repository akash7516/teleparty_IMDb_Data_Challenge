-- fact_title_akas: one row per alternate title (regional/language variant).
--
-- PARTITION BY region
--   `region` (ISO-ish country codes plus a handful of special values like
--   worldwide) is the dimension analysts actually filter on -- "titles
--   localized for region X", "how many regions carry this title" -- so it
--   gets category-based partitioning just like fact_title_principals,
--   using a different category column suited to this table's own query
--   pattern. Cardinality (a few hundred region codes) is bounded enough
--   that this doesn't create an unmanageable number of partitions; in a
--   production run at real scale you'd coalesce long-tail regions into an
--   "OTHER" bucket to cap it further.
--
-- ORDER BY (region, tconst, aka_ordering)
--   Keeps "all alternate titles for region X" and "all alternate titles
--   for one title, in order" both index-friendly.

CREATE TABLE IF NOT EXISTS imdb_olap.fact_title_akas
(
    tconst                   String,
    aka_ordering              Nullable(UInt16),
    aka_title                 String,
    region                    LowCardinality(String),
    language                  LowCardinality(Nullable(String)),
    types                     Array(LowCardinality(String)),
    attributes                Array(String),
    is_original_title          UInt8,
    original_primary_title     String,
    title_type                 LowCardinality(String),

    INDEX idx_language language TYPE set(0) GRANULARITY 4
)
ENGINE = MergeTree
PARTITION BY region
ORDER BY (region, tconst, aka_ordering)
SETTINGS index_granularity = 8192;
