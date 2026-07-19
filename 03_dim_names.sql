-- dim_names: one row per person (actor, director, writer, ...).
--
-- No PARTITION BY (single implicit partition).
--   This is a lookup dimension, not a scan-heavy fact table: the typical
--   access pattern is "look up this nconst" or "join onto it from
--   fact_title_principals", not "scan all people born in the 1980s".
--   Partitioning a dimension table you mostly point-lookup or join against
--   just multiplies file count for no pruning benefit -- a MergeTree table
--   with a good ORDER BY (the sparse primary index) is enough on its own.
--
-- ORDER BY nconst
--   Matches the join/lookup key used everywhere else in the schema.

CREATE TABLE IF NOT EXISTS imdb_olap.dim_names
(
    nconst              String,
    primary_name        String,
    birth_year          Nullable(UInt16),
    death_year          Nullable(UInt16),
    primary_profession  Array(LowCardinality(String)),
    known_for_titles    Array(String)
)
ENGINE = MergeTree
ORDER BY nconst
SETTINGS index_granularity = 8192;
