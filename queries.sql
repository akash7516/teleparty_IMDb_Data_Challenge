-- =========================================================================
-- analytics/queries.sql
-- Example business questions answered against the ClickHouse OLAP tables.
--
-- Run interactively:
--   docker exec -it clickhouse clickhouse-client --database imdb_olap
--
-- Run this whole file:
--   docker exec -i clickhouse clickhouse-client --database imdb_olap \
--     --multiquery < analytics/queries.sql
-- =========================================================================

-- Q1: Top 10 highest-rated movies of the 2010s with a meaningful vote count.
--     Partition pruning: title_type + decade map straight onto fact_titles'
--     PARTITION BY key, so only one partition is opened.
SELECT primary_title, average_rating, num_votes
FROM fact_titles
WHERE title_type = 'movie' AND decade = 2010 AND num_votes >= 5000
ORDER BY average_rating DESC
LIMIT 10;

-- Q2: Average rating & title count per genre, per decade (genre trend over time).
SELECT decade, primary_genre, round(avg(average_rating), 2) AS avg_rating, count() AS n_titles
FROM fact_titles
WHERE decade > 0 AND average_rating IS NOT NULL
GROUP BY decade, primary_genre
ORDER BY decade, avg_rating DESC;

-- Q3: Top actors by the average rating of titles they've appeared in
--     (min appearance count to avoid one-hit-wonders dominating the list).
--     fact_title_principals is partitioned by category, so filtering to
--     'actor'/'actress' prunes straight to those partitions before the join.
SELECT n.primary_name,
       count(DISTINCT p.tconst) AS n_titles,
       round(avg(t.average_rating), 2) AS avg_rating
FROM fact_title_principals p
JOIN fact_titles t ON p.tconst = t.tconst
JOIN dim_names n ON p.nconst = n.nconst
WHERE p.category IN ('actor', 'actress') AND t.average_rating IS NOT NULL
GROUP BY n.primary_name
HAVING n_titles >= 5
ORDER BY avg_rating DESC
LIMIT 10;

-- Q4: Most prolific directors by decade.
SELECT p.decade, n.primary_name, count(DISTINCT p.tconst) AS n_titles_directed
FROM fact_title_principals p
JOIN dim_names n ON p.nconst = n.nconst
WHERE p.category = 'director' AND p.decade > 0
GROUP BY p.decade, n.primary_name
ORDER BY p.decade, n_titles_directed DESC;

-- Q5: Regional footprint -- how many alternate-title regions does each
--     movie/tvSeries have? A rough proxy for international distribution.
--     fact_title_akas is partitioned by region, so this scans across all
--     of them by design (it's counting DISTINCT regions per title).
SELECT original_primary_title, title_type, count(DISTINCT region) AS n_regions
FROM fact_title_akas
GROUP BY original_primary_title, title_type
ORDER BY n_regions DESC
LIMIT 10;

-- Q6: Which language dominates alternate titles for a specific region?
--     (swap 'FR' for any region code present in your data)
SELECT language, count() AS n_akas
FROM fact_title_akas
WHERE region = 'FR'
GROUP BY language
ORDER BY n_akas DESC;

-- Q7: Runtime distribution by title type (data-quality / catalog sanity check).
SELECT title_type,
       round(avg(runtime_minutes), 1) AS avg_runtime,
       quantile(0.5)(runtime_minutes) AS median_runtime,
       count() AS n
FROM fact_titles
WHERE runtime_minutes IS NOT NULL
GROUP BY title_type
ORDER BY n DESC;

-- Q8: Adult vs. non-adult content mix by title_type.
SELECT title_type, is_adult, count() AS n
FROM fact_titles
GROUP BY title_type, is_adult
ORDER BY title_type, is_adult;
