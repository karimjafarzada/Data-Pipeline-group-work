WITH location_stats AS (
    -- Aggregate the large fact table at its dimension key before joining the
    -- comparatively small location dimension.
    SELECT location_key, count(*) AS crime_count,
           count(*) FILTER (WHERE arrest) AS arrests
    FROM gold.fact_crimes
    GROUP BY location_key
),
district_stats AS (
    SELECT l.district, sum(s.crime_count)::bigint AS crime_count,
           sum(s.arrests)::bigint AS arrests
    FROM location_stats s
    JOIN gold.dim_location l USING (location_key)
    GROUP BY l.district
)
SELECT district, crime_count, arrests,
       round(100.0 * arrests / nullif(crime_count, 0), 2) AS arrest_pct,
       dense_rank() OVER (ORDER BY crime_count DESC) AS volume_rank
FROM district_stats
ORDER BY volume_rank, district;
