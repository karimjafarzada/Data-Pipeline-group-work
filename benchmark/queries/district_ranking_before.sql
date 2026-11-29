WITH district_stats AS (
    SELECT l.district, count(*) AS crime_count,
           count(*) FILTER (WHERE f.arrest) AS arrests
    FROM gold.fact_crimes f
    JOIN gold.dim_location l USING (location_key)
    GROUP BY l.district
)
SELECT district, crime_count, arrests,
       round(100.0 * arrests / nullif(crime_count, 0), 2) AS arrest_pct,
       dense_rank() OVER (ORDER BY crime_count DESC) AS volume_rank
FROM district_stats
ORDER BY volume_rank, district;
