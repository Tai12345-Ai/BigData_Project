WITH binned AS (
    SELECT
        publication_year,
        CASE
            WHEN cited_by_count IS NULL OR cited_by_count < 0 THEN 'missing'
            WHEN cited_by_count = 0 THEN '0'
            WHEN cited_by_count < 10 THEN '1-9'
            WHEN cited_by_count < 100 THEN '10-99'
            ELSE '100+'
        END AS citation_bin
    FROM works
    WHERE publication_year IS NOT NULL
)
SELECT publication_year, citation_bin, COUNT(*) AS works
FROM binned
GROUP BY publication_year, citation_bin
