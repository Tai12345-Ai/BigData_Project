WITH annual AS (
    SELECT w.publication_year, t.topic_id, COUNT(*) AS n
    FROM works AS w
    JOIN topics AS t ON t.topic_id = w.primary_topic_id
    WHERE w.publication_year BETWEEN (@LAST_COMPLETE_YEAR@ - 3) AND @LAST_COMPLETE_YEAR@
    GROUP BY w.publication_year, t.topic_id
),
yearly_total AS (
    SELECT publication_year, SUM(n) AS total_works
    FROM annual
    GROUP BY publication_year
),
observed AS (
    SELECT DISTINCT topic_id FROM annual
),
shares AS (
    SELECT o.topic_id, y.publication_year, COALESCE(a.n, 0) AS n,
           CAST(COALESCE(a.n, 0) AS DOUBLE) / y.total_works AS topic_share
    FROM observed AS o
    CROSS JOIN yearly_total AS y
    LEFT JOIN annual AS a ON a.topic_id = o.topic_id AND a.publication_year = y.publication_year
),
trend AS (
    SELECT topic_id,
           MAX(CASE WHEN publication_year = @LAST_COMPLETE_YEAR@ THEN n END) AS recent_works,
           MAX(CASE WHEN publication_year = @LAST_COMPLETE_YEAR@ THEN topic_share END) AS recent_share,
           AVG(CASE WHEN publication_year < @LAST_COMPLETE_YEAR@ THEN topic_share END) AS baseline_share
    FROM shares
    GROUP BY topic_id
    HAVING COUNT(*) = 4
)
SELECT g.topic_id, t.display_name AS topic_name, @LAST_COMPLETE_YEAR@ AS recent_year,
       g.recent_works, g.recent_share, g.baseline_share,
       100.0 * (g.recent_share - g.baseline_share) AS change_percentage_points
FROM trend AS g
JOIN topics AS t ON t.topic_id = g.topic_id
WHERE g.recent_works >= 50
