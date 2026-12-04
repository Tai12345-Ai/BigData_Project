SELECT
    w.publication_year,
    COALESCE(t.topic_id, 'UNKNOWN') AS topic_id,
    COALESCE(t.display_name, 'Unknown topic') AS topic_name,
    COUNT(*) AS works,
    COUNT(w.is_oa) AS oa_known,
    SUM(CASE WHEN w.is_oa THEN 1 ELSE 0 END) AS oa_true,
    CAST(SUM(CASE WHEN w.is_oa THEN 1 ELSE 0 END) AS DOUBLE)
        / NULLIF(COUNT(w.is_oa), 0) AS oa_share
FROM works AS w
LEFT JOIN topics AS t ON t.topic_id = w.primary_topic_id
WHERE w.publication_year IS NOT NULL
GROUP BY w.publication_year, t.topic_id, t.display_name
