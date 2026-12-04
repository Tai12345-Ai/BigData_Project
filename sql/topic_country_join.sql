SELECT
    w.publication_year,
    t.topic_id,
    i.country_code,
    COUNT(DISTINCT w.work_id) AS publication_count
FROM works AS w
JOIN work_institutions AS wi ON wi.work_id = w.work_id
JOIN institutions AS i ON i.institution_id = wi.institution_id
JOIN topics AS t ON t.topic_id = w.primary_topic_id
WHERE w.publication_year IS NOT NULL
  AND i.country_code IS NOT NULL
GROUP BY w.publication_year, t.topic_id, i.country_code
