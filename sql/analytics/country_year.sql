SELECT
    w.publication_year,
    i.country_code,
    COUNT(DISTINCT w.work_id) AS works
FROM work_institutions AS a
JOIN institutions AS i ON i.institution_id = a.institution_id
JOIN works AS w ON w.work_id = a.work_id
WHERE w.publication_year IS NOT NULL
  AND i.country_code IS NOT NULL
  AND i.country_code <> ''
GROUP BY w.publication_year, i.country_code
