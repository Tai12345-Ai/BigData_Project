SELECT
    w.publication_year,
    i.institution_id,
    i.display_name AS institution_name,
    i.country_code,
    COUNT(*) AS works
FROM work_institutions AS a
JOIN works AS w ON w.work_id = a.work_id
JOIN institutions AS i ON i.institution_id = a.institution_id
WHERE w.publication_year IS NOT NULL
GROUP BY w.publication_year, i.institution_id, i.display_name, i.country_code
