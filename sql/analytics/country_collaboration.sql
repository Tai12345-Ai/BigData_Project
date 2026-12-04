WITH country_authors AS (
    SELECT
        a.work_id,
        i.country_code,
        MIN(a.author_id) AS first_author,
        MAX(a.author_id) AS last_author
    FROM work_author_institutions AS a
    JOIN institutions AS i ON i.institution_id = a.institution_id
    WHERE i.country_code IS NOT NULL AND i.country_code <> ''
    GROUP BY a.work_id, i.country_code
)
SELECT
    w.publication_year,
    l.country_code AS country_a,
    r.country_code AS country_b,
    COUNT(*) AS shared_works
FROM country_authors AS l
JOIN country_authors AS r
    ON l.work_id = r.work_id AND l.country_code < r.country_code
JOIN works AS w ON w.work_id = l.work_id
WHERE w.publication_year IS NOT NULL
  AND (l.first_author <> r.last_author OR l.last_author <> r.first_author)
GROUP BY w.publication_year, l.country_code, r.country_code
