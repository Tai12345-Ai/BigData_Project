from pathlib import Path
import sqlite3


def test_collaboration_requires_distinct_authors_across_countries():
    query = Path(__file__).resolve().parents[1] / "sql" / "analytics" / "country_collaboration.sql"
    database = sqlite3.connect(":memory:")
    try:
        database.executescript(
            """
            CREATE TABLE works (work_id TEXT, publication_year INTEGER);
            CREATE TABLE institutions (institution_id TEXT, country_code TEXT);
            CREATE TABLE work_author_institutions (work_id TEXT, author_id TEXT, institution_id TEXT);
            INSERT INTO works VALUES ('W1', 2024), ('W2', 2024), ('W3', 2024);
            INSERT INTO institutions VALUES ('I1', 'US'), ('I2', 'VN'), ('I3', 'VN');
            INSERT INTO work_author_institutions VALUES
                ('W1', 'A1', 'I1'), ('W1', 'A1', 'I2'),
                ('W2', 'A1', 'I1'), ('W2', 'A1', 'I2'), ('W2', 'A2', 'I2'),
                ('W2', 'A2', 'I3'), ('W3', 'A1', 'I2'), ('W3', 'A2', 'I3');
            """
        )
        rows = database.execute(query.read_text(encoding="utf-8")).fetchall()
    finally:
        database.close()
    assert rows == [(2024, "US", "VN", 1)]
