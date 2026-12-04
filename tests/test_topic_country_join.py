from pathlib import Path
import sqlite3


SQL = Path(__file__).resolve().parents[1] / "sql" / "topic_country_join.sql"


def test_counts_each_work_once_per_topic_year_and_country():
    database = sqlite3.connect(":memory:")
    try:
        database.executescript(
            """
            CREATE TABLE works (work_id TEXT, publication_year INTEGER, primary_topic_id TEXT);
            CREATE TABLE work_institutions (work_id TEXT, institution_id TEXT);
            CREATE TABLE institutions (institution_id TEXT, country_code TEXT);
            CREATE TABLE topics (topic_id TEXT);

            INSERT INTO works VALUES
                ('W1', 2024, 'T1'), ('W2', 2024, 'T1'), ('W3', 2025, 'T1'),
                ('W4', 2024, 'T9'), ('W5', NULL, 'T1');
            INSERT INTO institutions VALUES ('I1', 'VN'), ('I2', 'VN'), ('I3', 'US'), ('I4', NULL);
            INSERT INTO topics VALUES ('T1');
            INSERT INTO work_institutions VALUES
                ('W1', 'I1'), ('W1', 'I2'), ('W1', 'I3'), ('W2', 'I2'),
                ('W3', 'I1'), ('W3', 'I4'), ('W3', 'I9'), ('W4', 'I1'), ('W5', 'I1');
            """
        )
        rows = database.execute(SQL.read_text(encoding="utf-8")).fetchall()
    finally:
        database.close()

    assert sorted(rows) == [(2024, "T1", "US", 1), (2024, "T1", "VN", 2), (2025, "T1", "VN", 1)]
