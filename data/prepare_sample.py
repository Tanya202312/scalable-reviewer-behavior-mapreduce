import duckdb
import time

start = time.perf_counter()

con = duckdb.connect()

con.execute("""
    COPY (
        SELECT *
        FROM read_csv(
            'books_cleaned.tsv',
            delim = '\t',
            header = false,
            columns = {
                'book_id': 'VARCHAR',
                'user_id': 'VARCHAR',
                'rating': 'DOUBLE',
                'timestamp': 'BIGINT'
            }
        )
        USING SAMPLE 3000000 ROWS (reservoir, 42)
    )
    TO 'books_sample_3m.tsv'
    (DELIMITER '\t', HEADER false)
""")

print(f"Runtime: {time.perf_counter() - start:.2f} seconds")
print("Sample created successfully.")