import json
from pathlib import Path

data_dir = Path(__file__).parent

input_path = data_dir / "Books.jsonl"
output_path = data_dir / "books_extracted.tsv"

total = 0
saved = 0
skipped = 0

with open(input_path, "r", encoding="utf-8") as fin, \
     open(output_path, "w", encoding="utf-8") as fout:

    for line in fin:
        total += 1

        record = json.loads(line)

        book_id = record.get("parent_asin")
        user_id = record.get("user_id")
        rating = record.get("rating")
        timestamp = record.get("timestamp")

        if book_id and user_id and rating in (1, 2, 3, 4, 5):
            fout.write(
                f"{book_id}\t{user_id}\t{rating}\t{timestamp}\n"
            )
            saved += 1
        else:
            skipped += 1

        if total % 1_000_000 == 0:
            print(f"Processed: {total:,} records")

print("\nExtraction completed")
print(f"Total records: {total:,}")
print(f"Saved records: {saved:,}")
print(f"Skipped records: {skipped:,}")
print(f"Output size: {output_path.stat().st_size / 1024**3:.2f} GiB")