import json
from pathlib import Path

file_path = Path(__file__).parent / "Books.jsonl"

print(f"File size: {file_path.stat().st_size / 1024**3:.2f} GB")

with open(file_path, "r", encoding="utf-8") as f:
    for i in range(3):
        record = json.loads(f.readline())

        print(f"\nRecord {i + 1}:")
        print(json.dumps(record, indent=2, ensure_ascii=False))