import csv
import re
from pathlib import Path

BASE = Path(__file__).resolve().parent

# 1. Extract Shuffle Bytes from Hadoop logs

shuffle_data = {}

for filename in ["syslog 2w.txt", "syslog 3w.txt"]:

    content = (BASE / filename).read_text(
        encoding="utf-8-sig"
    )

    pattern = (
        r"Reduce shuffle bytes=(\d+)"
        r".*?Output directory: /experiments/"
        r"(\d+)_workers/([^/]+)/run_(\d+)/(job\d+)"
    )

    matches = re.findall(pattern, content, re.DOTALL)

    for value, workers, dataset, run, job in matches:

        key = (workers, dataset, run, job)

        if key in shuffle_data:
            raise ValueError(f"Duplicate job: {key}")

        shuffle_data[key] = int(value)

    print(f"{filename}: {len(matches)} jobs found")


# 2. Read and combine benchmark CSV files

files = [
    "metrics 19mln.csv",
    "metrics 3mln.csv",
    "metrics_3w_full.csv",
    "metrics_3w_sample.csv"
]

results = []

for filename in files:

    with open(
        BASE / filename,
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:

            shuffle_total = 0

            for job in ["job1", "job2", "job3"]:

                key = (
                    row["workers"],
                    row["dataset"],
                    row["run"],
                    job
                )

                value = shuffle_data[key]

                row[f"{job}_shuffle_bytes"] = value

                shuffle_total += value

            row["total_shuffle_bytes"] = shuffle_total

            results.append(row)


# 3. Validate completeness

assert len(shuffle_data) == 36
assert len(results) == 12


# 4. Save combined results

output = BASE / "benchmark_results.csv"

with open(
    output,
    "w",
    encoding="utf-8",
    newline=""
) as file:

    writer = csv.DictWriter(
        file,
        fieldnames=list(results[0].keys())
    )

    writer.writeheader()
    writer.writerows(results)


print(f"\nTotal benchmark runs: {len(results)}")
print(f"Total MapReduce jobs: {len(shuffle_data)}")
print(f"Results saved: {output}")