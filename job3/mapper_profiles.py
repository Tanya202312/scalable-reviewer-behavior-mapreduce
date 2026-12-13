import sys

for line in sys.stdin:
    parts = line.strip().split("\t")

    if len(parts) != 7:
        continue

    profile = parts[6]
    print(f"{profile}\t1")