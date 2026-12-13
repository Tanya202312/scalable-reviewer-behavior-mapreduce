import sys
from itertools import groupby


def read_mapper_output():
    for line in sys.stdin:
        profile, count = line.strip().split("\t")
        yield profile, int(count)


for profile, group in groupby(
    read_mapper_output(), key=lambda x: x[0]
):
    total = sum(count for _, count in group)
    print(f"{profile}\t{total}")