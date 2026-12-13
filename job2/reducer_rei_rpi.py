import sys
from itertools import groupby


def read_records():
    for line in sys.stdin:
        user_id, positive, negative, total = line.rstrip("\n").split("\t")
        yield user_id, int(positive), int(negative), int(total)


def classify_reviewer(rei, rpi):
    if rpi is None:
        return "Undefined"

    if rei < 0.4:
        extremeness = "A"
    elif rei <= 0.6:
        extremeness = "B"
    else:
        extremeness = "C"

    if rpi > 0.25:
        polarity = "1"
    elif rpi >= -0.25:
        polarity = "2"
    else:
        polarity = "3"

    return extremeness + polarity


for user_id, records in groupby(read_records(), key=lambda x: x[0]):

    n_positive = 0
    n_negative = 0
    n_total = 0

    for _, positive, negative, total in records:
        n_positive += positive
        n_negative += negative
        n_total += total

    if n_total < 3:
        continue

    n_extreme = n_positive + n_negative

    rei = n_extreme / n_total

    if n_extreme == 0:
        rpi = None
    else:
        rpi = (n_positive - n_negative) / n_extreme

    profile = classify_reviewer(rei, rpi)

    print(
        user_id,
        n_total,
        n_positive,
        n_negative,
        rei,
        rpi if rpi is not None else "NA",
        profile,
        sep="\t"
    )