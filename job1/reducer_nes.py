import sys
from itertools import groupby


def read_records():
    for line in sys.stdin:
        book_id, user_id, rating = line.rstrip("\n").split("\t")
        yield book_id, user_id, float(rating)


for book_id, records in groupby(read_records(), key=lambda x: x[0]):

    reviews = [(user_id, rating) for _, user_id, rating in records]

    min_rating = min(rating for _, rating in reviews)
    max_rating = max(rating for _, rating in reviews)

    midpoint = (min_rating + max_rating) / 2
    half_range = (max_rating - min_rating) / 2

    for user_id, rating in reviews:

        if half_range == 0:
            nes = 0.0
        else:
            nes = (rating - midpoint) / half_range

        print(user_id, book_id, nes, sep="\t")