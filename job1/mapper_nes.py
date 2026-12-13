import sys

for line in sys.stdin:
    book_id, user_id, rating, timestamp = line.rstrip("\n").split("\t")

    print(book_id, user_id, rating, sep="\t")