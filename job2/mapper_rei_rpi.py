import sys

for line in sys.stdin:
    user_id, book_id, nes = line.rstrip("\n").split("\t")

    nes = float(nes)

    positive = int(nes == 1.0)
    negative = int(nes == -1.0)

    print(user_id, positive, negative, 1, sep="\t")