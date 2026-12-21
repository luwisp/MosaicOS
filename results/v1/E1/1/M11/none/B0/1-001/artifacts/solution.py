import re


def solve(x):
    return re.sub(r"\s+", "-", x.strip().lower())
