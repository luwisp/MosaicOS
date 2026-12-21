from functools import lru_cache


def levenshtein(source, target):
    """Return the Levenshtein distance between two strings.

    The Levenshtein distance is the minimum number of single-character edits
    (insertions, deletions or substitutions) needed to turn ``source`` into
    ``target``.
    """

    @lru_cache(maxsize=None)
    def distance(i, j):
        # One string is exhausted: the remainder of the other must be
        # inserted (or deleted), one edit per character.
        if i == len(source) or j == len(target):
            return (len(source) - i) + (len(target) - j)

        if source[i] == target[j]:
            # Matching characters cost nothing.
            return distance(i + 1, j + 1)

        return 1 + min(
            distance(i, j + 1),      # insert target[j]
            distance(i + 1, j + 1),  # substitute source[i] -> target[j]
            distance(i + 1, j),      # delete source[i]
        )

    return distance(0, 0)
