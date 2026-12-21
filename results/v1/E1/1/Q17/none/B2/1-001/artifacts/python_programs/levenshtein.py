from functools import lru_cache


def levenshtein(source, target):
    """Levenshtein Distance


    Calculates the Levenshtein distance between two strings.  The Levenshtein distance is defined as the minimum amount of single-character edits (either removing a character, adding a character, or changing a character) necessary to transform a source string into a target string.

    Input:
        source: The string you begin with.
        target: The string to transform into.

    Output:
        The Levenshtein distance between the source and target.

    Example:
        electron can be transformed into neutron by removing the e, turning the l into n, and turning the c into u.
        >>> levenshtein(electron, neutron)
        3
    """

    @lru_cache(maxsize=None)
    def distance(i, j):
        # One string is exhausted: every remaining character of the other
        # string needs its own insert/remove edit.
        if i == len(source) or j == len(target):
            return (len(source) - i) + (len(target) - j)

        if source[i] == target[j]:
            # Matching characters cost nothing.
            return distance(i + 1, j + 1)

        return 1 + min(
            distance(i, j + 1),      # insert target[j] into source
            distance(i + 1, j + 1),  # substitute source[i] with target[j]
            distance(i + 1, j),      # remove source[i]
        )

    return distance(0, 0)
