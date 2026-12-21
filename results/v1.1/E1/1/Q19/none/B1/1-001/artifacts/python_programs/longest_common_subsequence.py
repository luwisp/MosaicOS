from functools import lru_cache


def longest_common_subsequence(a, b):
    @lru_cache(maxsize=None)
    def _lcs(x, y):
        if not x or not y:
            return ''

        elif x[0] == y[0]:
            return x[0] + _lcs(x[1:], y[1:])

        else:
            return max(
                _lcs(x, y[1:]),
                _lcs(x[1:], y),
                key=len
            )

    return _lcs(a, b)



"""
Longest Common Subsequence


Calculates the longest subsequence common to the two input strings. (A subsequence is any sequence of letters in the same order
they appear in the string, possibly skipping letters in between.)

Input:
    a: The first string to consider.
    b: The second string to consider.

Output:
    The longest string which is a subsequence of both strings. (If multiple subsequences of equal length exist, either is OK.)

Example:
    >>> longest_common_subsequence('headache', 'pentadactyl')
    'eadac'
"""
