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
    if source == '' or target == '':
        return len(source) + len(target)

    # Bottom-up dynamic programming with a rolling row, so that long inputs
    # stay polynomial in time and linear in space.
    previous = list(range(len(target) + 1))

    for i, source_char in enumerate(source, start=1):
        current = [i]
        for j, target_char in enumerate(target, start=1):
            if source_char == target_char:
                current.append(previous[j - 1])
            else:
                current.append(
                    1 + min(
                        previous[j],      # remove a character from source
                        current[j - 1],   # add a character to source
                        previous[j - 1],  # change a character
                    )
                )
        previous = current

    return previous[-1]
