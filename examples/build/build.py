"""Tiny disposable arithmetic exercise. Only a single operator can be changed."""

import sys
from pathlib import Path

from arithmetic import add

if sys.argv[1:] == ["test"]:
    cases = [(7, 2), (0, 4), (-3, 1)]
    for a, b in cases:
        if add(a, b) != a + b:
            print(f"FAIL add({a}, {b}) = {add(a, b)}, expected {a + b}")
            sys.exit(1)
    print("PASS 3/3 addition cases")
elif len(sys.argv) == 3 and sys.argv[1] == "patch" and sys.argv[2] in ("+", "-", "*"):
    Path(__file__).with_name("arithmetic.py").write_text(
        f"def add(a, b):\n    return a {sys.argv[2]} b\n"
    )
    print("Changed arithmetic.py to use", sys.argv[2])
else:
    sys.exit("usage: build.py test | patch OP")
