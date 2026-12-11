"""Code-tidying findings from the same walk that builds the code index (tarchia.code.scan).

One row per finding, written to `opteryx.ops.code_quality` by `sync ... --quality <table>`:

possibly_dead  - a function, class, type, constant or macro whose name occurs no more often than it is
                 defined, counting identifiers across the tokenised files (`tokens`' rules). detail = 0.
                 A name used only from strings, docs or another repository reads dead too: "possibly".
long_function  - a function longer than LONG_FUNCTION lines. detail = its length, approximately: from its
                 line to the next symbol in the same file no more indented than it, or to the first line
                 back at its indentation (a Python statement, a `}`), or to the end of the file.
clashing_name  - a module-level function or class whose name is defined at column 0 in CLASH_FILES or
                 more files; one row per definition, detail = the number of files. A `.pyx`/`.pxd` or
                 `.h`/`.cpp` pair counts as one file. Methods are left out: an override is meant to clash.

Code in dev/, tests/ and third_party/ directories (at any depth), test_* and *_test files, dunder names, `main` and
pytest hooks (`pytest_*`) are not reported; their uses still count.

python -m tarchia.quality <tree> [top]   prints counts and the top rows of each check; uploads nothing.
"""

import bisect
import os
import sys
from collections import Counter, defaultdict

from tarchia import code, now

# About four screens: past it no reader holds the function in their head. The length is approximate
# and runs long (comments, docstrings and blank lines count, and a C++ function whose closing `}` is
# not back at its own indentation runs to the next symbol), so a lower bar mostly adds noise.
LONG_FUNCTION = 200
CLASH_FILES = 3

COLUMNS = ["repo", "check_name", "name", "kind", "path", "line", "detail", "ref", "commit", "indexed_at"]
# The table must exist before the first sync writes it (the upload uses its declared types). Not `check`:
# a SQL keyword, which CREATE TABLE reads as a CHECK constraint.
#   CREATE TABLE opteryx.ops.code_quality (<TABLE>)
TABLE = ("repo VARCHAR, check_name VARCHAR, name VARCHAR, kind VARCHAR, path VARCHAR, line INTEGER, detail INTEGER, "
         "ref VARCHAR, commit VARCHAR, indexed_at TIMESTAMP")
DEAD_KINDS = {"function", "class", "type", "constant", "macro", "item"}
CLASH_KINDS = {"function", "class", "type", "item"}
EXEMPT_DIRS = {"dev", "tests", "third_party"}
PYTHON = (".py", ".pyx", ".pxd", ".pxi")


def exempt(name: str, path: str) -> bool:
    parts = path.split(os.sep)
    return (
        EXEMPT_DIRS.intersection(parts[:-1])
        or parts[-1].startswith("test_")
        or os.path.splitext(parts[-1])[0].endswith("_test")
        or (name.startswith("__") and name.endswith("__"))
        or name == "main"
        or name.startswith("pytest_")
    )


def possibly_dead(tree: code.Tree) -> list:
    defined = Counter(name for name, *_ in tree.symbols)
    return [
        (name, kind, path, line, 0)
        for name, kind, path, line in tree.symbols
        if kind in DEAD_KINDS and tree.uses[name] <= defined[name] and not exempt(name, path)
    ]


def long_functions(tree: code.Tree, threshold: int = LONG_FUNCTION) -> list:
    rows = []
    for path, symbols in _by_file(tree).items():
        closers = tree.closers.get(path, [])
        eof = tree.lines.get(path, symbols[-1][0]) + 1
        for i, (line, name, kind) in enumerate(symbols):
            if kind != "function" or exempt(name, path):
                continue
            length = _end(tree, path, symbols[i + 1:], closers, line, eof) - line
            if length > threshold:
                rows.append((name, kind, path, line, length))
    return rows


def _by_file(tree: code.Tree) -> dict:
    by_file = defaultdict(list)
    for name, kind, path, line in tree.symbols:
        by_file[path].append((line, name, kind))
    for symbols in by_file.values():
        symbols.sort()
    return by_file


def _end(tree: code.Tree, path: str, after: list, closers: list, line: int, eof: int) -> int:
    """The line after a function starting at `line` ends: the first of the next symbol no deeper than it
    (a nested def does not end its parent), the first line back at its indentation (Python: a statement;
    braces: the `}` line, which counts), and the end of the file."""
    depth = tree.indent[path, line]
    end = next((other for other, *_ in after if tree.indent[path, other] <= depth), eof)
    i = bisect.bisect_right(closers, (line, float("inf")))
    closing = next((at for at, at_depth in closers[i:] if at_depth <= depth), None)
    if closing is not None:
        python = path.endswith(PYTHON)
        end = min(end, closing if python else closing + 1)
    return min(end, eof)


def clashing_names(tree: code.Tree, at_least: int = CLASH_FILES) -> list:
    defs = [
        (name, kind, path, line)
        for name, kind, path, line in tree.symbols
        if kind in CLASH_KINDS and tree.indent[path, line] == 0 and not exempt(name, path)
    ]
    modules = defaultdict(set)
    for name, _, path, _ in defs:
        modules[name].add(os.path.splitext(path)[0])
    return [(name, kind, path, line, len(modules[name])) for name, kind, path, line in defs
            if len(modules[name]) >= at_least]


CHECKS = {"possibly_dead": possibly_dead, "long_function": long_functions, "clashing_name": clashing_names}


def findings(tree: code.Tree) -> dict:
    """check -> [(name, kind, path, line, detail)], each sorted biggest detail first, then by name and path."""
    return {check: sorted(fn(tree), key=lambda r: (-r[4], r[0], r[2], r[3])) for check, fn in CHECKS.items()}


def rows(tree: code.Tree, repo: str, ref: str, commit: str) -> list:
    at = now()
    return [(repo, check, *row, ref, commit, at) for check, found in findings(tree).items() for row in found]


if __name__ == "__main__":
    root, *top = sys.argv[1:]
    top = int(top[0]) if top else 10
    for check, found in findings(code.scan(root)).items():
        print(f"## {check}: {len(found)}")
        for name, kind, path, line, detail in found[:top]:
            print(f"{detail}\t{kind}\t{name}\t{path}:{line}")
