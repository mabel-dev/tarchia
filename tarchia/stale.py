"""Anchors in live facts that no longer resolve against the tree.

verdict 'stale'    - the tree should have it and does not: a path rooted at a
                     top-level entry, a filename, or a name no code mentions.
verdict 'unrooted' - a path that neither matches a tree path's tail nor starts at
                     a top-level entry: another repo, a data path, or a typo.
"""

from tarchia import run
from tarchia.schema import current_facts


def indexed(scope: str) -> list:
    """The code_ref row: which commit files/symbols/tokens were built from."""
    return run(f"SELECT ref, commit, indexed_at FROM tarchia.{scope}.code_ref")


def report(scope: str) -> list:
    t = f"tarchia.{scope}"
    live = f"(SELECT id FROM {current_facts(scope)} WHERE archived IS FALSE)"
    head = f"SELECT a.fact_id AS fact_id, a.kind AS kind, a.value AS value"
    anchors = f"FROM {t}.anchors AS a INNER JOIN {live} AS lf ON a.fact_id = lf.id"
    # A path resolves if it is a tree path or the tail of one (`binder/x.py` for `opteryx/planner/binder/x.py`).
    resolved = f"""(
        SELECT DISTINCT ra.fact_id AS rf, ra.value AS rv
        FROM {t}.anchors AS ra INNER JOIN {t}.files AS rp ON ra.basename = rp.basename
        WHERE ra.kind = 'path'
          AND (rp.path = ra.value OR RIGHT(rp.path, LENGTH(ra.value) + 1) = CONCAT('/', ra.value))
    )"""
    roots = f"(SELECT path AS top FROM {t}.files WHERE path NOT LIKE '%/%')"
    return run(f"""
        {head}, CASE WHEN tr.top IS NULL THEN 'unrooted' ELSE 'stale' END AS verdict
        {anchors}
        LEFT JOIN {resolved} AS r ON a.fact_id = r.rf AND a.value = r.rv
        LEFT JOIN {roots} AS tr ON a.root = tr.top
        WHERE a.kind = 'path' AND r.rf IS NULL
        UNION ALL
        {head}, 'stale' AS verdict
        {anchors}
        LEFT JOIN (SELECT DISTINCT basename FROM {t}.files) AS b ON a.basename = b.basename
        WHERE a.kind = 'filename' AND b.basename IS NULL
        UNION ALL
        {head}, 'stale' AS verdict
        {anchors}
        LEFT JOIN {t}.tokens AS k ON a.value = k.name
        WHERE a.kind = 'symbol' AND k.name IS NULL
        ORDER BY verdict, fact_id, kind, value
    """)
