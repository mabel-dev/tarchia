"""Exact names in a prompt - files, paths, functions, flags - matched against the facts that mention them.

Similarity search misses a fact that names the very file a prompt asks about when the rest of the
wording differs. `anchors` already holds every code name a fact mentions (memory.anchor), so a
prompt's names are pulled out with the same rules and looked up there.

A name mentioned by few facts says a lot; one mentioned by many says little. A fact's `strength` is
the sum of 1/df over the prompt's names it mentions (df: facts mentioning that name); names in
more than MAX_DF facts are ignored.

Names only reorder facts that similarity already found (`rerank`); they never add one. Measured
2026-12-07 on eval/named_opteryx_core.jsonl (40 prompts that name code): every expected fact was
already over the similarity cutoff, just ranked low, while a name-only fact was often noise
(a ClickBench column name like `CounterID` that one fact happens to mention). First place went
from 0.72 to 0.95, with no change on the 84 other cases.
"""

import re

from tarchia import lit, memory

MAX_DF = 5
# rerank: a fact at similarity rank r scores 1/(K + r), plus W * min(strength, 1)/(K + 1) - a name only
# this fact mentions counts as much as being the most similar. Swept on the eval sets (K 5-60, W 0.5-2).
K = 5
W = 1.0
# Words split on whitespace and brackets/quotes; a name keeps its dots, slashes and underscores.
SPLIT = re.compile(r"[\s,;()\[\]{}\"'`]+")


def extract(text: str) -> set:
    """{(kind, value)} for the code names in `text`, by memory.anchor's rules (backticked or bare)."""
    found = set()
    for raw in memory.BACKTICK.findall(text):
        hit = memory.anchor(raw)
        if hit:
            found.add(hit)
    for word in SPLIT.split(text):
        hit = memory.anchor(word.strip(".:?!")) if word else None
        if hit:
            found.add(hit)
    return found


def _match(found: set) -> tuple:
    """(values, filenames): every name is matched on `value`; a bare filename also on paths' `basename`."""
    values = sorted({v for _, v in found})
    filenames = sorted({v for k, v in found if k == "filename"})
    return values, filenames


def strength(rows: list) -> dict:
    """{fact id: sum of 1/df} from anchor rows [{fact_id, value, basename}] that matched the prompt's names."""
    facts_by_name = {}
    for r in rows:
        if r["fact_id"] == "MEMORY" or r["fact_id"].startswith("index_"):
            continue
        for name in {r["value"], r.get("basename")} - {None}:
            facts_by_name.setdefault(name, set()).add(r["fact_id"])
    out = {}
    for fids in facts_by_name.values():
        if len(fids) <= MAX_DF:
            for fid in fids:
                out[fid] = out.get(fid, 0.0) + 1.0 / len(fids)
    return out


def lookup_sql(scope: str, text: str) -> dict:
    """strength() for `text`'s names, through the DBAPI (search, eval)."""
    values, filenames = _match(extract(text))
    if not values:
        return {}
    where = f"a.value IN ({', '.join(lit(v) for v in values)})"
    if filenames:
        where += f" OR a.basename IN ({', '.join(lit(v) for v in filenames)})"
    rows = run_rows(f"SELECT a.fact_id AS fact_id, a.value AS value, a.basename AS basename "
                    f"FROM tarchia.{scope}.anchors AS a WHERE {where}")
    return strength(_only_matched(rows, values, filenames))


def lookup_odata(scope: str, text: str) -> dict:
    """strength() for `text`'s names, through OData (the recall hook)."""
    from tarchia import odata
    values, filenames = _match(extract(text))
    if not values:
        return {}
    quote = lambda v: "'" + v.replace("'", "''") + "'"
    where = f"value in ({','.join(quote(v) for v in values)})"
    if filenames:
        where += f" or basename in ({','.join(quote(v) for v in filenames)})"
    rows = odata.facts(scope, view="anchors", filter=where, select="fact_id,value,basename", top=1000)
    return strength(_only_matched(rows, values, filenames))


def _only_matched(rows: list, values: list, filenames: list) -> list:
    """Keep, per row, only the field that matched: a path whose basename is not a prompt filename
    must not count under its basename (and the reverse)."""
    values, filenames = set(values), set(filenames)
    return [{"fact_id": r["fact_id"],
             "value": r["value"] if r["value"] in values else None,
             "basename": r["basename"] if r.get("basename") in filenames else None} for r in rows]


def rerank(order: list, named: dict) -> list:
    """`order` (fact ids, most similar first) reordered by the name strengths {id: strength}."""
    score = {fid: 1 / (K + i + 1) + W * min(named.get(fid, 0.0), 1.0) / (K + 1) for i, fid in enumerate(order)}
    return sorted(order, key=lambda fid: -score[fid])


def run_rows(sql: str) -> list:
    from tarchia import run
    return run(sql)
