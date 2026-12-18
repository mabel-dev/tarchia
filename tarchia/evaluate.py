"""Recall evaluation: does search put the expected fact near the top for a natural question?

Cases are JSON lines {"query", "expect", "where"}: `expect` is a fact id (or a list of ids, any of
which counts), `where` groups the report (head: answered near the top of the fact, tail: answered
past where the embedder stops reading, real: a prompt from a past session).

Every case is ranked with no score cutoff, so a miss shows how far down the fact sits; `cutoff`
counts the hits that would also clear the threshold recall uses in production.
"""

import json
from collections import defaultdict

from tarchia import search as search_module

KS = (1, 5, 10)
DEPTH = 50


def rank_by_search(scope: str, query: str, depth: int = DEPTH) -> list:
    """[(id, score)] best first, from the live `current_facts` embedding index."""
    return [(r["id"], r["score"]) for r in search_module.search(scope, query, limit=depth, threshold=0.0)]


def rank_by_chunks(scope: str, query: str, depth: int = DEPTH) -> list:
    """[(id, score)] best first, from `current_chunks`: each fact at its best chunk, similarity only."""
    return [(r["id"], r["score"]) for r in search_module.search_chunks(scope, query, limit=depth, threshold=0.0, named=False)]


def rank_by_named(scope: str, query: str, depth: int = DEPTH) -> list:
    """[(id, score)] as `rank_by_chunks`, reordered by the query's rare code names (what recall does)."""
    return [(r["id"], r["score"]) for r in search_module.search_chunks(scope, query, limit=depth, threshold=0.0)]


RANKERS = {"facts": rank_by_search, "chunks": rank_by_chunks, "named": rank_by_named}


def load(path: str) -> list:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def run(scope: str, cases: list, ranker=rank_by_search, cutoff: float = 0.45) -> dict:
    rows = []
    for case in cases:
        expect = case["expect"] if isinstance(case["expect"], list) else [case["expect"]]
        ranked = ranker(scope, case["query"])
        ids = [fid for fid, _ in ranked]
        position = next((i + 1 for i, fid in enumerate(ids) if fid in expect), None)
        score = ranked[position - 1][1] if position else None
        rows.append({**case, "rank": position, "score": score, "top": ranked[:3]})
    return {"rows": rows, "summary": summarise(rows, cutoff)}


def summarise(rows: list, cutoff: float) -> dict:
    groups = defaultdict(list)
    for row in rows:
        groups[row.get("where", "all")].append(row)
        groups["ALL"].append(row)
    out = {}
    for name, group in groups.items():
        n = len(group)
        stats = {"n": n}
        for k in KS:
            stats[f"r@{k}"] = sum(1 for r in group if r["rank"] and r["rank"] <= k) / n
        stats["mrr"] = sum(1 / r["rank"] for r in group if r["rank"]) / n
        stats[f"r@5>={cutoff}"] = sum(1 for r in group if r["rank"] and r["rank"] <= 5 and r["score"] >= cutoff) / n
        out[name] = stats
    return out


def report(result: dict, show_misses: bool = True) -> str:
    summary = result["summary"]
    columns = list(next(iter(summary.values())).keys())
    lines = ["group\t" + "\t".join(columns)]
    for name in sorted(summary, key=lambda g: (g == "ALL", g)):
        lines.append(name + "\t" + "\t".join(
            str(v) if isinstance(v, int) else f"{v:.2f}" for v in summary[name].values()))
    if show_misses:
        lines.append("\nmisses (not in top 5): rank, expected, query -> top hit")
        for r in result["rows"]:
            if not r["rank"] or r["rank"] > 5:
                top = f"{r['top'][0][0]} ({r['top'][0][1]:.2f})" if r["top"] else "-"
                lines.append(f"{r['rank'] or '>' + str(DEPTH)}\t{r['expect']}\t{r['query']}  ->  {top}")
    return "\n".join(lines)
