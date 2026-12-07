"""Facts whose body MATCHes a query, best first.

`search` reads the `current_facts` materialized view, whose embedding index (`body_embedding`)
is what MATCH scores against; `facts` has no index, and MATCH without one is refused. The view
trails a sync by one refresh. That index embeds only the first 256 tokens (~1k characters) of
each body, so most of a long fact is invisible to it.

`search_chunks` reads `current_chunks` instead: every fact cut into pieces the embedder reads
whole (tarchia/chunks.py). A fact scores as its best chunk, and the chunk is returned with it.

`search` keeps its 0.2 default from the static-hash embedder; `search_chunks` defaults to 0.35, the
cutoff recall uses (tarchia/recall.py THRESHOLD, measured on the eval/ cases).
"""

from tarchia import STATUS_COLUMNS, lit, run

# Chunks fetched per fact wanted: enough that the best `limit` distinct facts survive the dedupe.
FANOUT = 8


def search(scope: str, query: str, limit: int = 10, threshold: float = 0.2) -> list:
    q = lit(query)
    return run(f"""
        SET match_threshold = {float(threshold)};
        SELECT f.id AS id, f.description AS description, COSINE_SIMILARITY(f.body, {q}) AS score,
               {", ".join(f"f.{c} AS {c}" for c in STATUS_COLUMNS.split(","))}
        FROM tarchia.{scope}.current_facts AS f
        WHERE f.archived IS FALSE AND MATCH (body) AGAINST ({q})
        ORDER BY score DESC
        LIMIT {int(limit)}
    """)


def search_chunks(scope: str, query: str, limit: int = 10, threshold: float = 0.35, named: bool = True) -> list:
    """[{id, description, score, chunk_no, chunk, <status columns>}] best first: each fact once, at its best chunk.
    With `named`, facts that mention the query's rare code names move up (tarchia/names.py)."""
    q = lit(query)
    hits = run(f"""
        SET match_threshold = {float(threshold)};
        SELECT c.fact_id AS id, c.chunk_no AS chunk_no, c.chunk AS chunk, COSINE_SIMILARITY(c.chunk, {q}) AS score
        FROM tarchia.{scope}.current_chunks AS c
        WHERE MATCH (chunk) AGAINST ({q})
        ORDER BY score DESC
        LIMIT {int(limit) * FANOUT}
    """)
    best = {}
    for hit in hits:
        if hit["id"] not in best:
            best[hit["id"]] = hit
    if named:
        from tarchia import names
        order = names.rerank(list(best), names.lookup_sql(scope, query))
        best = {fid: best[fid] for fid in order}
    top = list(best.values())[: int(limit)]
    if not top:
        return []
    ids = ", ".join(lit(h["id"]) for h in top)
    columns = ", ".join(f"f.{c} AS {c}" for c in ["description", *STATUS_COLUMNS.split(",")])
    described = {r["id"]: r for r in run(
        f"SELECT f.id AS id, {columns} FROM tarchia.{scope}.current_facts AS f WHERE f.id IN ({ids})")}
    return [{**described.get(h["id"], {"description": None}), **h} for h in top]


def search_any(scope: str, query: str, limit: int = 10) -> list:
    """`search_chunks`, or `search` (one vector per fact, 0.3 as recall uses) for a store with no chunk index yet."""
    try:
        return search_chunks(scope, query, limit)
    except Exception as e:  # the DBAPI raises its own ProgrammingError; only a missing chunk view falls back
        if "current_chunks" not in str(e):
            raise
        return search(scope, query, limit, threshold=0.3)
