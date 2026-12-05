"""Facts whose body MATCHes a query, best first.

Reads the `current_facts` materialized view, whose embedding index (`body_embedding`) is what
MATCH scores against; `facts` has no index, and MATCH without one is refused. The view trails a
sync by one refresh.

shortcut: the default threshold was tuned for the core static-hash embedder (lexical, scores
~0.1-0.4 for related text); MiniLM wants ~0.5 - pass `threshold`.
"""

from tarchia import lit, run


def search(scope: str, query: str, limit: int = 10, threshold: float = 0.2) -> list:
    q = lit(query)
    return run(f"""
        SET match_threshold = {float(threshold)};
        SELECT f.id AS id, f.description AS description, COSINE_SIMILARITY(f.body, {q}) AS score
        FROM tarchia.{scope}.current_facts AS f
        WHERE f.archived IS FALSE AND MATCH (body) AGAINST ({q})
        ORDER BY score DESC
        LIMIT {int(limit)}
    """)
