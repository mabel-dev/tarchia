"""Facts whose body MATCHes a query, best first.

shortcut: the default threshold is tuned for the core static-hash embedder (lexical, scores
~0.1-0.4 for related text); a semantic embedder (MiniLM) wants ~0.5 - pass `threshold`.
"""

from tarchia import lit, run
from tarchia.schema import current_facts


def search(scope: str, query: str, limit: int = 10, threshold: float = 0.2) -> list:
    q = lit(query)
    return run(f"""
        SET match_threshold = {float(threshold)};
        SELECT f.id AS id, f.description AS description, COSINE_SIMILARITY(f.body, {q}) AS score
        FROM {current_facts(scope)} AS f
        WHERE f.archived IS FALSE AND MATCH (body) AGAINST ({q})
        ORDER BY score DESC
        LIMIT {int(limit)}
    """)
