"""Tables for one scope: tarchia.<scope>.<table>.

`facts` is append-only: a changed memory is a new version row, a removed one a
tombstone (deleted = TRUE). The local store has no UPDATE/DELETE, and history is
the point. `anchors`, `links`, `files`, `symbols` and `tokens` are derived and rebuilt.
"""

from tarchia import run

TABLES = {
    "facts": """
        id VARCHAR, version_at TIMESTAMP, content_hash VARCHAR,
        name VARCHAR, description VARCHAR, kind VARCHAR, body VARCHAR,
        trap BOOLEAN, important BOOLEAN, open BOOLEAN, fixed BOOLEAN, ruled BOOLEAN,
        archived BOOLEAN, deleted BOOLEAN, source_modified VARCHAR
    """,
    # basename/root are the value's last and first path segments, for the path match.
    "anchors": "fact_id VARCHAR, kind VARCHAR, value VARCHAR, raw VARCHAR, basename VARCHAR, root VARCHAR",
    "links": "src_id VARCHAR, dst_id VARCHAR, raw VARCHAR",
    "files": "path VARCHAR, basename VARCHAR, is_dir BOOLEAN",
    "symbols": "name VARCHAR, kind VARCHAR, path VARCHAR, line INTEGER",
    "tokens": "name VARCHAR",
    # The commit files/symbols/tokens were built from: one row, replaced by each sync.
    "code_ref": "ref VARCHAR, commit VARCHAR, indexed_at TIMESTAMP",
}


def ensure(scope: str) -> None:
    for table, columns in TABLES.items():
        run(f"CREATE TABLE IF NOT EXISTS tarchia.{scope}.{table} ({columns})")


def _latest(scope: str) -> str:
    return f"""
        SELECT cf_v.* FROM tarchia.{scope}.facts AS cf_v
        INNER JOIN (SELECT id AS lid, MAX(version_at) AS lv FROM tarchia.{scope}.facts GROUP BY id) AS cf_l
        ON cf_v.id = cf_l.lid AND cf_v.version_at = cf_l.lv
        WHERE cf_v.deleted IS FALSE
    """


def current_facts(scope: str) -> str:
    """The latest live version of every fact, as a subquery - always fresh, for sync and search."""
    return f"({_latest(scope)})"


def searchable(scope: str) -> None:
    """tarchia.<scope>.current_facts: the same rows as a materialized view, for OData `$search` over body.

    Refreshed by the catalog after every write to facts, so it trails a sync by one refresh.
    Run once per scope; re-running redefines the view.
    """
    run(f"CREATE OR REPLACE MATERIALIZED VIEW tarchia.{scope}.current_facts AS {_latest(scope)}")
    run(f"ALTER TABLE tarchia.{scope}.current_facts SET TBLPROPERTIES ('search_column' = 'body')")
    # The next refresh embeds every body (MiniLM, on the worker); later refreshes carry vectors forward.
    run(f"CREATE EMBEDDING INDEX body_embedding ON tarchia.{scope}.current_facts (body)")
