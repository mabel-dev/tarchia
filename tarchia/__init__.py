"""tarchia - agent memory held in Opteryx.

Datasets are `tarchia.<scope>.<table>` on opteryx.app, reached through the
opteryx-sqlalchemy DBAPI (sibling checkout, OPTERYX_SQLALCHEMY). Credentials are
`USER:<name>` and `TOKEN:<secret>` lines in ~/.tarchia/token.
"""

import os
import sys
from datetime import datetime, timezone
from functools import cache

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OPTERYX_SQLALCHEMY = os.environ.get("OPTERYX_SQLALCHEMY", os.path.join(os.path.dirname(HERE), "opteryx-sqlalchemy"))
TOKEN_FILE = os.path.expanduser("~/.tarchia/token")

def credentials() -> tuple:
    """(user, token) from the USER:/TOKEN: lines of TOKEN_FILE."""
    with open(TOKEN_FILE, encoding="utf-8") as f:
        creds = dict(line.strip().split(":", 1) for line in f if line.strip())
    return creds["USER"], creds["TOKEN"]


@cache
def _connection():
    """The DBAPI connection, opened on first use so OData-only callers (recall) never open it."""
    sys.path.insert(0, OPTERYX_SQLALCHEMY)
    from sqlalchemy_dialect import dbapi

    user, token = credentials()
    return dbapi.connect(host="opteryx.app", port=443, ssl=True, username=user, token=token)


def now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def lit(value) -> str:
    """A Python value as a SQL literal."""
    if value is None:
        return "NULL"
    if value is True:
        return "TRUE"
    if value is False:
        return "FALSE"
    if type(value) is int:
        return str(value)
    if type(value) is datetime:
        return f"CAST('{value.isoformat(sep=' ')}' AS TIMESTAMP)"
    return "'" + str(value).replace("'", "''") + "'"


def run(sql: str) -> list:
    """Execute one statement; rows come back as dicts."""
    cursor = _connection().cursor()
    cursor.execute(sql)
    if cursor.description is None:
        return []
    names = [d[0] for d in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


# The jobs API refuses statements over 256,000 characters.
MAX_SQL = 250_000


def insert(table: str, columns: list, rows: list) -> None:
    head = f"INSERT INTO {table} ({', '.join(columns)}) VALUES "
    batch, size = [], len(head)
    for row in rows:
        values = "(" + ",".join(lit(v) for v in row) + ")"
        if len(head) + len(values) > MAX_SQL:
            raise ValueError(f"one {table} row is {len(values)} characters, over the {MAX_SQL} statement limit")
        if size + len(values) + 1 > MAX_SQL:
            run(head + ",".join(batch))
            batch, size = [], len(head)
        batch.append(values)
        size += len(values) + 1
    if batch:
        run(head + ",".join(batch))


STATUS_COLUMNS = "trap,important,open,fixed,ruled,archived,source_modified,version_at"
_STATUS = (("trap", "⛔ trap"), ("important", "⭐ important"), ("open", "🔴 open"), ("fixed", "✅ fixed"),
           ("ruled", "RULED"), ("archived", "archived"))


def status(row: dict) -> str:
    """A fact's status flags and when it last changed, e.g. `🔴 open · updated 2026-09-30`: the memory's
    own `modified` date, else `stored` - when tarchia last took a changed version (an import counts)."""
    flags = [label for key, label in _STATUS if row.get(key)]
    if row.get("source_modified"):
        flags.append(f"updated {str(row['source_modified'])[:10]}")
    elif row.get("version_at"):
        flags.append(f"stored {str(row['version_at'])[:10]}")
    return " · ".join(flags)
