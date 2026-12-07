"""Reads of `current_facts` through the OData service - no DBAPI, so the hooks stay fast."""

import base64
import json
import urllib.parse
import urllib.request

from tarchia import STATUS_COLUMNS, credentials

ODATA = "https://odata.opteryx.app/api/v4"


def facts(scope: str, view: str = "current_facts", **params) -> list:
    """Rows of tarchia.<scope>.<view> (current_facts, current_chunks) for these OData query options (keys without the `$`)."""
    query = urllib.parse.urlencode({(k if k == "match_threshold" else "$" + k): v for k, v in params.items()})
    auth = base64.b64encode(":".join(credentials()).encode()).decode()
    request = urllib.request.Request(
        f"{ODATA}/tarchia/{scope}/{view}?{query}", headers={"Authorization": f"Basic {auth}"}
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)["value"]


def stores() -> list:
    """Every store this identity can read: the X of each tarchia.X.current_facts in the service document."""
    auth = base64.b64encode(":".join(credentials()).encode()).decode()
    request = urllib.request.Request(f"{ODATA}/", headers={"Authorization": f"Basic {auth}"})
    with urllib.request.urlopen(request, timeout=10) as response:
        names = [entry["name"].split(".") for entry in json.load(response)["value"]]
    return sorted(parts[1] for parts in names if len(parts) == 3 and parts[0] == "tarchia" and parts[2] == "current_facts")


def fact(scope: str, fid: str) -> dict:
    """One live fact by id, or by a link's spelling of it: its name, or the id with `-` for `_`
    (`[[group-limit-key-rule]]` finds `group_limit_key_rule`). A miss is an error, not an empty answer."""
    tries = list(dict.fromkeys([fid, fid.replace("-", "_")]))
    quote = lambda v: "'" + v.replace("'", "''") + "'"
    where = " or ".join([*(f"id eq {quote(t)}" for t in tries), f"name eq {quote(fid)}"])
    rows = facts(scope, filter=where, select=f"id,name,description,kind,body,{STATUS_COLUMNS}")
    exact = [r for r in rows if r["id"] == fid] or [r for r in rows if r["id"] in tries] or rows
    if len(exact) != 1:
        raise SystemExit(f"tarchia: {len(exact)} live facts with id {fid!r} in {scope}")
    return exact[0]
