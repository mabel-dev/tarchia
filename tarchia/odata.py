"""Reads of `current_facts` through the OData service - no DBAPI, so the hooks stay fast."""

import base64
import json
import urllib.parse
import urllib.request

from tarchia import credentials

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
    """One live fact by id; a missing id is an error, not an empty answer."""
    rows = facts(scope, filter=f"id eq '{fid.replace(chr(39), chr(39) * 2)}'", select="id,description,kind,body,archived")
    if len(rows) != 1:
        raise SystemExit(f"tarchia: {len(rows)} live facts with id {fid!r} in {scope}")
    return rows[0]
