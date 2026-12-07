"""tarchia.<scope>.facts/anchors/links: memories written one at a time (`remember`, `forget`), or a
Claude Code memory directory imported whole (`import`).

Every write rebuilds from the full set of live facts, so the index markers (trap, important...)
and the derived anchors and links always follow the `MEMORY` and `index_*` facts that carry them.
"""

import hashlib
import json
import os
import re
import sys
import time

from tarchia import chunks, insert, now, run, upload
from tarchia.schema import current_facts

FACT_COLUMNS = [
    "id", "version_at", "content_hash", "name", "description", "kind", "body",
    "trap", "important", "open", "fixed", "ruled", "archived", "deleted", "source_modified",
]
MARKERS = {"⛔": "trap", "⭐": "important", "🔴": "open", "✅": "fixed"}
INDEX_LINK = re.compile(r"([⛔⭐🔴✅]*)\[[^\]]*\]\(([^)\s]+\.md)\)([⛔⭐🔴✅]*)")
WIKI_LINK = re.compile(r"\[\[([^\]]+)\]\]")
MD_LINK = re.compile(r"\]\(([^)\s/]+\.md)\)")
BACKTICK = re.compile(r"`([^`\n]+)`")
PYTEST_ID = re.compile(r"^[\w/.-]+\.py::")
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
PATH_SUFFIXES = (
    ".py", ".pyx", ".pxd", ".pxi", ".h", ".hpp", ".c", ".cc", ".cpp", ".rs", ".md",
    ".toml", ".yaml", ".yml", ".json", ".sql", ".slt", ".sh", ".txt", ".cfg",
)


def parse(text: str):
    """(frontmatter dict, body) of one memory's text."""
    if not text.startswith("---\n"):
        return {}, text
    head, _, body = text[4:].partition("\n---\n")
    meta = {}
    for line in head.splitlines():
        key, sep, value = line.strip().partition(":")
        if not sep:
            continue
        value = value.strip()
        # A JSON string only when the whole value is one; `"x" y` is plain text.
        if value.startswith('"'):
            decoded, end = json.JSONDecoder().raw_decode(value)
            value = decoded if end == len(value) else value
        meta[key] = value
    return meta, body.lstrip("\n")


def markers(sources: dict) -> dict:
    """{fact id: set of marker names} from the index lines (`MEMORY`, `index_*`) that link to it."""
    found = {}
    for fid, (_, body, _) in sources.items():
        if fid == "MEMORY" or fid.startswith("index_"):
            for before, target, after in INDEX_LINK.findall(body):
                flags = {MARKERS[c] for c in before + after}
                found.setdefault(target[:-3], set()).update(flags)
    return found


def anchor(raw: str):
    """(kind, value) for a backticked span that names code, else None.

    shortcut: lexical guesses only - prose in backticks that happens to look like
    an identifier still becomes a symbol anchor; tighten once the stale report shows the noise.
    """
    text = raw.strip().rstrip(",.;")
    if any(c in text for c in " *{}<>") or "://" in text or text.startswith(("/", "~", "$", "-")):
        return None
    if PYTEST_ID.match(text):
        text = text.split("::", 1)[0]
    elif "::" in text:
        text = text.rsplit("::", 1)[-1]  # C++ scope: the member is the name
    if "/" in text or text.endswith(PATH_SUFFIXES):
        text = re.sub(r":\d+(-\d+)?$", "", text)
        return ("path", text.rstrip("/")) if "/" in text else ("filename", text)
    if text.endswith("()"):
        text = text[:-2]
    name = text.rsplit(".", 1)[-1]
    if len(name) < 4 or not IDENT.match(name) or not all(IDENT.match(p) for p in text.split(".")):
        return None
    if "_" in name or re.search(r"[a-z][A-Z]", name) or raw.strip().endswith("()"):
        return ("symbol", name)
    return None


def from_dir(memory_dir: str) -> dict:
    """{id: (frontmatter, body, archived)} for a Claude Code memory directory, MEMORY.md included."""
    sources = {}
    for folder, archived in ((memory_dir, False), (os.path.join(memory_dir, "_archive"), True)):
        if archived and not os.path.isdir(folder):
            continue
        for entry in os.listdir(folder):
            if entry.endswith(".md"):
                with open(os.path.join(folder, entry), encoding="utf-8") as f:
                    sources[entry[:-3]] = (*parse(f.read()), archived)
    return sources


def from_tarchia(scope: str):
    """({id: (frontmatter, body, archived)}, {id: content_hash}) for the live facts - fresh, not the view."""
    rows = run(f"SELECT id, content_hash, name, description, kind, body, archived, source_modified FROM {current_facts(scope)} AS f")
    sources = {
        r["id"]: ({"name": r["name"], "description": r["description"], "type": r["kind"], "modified": r["source_modified"]},
                  r["body"], r["archived"])
        for r in rows
    }
    return sources, {r["id"]: r["content_hash"] for r in rows}


def link_key(slug: str) -> str:
    """How a link is matched to a fact: case, `-`/`_` and spaces don't count (`[[a-b]]` is `a_b`)."""
    return re.sub(r"[-_\s]+", "_", slug.strip().lower())


def resolver(names: dict, ids) -> callable:
    """slug -> fact id or None: an exact name, then an exact id, then either one by `link_key`."""
    loose = {}
    for key, fid in [*((fid, fid) for fid in ids), *names.items()]:
        loose.setdefault(link_key(key), fid)
    return lambda slug: names.get(slug) or (slug if slug in ids else loose.get(link_key(slug)))


def build(sources: dict, current: dict):
    """(facts, anchors, links, stats): fact rows are only the versions that differ from `current` {id: hash}."""
    flags = markers(sources)
    stamp = now()
    facts, anchors, bodies, names = [], [], {}, {}
    for fid, (meta, body, archived) in sorted(sources.items()):
        mine = flags.get(fid, set())
        row = {
            "name": meta.get("name", fid),
            "description": meta.get("description"),
            "kind": meta.get("type"),
            "body": body,
            "trap": "trap" in mine,
            "important": "important" in mine,
            "open": "open" in mine,
            "fixed": "fixed" in mine,
            "ruled": "RULED" in (meta.get("description") or "") or "RULED" in body,
            "archived": archived,
            "source_modified": meta.get("modified"),
        }
        digest = hashlib.sha256(json.dumps(row, sort_keys=True).encode()).hexdigest()
        names[row["name"]] = fid
        bodies[fid] = (row["description"] or "") + "\n" + body
        if current.get(fid) != digest:
            facts.append((fid, stamp, digest, *(row[c] for c in FACT_COLUMNS[3:13]), False, row["source_modified"]))

    gone = [fid for fid in current if fid not in bodies]
    facts += [(fid, stamp, None, None, None, None, None, False, False, False, False, False, False, True, None) for fid in gone]

    links = []
    resolve = resolver(names, bodies)
    for fid, text in bodies.items():
        seen = set()
        for raw in BACKTICK.findall(text):
            found = anchor(raw)
            if found and found not in seen:
                seen.add(found)
                parts = found[1].split("/")
                anchors.append((fid, found[0], found[1], raw, parts[-1], parts[0]))
        for slug in WIKI_LINK.findall(text):
            links.append((fid, resolve(slug), slug))
        for target in MD_LINK.findall(text):
            links.append((fid, resolve(target[:-3]), target))

    stats = {"facts": len(bodies), "new_versions": len(facts) - len(gone), "tombstones": len(gone),
             "anchors": len(anchors), "links": len(links)}
    return facts, anchors, links, stats


ANCHOR_COLUMNS = ["fact_id", "kind", "value", "raw", "basename", "root"]
LINK_COLUMNS = ["src_id", "dst_id", "raw"]


def write(scope: str, sources: dict, current: dict) -> dict:
    """Make `sources` the live facts: new versions for what changed, tombstones for what is gone.

    shortcut: anchors, links and chunks are replaced whole, so two writers at once can drop each other's
    until the next write; give them per-fact versions if concurrent sessions make that visible.
    """
    facts, anchors, links, stats = build(sources, current)
    insert(f"tarchia.{scope}.facts", FACT_COLUMNS, facts)
    upload.push(f"tarchia.{scope}.anchors", ANCHOR_COLUMNS, anchors)
    upload.push(f"tarchia.{scope}.links", LINK_COLUMNS, links)
    pieces = chunks.rows(sources)
    upload.push(f"tarchia.{scope}.fact_chunks", chunks.COLUMNS, pieces)
    stats["chunks"] = len(pieces)
    return stats


def index_size(scope: str, new: dict, old: dict) -> int | None:
    """Bytes `start` would print with `new`'s `MEMORY`; a write that takes it past START_LIMIT is refused,
    unless it shrinks it (a trim must land even while the index is still too big). None: no MEMORY change."""
    from tarchia import recall
    body = new.get("MEMORY", (None, None, None))[1]
    before = old.get("MEMORY", (None, None, None))[1]
    if body is None or body == before:
        return None
    size = recall.start_size(scope, body)
    if size > recall.START_LIMIT and (before is None or size > recall.start_size(scope, before)):
        raise SystemExit(
            f"tarchia: refused - with this MEMORY the SessionStart hook prints {size} bytes, over {recall.START_LIMIT} "
            f"(Claude Code shows only a 2 KB preview past ~{recall.HOOK_LIMIT}). Shorten index lines first; "
            f"details belong in the facts.")
    return size


def import_dir(scope: str, memory_dir: str) -> dict:
    """Make a memory directory the whole of the live facts (facts not in it are tombstoned)."""
    sources = from_dir(memory_dir)
    old, current = from_tarchia(scope)
    size = index_size(scope, sources, old)
    return {**write(scope, sources, current), **({"index_bytes": size} if size else {})}


def remember(scope: str, fid: str, text: str, archived: bool = False) -> dict:
    """Add or replace one fact; `text` is a memory file's text (frontmatter + body)."""
    sources, current = from_tarchia(scope)
    old = dict(sources)
    sources[fid] = (*parse(text), archived)
    size = index_size(scope, sources, old)
    return {**write(scope, sources, current), **({"index_bytes": size} if size else {})}


def forget(scope: str, fid: str) -> dict:
    """Tombstone one live fact; an id that is not live is an error."""
    sources, current = from_tarchia(scope)
    if fid not in sources:
        raise SystemExit(f"tarchia: no live fact {fid!r} in {scope}")
    del sources[fid]
    return write(scope, sources, current)


def fill_chunks(scope: str, step: int = 1000, wait: int = 1800, poll: int = 45) -> int:
    """Fill a new scope's `current_chunks` a step at a time; returns the chunk count.

    A refresh that embeds ~10k new chunks at once has killed the worker (2026-12-06), so
    `fact_chunks` is loaded as a growing prefix, `step` more each time, and each upload's
    refresh (fired by the view's trigger) must land before the next: the earlier chunks carry
    their vectors forward, so each refresh embeds only the new step.
    """
    pieces = chunks.rows(from_tarchia(scope)[0])
    view = f"tarchia.{scope}.current_chunks"
    target = 0
    while target < len(pieces):
        target = min(target + step, len(pieces))
        upload.push(f"tarchia.{scope}.fact_chunks", chunks.COLUMNS, pieces[:target])
        start = time.time()
        while True:
            time.sleep(poll)
            try:
                if run(f"SELECT COUNT(*) AS n FROM {view}")[0]["n"] == target:
                    break
            except Exception as e:  # the client gives up while the worker is busy; the refresh goes on
                print(f"tarchia: count failed, retrying: {str(e)[:160]}", file=sys.stderr)
            if time.time() - start > wait:
                raise SystemExit(f"tarchia: {view} did not reach {target} rows in {wait}s")
        print(f"{view}: {target} / {len(pieces)} chunks", file=sys.stderr)
    return len(pieces)
