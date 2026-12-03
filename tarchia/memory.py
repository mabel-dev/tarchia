"""Import a Claude Code memory directory into tarchia.<scope>.facts/anchors/links."""

import hashlib
import json
import os
import re

from tarchia import insert, now, run, upload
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


def parse(path: str):
    """(frontmatter dict, body) of one memory file."""
    with open(path, encoding="utf-8") as f:
        text = f.read()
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


def markers(memory_dir: str) -> dict:
    """{file id: set of marker names} from the index lines that link to it."""
    found = {}
    for entry in os.listdir(memory_dir):
        if entry == "MEMORY.md" or (entry.startswith("index_") and entry.endswith(".md")):
            with open(os.path.join(memory_dir, entry), encoding="utf-8") as f:
                for before, target, after in INDEX_LINK.findall(f.read()):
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


def build(memory_dir: str, current: dict):
    """(facts, anchors, links, stats): fact rows are only the versions that differ from `current` {id: hash}."""
    flags = markers(memory_dir)
    sources = [(os.path.join(memory_dir, e), False) for e in os.listdir(memory_dir) if e.endswith(".md")]
    archive = os.path.join(memory_dir, "_archive")
    if os.path.isdir(archive):
        sources += [(os.path.join(archive, e), True) for e in os.listdir(archive) if e.endswith(".md")]

    stamp = now()
    facts, anchors, bodies, names = [], [], {}, {}
    for path, archived in sorted(sources):
        fid = os.path.basename(path)[:-3]
        if fid == "MEMORY":
            continue
        meta, body = parse(path)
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
    for fid, text in bodies.items():
        seen = set()
        for raw in BACKTICK.findall(text):
            found = anchor(raw)
            if found and found not in seen:
                seen.add(found)
                parts = found[1].split("/")
                anchors.append((fid, found[0], found[1], raw, parts[-1], parts[0]))
        for slug in WIKI_LINK.findall(text):
            links.append((fid, names.get(slug), slug))
        for target in MD_LINK.findall(text):
            links.append((fid, target[:-3] if target[:-3] in bodies else None, target))

    stats = {"facts": len(bodies), "new_versions": len(facts) - len(gone), "tombstones": len(gone),
             "anchors": len(anchors), "links": len(links)}
    return facts, anchors, links, stats


ANCHOR_COLUMNS = ["fact_id", "kind", "value", "raw", "basename", "root"]
LINK_COLUMNS = ["src_id", "dst_id", "raw"]


def load(scope: str, memory_dir: str) -> dict:
    current = {r["id"]: r["content_hash"] for r in run(f"SELECT id, content_hash FROM {current_facts(scope)}")}
    facts, anchors, links, stats = build(memory_dir, current)
    insert(f"tarchia.{scope}.facts", FACT_COLUMNS, facts)
    upload.push(f"tarchia.{scope}.anchors", ANCHOR_COLUMNS, anchors)
    upload.push(f"tarchia.{scope}.links", LINK_COLUMNS, links)
    return stats
