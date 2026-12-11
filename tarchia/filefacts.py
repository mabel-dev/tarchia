"""Facts about the file being read or edited - memory triggered by the code touched, not the prompt.

Most prompts mid-task ("go on", "copy the wasm into docs/") match no memory, but the files the model
opens are what memories are about. A fact is about a file when its anchors name it:

- a `path` anchor equal to the file's repo path, or its tail (`binder/x.py` for `opteryx/planner/binder/x.py`);
- a `filename` anchor equal to its basename - weaker when other files in the tree share that name;
- a `symbol` anchor naming something defined in the file (`symbols`, from the code index) - weaker when
  that name is defined in other files too.

The code index is `main` as pushed (tarchia/code.py): a file not on `main` is known only by its path.

`hook` (PostToolUse on Read/Edit/Write): the facts about a file the first time this session touches
it, a fact once per session, as one line each - the model `show`s the ones that bear on its work.
`report` (`python -m tarchia file`): every fact about one file, ranked.
"""

import json
import os
import re
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

from tarchia import STATUS_COLUMNS, odata, status

TOOLS = {"Read", "Edit", "MultiEdit", "Write", "NotebookEdit"}
# Facts listed per file by the hook. compiler.py is named by ~45 facts and its symbols by ~100 more:
# one line each keeps a file's answer under ~1.5 KB.
SHOWN = 8
# A fact must score this much to be listed: a full or tail path, a filename no other file shares, or
# two names defined only in this file. A shared filename (`__init__.py`) or a name defined in many
# files (`copy`, `_rows`) alone is not enough.
MIN_SCORE = 1.0
# A description past this is cut: some run to 500 characters, and the line is a pointer, `show` has the rest.
DESCRIPTION = 180
# Per-kind weights; a symbol defined in n files counts 1/n, a filename shared by n files counts 1/n.
PATH, FILENAME, SYMBOL, SYMBOL_CAP = 2.0, 2.0, 1.0, 3.0
FLAG_BONUS = {"trap": 1.5, "important": 0.5, "open": 0.5}
# `x.py:120` or `x.py::fn` in an anchor's raw text: where in the file the fact points.
WHERE = re.compile(r"(?::(\d+(?:-\d+)?)$)|(?:::([\w.]+)$)")
# OData filter values per request: ~165 names (compiler.py) made a 3.4 KB filter and answered in 0.3 s.
IN_BATCH = 200


def repo_path(file_path: str) -> str | None:
    """`file_path` relative to the git checkout holding it, `/`-separated, or None outside one."""
    path = os.path.abspath(file_path)
    directory = os.path.dirname(path)
    while True:
        if os.path.exists(os.path.join(directory, ".git")):
            return os.path.relpath(path, directory).replace(os.sep, "/")
        parent = os.path.dirname(directory)
        if parent == directory:
            return None
        directory = parent


def _quote(v: str) -> str:
    return "'" + v.replace("'", "''") + "'"


def _in(column: str, values) -> list:
    """OData `column in (...)` filters, batched so no URL grows too long."""
    values = sorted(values)
    return [f"{column} in ({','.join(_quote(v) for v in values[i:i + IN_BATCH])})"
            for i in range(0, len(values), IN_BATCH)]


def _rows(scope: str, view: str, filters: list, select: str) -> list:
    out = []
    for f in filters:
        out += odata.facts(scope, view=view, filter=f, select=select, top=10000)
    return out


def tail_match(rel: str, value: str) -> bool:
    return rel == value or rel.endswith("/" + value)


def score(rel: str, anchors: list, same_basename: int, defined_in: dict) -> dict:
    """{fact id: (score, [what matched])} from anchor rows [{fact_id, kind, value, raw}].

    `same_basename`: files in the tree with this file's basename. `defined_in`: {symbol: files defining it}.
    Index facts (`MEMORY`, `index_*`) link everything, so they are not about any one file.
    """
    basename = rel.rsplit("/", 1)[-1]
    found = {}
    for a in anchors:
        fid, kind, value = a["fact_id"], a["kind"], a["value"]
        if fid == "MEMORY" or fid.startswith("index_"):
            continue
        if kind == "path" and tail_match(rel, value):
            weight, label = PATH, "path"
        elif kind == "filename" and value == basename:
            weight, label = FILENAME / max(same_basename, 1), "filename"
        elif kind == "symbol" and value in defined_in:
            weight, label = SYMBOL / max(defined_in[value], 1), value
        else:
            continue
        where = WHERE.search(a.get("raw") or "")
        if where and kind != "symbol":
            label = f":{where.group(1)}" if where.group(1) else where.group(2)
        entry = found.setdefault(fid, {"path": 0.0, "symbol": 0.0, "labels": []})
        if kind == "symbol":
            entry["symbol"] += weight
        else:
            entry["path"] = max(entry["path"], weight)
        if label not in entry["labels"]:
            entry["labels"].append(label)
    return {fid: (e["path"] + min(e["symbol"], SYMBOL_CAP), e["labels"]) for fid, e in found.items()}


def rank(scored: dict, facts: dict) -> list:
    """[(fact row, score, labels)] best first: live facts over MIN_SCORE, flags added, newer first on a tie."""
    out = []
    for fid, (base, labels) in scored.items():
        row = facts.get(fid)
        if row is None or row.get("archived"):
            continue
        total = base + sum(bonus for flag, bonus in FLAG_BONUS.items() if row.get(flag))
        if base >= MIN_SCORE:
            out.append((row, total, labels))
    when = lambda r: str(r.get("source_modified") or r.get("version_at") or "")
    out.sort(key=lambda x: when(x[0]), reverse=True)
    out.sort(key=lambda x: x[1], reverse=True)
    return out


def about(scope: str, rel: str) -> list:
    """rank() for the file at repo path `rel`, read through OData (four requests in three round trips)."""
    basename = rel.rsplit("/", 1)[-1]
    with ThreadPoolExecutor(2) as pool:
        defined = pool.submit(odata.facts, scope, view="symbols", filter=f"path eq {_quote(rel)}", select="name", top=10000)
        twins = pool.submit(odata.facts, scope, view="files", filter=f"basename eq {_quote(basename)} and is_dir eq false",
                            select="path", top=10000)
    names = {r["name"] for r in defined.result() if not r["name"].startswith("__")}
    twins = [r["path"] for r in twins.result()]
    filters = [f"basename eq {_quote(basename)}"] + [f"kind eq 'symbol' and {f}" for f in _in("value", names)]
    anchors = _rows(scope, "anchors", filters, "fact_id,kind,value,raw")
    named = {a["value"] for a in anchors if a["kind"] == "symbol"} & names
    with ThreadPoolExecutor(2) as pool:
        definitions = pool.submit(_rows, scope, "symbols", _in("name", named), "name,path")
        ids = {a["fact_id"] for a in anchors}
        facts = pool.submit(_rows, scope, "current_facts", _in("id", ids), f"id,description,{STATUS_COLUMNS}")
    defined_in = {}
    for r in definitions.result():
        defined_in.setdefault(r["name"], set()).add(r["path"])
    defined_in = {n: len(paths) for n, paths in defined_in.items()}
    if rel not in twins:  # not on `main`: only a path anchor says a fact is about it
        anchors = [a for a in anchors if a["kind"] == "path"]
    scored = score(rel, anchors, len(twins), defined_in)
    return rank(scored, {r["id"]: r for r in facts.result()})


def line(row: dict, labels: list) -> str:
    flags = status(row)
    flags = " · ".join(f for f in flags.split(" · ") if not f.startswith(("updated", "stored"))) if flags else ""
    names = ", ".join(f"`{l}`" for l in labels[:4]) + (f" +{len(labels) - 4}" if len(labels) > 4 else "")
    description = row["description"] or ""
    if len(description) > DESCRIPTION:
        description = description[:DESCRIPTION].rsplit(" ", 1)[0] + " ..."
    return f"- {flags + ' ' if flags else ''}{row['id']} [{names}]: {description}"


def _seen_file(session: str) -> str:
    safe = re.sub(r"[^\w.-]", "_", session or "none")
    return os.path.join(tempfile.gettempdir(), f"tarchia-filefacts-{safe}.json")


def hook_text(scope: str, file_path: str, seen: dict) -> str:
    """The additionalContext for touching `file_path`, or "": updates `seen` {files, facts}."""
    rel = repo_path(file_path)
    if rel is None or rel in seen["files"]:
        return ""
    seen["files"].append(rel)
    ranked = [r for r in about(scope, rel) if r[0]["id"] not in seen["facts"]]
    if not ranked:
        return ""
    shown = ranked[:SHOWN]
    seen["facts"] += [row["id"] for row, _, _ in shown]
    more = len(ranked) - len(shown)
    tarchia = "cd /Users/justin/Nextcloud/tarchia && python -m tarchia"
    head = (f"tarchia ({scope}): memories about `{rel}` - what they name of it in brackets. "
            f"Read any that bear on this work: `{tarchia} show {scope} <id>`.")
    tail = f"\n{more} more: `{tarchia} file {scope} {rel}`." if more else ""
    return head + "\n" + "\n".join(line(row, labels) for row, _, labels in shown) + tail


def hook(scope: str) -> None:
    event = json.load(sys.stdin)
    file_path = (event.get("tool_input") or {}).get("file_path") or (event.get("tool_input") or {}).get("notebook_path")
    if event.get("tool_name") not in TOOLS or not file_path:
        return
    store = _seen_file(event.get("session_id"))
    try:
        with open(store, encoding="utf-8") as f:
            seen = json.load(f)
    except (OSError, ValueError):
        seen = {"files": [], "facts": []}
    text = hook_text(scope, file_path, seen)
    with open(store, "w", encoding="utf-8") as f:
        json.dump(seen, f)
    if text:
        print(json.dumps({"hookSpecificOutput": {"hookEventName": event.get("hook_event_name", "PostToolUse"),
                                                 "additionalContext": text}}, ensure_ascii=False))


def report(scope: str, path: str) -> None:
    rel = path if not os.path.exists(path) else (repo_path(path) or path)
    for row, total, labels in about(scope, rel):
        print(f"{total:.2f}\t{line(row, labels)[2:]}")
