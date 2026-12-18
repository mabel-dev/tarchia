"""Claude Code hooks that hand tarchia memory to the model; reads go through OData.

`prompt` (UserPromptSubmit): the facts most similar to the prompt, each shown by the chunks of it that
matched (tarchia/chunks.py), so an answer deep in a long fact is what the model sees.
`start` (SessionStart): the `MEMORY` fact - the standing index of rules and traps.
Both read the hook's JSON from stdin and print the hook's JSON answer; a failure exits
non-zero and Claude Code reports it, rather than the model silently working without memory.
"""

import json
import re
import sys
import urllib.error
from concurrent.futures import ThreadPoolExecutor

from tarchia import names, odata

# shortcut: prompts this short ("yes", "go on") are replies, not topics; raise if real questions get skipped.
MIN_PROMPT = 25
# shortcut: only the head of a long prompt is matched; split into chunks if pasted logs bury the question.
MAX_PROMPT = 4000
# Qwen3 over the chunk index (2026-12-18, 124 eval/ cases on opteryx_core): every expected hit in the top 5
# scored >= 0.479; 24 prompts about nothing in memory scored 0.22-0.52, 4 of them above this.
THRESHOLD = 0.45
# Stores without `current_chunks` (not yet `chunked`) are recalled from `current_facts`, one vector
# per fact: Qwen3 on whole facts (2026-12-18) put every expected top-5 hit at >= 0.501.
FACTS_THRESHOLD = 0.45
# Claude Code keeps a hook's context only up to ~10 KB (past it the model gets a 2 KB preview), so five
# facts get ~1.4 KB each (7k of text): a fact's best-matching chunks (~560 chars each) up to that.
MAX_BODY = 1400
# Chunks fetched per fact wanted, so `limit` distinct facts survive grouping by fact.
# 16: enough that a fact reordered up by its code names (tarchia/names.py) is among the hits - on the
# named eval cases 80 chunks held 38/40 expected facts, 40 chunks 36/40.
FANOUT = 16


# Claude Code keeps a hook's output only up to ~10 KB; past it the model gets a 2 KB preview and the rest
# goes to a file it never reads. `start` is held under START_LIMIT bytes (memory.check_index) for a margin.
HOOK_LIMIT = 10_000
START_LIMIT = 9_500


def _hook_json(event: str, text: str) -> str:
    return json.dumps({"hookSpecificOutput": {"hookEventName": event, "additionalContext": text}}, ensure_ascii=False)


def _answer(event: str, text: str) -> None:
    print(_hook_json(event, text))


def _join(chunks: list) -> str:
    """Chunk texts [(chunk_no, text)] in order as one text: neighbours lose the paragraphs they share
    (chunks overlap by design), gaps are marked."""
    out, last = "", None
    for n, text in chunks:
        if last is None:
            out = text
        elif n == last + 1:
            paragraphs = text.split("\n\n")
            shared = next((k for k in range(len(paragraphs) - 1, 0, -1)
                           if out.endswith("\n\n".join(paragraphs[:k]))), 0)
            out += "\n\n" + "\n\n".join(paragraphs[shared:])
        else:
            out += "\n[...]\n" + text
        last = n
    return out


def prompt_context(scope: str, prompt: str, limit: int = 5) -> str:
    """The additionalContext for one prompt, or "" when nothing is worth saying."""
    prompt = prompt.strip()
    if len(prompt) < MIN_PROMPT:
        return ""
    with ThreadPoolExecutor(2) as pool:
        named = pool.submit(_named, scope, prompt)
        similar = pool.submit(odata.facts, scope, view="current_chunks", search=prompt[:MAX_PROMPT],
                              match_threshold=THRESHOLD, select="fact_id,chunk_no,chunk", top=limit * FANOUT)
    try:
        hits = similar.result()
    except urllib.error.HTTPError as e:
        # 404: no chunk view; 400 naming the embedding index: a view without one. Not `chunked` yet.
        if e.code == 404 or (e.code == 400 and "embedding index" in e.read().decode(errors="replace")):
            return _facts_context(scope, prompt, limit)
        raise
    grouped = {}  # fact id -> its chunks, best first; facts in order of their best chunk
    for hit in hits:
        grouped.setdefault(hit["fact_id"], []).append(hit)
    if not grouped:
        return ""
    # Facts that mention the prompt's rare code names move up; names never add a fact (tarchia/names.py).
    matched = {fid: grouped[fid] for fid in names.rerank(list(grouped), named.result())[:limit]}
    parts = [f"tarchia recall ({scope}): the memories most similar to this prompt (and to the code it names), "
             "best first, each by the parts of it that matched - use any that bear on it."]
    for fid, chunks in matched.items():
        description = chunks[0]["chunk"].split("\n", 1)[0]
        kept, size = [], 0
        for chunk in chunks:
            text = chunk["chunk"].split("\n", 1)[-1]
            if kept and size + len(text) > MAX_BODY:
                break
            kept.append((chunk["chunk_no"], text))
            size += len(text)
        shown = _join(sorted(kept))
        parts.append(f"=== {fid}: {description}\n{shown}\n[the whole fact: `python -m tarchia show {scope} {fid}`]")
    return "\n\n".join(parts)


def _named(scope: str, prompt: str) -> dict:
    """names.lookup_odata, or {} if it fails: the names only reorder, so recall goes on without them."""
    try:
        return names.lookup_odata(scope, prompt[:MAX_PROMPT])
    except Exception as e:
        print(f"tarchia: name lookup failed, similarity only: {str(e)[:160]}", file=sys.stderr)
        return {}


def _facts_context(scope: str, prompt: str, limit: int) -> str:
    """Recall for a store with no chunk index: whole facts by one vector each, cut at MAX_BODY."""
    hits = odata.facts(scope, search=prompt[:MAX_PROMPT], match_threshold=FACTS_THRESHOLD,
                       filter="archived eq false and id ne 'MEMORY'", select="id,description,body", top=limit)
    if not hits:
        return ""
    parts = [f"tarchia recall ({scope}): the memories most similar to this prompt, best first - use any that bear on it."]
    for hit in hits:
        body = hit["body"]
        if len(body) > MAX_BODY:
            body = body[:MAX_BODY] + f"\n[... cut at {MAX_BODY} of {len(body)} chars: `python -m tarchia show {scope} {hit['id']}`]"
        parts.append(f"=== {hit['id']}: {hit['description']}\n{body}")
    return "\n\n".join(parts)


def prompt(scope: str) -> None:
    text = prompt_context(scope, json.load(sys.stdin)["prompt"])
    if text:
        _answer("UserPromptSubmit", text)


# `[x](id.md)` in the index prints as `[x](id)`: the `.md` says nothing and costs ~300 bytes of START_LIMIT.
INDEX_LINK_MD = re.compile(r"\]\(([^)\s]+)\.md\)")


def start_text(scope: str, index: str, others: list) -> str:
    """The SessionStart context: how to use tarchia, then the `MEMORY` index whole."""
    tarchia = "cd /Users/justin/Nextcloud/tarchia && python -m tarchia"
    return (
        f"tarchia memory ({scope}): memory lives in tarchia, not local files. Each `[x](<id>)` or `[[x]]` link "
        f"below is a fact: `{tarchia} show {scope} <id>`.\n\n"
        f"Prompts recall only from `{scope}`. Other repos' stores ({', '.join(f'`{s}`' for s in others)}): "
        f"`search <store> \"<topic>\"`, `show <store> MEMORY|<id>` (MEMORY is the index)."
        f"\n\n{INDEX_LINK_MD.sub(r'](\1)', index)}"
    )


def start_size(scope: str, index: str) -> int:
    """Bytes `start` would print with this `MEMORY` body."""
    others = [s for s in odata.stores() if s != scope]
    return len(_hook_json("SessionStart", start_text(scope, index, others)).encode())


def start(scope: str) -> None:
    index = odata.fact(scope, "MEMORY")["body"]
    others = [s for s in odata.stores() if s != scope]
    _answer("SessionStart", start_text(scope, index, others))
