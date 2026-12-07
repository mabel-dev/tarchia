"""Claude Code hooks that hand tarchia memory to the model; reads go through OData.

`prompt` (UserPromptSubmit): the facts most similar to the prompt, each shown by the chunks of it that
matched (tarchia/chunks.py), so an answer deep in a long fact is what the model sees.
`start` (SessionStart): the `MEMORY` fact - the standing index of rules and traps.
Both read the hook's JSON from stdin and print the hook's JSON answer; a failure exits
non-zero and Claude Code reports it, rather than the model silently working without memory.
"""

import json
import sys

from tarchia import odata

# shortcut: prompts this short ("yes", "go on") are replies, not topics; raise if real questions get skipped.
MIN_PROMPT = 25
# shortcut: only the head of a long prompt is matched; split into chunks if pasted logs bury the question.
MAX_PROMPT = 4000
# MiniLM over the chunk index (2026-12-06, eval/ cases): every expected hit in the top 5 scored >= 0.37,
# prompts about nothing in memory scored 0.22-0.26.
THRESHOLD = 0.35
# Claude Code keeps a hook's context only up to ~10 KB (past it the model gets a 2 KB preview), so five
# facts get ~1.4 KB each (7k of text): a fact's best-matching chunks (~560 chars each) up to that.
MAX_BODY = 1400
# Chunks fetched per fact wanted, so `limit` distinct facts survive grouping by fact.
FANOUT = 8


def _answer(event: str, text: str) -> None:
    print(json.dumps({"hookSpecificOutput": {"hookEventName": event, "additionalContext": text}}, ensure_ascii=False))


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
    hits = odata.facts(scope, view="current_chunks", search=prompt[:MAX_PROMPT], match_threshold=THRESHOLD,
                       select="fact_id,chunk_no,chunk", top=limit * FANOUT)
    matched = {}  # fact id -> its chunks, best first; facts in order of their best chunk
    for hit in hits:
        if hit["fact_id"] in matched or len(matched) < limit:
            matched.setdefault(hit["fact_id"], []).append(hit)
    if not matched:
        return ""
    parts = [f"tarchia recall ({scope}): the memories most similar to this prompt, best first, each by the "
             "parts of it that matched - use any that bear on it."]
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


def prompt(scope: str) -> None:
    text = prompt_context(scope, json.load(sys.stdin)["prompt"])
    if text:
        _answer("UserPromptSubmit", text)


def start(scope: str) -> None:
    index = odata.fact(scope, "MEMORY")["body"]
    others = ", ".join(f"`{s}`" for s in odata.stores() if s != scope)
    _answer("SessionStart", (
        f"tarchia memory ({scope}) - memory lives in tarchia, not in local files. The standing index follows; "
        f"each `[x](<id>.md)` or `[[x]]` link names a fact: read it with `python -m tarchia show {scope} <id>` "
        f"(run from /Users/justin/Nextcloud/tarchia).\n\n"
        f"Other repos keep their own stores: {others}. Each prompt recalls only from `{scope}`; when work touches "
        f"another repo, read its memory yourself: `python -m tarchia search <store> \"<topic>\"` finds facts, "
        f"`python -m tarchia show <store> MEMORY` gives its standing index, `python -m tarchia show <store> <id>` one fact."
        f"\n\n{index}"
    ))
