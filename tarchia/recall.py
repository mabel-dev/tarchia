"""Claude Code hooks that hand tarchia memory to the model; reads go through OData.

`prompt` (UserPromptSubmit): the facts most similar to the prompt, their text inline.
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
# The core embedder scores related text ~0.2-0.45, under the engine's 0.5 default (kept, 2026-12-04).
THRESHOLD = 0.2
# Claude Code keeps a hook's context only up to ~10 KB (past it the model gets a 2 KB preview), so five
# facts get ~1.4 KB each (7k of text). shortcut: most facts are cut (p50 is ~2.4k); `show` has the rest.
MAX_BODY = 1400


def _answer(event: str, text: str) -> None:
    print(json.dumps({"hookSpecificOutput": {"hookEventName": event, "additionalContext": text}}, ensure_ascii=False))


def prompt_context(scope: str, prompt: str, limit: int = 5) -> str:
    """The additionalContext for one prompt, or "" when nothing is worth saying."""
    prompt = prompt.strip()
    if len(prompt) < MIN_PROMPT:
        return ""
    hits = odata.facts(scope, search=prompt[:MAX_PROMPT], match_threshold=THRESHOLD,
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


def start(scope: str) -> None:
    index = odata.fact(scope, "MEMORY")["body"]
    others = ", ".join(f"`{s}`" for s in odata.stores() if s != scope)
    _answer("SessionStart", (
        f"tarchia memory ({scope}) - memory lives in tarchia, not in local files. The standing index follows; "
        f"each `[x](<id>.md)` link names a fact: read it with `python -m tarchia show {scope} <id>` "
        f"(run from /Users/justin/Nextcloud/tarchia).\n\n"
        f"Other repos keep their own stores: {others}. Each prompt recalls only from `{scope}`; when work touches "
        f"another repo, read its memory yourself: `python -m tarchia search <store> \"<topic>\"` finds facts, "
        f"`python -m tarchia show <store> MEMORY` gives its standing index, `python -m tarchia show <store> <id>` one fact."
        f"\n\n{index}"
    ))
