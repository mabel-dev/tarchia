"""Facts cut into pieces the embedder reads whole.

Chunks were sized for MiniLM (all-MiniLM-L6-v2, `minilm-l6-v2:256`), the embedder before Qwen3: it
embedded at most 256 WordPiece tokens and dropped the rest, so one vector per fact saw only its
first ~1k characters (measured 2026-12-06: text past ~1.1k characters of prose moved no score).
Recall now embeds with Qwen3 and still ranks these chunks; the cutoffs in tarchia/recall.py were
measured that way (2026-12-18). Each chunk is the fact's description followed by a
run of body paragraphs, kept under the window so every chunk is embedded whole; consecutive
chunks overlap by a paragraph or so, so an answer that straddles a cut is whole in one of them.

shortcut: token counts are estimated, not counted - the vocab lives on the servers, not here.
`estimate` over-counts on purpose (long words, identifiers, digits and punctuation cost more than
they would in WordPiece), so chunks come out a little short rather than truncated. Swap in the
real WordPiece tokenizer if the vocab is ever vendored.
"""

import math
import re

# MiniLM's window (chunks are still cut to it), less [CLS]/[SEP] and a margin for estimation error.
WINDOW = 256
BUDGET = 200
OVERLAP = 40
MAX_PREFIX = 60

PIECES = re.compile(r"[A-Za-z]+|\d+|[^\sA-Za-z\d]")


def estimate(text: str) -> int:
    """An upper-leaning estimate of the WordPiece tokens in `text`.

    BERT's basic tokenizer splits on whitespace and makes every punctuation mark its own token;
    camelCase and snake_case fall apart the same way here. Short words are usually one piece;
    longer ones are charged a piece per four letters, digits a piece per three.
    """
    total = 0
    for piece in PIECES.findall(text):
        if piece[0].isalpha():
            total += 1 if len(piece) <= 6 else math.ceil(len(piece) / 4)
        elif piece[0].isdigit():
            total += math.ceil(len(piece) / 3)
        else:
            total += 1
    return total


def _units(body: str, budget: int) -> list:
    """Paragraphs, then lines, then word runs: the largest pieces that each fit `budget`."""
    out = []
    for paragraph in re.split(r"\n\s*\n", body):
        if not paragraph.strip():
            continue
        if estimate(paragraph) <= budget:
            out.append(paragraph.strip())
            continue
        for line in paragraph.splitlines():
            if not line.strip():
                continue
            if estimate(line) <= budget:
                out.append(line.rstrip())
                continue
            run, cost = [], 0
            for word in line.split():
                w = estimate(word)
                if run and cost + w > budget:
                    out.append(" ".join(run))
                    run, cost = [], 0
                run.append(word[:400])  # a single huge token (a hash, a URL) still fits
                cost += min(w, budget)
            if run:
                out.append(" ".join(run))
    return out


def prefix(name: str, description: str) -> str:
    """The head every chunk of a fact starts with: what the fact is about, in its own words."""
    head = (description or name or "").strip()
    words = head.split()
    while words and estimate(" ".join(words)) > MAX_PREFIX:
        words.pop()
    return " ".join(words)


def split(name: str, description: str, body: str) -> list:
    """The chunk texts for one fact, in order; never empty."""
    head = prefix(name, description)
    budget = BUDGET - estimate(head) - 1
    units = _units(body or "", budget)
    if not units:
        return [head]
    chunks, current, cost = [], [], 0
    for unit in units:
        u = estimate(unit)
        if current and cost + u > budget:
            chunks.append(current)
            # Carry the tail of this chunk forward, up to OVERLAP tokens.
            carry, carried = [], 0
            for prev in reversed(current):
                p = estimate(prev)
                if carried + p > OVERLAP or carried + p + u > budget:
                    break
                carry.insert(0, prev)
                carried += p
            current, cost = carry, carried
        current.append(unit)
        cost += u
    if current:
        chunks.append(current)
    return [head + "\n" + "\n\n".join(c) for c in chunks]


COLUMNS = ["fact_id", "chunk_no", "chunk"]


def rows(sources: dict) -> list:
    """(fact_id, chunk_no, chunk) for every live, unarchived fact in `sources` {id: (meta, body, archived)}."""
    out = []
    for fid, (meta, body, archived) in sorted(sources.items()):
        if archived or fid == "MEMORY" or fid.startswith("index_"):
            continue
        for n, text in enumerate(split(meta.get("name", fid), meta.get("description"), body)):
            out.append((fid, n, text))
    return out
