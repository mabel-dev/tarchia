"""python -m tarchia remember <scope> <id> [--archived]   (memory text - frontmatter + body - on stdin)
python -m tarchia forget <scope> <id>
python -m tarchia show <scope> <id>
python -m tarchia search <scope> <query> [limit]
python -m tarchia recall <scope>   (UserPromptSubmit hook: hook JSON on stdin)
python -m tarchia start <scope>    (SessionStart hook: the MEMORY index)
python -m tarchia touched <scope>  (PostToolUse hook on Read/Edit/Write: facts about the file, once per session)
python -m tarchia file <scope> <path>   (every fact about one file, ranked)
python -m tarchia sync <scope> <tree> <ref> <commit> [--oidc] [--quality <table>]   (rebuild files/symbols/tokens from a checkout of <commit>; CI. --quality: also replace <table> with tarchia.quality's findings)
python -m tarchia import <scope> <memory_dir>   (a memory directory becomes the whole of the live facts)
python -m tarchia populate <scope> <memory_dir>   (replace facts/anchors/links/chunks via upload; the code tables are CI's)
python -m tarchia stale <scope>
python -m tarchia chunked <scope>   (create fact_chunks + the current_chunks view and index, and fill it in steps; needs the scope's owner)
python -m tarchia eval <scope> <cases.jsonl> [facts|chunks]   (recall@k / MRR of search over labelled questions)
python -m tarchia searchable <scope>   (current_facts and current_chunks materialized views with their embedding indexes)"""

import sys

from tarchia import chunks, code, memory, schema, stale, status, upload

command, scope, *rest = sys.argv[1:]
if command == "remember":
    fid, *flags = rest
    if flags not in ([], ["--archived"]):
        raise SystemExit(__doc__)
    print(memory.remember(scope, fid, sys.stdin.read(), archived=bool(flags)))
elif command == "forget":
    (fid,) = rest
    print(memory.forget(scope, fid))
elif command == "show":
    from tarchia import odata
    (fid,) = rest
    row = odata.fact(scope, fid)
    print(f"# {row['id']} ({row['kind']}): {row['description']}\nstatus: {status(row) or '-'}\n\n{row['body']}")
elif command == "sync":
    # No schema.ensure: CI holds only an upload identity, so the tables must already exist.
    tree, ref, commit, *flags = rest
    oidc = "--oidc" in flags
    flags = [f for f in flags if f != "--oidc"]
    if flags and (len(flags) != 2 or flags[0] != "--quality"):
        raise SystemExit(__doc__)
    print(code.load(scope, tree, ref, commit, oidc=oidc, quality_table=flags[1] if flags else None))
elif command == "import":
    (memory_dir,) = rest
    schema.ensure(scope)
    print(memory.import_dir(scope, memory_dir))
elif command == "populate":
    # files/symbols/tokens/code_ref are written only by `sync` (CI, from main as pushed).
    (memory_dir,) = rest
    schema.ensure(scope)
    facts, anchors, links, stats = memory.build(memory.from_dir(memory_dir), {})
    try:  # a rebuild is not refused, but a too-big index is said
        memory.index_size(scope, memory.from_dir(memory_dir), {})
    except SystemExit as e:
        print(str(e).replace("refused - ", "warning - "), file=sys.stderr)
    for table, columns, rows in (
        ("facts", memory.FACT_COLUMNS, facts),
        ("anchors", memory.ANCHOR_COLUMNS, anchors),
        ("links", memory.LINK_COLUMNS, links),
        ("fact_chunks", chunks.COLUMNS, chunks.rows(memory.from_dir(memory_dir))),
    ):
        upload.push(f"tarchia.{scope}.{table}", columns, rows)
        print(table, len(rows))
elif command == "recall":
    from tarchia import recall
    recall.prompt(scope)
elif command == "start":
    from tarchia import recall
    recall.start(scope)
elif command == "touched":
    from tarchia import filefacts
    filefacts.hook(scope)
elif command == "file":
    from tarchia import filefacts
    (path,) = rest
    filefacts.report(scope, path)
elif command == "searchable":
    schema.searchable(scope)
elif command == "chunked":
    # One-off per scope: the chunk table, its view and index, then the chunks of the live facts.
    schema.ensure(scope)
    schema.chunked(scope)
    print("chunks", memory.fill_chunks(scope))
elif command == "stale":
    (indexed,) = stale.indexed(scope)
    print(f"# against {indexed['ref']}@{indexed['commit']}, indexed {indexed['indexed_at']}", file=sys.stderr)
    for row in stale.report(scope):
        print(f"{row['verdict']}\t{row['fact_id']}\t{row['kind']}\t{row['value']}")
elif command == "search":
    # Each fact once, at its best-matching chunk; the line under it is where in the fact the match is.
    from tarchia.search import search_any
    query, *limit = rest
    for row in search_any(scope, query, *(int(n) for n in limit)):
        snippet = " ".join((row.get("chunk") or "").split("\n", 1)[-1].split())
        flags = f"\t[{status(row)}]" if status(row) else ""
        print(f"{row['score']:.3f}\t{row['id']}\t{row['description']}{flags}")
        if row.get("chunk"):
            print(f"\t\tchunk {row['chunk_no']}: {snippet[:200]}")
elif command == "eval":
    from tarchia import evaluate
    path, *index = rest
    ranker = evaluate.RANKERS[index[0] if index else "facts"]
    print(evaluate.report(evaluate.run(scope, evaluate.load(path), ranker=ranker)))
else:
    raise SystemExit(__doc__)
