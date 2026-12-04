"""python -m tarchia remember <scope> <id> [--archived]   (memory text - frontmatter + body - on stdin)
python -m tarchia forget <scope> <id>
python -m tarchia show <scope> <id>
python -m tarchia search <scope> <query> [limit]
python -m tarchia recall <scope>   (UserPromptSubmit hook: hook JSON on stdin)
python -m tarchia start <scope>    (SessionStart hook: the MEMORY index)
python -m tarchia sync <scope> <tree> <ref> <commit> [--oidc]   (rebuild files/symbols/tokens from a checkout of <commit>; CI)
python -m tarchia import <scope> <memory_dir>   (a memory directory becomes the whole of the live facts)
python -m tarchia populate <scope> <memory_dir> <tree>   (replace every table via upload)
python -m tarchia stale <scope>
python -m tarchia searchable <scope>   (current_facts materialized view, OData $search over body)"""

import sys

from tarchia import code, memory, schema, stale, upload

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
    print(f"# {row['id']} ({row['kind']}{', archived' if row['archived'] else ''}): {row['description']}\n\n{row['body']}")
elif command == "sync":
    # No schema.ensure: CI holds only an upload identity, so the tables must already exist.
    tree, ref, commit, *flags = rest
    if flags not in ([], ["--oidc"]):
        raise SystemExit(__doc__)
    print(code.load(scope, tree, ref, commit, oidc=bool(flags)))
elif command == "import":
    (memory_dir,) = rest
    schema.ensure(scope)
    print(memory.import_dir(scope, memory_dir))
elif command == "populate":
    memory_dir, tree = rest
    schema.ensure(scope)
    facts, anchors, links, stats = memory.build(memory.from_dir(memory_dir), {})
    files, symbols, tokens = code.build(tree)
    for table, columns, rows in (
        ("facts", memory.FACT_COLUMNS, facts),
        ("anchors", memory.ANCHOR_COLUMNS, anchors),
        ("links", memory.LINK_COLUMNS, links),
        ("files", code.FILE_COLUMNS, files),
        ("symbols", code.SYMBOL_COLUMNS, symbols),
        ("tokens", ["name"], tokens),
    ):
        upload.push(f"tarchia.{scope}.{table}", columns, rows)
        print(table, len(rows))
elif command == "recall":
    from tarchia import recall
    recall.prompt(scope)
elif command == "start":
    from tarchia import recall
    recall.start(scope)
elif command == "searchable":
    schema.searchable(scope)
elif command == "stale":
    (indexed,) = stale.indexed(scope)
    print(f"# against {indexed['ref']}@{indexed['commit']}, indexed {indexed['indexed_at']}", file=sys.stderr)
    for row in stale.report(scope):
        print(f"{row['verdict']}\t{row['fact_id']}\t{row['kind']}\t{row['value']}")
elif command == "search":
    from tarchia.search import search
    query, *limit = rest
    for row in search(scope, query, *(int(n) for n in limit)):
        print(f"{row['score']:.3f}\t{row['id']}\t{row['description']}")
else:
    raise SystemExit(__doc__)
