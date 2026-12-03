"""python -m tarchia populate <scope> <memory_dir> <tree>   (replace every table via upload)
python -m tarchia sync  <scope> <memory_dir> <tree>
python -m tarchia stale <scope>
python -m tarchia searchable <scope>   (current_facts materialized view, OData $search over body)
python -m tarchia search <scope> <query> [limit]"""

import sys

from tarchia import code, memory, schema, stale, upload
from tarchia.search import search

command, scope, *rest = sys.argv[1:]
if command == "sync":
    memory_dir, tree = rest
    schema.ensure(scope)
    print(memory.load(scope, memory_dir))
    print(code.load(scope, tree))
elif command == "populate":
    memory_dir, tree = rest
    schema.ensure(scope)
    facts, anchors, links, stats = memory.build(memory_dir, {})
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
elif command == "searchable":
    schema.searchable(scope)
elif command == "stale":
    for row in stale.report(scope):
        print(f"{row['verdict']}\t{row['fact_id']}\t{row['kind']}\t{row['value']}")
elif command == "search":
    query, *limit = rest
    for row in search(scope, query, *(int(n) for n in limit)):
        print(f"{row['score']:.3f}\t{row['id']}\t{row['description']}")
else:
    raise SystemExit(__doc__)
