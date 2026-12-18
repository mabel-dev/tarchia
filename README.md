# tarchia

Agent memory held in Opteryx. Datasets are `tarchia.<scope>.<table>` on opteryx.app.

- Hook reads (`recall`, `start`, `show`) go through the OData service; recall is `$search` over `current_chunks`.
- Writes and fresh reads go through the opteryx-sqlalchemy DBAPI (sibling checkout, `OPTERYX_SQLALCHEMY`), opened on first use.
- Whole-table rebuilds go through the upload service (sibling `opteryx-upload` checkout, `OPTERYX_UPLOAD`), because the jobs API refuses statements over 256,000 characters.
- Credentials are `USER:<name>` and `TOKEN:<secret>` lines in `~/.tarchia/token` (mode 600). The code index workflow holds no secret: it authenticates over GitHub OIDC (`--oidc`).

| table | |
|---|---|
| `facts` | append-only; one row per version of a memory, tombstone on removal; the fact `MEMORY` is the standing index, and its ⛔⭐🔴✅ markers set the flags of the facts it links |
| `anchors` | paths, filenames and symbols each fact names (derived) |
| `links` | fact → fact references (derived) |
| `files`, `symbols`, `tokens` | the indexed repository's `main` as pushed, rebuilt in CI (derived) |
| `code_ref` | one row: the ref and commit `files`/`symbols`/`tokens` were built from, and when |
| `fact_chunks` | each live, unarchived fact cut into pieces of ~200 tokens, each starting with the fact's description, neighbours overlapping (derived, `tarchia/chunks.py`) |
| `current_chunks` | materialized view over `fact_chunks` with the embedding index `chunk_embedding`; what `search` and `recall` rank (`chunked`) |
| `current_facts` | materialized view: the latest live version of each fact, `search_column` = `body`, for OData `$search` (`searchable`; a refresh is queued after each write to `facts`, so it is eventually consistent: `show`/`recall` can return the previous version for a while, `from_tarchia` reads fresh) |

```bash
python -m tarchia remember opteryx_core <id> [--archived] < memory.md   # add or replace one fact (frontmatter + body)
python -m tarchia forget opteryx_core <id>                              # tombstone one fact
python -m tarchia show opteryx_core <id>   # a link's spelling works too: [[a-b]] finds a_b; prints the status line (⛔ ⭐ 🔴 ✅ RULED, last change)
python -m tarchia search opteryx_core "benchmark slow on battery" 5   # facts ranked by their best-matching chunk, with that chunk and the fact's status
python -m tarchia sync opteryx_core <tree> <ref> <commit> [--oidc] [--quality <table>]   # rebuild files/symbols/tokens from a checkout of <commit> (CI runs this); see Code quality
python -m tarchia stale opteryx_core
python -m tarchia file opteryx_core opteryx/managers/execution/compiler.py   # every fact about one file, ranked
python -m tarchia searchable opteryx_core   # once per scope: current_facts materialized view + search_column
python -m tarchia chunked opteryx_core      # once per scope: fact_chunks + current_chunks and its index, filled (see below)
python -m tarchia eval opteryx_core <cases.jsonl> [facts|chunks|named]   # recall@k / MRR over labelled questions (eval/); `named` is what recall does
python -m tarchia import opteryx_core <memory_dir>   # a Claude Code memory directory becomes the whole of the live facts
python -m tarchia populate opteryx_core <memory_dir>   # replace facts/anchors/links from files - wipes facts written with remember; code tables untouched
```

Every `remember`/`forget` rebuilds from all live facts (~10 s): new versions only where a fact changed, markers re-derived from the index facts, anchors, links and chunks replaced. The `current_chunks` refresh that follows embeds only chunk text it has not seen.

## As Claude Code's memory

tarchia holds memory about the architecture and the system. Memory specific to one machine (its perf traps, local env, LAN boxes) stays in that machine's memory folder, indexed by its local `MEMORY.md`, which Claude Code loads itself. Hooks in the project's `.claude/settings.local.json`:

The model gets memory in three layers:

| Hook | Command | What the model gets | Cost |
| --- | --- | --- | --- |
| `SessionStart` | `python -m tarchia start <scope>` | The **whole** `MEMORY` index, every entry (one link + one-line summary per fact, no fact bodies), plus the other stores this identity can read (every `tarchia.<store>.current_facts` in the OData service document) and how to `search`/`show` them | once per session, ~0.9 s |
| `UserPromptSubmit` | `python -m tarchia recall <scope>` | Up to **five** facts whose chunks best match the prompt (OData `$search` over `current_chunks`), moved up when they mention a rare code name the prompt uses (`anchors`, see below), each shown by its matching chunks, up to 1,400 characters, with a `show` command for the whole fact | every prompt, ~1.2 s |
| `PostToolUse` (matcher `Read\|Edit\|MultiEdit\|Write`) | `python -m tarchia touched <scope>` | The first time the session touches a file: up to **eight** facts about it, one line each (id, status, what they name of it, description), with a `file` command for the rest | once per file, ~1.5 s |

The index is a table of contents that is always there, so the standing rules and traps are seen even when no prompt matches them; recall brings in the detail that bears on the prompt. Anything else is the model's to fetch: `search <scope> "<topic>"` finds facts, `show <scope> <id>` reads one. Each repo has its own store and recall reads only its own; other repos' memory is read on demand.

Recall says nothing when:

- the prompt is under 25 characters (`MIN_PROMPT`): "yes", "go on", "did you use tarchia?" are replies, not topics;
- the prompt has no text, e.g. a screenshot alone;
- no chunk scores 0.45 or more (`THRESHOLD`: with Qwen3 on the 124 `opteryx_core` eval cases every expected top-5 hit scored 0.479 or more; 24 prompts about nothing in memory scored 0.22–0.52, 4 of them over the cutoff).

Only the first 4,000 characters of a prompt are sent (`MAX_PROMPT`).

**Keep the index under ~10 KB.** Claude Code keeps a hook's context only up to ~10 KB; past it the model gets a 2 KB preview and the rest goes to a file it never reads, silently losing most of the index. `start` sends the whole index, so its size is the sum of its lines: keep each summary to a short hook (~70 characters) and leave dates, paths and numbers in the fact, where `show` has them. 64 entries at that length come to ~8.7 KB of hook output. Check with `echo '{}' | python -m tarchia start <scope> | wc -c`. `remember` and `import` refuse a `MEMORY` that takes `start` past 9,500 bytes, unless the write shrinks it (so a trim always lands); `populate` only warns.

A hook failure is reported, not hidden: without tarchia there is no memory.

## Why chunks

Chunks were introduced for the earlier embedder, MiniLM (`minilm-l6-v2:256`), which embedded the first 256 WordPiece tokens of a text and drops the rest: text past ~1.1k characters of prose moved no score. One vector per fact (`current_facts.body_embedding`) therefore saw only the start of each fact, and 91% of `opteryx_core` facts are longer than that. Measured on `eval/` with MiniLM (84 questions, 2026-12-06), top-5 recall:

| | one vector per fact | chunks |
|---|---|---|
| answer in the first ~600 characters | 0.79 | 0.89 |
| answer past character 1,500 | 0.30 | 0.79 |
| all | 0.58 | 0.85 |

Chunk sizes are estimated (`chunks.estimate` over-counts; the vocab is not vendored) and were checked against the live engine: the longest and densest chunks fit MiniLM's window whole. Recall now embeds with Qwen3 and still ranks chunks; the cutoffs above were measured that way (2026-12-18), and whole facts (`FACTS_THRESHOLD`, for stores not yet `chunked`) put every expected top-5 hit at 0.501 or more.

**A new scope fills in steps.** A refresh that embeds ~10k new chunks in one statement has killed the worker (it lost its lease, 2026-12-06); ~1,000 per refresh worked (~2 min each). `chunked` loads `fact_chunks` as a growing prefix, 1,000 more each time, and waits for each upload's refresh to land before the next. Creating the view needs the scope's owner. Avoid `remember`/`forget` on the scope until it is full: a write reloads every chunk at once.

## Exact names

Similarity misses a fact that names the very file or function a prompt asks about when the rest of the wording differs. Recall and `search` pull code names out of the prompt with the rules that build `anchors` (`tarchia/names.py`), look up the facts that mention them, and move those facts up. A name counts by how few facts mention it (1/df; names in more than 5 facts are ignored). Names only reorder facts already over the similarity cutoff; they never add one, since a fact matched by name alone was often noise (a ClickBench column like `CounterID` that one fact happens to mention). Measured 2026-12-07, first place:

| | similarity only | with names |
|---|---|---|
| 40 prompts that name code (`eval/named_opteryx_core.jsonl`) | 0.72 | 0.95 |
| the 84 other questions | 0.64 | 0.64 |

Those 40 prompts were written for the test: each names something only the expected fact mentions. On **real** prompts the gain does not show. 30 past opteryx-core prompts that name code, with every fact recall showed graded blind (2026-12-07): directly relevant facts 27 → 26, prompts whose first fact was directly relevant 9 → 8. Real prompts that name code are mostly mid-task instructions ("copy the new wasm into rugo.dev docs/wasm") whose names rarely point at a fact that answers them. Kept because it costs nothing measurable and helps a targeted question.

The same check over 100 real prompts from the five smaller stores, with MiniLM, kept recall's cutoff at 0.35 (now 0.45 for Qwen3): 0.30 showed 74 more facts for 7 more relevant ones, and prompts shown only irrelevant facts went from 12 to 21. Across all 130 prompts about 1 in 5 facts shown was directly relevant; 16 prompts (12%) were shown only irrelevant facts, and 88 (68%) got no directly relevant fact. Most real prompts are mid-task replies no memory answers, so the next gain is in when recall runs, not how it ranks.

## Facts about the file being touched

Most real prompts are mid-task replies no memory matches, but the files the model reads and edits are what memories are about. `touched` (`tarchia/filefacts.py`) finds the facts about a file from their anchors:

- a `path` anchor equal to the file's repo path or its tail: 2;
- a `filename` anchor equal to its basename: 2, divided by the files on `main` with that basename (`__init__.py` counts for little);
- a `symbol` anchor naming something the file defines (`symbols`): 1, divided by the files on `main` defining that name, at most 3 in all.

A fact needs 1 or more to be listed; ⛔ adds 1.5 and ⭐ or 🔴 add 0.5 each, so traps come first. Archived facts and the index facts are left out. A file not on `main` is matched by `path` anchors only.

Each file is answered once per session, and each fact listed once (a temp file per `session_id`), so reading the same directory does not repeat itself. The answer is one line per fact, not the fact: `compiler.py` is named by ~100 facts, and eight lines come to under 3 KB. Three OData round trips, ~1.5 s, paid on the first touch of each file.

## The code index

`files`, `symbols` and `tokens` come from GitHub, not from a laptop: `.github/workflows/tarchia_index.yaml` in opteryx-core runs `sync ... --oidc` on every push to `main`, checking out tarchia and opteryx-upload beside it, and writes `code_ref` last. `stale` prints the commit it checks against (stderr) and fails if `code_ref` is empty.

Local and uncommitted code is not indexed. A fact naming a file or symbol that is not yet on `main` reads stale until it is pushed; one naming code deleted locally reads fresh until the deletion reaches `main`; gitignored trees (`scratch/`, `build/`, `target/`) are never indexed.

`sync` does not create tables (CI holds only an upload identity): `import`/`populate` run `schema.ensure` for a new scope. The workflow's identity is a federated credential on an opteryx.app client, pinned to the workflow file on `main` (run from authenticate.opteryx):

```bash
python scripts/register_federated_credential.py <client_id> \
  --repository mabel-dev/opteryx-core \
  --job-workflow-ref 'mabel-dev/opteryx-core/.github/workflows/tarchia_index.yaml@refs/heads/main'
```

The token the workflow gets carries that client's own policies, the same as a PAT for it would: the client must hold `writer` on `tarchia.opteryx_core.*` in the policy store. A `--permission` on the federated credential is stored but not applied to the token.

## Code quality

The same walk that builds the code index also yields tidying findings (`tarchia/quality.py`), one row per finding with `repo, check_name, name, kind, path, line, detail, ref, commit, indexed_at` (`repo` is `GITHUB_REPOSITORY` in Actions, else the scope):

| `check_name` | finds | `detail` |
|---|---|---|
| `possibly_dead` | a function, class, type, constant or macro whose name occurs no more often than it is defined, counting identifiers in the files `tokens` reads | 0 |
| `long_function` | a function over 200 lines: to the next symbol no more indented than it, the first line back at its indentation (a Python statement, a `}`), or the end of the file | its length |
| `clashing_name` | a module-level (column 0) function or class whose name is defined in 3+ files; a `.pyx`/`.pxd` or `.h`/`.cpp` pair is one file; one row per definition | the file count |

Code under `dev/`, `tests/` and `third_party/` (at any depth), `test_*` and `*_test` files, dunder names, `main` and `pytest_*` hooks are not reported; their uses still count. "Possibly" dead: a name reached only through `getattr`, a string, a trait or base class outside the tree, or another repository reads dead too (opteryx-core's `render_*` planner renderers and Rust `Dialect::supports_*` overrides are the main cases). 200 lines is about four screens; the length runs long (comments, docstrings and blank lines count), and at 100 the list triples (101 to 356) with little gain. Methods are left out of `clashing_name` because an override is meant to share its name.

```bash
python -m tarchia.quality <tree> [top]   # dry run: counts and the top rows of each check, uploads nothing
python -m tarchia sync opteryx_core <tree> <ref> <commit> --oidc --quality opteryx.ops.code_quality
```

The table holds one repository: each sync replaces all of it, so a second repository syncing into it would wipe the first one's rows; give that one its own table. With `--quality`, `sync` replaces the table after `code_ref`, so a refused write leaves the index complete but fails the job. Before adding `--quality opteryx.ops.code_quality` to the `sync` step of opteryx-core's `.github/workflows/tarchia_index.yaml`:

1. Create the table (an owner of `opteryx.ops`; the upload uses its declared types):
   ```sql
   CREATE TABLE opteryx.ops.code_quality (repo VARCHAR, check_name VARCHAR, name VARCHAR, kind VARCHAR, path VARCHAR, line INTEGER, detail INTEGER, ref VARCHAR, commit VARCHAR, indexed_at TIMESTAMP)
   ```
2. Give the opteryx.app client behind the workflow's federated credential `writer` on `opteryx.ops.code_quality` (or `opteryx.ops.*`) in the policy store, beside its `writer` on `tarchia.opteryx_core.*`.

Measured on opteryx-core `main` at `af7416b` (2026-12-11, a `git archive`, as CI sees it): 231 `possibly_dead`, 101 `long_function`, 260 `clashing_name`. Most of the noise had been the C++ function pattern taking calls for definitions (`throw std::invalid_argument(`, `printf(`, `nb::arg(`, `CHECK(`, multi-line `Type var(args,`, macro bodies): tightened, C++ `function` symbols went from 9,055 to 6,318 with Python and Cython symbols unchanged, and the three checks from 320 / 106 / 272 rows to 231 / 101 / 260.
