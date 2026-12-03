# tarchia

Agent memory held in Opteryx. Datasets are `tarchia.<scope>.<table>` on opteryx.app.

- Reads and small appends go through the opteryx-sqlalchemy DBAPI (sibling checkout, `OPTERYX_SQLALCHEMY`).
- Whole-table rebuilds go through the upload service (sibling `opteryx-upload` checkout, `OPTERYX_UPLOAD`), because the jobs API refuses statements over 256,000 characters.
- Credentials are `USER:<name>` and `TOKEN:<secret>` lines in `~/.tarchia/token` (mode 600).

| table | |
|---|---|
| `facts` | append-only; one row per version of a memory, tombstone on removal |
| `anchors` | paths, filenames and symbols each fact names (derived) |
| `links` | fact → fact references (derived) |
| `files`, `symbols`, `tokens` | the working tree, uncommitted code included (derived) |

```bash
python -m tarchia populate opteryx_core ~/.claude/projects/-Users-justin-Nextcloud-opteryx-core/memory ../opteryx-core  # replace every table
python -m tarchia sync opteryx_core ~/.claude/projects/-Users-justin-Nextcloud-opteryx-core/memory ../opteryx-core      # new fact versions + rebuild derived
python -m tarchia stale opteryx_core
python -m tarchia search opteryx_core "benchmark slow on battery" 5   # MATCH over facts.body, ranked by COSINE_SIMILARITY
```
