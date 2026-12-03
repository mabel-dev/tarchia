"""Bulk writes through the Opteryx upload service (opteryx-upload CLI, sibling checkout).

The jobs API caps a statement at 256,000 characters, so whole-table loads go here
rather than through INSERT. The dataset must already exist: its declared types are used.
"""

import json
import os
import subprocess
import sys
import tempfile
from datetime import datetime

from tarchia import HERE, credentials

OPTERYX_UPLOAD = os.environ.get("OPTERYX_UPLOAD", os.path.join(os.path.dirname(HERE), "opteryx-upload"))


def push(table: str, columns: list, rows: list) -> None:
    """Replace every row of `table` with `rows`."""
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, table.rsplit(".", 1)[-1] + ".ndjson")
        with open(path, "w", encoding="utf-8") as f:
            for row in rows:
                record = {c: v.isoformat(sep=" ") if type(v) is datetime else v for c, v in zip(columns, row)}
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        user, token = credentials()
        env = dict(os.environ, PYTHONPATH=os.path.join(OPTERYX_UPLOAD, "src"),
                   OPTERYX_CLIENT_ID=user, OPTERYX_CLIENT_SECRET=token)
        subprocess.run(
            [sys.executable, "-m", "opteryx_upload", "push", path, "--to", table,
             "--use-dataset", "--overwrite", "--yes", "--no-color", "-m", "tarchia"],
            env=env, check=True,
        )
