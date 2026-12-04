"""Bulk writes through the Opteryx upload service (opteryx-upload CLI, sibling checkout).

The jobs API caps a statement at 256,000 characters, so whole-table loads go here
rather than through INSERT. The dataset must already exist: its declared types are used.

Credentials are the USER:/TOKEN: pair from ~/.tarchia/token, or - with oidc=True, in a
GitHub Actions job granted `id-token: write` - the workflow's own OIDC identity.
"""

import json
import os
import subprocess
import sys
import tempfile
from datetime import datetime

from tarchia import HERE, credentials

OPTERYX_UPLOAD = os.environ.get("OPTERYX_UPLOAD", os.path.join(os.path.dirname(HERE), "opteryx-upload"))


def push(table: str, columns: list, rows: list, oidc: bool = False) -> None:
    """Replace every row of `table` with `rows`."""
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, table.rsplit(".", 1)[-1] + ".ndjson")
        with open(path, "w", encoding="utf-8") as f:
            for row in rows:
                record = {c: v.isoformat(sep=" ") if type(v) is datetime else v for c, v in zip(columns, row)}
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        env = dict(os.environ, PYTHONPATH=os.path.join(OPTERYX_UPLOAD, "src"))
        if oidc:
            auth = ["--oidc"]
        else:
            user, token = credentials()
            env.update(OPTERYX_CLIENT_ID=user, OPTERYX_CLIENT_SECRET=token)
            auth = []
        subprocess.run(
            [sys.executable, "-m", "opteryx_upload", "push", path, "--to", table,
             "--use-dataset", "--overwrite", "--yes", "--no-color", "-m", "tarchia", *auth],
            env=env, check=True,
        )
