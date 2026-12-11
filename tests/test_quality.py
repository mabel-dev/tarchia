import os
import textwrap

import pytest

from tarchia import code, quality

BIG_BODY = "".join(f"    x{i} = {i}\n" for i in range(250))

TREE = {
    "pkg/used.py": f"""
        MAX_SIZE = 3


        def helper():
            return 1


        def unused():
            pass


        class Thing:
            def __init__(self):
                pass

            def load(self):
                pass


        def big():
            def inner():
                return 2
        {textwrap.indent(BIG_BODY, " " * 8).strip(chr(10))}
            return inner


        def after():
            pass
    """,
    "pkg/caller.py": """
        from pkg.used import helper, Thing, big, after

        helper(); Thing().load(); big(); after()
    """,
    # `load` defined in three modules (a .pyx/.pxd pair is one), `save` in two.
    "pkg/a.py": "def load():\n    pass\n\ndef save():\n    pass\n\nload(); save()\n",
    "pkg/b.py": "def load():\n    pass\n\ndef save():\n    pass\n\nload(); save()\n",
    "pkg/c.pyx": "cpdef load():\n    pass\n",
    "pkg/c.pxd": "cpdef load()\n",
    "pkg/lib.cpp": """
        #define MAKE(fn_name) \\
            int fn_name(int a) { \\
                return a; \\
            }

        static int add_one(int x) {
            printf("%d",
                   x);
            if (x < 0) {
                throw std::invalid_argument(
                    "negative");
            }
            Holder pages(cache, x,
                         x);
            return x + 1;
        }

        int Widget::size() const {
            return n_;
        }
    """,
    "pkg/lib.h": "int add_one(int x);\nint widget_size(Widget& w);\n",
    "tests/test_x.py": "def test_never_called():\n    pass\n",
    "dev/tool.py": "def orphan():\n    pass\n",
    "conftest.py": "def pytest_configure(config):\n    pass\n",
}


def make_tree(root):
    for rel, text in TREE.items():
        path = os.path.join(root, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            f.write(textwrap.dedent(text).lstrip("\n"))
    return str(root)


def test_cpp_calls_are_not_definitions(tmp_path):
    tree = code.scan(make_tree(tmp_path))
    cpp = {(name, kind) for name, kind, path, _ in tree.symbols if path.endswith(".cpp")}
    assert cpp == {("MAKE", "macro"), ("add_one", "function"), ("size", "function")}


def test_build_is_scan(tmp_path):
    root = make_tree(tmp_path)
    files, symbols, tokens = code.build(root)
    tree = code.scan(root)
    assert symbols == tree.symbols and files == tree.files
    assert {t for (t,) in tokens} == {w for w in tree.uses if len(w) >= 4}


def test_checks(tmp_path):
    found = quality.findings(code.scan(make_tree(tmp_path)))
    dead = {(name, path) for name, _, path, _, _ in found["possibly_dead"]}
    # `inner` is returned and `helper` called; tests/, dev/, dunders and pytest hooks are not reported.
    assert dead == {("MAX_SIZE", "pkg/used.py"), ("unused", "pkg/used.py"), ("size", "pkg/lib.cpp"),
                    ("MAKE", "pkg/lib.cpp")}

    (long,) = found["long_function"]
    assert long[0] == "big" and 250 < long[4] < 260  # the nested `inner` does not end it

    clash = {(name, path, detail) for name, _, path, _, detail in found["clashing_name"]}
    assert clash == {("load", p, 3) for p in ("pkg/a.py", "pkg/b.py", "pkg/c.pyx", "pkg/c.pxd")}


def test_load_writes_quality_after_the_index(tmp_path, monkeypatch):
    pushed = []
    monkeypatch.setenv("GITHUB_REPOSITORY", "mabel-dev/opteryx-core")
    monkeypatch.setattr(code.upload, "push", lambda table, columns, rows, oidc: pushed.append((table, columns, rows)))
    result = code.load("s", make_tree(tmp_path), "main", "abc", oidc=True, quality_table="opteryx.ops.code_quality")
    assert [t for t, *_ in pushed] == ["tarchia.s.files", "tarchia.s.symbols", "tarchia.s.tokens",
                                       "tarchia.s.code_ref", "opteryx.ops.code_quality"]
    table, columns, rows = pushed[-1]
    assert columns == quality.COLUMNS and result["quality"] == len(rows) == 9
    assert all(row[0] == "mabel-dev/opteryx-core" and row[7:9] == ("main", "abc") for row in rows)


def test_load_refuses_before_writing(tmp_path, monkeypatch):
    pushed = []
    monkeypatch.setattr(code.upload, "push", lambda *a, **k: pushed.append(a))
    root = make_tree(tmp_path / "tree")
    (tmp_path / "empty").mkdir()
    for args in ((str(tmp_path / "missing"), "main", "abc"), (str(tmp_path / "empty"), "main", "abc"),
                 (root, "", "abc"), (root, "main", "")):
        with pytest.raises(SystemExit, match="refused"):
            code.load("s", *args, oidc=True, quality_table="opteryx.ops.code_quality")
    assert pushed == []
