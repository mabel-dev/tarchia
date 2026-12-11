from tarchia.filefacts import rank, repo_path, score

REL = "opteryx/planner/binder/dataset.py"


def anchor(fid, kind, value, raw=None):
    return {"fact_id": fid, "kind": kind, "value": value, "raw": raw or value}


def test_score_kinds():
    anchors = [
        anchor("full", "path", REL),
        anchor("tail", "path", "binder/dataset.py", "binder/dataset.py:177"),
        anchor("other_dir", "path", "connectors/dataset.py"),
        anchor("by_name", "filename", "dataset.py", "dataset.py::visit_scan"),
        anchor("unique_sym", "symbol", "visit_scan"),
        anchor("shared_sym", "symbol", "copy"),
        anchor("MEMORY", "path", REL),
    ]
    got = score(REL, anchors, same_basename=1, defined_in={"visit_scan": 1, "copy": 4})
    assert got["full"] == (2.0, ["path"])
    assert got["tail"] == (2.0, [":177"])
    assert "other_dir" not in got
    assert got["by_name"] == (2.0, ["visit_scan"])
    assert got["unique_sym"] == (1.0, ["visit_scan"])
    assert got["shared_sym"] == (0.25, ["copy"])
    assert "MEMORY" not in got


def test_shared_filename_is_weak():
    got = score("opteryx/__init__.py", [anchor("f", "filename", "__init__.py")], same_basename=40, defined_in={})
    assert got["f"][0] == 2.0 / 40


def test_symbols_capped():
    names = {f"fn_{i}": 1 for i in range(10)}
    got = score(REL, [anchor("f", "symbol", n) for n in names], same_basename=1, defined_in=names)
    assert got["f"][0] == 3.0


def test_rank_drops_weak_and_archived_and_puts_traps_first():
    scored = {"plain": (2.0, ["path"]), "trap": (2.0, ["path"]), "weak": (0.5, ["copy"]), "old": (2.0, ["path"])}
    facts = {"plain": {"id": "plain"}, "trap": {"id": "trap", "trap": True},
             "weak": {"id": "weak", "trap": True}, "old": {"id": "old", "archived": True}}
    assert [row["id"] for row, _, _ in rank(scored, facts)] == ["trap", "plain"]


def test_repo_path(tmp_path):
    (tmp_path / ".git").mkdir()
    (tmp_path / "a" / "b").mkdir(parents=True)
    assert repo_path(str(tmp_path / "a" / "b" / "c.py")) == "a/b/c.py"
