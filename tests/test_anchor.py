from tarchia.memory import anchor


def test_anchor_classification():
    assert anchor("opteryx/connectors/local_store_connector.py:269") == ("path", "opteryx/connectors/local_store_connector.py")
    assert anchor("draken/core/") == ("path", "draken/core")
    assert anchor("native_group_sinks.hpp") == ("filename", "native_group_sinks.hpp")
    assert anchor("opteryx.config.LOCAL_STORE_ROOT") == ("symbol", "LOCAL_STORE_ROOT")
    assert anchor("draken_is_dense()") == ("symbol", "draken_is_dense")
    assert anchor("LocalStoreConnector") == ("symbol", "LocalStoreConnector")
    assert anchor("tests/a/test_b.py::test_c") == ("path", "tests/a/test_b.py")
    assert anchor("snapshot-{ts}.json") is None
    assert anchor("MedianState::merge_into") == ("symbol", "merge_into")
    assert anchor("current") is None
    assert anchor("make compile") is None
    assert anchor("gs://tarchia") is None
    assert anchor("/Users/x/y.py") is None
