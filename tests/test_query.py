from liven_py import query as Q
from liven_py.query import Filter, Pipeline


def test_remember_and_recall_dsl():
    assert Q.remember(
        "memories",
        {
            "id": "m1",
            "text": "prefers email",
            "embedding": [0.12, -0.4],
            "metadata": {"user": "u_123"},
            "ttl": 60000,
        },
    ) == (
        'from("memories").remember({"id": "m1", "text": "prefers email", '
        '"embedding": [0.12, -0.4], "metadata": {"user": "u_123"}, "ttl": 60000})'
    )
    assert Q.recall("memories", [0.12, -0.4], 5) == (
        'from("memories") | recall([0.12, -0.4], 5)'
    )
    assert Q.forget("memories", "m1") == 'from("memories").forget("m1")'


def test_vector_keeps_exponents_and_tidies_float_text():
    # Python formats 1e-7 as "1e-07"; the server parser accepts exponents.
    dsl = Q.recall("memories", [1e-7, 0.5, -2.5e3], 3)
    assert dsl == 'from("memories") | recall([1e-07, 0.5, -2500.0], 3)'


def test_names_are_escaped():
    stream = 'we"ird\\stream\n\u00e9'
    key = 'k"\\\n\u2603'
    assert Q.insert(stream, key, {"x": 1}) == (
        f"from({Q._quote(stream)}).insert({Q._quote(key)}, {{\"x\": 1}})"
    )
    assert Q.delete(stream, key) == (
        f"from({Q._quote(stream)}).delete({Q._quote(key)})"
    )
    assert Q.drop(stream) == f"drop({Q._quote(stream)})"


def test_batch_builders():
    assert Q.insert_batch("s", [("k1", {"a": 1}), ("k2", {"b": 2})]) == (
        'from("s").insert([["k1", {"a": 1}], ["k2", {"b": 2}]])'
    )
    assert Q.upsert_batch("s", [("k1", {"a": 1})]) == (
        'from("s").upsert([["k1", {"a": 1}]])'
    )


def test_pipeline_recall_history_and_cursor():
    recall = (
        Pipeline.from_stream("memories")
        .recall([0.12, -0.4], 5)
        .filter(Filter.field("metadata.user").eq("u_123"))
        .limit(5)
        .build()
    )
    assert recall == (
        'from("memories") | recall([0.12, -0.4], 5) | '
        'filter(metadata.user == "u_123") | limit(5)'
    )
    assert Pipeline.from_stream("memories").history().build() == (
        'from("memories") | history()'
    )
    assert (
        Pipeline.from_stream("feed").page_cursor('c"1', 25).build()
        == 'from("feed") | page(cursor("c\\"1"), 25)'
    )


def test_pipeline_update_and_delete():
    p = Pipeline.from_stream("events").filter(Filter.field("status").eq("old"))
    assert p.build_update({"status": "new"}) == (
        'from("events") | filter(status == "old") .update({"status": "new"})'
    )
    assert p.build_delete() == (
        'from("events") | filter(status == "old") .delete()'
    )
