"""Regression tests for empty inputs and omitted zero limits."""

import pytest

from mongo_pipebuilder import PipelineBuilder


@pytest.mark.parametrize("populated", [False, True])
def test_empty_match_expr_preserves_state_and_chaining(populated):
    builder = PipelineBuilder()
    if populated:
        builder.match({"active": True}).limit(3)
    before = builder.build()

    assert builder.match_expr({}) is builder
    assert builder.build() == before
    assert len(builder) == len(before)
    assert builder.get_stage_types() == [next(iter(stage)) for stage in before]
    assert builder.match_expr({"$gt": ["$score", 0]}) is builder
    assert builder.build() == before + [{"$match": {"$expr": {"$gt": ["$score", 0]}}}]


@pytest.mark.parametrize("value", [None, False, True, 0, 1, "", "expr", [], [1], (), set()])
def test_match_expr_rejects_wrong_types_without_mutation(value):
    builder = PipelineBuilder().limit(3)
    with pytest.raises(TypeError):
        builder.match_expr(value)
    assert builder.build() == [{"$limit": 3}]


def test_skipped_match_expr_is_empty_for_validation():
    builder = PipelineBuilder().match_expr({})
    assert builder.build() == []
    with pytest.raises(ValueError, match="Pipeline cannot be empty"):
        builder.validate()


def test_literal_empty_expression_can_be_added_explicitly():
    builder = PipelineBuilder().add_stage({"$match": {"$expr": {}}})
    assert builder.build() == [{"$match": {"$expr": {}}}]
    assert builder.validate() is True


def test_skipped_match_expr_keeps_copies_independent():
    original = PipelineBuilder().match({"nested.value": {"$gte": 1}})
    copied = original.copy()
    assert copied.match_expr({}) is copied
    snapshot = copied.build()
    snapshot[0]["$match"]["nested.value"]["$gte"] = 9
    copied.limit(2)
    assert original.build() == [{"$match": {"nested.value": {"$gte": 1}}}]
    assert copied.build() == original.build() + [{"$limit": 2}]


def test_named_empty_facet_is_preserved_and_copy_is_independent():
    builder = PipelineBuilder().limit(3)
    assert builder.facet({"x": []}) is builder
    assert builder.build() == [{"$limit": 3}, {"$facet": {"x": []}}]
    copied = builder.copy()
    snapshot = copied.build()
    snapshot[1]["$facet"]["x"].append({"$limit": 1})
    assert copied.build() == builder.build()


@pytest.mark.parametrize("value, error", [({}, ValueError), (None, TypeError), ([], TypeError)])
def test_invalid_empty_facet_keeps_existing_stages(value, error):
    builder = PipelineBuilder().limit(3)
    with pytest.raises(error):
        builder.facet(value)
    assert builder.build() == [{"$limit": 3}]


def test_facet_none_suggests_a_valid_named_branch():
    builder = PipelineBuilder().limit(3)
    with pytest.raises(TypeError, match="provide at least one named branch"):
        builder.facet(None)
    assert builder.facet({"x": []}).build() == [{"$limit": 3}, {"$facet": {"x": []}}]


def test_lookup_empty_optional_pipeline_keeps_equality_join():
    builder = PipelineBuilder().match({"active": True})
    assert builder.lookup("users", "userId", "_id", "user", pipeline=[]) is builder
    assert builder.build() == [
        {"$match": {"active": True}},
        {"$lookup": {"from": "users", "localField": "userId", "foreignField": "_id", "as": "user"}},
    ]


@pytest.mark.parametrize("value", [False, 0, "", {}, ()])
def test_lookup_rejects_falsy_non_list_pipeline(value):
    builder = PipelineBuilder().limit(3)
    with pytest.raises(TypeError):
        builder.lookup("users", "userId", "_id", "user", pipeline=value)
    assert builder.build() == [{"$limit": 3}]


@pytest.mark.parametrize("method", ["lookup_let", "lookup_hybrid"])
@pytest.mark.parametrize("kind", ["list", "builder", "skipped_expr", "skipped_calls"])
def test_required_lookup_rejects_effectively_empty_pipeline(method, kind):
    if kind == "list":
        pipeline = []
    else:
        pipeline = PipelineBuilder()
        if kind == "skipped_expr":
            pipeline.match_expr({})
        elif kind == "skipped_calls":
            pipeline.match({}).match_expr({}).project({}).limit(0).skip(0).add_stage({})
    builder = PipelineBuilder().match({"active": True})
    before = builder.build()
    with pytest.raises(ValueError, match="pipeline cannot be empty"):
        getattr(builder, method)(from_collection="users", let={}, pipeline=pipeline, as_field="user")
    assert builder.build() == before


@pytest.mark.parametrize("method", ["lookup_let", "lookup_hybrid"])
def test_required_lookup_accepts_nonempty_builder_after_skipped_call(method):
    pipeline = PipelineBuilder().match_expr({}).match_expr({"$eq": ["$_id", "$$userId"]})
    builder = PipelineBuilder()
    assert getattr(builder, method)(
        from_collection="users", let={"userId": "$userId"}, pipeline=pipeline, as_field="user",
    ) is builder
    assert builder.build()[0]["$lookup"]["pipeline"] == [
        {"$match": {"$expr": {"$eq": ["$_id", "$$userId"]}}},
    ]
    assert len(pipeline) == 1


@pytest.mark.parametrize("populated", [False, True])
def test_zero_limit_preserves_stages_and_prior_limit(populated):
    builder = PipelineBuilder()
    if populated:
        builder.match({"active": True}).limit(2).sort({"_id": 1})
    before = builder.build()
    assert builder.limit(0) is builder
    assert builder.build() == before
    assert builder.limit(5) is builder
    assert builder.build() == before + [{"$limit": 5}]


@pytest.mark.parametrize("populated", [False, True])
@pytest.mark.parametrize(
    "value, error",
    [(-1, ValueError), (-100, ValueError), (True, TypeError), (False, TypeError),
     (None, TypeError), (0.0, TypeError), (1.5, TypeError), ("0", TypeError),
     ([], TypeError), ({}, TypeError)],
)
def test_invalid_limit_keeps_existing_stages(populated, value, error):
    builder = PipelineBuilder()
    if populated:
        builder.match({"active": True}).limit(2)
    before = builder.build()
    with pytest.raises(error):
        builder.limit(value)
    assert builder.build() == before


def test_zero_limit_on_copy_preserves_original_and_prior_limit():
    original = PipelineBuilder().limit(2)
    copied = original.copy()
    assert copied.limit(0).match({"active": True}) is copied
    assert original.build() == [{"$limit": 2}]
    assert copied.build() == [{"$limit": 2}, {"$match": {"active": True}}]
