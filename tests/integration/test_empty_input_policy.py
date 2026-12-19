"""Execute empty-input pipelines against MongoDB with deterministic data."""

import pytest

from mongo_pipebuilder import PipelineBuilder

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("documents", [[], [{"_id": 1, "value": "a"}, {"_id": 2, "value": "b"}]])
def test_named_empty_facet_collects_all_input(test_db, documents):
    collection = test_db["facet_inputs"]
    if documents:
        collection.insert_many(documents)
    pipeline = PipelineBuilder().sort({"_id": 1}).facet({"x": []}).build()
    assert pipeline[-1] == {"$facet": {"x": []}}
    assert list(collection.aggregate(pipeline)) == [{"x": documents}]


def test_lookup_empty_pipeline_preserves_equality_results(test_db):
    test_db["users"].insert_many([{"_id": 10, "name": "A"}, {"_id": 20, "name": "B"}])
    orders = test_db["orders"]
    orders.insert_many([{"_id": 1, "userId": 10}, {"_id": 2, "userId": 30}])
    pipeline = (
        PipelineBuilder().lookup("users", "userId", "_id", "user", pipeline=[]).sort({"_id": 1}).build()
    )
    assert "pipeline" not in pipeline[0]["$lookup"]
    assert list(orders.aggregate(pipeline)) == [
        {"_id": 1, "userId": 10, "user": [{"_id": 10, "name": "A"}]},
        {"_id": 2, "userId": 30, "user": []},
    ]


@pytest.mark.parametrize("prior_limit", [None, 2])
def test_zero_limit_does_not_remove_matching_documents(test_db, prior_limit):
    documents = [{"_id": i, "active": True} for i in range(4)]
    collection = test_db["limit_inputs"]
    collection.insert_many(documents)
    builder = PipelineBuilder().match({"active": True}).sort({"_id": 1})
    if prior_limit is not None:
        builder.limit(prior_limit)
    before = builder.build()
    pipeline = builder.limit(0).build()
    assert pipeline == before
    expected = documents if prior_limit is None else documents[:prior_limit]
    assert list(collection.aggregate(pipeline)) == expected


def test_skipped_match_expr_keeps_filter_results(test_db):
    collection = test_db["match_inputs"]
    collection.insert_many([{"_id": 1, "active": True}, {"_id": 2, "active": False}])
    pipeline = PipelineBuilder().match({"active": True}).match_expr({}).build()
    assert pipeline == [{"$match": {"active": True}}]
    assert list(collection.aggregate(pipeline)) == [{"_id": 1, "active": True}]
