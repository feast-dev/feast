"""Reusable incremental join contract; adapters supply initialize/apply/rows."""

import copy

import pytest

from feast.infra.compute_engines.dag.change import ChangeRecord, ChangeSet

INITIAL = {
    "left": [{"left_id": 1, "key": 10, "left_value": "a"}],
    "right": [{"right_id": 2, "key": 10, "right_value": "b"}],
    "extra": [{"extra_id": 3, "right_id": 2, "extra_value": "c"}],
}


def batch_join(sources):
    """Independent nested-loop batch oracle, without engine or keyed state."""
    return sorted(
        [
            {**left, **right, **extra}
            for left in sources["left"]
            for right in sources["right"]
            for extra in sources["extra"]
            if left["key"] == right["key"] and right["right_id"] == extra["right_id"]
        ],
        key=lambda row: (row["left_id"], row["right_id"], row["extra_id"]),
    )


def apply_reference(sources, changes):
    rows = sources[changes.source]
    for change in changes.records:
        if change.before is not None:
            rows.remove(dict(change.before))
        if change.after is not None:
            rows.append(dict(change.after))


def apply_output_delta(rows, changes):
    rows = copy.deepcopy(rows)
    for change in changes.records:
        if change.before is not None:
            rows.remove(dict(change.before))
        if change.after is not None:
            rows.append(dict(change.after))
    return sorted(
        rows, key=lambda row: (row["left_id"], row["right_id"], row["extra_id"])
    )


class IncrementalJoinContract:
    """Subclass and provide a fixture `join_adapter(initial)` for an engine.

    Adapter methods: apply(ChangeSet) -> ChangeSet, rows() -> list of dicts.
    This contract tests in-memory replay from a seed, not durable recovery.
    """

    def test_sequence_matches_batch_and_propagated_deltas(self, join_adapter):
        sources = copy.deepcopy(INITIAL)
        engine = join_adapter(copy.deepcopy(sources))
        output = batch_join(sources)
        assert engine.rows() == output
        events = [
            ChangeSet(
                "left",
                (ChangeRecord.insert({"left_id": 4, "key": 10, "left_value": "d"}),),
            ),
            ChangeSet(
                "right",
                (
                    ChangeRecord.update(
                        {"right_id": 2, "key": 10, "right_value": "b"},
                        {"right_id": 2, "key": 20, "right_value": "new"},
                    ),
                ),
            ),
            ChangeSet(
                "left",
                (
                    ChangeRecord.update(
                        {"left_id": 4, "key": 10, "left_value": "d"},
                        {"left_id": 5, "key": 20, "left_value": "d"},
                    ),
                ),
            ),
            ChangeSet(
                "extra",
                (
                    ChangeRecord.update(
                        {"extra_id": 3, "right_id": 2, "extra_value": "c"},
                        {"extra_id": 3, "right_id": 2, "extra_value": "updated"},
                    ),
                ),
            ),
            ChangeSet(
                "right",
                (
                    ChangeRecord.delete(
                        {"right_id": 2, "key": 20, "right_value": "new"}
                    ),
                ),
            ),
            ChangeSet(
                "right",
                (
                    ChangeRecord.insert(
                        {"right_id": 2, "key": 20, "right_value": "restored"}
                    ),
                ),
            ),
            ChangeSet(
                "left",
                (ChangeRecord.delete({"left_id": 5, "key": 20, "left_value": "d"}),),
            ),
        ]
        for event in events:
            delta = engine.apply(event)
            apply_reference(sources, event)
            expected = batch_join(sources)
            output = apply_output_delta(output, delta)
            assert output == expected
            assert engine.rows() == expected

        replay = join_adapter(copy.deepcopy(INITIAL))
        for event in events:
            replay.apply(event)
        assert replay.rows() == batch_join(sources)

    @pytest.mark.parametrize(
        "bad",
        [
            ChangeRecord.insert({"left_id": 1, "key": 10, "left_value": "duplicate"}),
            ChangeRecord.insert({"left_id": 9, "key": None, "left_value": "null"}),
            ChangeRecord.delete({"left_id": 999, "key": 10, "left_value": "absent"}),
        ],
    )
    def test_invalid_batch_rolls_back_and_allows_retry(self, join_adapter, bad):
        engine = join_adapter(copy.deepcopy(INITIAL))
        valid = ChangeRecord.insert({"left_id": 4, "key": 10, "left_value": "d"})
        before = engine.rows()
        with pytest.raises(ValueError):
            engine.apply(ChangeSet("left", (valid, bad)))
        assert engine.rows() == before
        engine.apply(ChangeSet("left", (valid,)))
        sources = copy.deepcopy(INITIAL)
        apply_reference(sources, ChangeSet("left", (valid,)))
        assert engine.rows() == batch_join(sources)

    def test_downstream_failure_rolls_back_source_and_allows_retry(self, join_adapter):
        engine = join_adapter(copy.deepcopy(INITIAL))
        bad = ChangeSet(
            "extra",
            (
                ChangeRecord.update(
                    {"extra_id": 3, "right_id": 2, "extra_value": "c"},
                    {"extra_id": 3, "right_id": None, "extra_value": "bad"},
                ),
            ),
        )
        with pytest.raises(ValueError):
            engine.apply(bad)
        assert engine.rows() == batch_join(INITIAL)
        valid = ChangeSet(
            "extra",
            (
                ChangeRecord.update(
                    {"extra_id": 3, "right_id": 2, "extra_value": "c"},
                    {"extra_id": 3, "right_id": 2, "extra_value": "retried"},
                ),
            ),
        )
        engine.apply(valid)
        sources = copy.deepcopy(INITIAL)
        apply_reference(sources, valid)
        assert engine.rows() == batch_join(sources)
