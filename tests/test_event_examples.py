import json
from pathlib import Path


def test_event_examples_are_well_formed():
    """The detector comes later. This only checks that the examples make sense."""
    examples = json.loads((Path(__file__).parent / "fixtures/event_examples.json").read_text())["examples"]
    assert len(examples) == 8
    for example in examples:
        pattern, event = example["pattern"], example["event"]
        assert set(pattern) <= set("LH-")
        if event:
            assert pattern[event["start_hour"] - 1] == pattern[event["confirmed_hour"] - 1] == "L"
            assert ("end_hour" in event) == (event["status"] == "ended")
