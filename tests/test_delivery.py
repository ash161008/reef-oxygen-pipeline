from decimal import Decimal

import pytest
from helpers import GOOD, delivery_text

from reef_pipeline.delivery import parse_delivery


def parse(text):
    return parse_delivery(text.encode())


def test_good_file():
    delivery = parse(delivery_text())
    assert delivery.error is None
    assert (delivery.station_id, delivery.revision, delivery.rows_in_file) == ("ST-01", 1, 24)
    assert delivery.rows[0][1:] == tuple(Decimal(v) for v in GOOD)


def test_missing_hour_has_no_row_and_failed_sensor_is_null():
    delivery = parse(delivery_text(hours=[0, 2], values=("", *GOOD[1:])))
    assert [row[0].hour for row in delivery.rows] == [0, 2]
    assert delivery.rows[0][1] is None


def test_file_with_no_rows_is_valid():
    delivery = parse(delivery_text(hours=[]))
    assert (delivery.error, delivery.rows, delivery.rows_in_file) == (None, [], 0)


@pytest.mark.parametrize("other", [
    delivery_text(delivery_id="D2"),
    delivery_text(hours=reversed(range(24))),
    delivery_text(values=("6.5", "26", "35.0", "0.5")),
    delivery_text().replace("\n", "\r\n"),
])
def test_same_readings_have_the_same_fingerprint(other):
    assert parse(other).error is None
    assert parse(other).readings_sha256 == parse(delivery_text()).readings_sha256


@pytest.mark.parametrize(("oxygen", "is_low"), [("3.99", True), ("4.00", False), ("4", False)])
def test_threshold_is_exact(oxygen, is_low):
    stored = parse(delivery_text(values=(oxygen, *GOOD[1:]))).rows[0][1]
    assert (stored < 4) is is_low


@pytest.mark.parametrize(("text", "reason"), [
    (delivery_text(values=("ERR", *GOOD[1:])), "not a number"),
    (delivery_text(values=("nan", *GOOD[1:])), "not a number"),
    (delivery_text(values=("6_5", *GOOD[1:])), "not a number"),
    (delivery_text(values=("99.99", *GOOD[1:])), "out of range"),
    (delivery_text(values=("-0.01", *GOOD[1:])), "out of range"),
    (delivery_text(values=("3.996", *GOOD[1:])), "more than 2 decimals"),
    (delivery_text(values=GOOD[1:]), "expected 5 values"),
    (delivery_text(hours=[3, 3]), "appears twice"),
    (delivery_text(hours=[24]), "impossible time"),
    (delivery_text().replace("T05:00:00Z", "T05:30:00Z"), "whole UTC hour"),
    (delivery_text().replace("2025-01-01T05", "2025-01-02T05"), "outside the measurement date"),
    (delivery_text(revision=0), "invalid revision"),
    (delivery_text(day="2025-02-30"), "invalid measurement_date"),
    (delivery_text().replace("# revision: 1\n", ""), "metadata missing: revision"),
    (delivery_text().replace("oxygen_mg_l", "oxygen"), "column header"),
    (delivery_text().replace("# row_count: 24\n", ""), "metadata missing: row_count"),
    (delivery_text().replace("row_count: 24", "row_count: 23"), "row_count is 23 but the file has 24 rows"),
    (delivery_text().replace("row_count: 24", "row_count: all"), "invalid row_count"),
    ("", "incomplete"),
])
def test_bad_file_is_rejected_with_a_reason(text, reason):
    delivery = parse(text)
    assert reason in delivery.error
    assert delivery.rows == []


def test_file_cut_at_a_line_end_is_rejected():
    text = delivery_text()
    cut = text[: text.index("2025-01-01T20:00:00Z")]
    assert cut.endswith("\n")
    assert parse(cut).error == "row_count is 24 but the file has 20 rows"


def test_file_cut_right_after_the_header_is_not_a_withdrawal():
    text = delivery_text()
    cut = text[: text.index("2025-01-01T00:00:00Z")]
    assert parse(cut).error == "row_count is 24 but the file has 0 rows"


def test_file_cut_inside_the_last_value_is_rejected():
    cut = delivery_text()[:-2]
    assert cut.endswith(",0.50")  # still looks like a valid number
    assert parse(cut).error == "last line is incomplete"


@pytest.mark.parametrize("text", [
    delivery_text(),
    delivery_text(hours=[]),
    delivery_text(hours=[0, 1]).replace("\n", "\r\n"),
])
def test_file_cut_at_any_point_is_rejected(text):
    assert parse(text).error is None
    assert [length for length in range(len(text)) if parse(text[:length]).error is None] == []


def test_rejected_file_keeps_readable_metadata():
    delivery = parse(delivery_text(values=("ERR", *GOOD[1:])))
    assert (delivery.station_id, delivery.revision, delivery.rows_in_file) == ("ST-01", 1, 24)


def test_cut_off_file_keeps_its_complete_metadata_lines():
    text = delivery_text()
    delivery = parse(text[:-2])
    assert (delivery.station_id, str(delivery.measurement_date), delivery.revision) == ("ST-01", "2025-01-01", 1)
    # Cut inside the date, so only the station is known.
    delivery = parse(text[: text.index("-01\n# revision")])
    assert (delivery.error, delivery.station_id, delivery.measurement_date) == (
        "last line is incomplete", "ST-01", None,
    )


@pytest.mark.parametrize(("old", "new", "reason"), [
    ("# row_count", "# comment: test\n# row_count", "unexpected metadata line"),
    ("# revision: 1", "# revision: 1\n# revision: 2", "metadata repeated: revision"),
    ("# station_id", "# comment\n# station_id", "unexpected metadata line"),
])
def test_station_and_date_survive_a_problem_in_another_line(old, new, reason):
    delivery = parse(delivery_text().replace(old, new))
    assert reason in delivery.error
    assert (delivery.station_id, str(delivery.measurement_date)) == ("ST-01", "2025-01-01")


def test_station_given_twice_is_not_guessed():
    delivery = parse(delivery_text().replace("# station_id: ST-01", "# station_id: ST-01\n# station_id: ST-02"))
    assert delivery.error == "metadata repeated: station_id"
    assert delivery.station_id is None
    assert str(delivery.measurement_date) == "2025-01-01"


def test_unreadable_bytes_are_rejected():
    assert parse_delivery(b"\xff\xfe\n").error == "not UTF-8 text"
