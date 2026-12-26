"""Deduplication, bounded retries, and question routing (PRD sections 4, 8, 9)."""

from datetime import datetime, timezone

import pytest

from app.agents.dedup_agent import check_duplicate, dedup_node_result
from app.agents.indexing_agent import with_bounded_retries
from app.agents.question_router_agent import parse_route, route_question

NOW = datetime(2026, 12, 26, 9, 0, tzinfo=timezone.utc)


class FakeConn:
    def __init__(self, events):
        self.events = events  # event_id -> dict(content_sha256, source_id, source_sequence, event_id)

    def execute(self, sql, params=()):
        class Cur:
            def __init__(self, row):
                self.row = row

            def fetchone(self):
                return self.row

        if "WHERE event_id = %s" in sql:
            return Cur(self.events.get(params[0]))
        for row in self.events.values():
            if row["source_id"] == params[0] and row["source_sequence"] == params[1]:
                return Cur(row)
        return Cur(None)


def test_same_event_same_content_is_duplicate_and_changes_nothing():
    conn = FakeConn({"evt-1": {"content_sha256": "h1", "source_id": "ops", "source_sequence": 7, "event_id": "evt-1"}})
    verdict, _ = check_duplicate(conn, "evt-1", "ops", 7, "h1")
    assert verdict == "duplicate"
    assert dedup_node_result(verdict, "x")["outcome"] == "duplicate"


def test_same_event_id_with_different_content_is_a_dead_lettered_conflict():
    conn = FakeConn({"evt-1": {"content_sha256": "h1", "source_id": "ops", "source_sequence": 7, "event_id": "evt-1"}})
    verdict, _ = check_duplicate(conn, "evt-1", "ops", 7, "h2")
    assert dedup_node_result(verdict, "x") == {"outcome": "dead_lettered", "reason_code": "CONFLICTING_DUPLICATE", "detail": "x"}


def test_reused_source_sequence_under_a_new_event_id_is_dead_lettered():
    conn = FakeConn({"evt-1": {"content_sha256": "h1", "source_id": "ops", "source_sequence": 7, "event_id": "evt-1"}})
    verdict, _ = check_duplicate(conn, "evt-2", "ops", 7, "h9")
    assert verdict == "sequence_reused"
    assert dedup_node_result(verdict, "x")["reason_code"] == "SEQUENCE_REUSED"


def test_new_event_passes_through():
    assert check_duplicate(FakeConn({}), "evt-9", "ops", 1, "h")[0] == "new"


def test_retries_succeed_after_transient_failures_with_capped_backoff():
    calls, sleeps = {"n": 0}, []

    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("index busy")

    ok, attempts, err = with_bounded_retries(flaky, max_retries=3, sleep=sleeps.append, base=0.1, cap=0.15)
    assert ok and attempts == 3 and err is None
    assert sleeps == [0.1, 0.15]  # capped


def test_retries_are_bounded_and_then_report_failure():
    sleeps = []

    def broken():
        raise RuntimeError("index down")

    ok, attempts, err = with_bounded_retries(broken, max_retries=2, sleep=sleeps.append)
    assert not ok and attempts == 3 and str(err) == "index down"
    assert len(sleeps) == 2  # no unbounded retry amplification


@pytest.mark.parametrize("question,mode,expected", [
    ("What is happening now at Central station?", "auto", "now"),
    ("Is R12 currently running?", "auto", "now"),
    ("What happened at 08:00 at Central?", "auto", "as_of"),
    ("How do I read a STALE label?", "auto", "now"),
    ("Anything about 08:00?", "now", "now"),
])
def test_router_separates_live_state_from_point_in_time(question, mode, expected):
    assert route_question(question, mode, None, NOW, None).mode == expected


def test_point_in_time_uses_the_clock_time_on_the_request_day():
    route = route_question("What happened at 08:00?", "auto", None, NOW, None)
    assert route.as_of == datetime(2026, 12, 26, 8, 0, tzinfo=timezone.utc)


def test_as_of_mode_without_any_time_is_refused():
    with pytest.raises(ValueError):
        route_question("What is the status?", "as_of", None, NOW, None)


def test_route_id_is_parsed_from_the_question():
    assert parse_route("Which routes are affected for r12 right now?") == "R12"
    assert route_question("Status of route R7 now", "auto", None, NOW, None).route_id == "R7"
