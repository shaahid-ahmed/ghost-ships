"""Pure GS-05 identity/carry rules; all identifiers are synthetic."""
from datetime import date, datetime
import unittest

from ghost_ships.lake.event_identity import (
    DayCarry, IdentityScope, Observation, PublishedFinal, advance_day, episode_id,
    finalize_window,
)


def utc(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


SCOPE = IdentityScope("a" * 64, "b" * 64, "gaps", "v1")


def test_stable_ids_are_order_independent_domain_separated_and_snapshot_bound():
    first = Observation(utc("2024-12-31T23:59:00Z"), "row-a")
    second = Observation(first.at, "row-b")  # same-time contradictory evidence
    args = (SCOPE, ("000000002", "000000001"), (first, second))
    final_id = episode_id(*args, kind="event")
    assert final_id == episode_id(SCOPE, ("000000001", "000000002"), (second, first), kind="event")
    assert final_id != episode_id(*args, kind="alert")
    assert final_id != episode_id(IdentityScope("c" * 64, "b" * 64, "gaps", "v1"), args[1], args[2], kind="event")
    assert final_id != episode_id(IdentityScope("a" * 64, "d" * 64, "gaps", "v1"), args[1], args[2], kind="event")


def test_day_carry_crosses_year_and_missing_day_makes_bridge_unknown():
    dec = Observation(utc("2024-12-31T23:59:00Z"), "row-dec")
    jan = Observation(utc("2025-01-02T00:01:00Z"), "row-jan")
    carry = advance_day(DayCarry.empty(date(2024, 12, 31)), date(2024, 12, 31),
                        [("000000001", dec)]).carry
    missing = advance_day(carry, date(2025, 1, 1), None)
    assert missing.carry.next_day == date(2025, 1, 2)
    assert missing.carry.latest[0].unknown_since == date(2025, 1, 1)
    resumed = advance_day(missing.carry, date(2025, 1, 2), [("000000001", jan)])
    assert resumed.bridges[0].previous == (dec,)
    assert resumed.bridges[0].current == (jan,)
    assert resumed.bridges[0].coverage_known is False


def test_same_time_conflicts_survive_reordering_and_clean_adjacent_day_bridge():
    a = Observation(utc("2024-12-31T23:59:00Z"), "row-a")
    b = Observation(a.at, "row-b")
    next_fix = Observation(utc("2025-01-01T00:00:00Z"), "row-next")
    carry = advance_day(DayCarry.empty(date(2024, 12, 31)), date(2024, 12, 31),
                        [("000000001", b), ("000000001", a)]).carry
    bridge = advance_day(carry, date(2025, 1, 1), [("000000001", next_fix)]).bridges[0]
    assert bridge.previous == (a, b)
    assert bridge.coverage_known is True


def test_finalization_links_provisional_alert_and_ignores_future_only_evidence():
    start = utc("2024-12-31T23:58:00Z")
    first = Observation(start, "first")
    future = Observation(utc("2025-01-01T00:10:00Z"), "future")
    participants = ("000000001",)
    alert = episode_id(SCOPE, participants, (first,), kind="alert")
    args = (SCOPE, participants, (first,), start, utc("2025-01-01T00:00:00Z"))
    final = finalize_window(*args, alert_ids=(alert,))
    again = finalize_window(SCOPE, participants, (future, first), args[3], args[4], alert_ids=(alert,))
    assert final == again
    assert final.event_date == date(2024, 12, 31)
    assert final.canonical_event_id == episode_id(SCOPE, participants, (first,), kind="event")
    assert final.alert_to_event == ((alert, final.canonical_event_id),)
    assert final.new_final is True


def test_late_merge_maps_both_published_finals_without_rewriting_either():
    start = utc("2024-12-31T23:57:00Z")
    early = Observation(start, "late-early")
    middle = Observation(utc("2024-12-31T23:58:00Z"), "middle")
    late = Observation(utc("2024-12-31T23:59:00Z"), "late")
    participants = ("000000001",)
    old_a = PublishedFinal(SCOPE, participants, (middle,))
    old_b = PublishedFinal(SCOPE, participants, (late,))
    a_alert = episode_id(SCOPE, participants, (middle,), kind="alert")
    b_alert = episode_id(SCOPE, participants, (late,), kind="alert")
    end = utc("2025-01-01T00:00:00Z")
    merged = finalize_window(SCOPE, participants, (late, early, middle), start, end,
                             alert_ids=(b_alert, a_alert), published=(old_b, old_a))
    canonical = episode_id(SCOPE, participants, (early,), kind="event")
    assert merged.canonical_event_id == canonical
    assert merged.event_aliases == tuple(sorted(((old_a.event_id, canonical), (old_b.event_id, canonical))))
    assert merged.alert_to_event == tuple(sorted(((a_alert, canonical), (b_alert, canonical))))
    assert old_a.event_id == episode_id(SCOPE, participants, (middle,), kind="event")
    assert merged == finalize_window(SCOPE, participants, (middle, late, early), start, end,
                                     published=(old_a, old_b), alert_ids=(a_alert, b_alert))


def test_rejects_malformed_scope_receipts_and_noncontiguous_carry():
    with unittest.TestCase().assertRaisesRegex(ValueError, "source_snapshot"):
        IdentityScope("snapshot", "b" * 64, "gaps", "v1")
    with unittest.TestCase().assertRaisesRegex(ValueError, "timezone"):
        Observation(datetime(2024, 12, 31), "row")
    with unittest.TestCase().assertRaisesRegex(ValueError, "contiguous"):
        advance_day(DayCarry.empty(date(2024, 12, 31)), date(2025, 1, 1), [])


def test_accepts_existing_detector_short_config_hash_but_rejects_duplicate_participants():
    short = IdentityScope("a" * 64, "b" * 16, "gaps", "v1")
    point = Observation(utc("2024-12-31T23:59:00Z"), "row")
    assert episode_id(short, ("000000001",), (point,), kind="event")
    with unittest.TestCase().assertRaisesRegex(ValueError, "unique"):
        episode_id(SCOPE, ("000000001", "000000001"), (point,), kind="event")


def test_late_same_time_conflict_aliases_published_final():
    first = Observation(utc("2024-12-31T23:59:00Z"), "row-a")
    conflict = Observation(first.at, "row-b")
    old = PublishedFinal(SCOPE, ("000000001",), (first,))
    resolved = finalize_window(SCOPE, ("000000001",), (conflict, first),
                               utc("2024-12-31T23:59:00Z"), utc("2025-01-01T00:00:00Z"),
                               published=(old,))
    assert resolved.event_aliases == ((old.event_id, resolved.canonical_event_id),)


def load_tests(loader, tests, pattern):
    """Keep pure-function cases in the repository's required unittest gate."""
    for name, case in sorted(globals().items()):
        if name.startswith("test_") and callable(case):
            tests.addTest(unittest.FunctionTestCase(case, description=name))
    return tests
