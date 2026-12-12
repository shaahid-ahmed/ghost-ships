"""Pure owner-shard capacity planning; fitting a plan is not run approval.

All components are measured *physical HDFS peak* bytes. Replication overhead
and old/new snapshot coexistence are separate explicit inputs. Local scratch
is outside HDFS quotas and must be gated separately before a run.
"""
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Mapping


REQUIRED_COMPONENTS = frozenset(("raw", "typed_bronze", "silver", "replication_overhead",
                                 "old_new_snapshots", "quarantine", "gold", "checkpoints"))


def _nonnegative_bytes(value, label):
    if type(value) is not int or value < 0:
        raise ValueError(f"{label} must be explicit nonnegative integer bytes")
    return value


@dataclass(frozen=True)
class DayPeak:
    date: str
    components: Mapping[str, int]


@dataclass(frozen=True)
class OwnerCapacity:
    owner: str
    quota_bytes: int
    free_bytes: int
    reserved_headroom_bytes: int


@dataclass(frozen=True)
class ShardPlan:
    assignments: Mapping[str, str]
    owner_totals: Mapping[str, int]
    total_bytes: int
    year_complete: bool
    status: str = "capacity_fit_only_not_approval"


def plan_owner_shards(days, owners, *, shared_free_bytes, shared_headroom_bytes,
                      pilot_day_limit=None):
    """Pack largest days first; return a capacity fit, never an approval.

    Without ``pilot_day_limit`` every 2024 date is required. A positive limit
    below 366 explicitly selects a partial, bounded pilot, not annual coverage.
    """
    days = list(days)
    dates = [day.date for day in days]
    for value in dates:
        try:
            valid = isinstance(value, str) and date.fromisoformat(value).isoformat() == value
            valid = valid and value.startswith("2024-")
        except ValueError:
            valid = False
        if not valid:
            raise ValueError("expected canonical 2024 date")
    if len(set(dates)) != len(dates):
        raise ValueError("duplicate 2024 date")
    if pilot_day_limit is None:
        expected = {(date(2024, 1, 1) + timedelta(days=n)).isoformat()
                    for n in range(366)}
        if set(dates) != expected:
            raise ValueError("missing 2024 dates; use an explicit bounded pilot")
    elif (type(pilot_day_limit) is not int or not 1 <= pilot_day_limit < 366
          or not 1 <= len(days) <= pilot_day_limit):
        raise ValueError("pilot day limit must be 1..365 and bound a nonempty subset")
    for day in days:
        if not isinstance(day.components, Mapping) or set(day.components) != REQUIRED_COMPONENTS:
            raise ValueError(f"day {day.date} missing or unexpected physical component")
        for component, value in day.components.items():
            _nonnegative_bytes(value, f"day {day.date} component {component}")
    owners = list(owners)
    if not owners or any(not isinstance(owner.owner, str) or not owner.owner.strip()
                         for owner in owners):
        raise ValueError("nonempty owner IDs are required")
    if len({owner.owner for owner in owners}) != len(owners):
        raise ValueError("duplicate owner ID")
    if pilot_day_limit is None and len(owners) != 5:
        raise ValueError("full-year planning requires five individually measured owners")
    for owner in owners:
        for field in ("quota_bytes", "free_bytes", "reserved_headroom_bytes"):
            _nonnegative_bytes(getattr(owner, field), f"owner {owner.owner} {field}")
        if owner.reserved_headroom_bytes > min(owner.quota_bytes, owner.free_bytes):
            raise ValueError(f"owner {owner.owner} headroom exceeds capacity")
    _nonnegative_bytes(shared_free_bytes, "shared free bytes")
    _nonnegative_bytes(shared_headroom_bytes, "shared headroom bytes")
    if shared_headroom_bytes > shared_free_bytes:
        raise ValueError("shared headroom exceeds capacity")
    remaining = {owner.owner: min(owner.quota_bytes, owner.free_bytes) - owner.reserved_headroom_bytes
                 for owner in owners}
    totals = {name: 0 for name in sorted(remaining)}
    assignments = {}
    for day in sorted(days, key=lambda d: (-sum(d.components.values()), d.date)):
        size = sum(day.components.values())
        eligible = [name for name in totals if remaining[name] >= size]
        if not eligible:
            raise ValueError("owner quota/free capacity exceeded")
        chosen = min(eligible, key=lambda name: (remaining[name] - size, name))
        remaining[chosen] -= size
        totals[chosen] += size
        assignments[day.date] = chosen
    total = sum(totals.values())
    if total > shared_free_bytes - shared_headroom_bytes:
        raise ValueError("shared filesystem free capacity exceeded")
    status = ("pilot_capacity_fit_only_not_approval" if pilot_day_limit is not None
              else "capacity_fit_only_not_approval")
    return ShardPlan(dict(sorted(assignments.items())), totals, total,
                     pilot_day_limit is None, status)
