"""GS-06 review units for the GS-10 protocol (T1 slice; rules agreed on #11).

Input is a GS-10 development inventory of GS-06 events
(``ghost_ships.validation.development.inventory(..., detector="gs06")``), so every member keeps
the exact ``gs06:`` ref GS-10 computes and the event file has already been checked against the
reviewed receipt digest. Output is a frame whose ``units`` have exactly the fields
``validation.manifest.prepare`` accepts (``id``, ``group``, ``vessels``, ``slice``, ``stratum``).
The GS-07 twin is ``close_pairs_review``.

* **Eligible gaps.** Closed (``final``) gaps with both endpoint positions inside the study core
  box: the same per-event rule as the GS-06 month report's ``counted`` bucket. Every other event
  is counted at event level and never reviewed as a negative: ``censored`` (outcome unknown),
  ``no_endpoint_position`` (no single location), ``endpoint_outside_core``.
* **Grouping.** A review unit is a maximal run of one vessel's eligible gaps in which each next
  gap starts at most ``review_unit_gap_minutes`` (config, ``validation``) after the previous one
  ends. ``group`` (and ``id``) is the earliest member's ref; ``members`` lists all.
* **Flagged** units have any ``supported`` member: ``flagged:all_supported`` or
  ``flagged:mixed``, by ``stationary`` (every supported member's endpoints at most
  ``review_stationary_max_km`` apart, config) or ``moving``, and by the longest supported
  member's duration (1-3 h, 3-12 h, 12-24 h). Members with ``coverage_drop`` or ``unknown`` stay
  in a flagged unit.
* **U1** (``unflagged:coverage_drop``): every member is ``coverage_drop``, i.e. the detector put
  the silence down to reception. This is the miss audit of that attribution. U2 (30-60 min
  sub-threshold silences) is ``build_subthreshold_frame`` below, from a re-run of gap extraction.
* **U2** (strata declared on #11 before any counting, PO item 7): from a GS-06 run whose only
  config change is ``dark_gap_min_minutes: 30``, the silences of 30 to under 60 minutes, with the
  same per-event eligibility. One vessel's eligible sub-threshold silences and *all* its
  silences of 60 minutes or more are grouped by the same ``review_unit_gap_minutes`` rule; a unit
  holding any silence of 60 minutes or more (or a censored one) is excluded
  (``touches_60min_gap``) so no
  vessel-time is reviewed twice. Strata:
  ``unflagged:subthreshold|{stationary|moving}|{dur_30-45m|dur_45-60m}``, stationary when every
  member's endpoints are at most ``review_stationary_max_km`` apart, band by the longest member.
  The 60-minute detector default is not changed and no flagged unit is relabelled.
* **Excluded units, counted, never negatives:** ``outside_slices`` and ``straddles_slice`` (a
  unit belongs to the slice holding its first start and must end in it; checked first, so a
  baseline-day unit is never counted as an abstention), then ``abstention_only`` (only
  ``unknown``) and ``contains_abstention`` (``coverage_drop`` plus ``unknown``).

Slice windows are the protocol's. The frame holds MMSIs and refs: keep it private. ``summary``
is identifier-free.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone
import math

FLAGGED = "supported"
DROP = "coverage_drop"
UNKNOWN = "unknown"


def _epoch(ts) -> float:
    if not isinstance(ts, str):
        raise ValueError(f"timestamp {ts!r} is not a string")
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc).timestamp()


def params_from_config(cfg: dict) -> dict:
    v = cfg.get("validation") or {}
    out = {"gap_minutes": v.get("review_unit_gap_minutes"),
           "stationary_max_km": v.get("review_stationary_max_km")}
    missing = [k for k, val in (("review_unit_gap_minutes", out["gap_minutes"]),
                                ("review_stationary_max_km", out["stationary_max_km"])) if val is None]
    if missing:
        raise ValueError(f"config lacks validation.{', validation.'.join(missing)} (no silent default)")
    return out


def _eligibility(row, in_core) -> str | None:
    """None if the gap is reviewable, else its event-level exclusion bucket."""
    if row["status"] == "censored":
        return "censored"
    if row["status"] != "final":
        raise ValueError(f"unexpected GS-06 status {row['status']!r}")
    if row.get("geometry") is None:
        return "no_endpoint_position"
    if not all(in_core(lat, lon) for lon, lat in row["geometry"]["coordinates"]):
        return "endpoint_outside_core"
    return None


def group_units(inventory: dict, *, gap_s: float, in_core) -> tuple[list, Counter]:
    if inventory.get("detector") != "gs06":
        raise ValueError("review units are built from a gs06 development inventory")
    by_vessel, excluded_events = defaultdict(list), Counter()
    for item in inventory["units"]:
        row = item["evidence"]
        why = _eligibility(row, in_core)
        if why is not None:
            excluded_events[why] += 1
            continue
        by_vessel[row["participants"][0]].append(
            (_epoch(row["window_start"]), _epoch(row["window_end"]), item["review_ref"], row))
    units = []
    for vessel in sorted(by_vessel):
        gaps = sorted(by_vessel[vessel], key=lambda g: (g[0], g[1], g[2]))
        run = [gaps[0]]
        for g in gaps[1:]:
            if g[0] - max(x[1] for x in run) <= gap_s:
                run.append(g)
            else:
                units.append(_unit(vessel, run))
                run = [g]
        units.append(_unit(vessel, run))
    return units, excluded_events


def _unit(vessel, run) -> dict:
    return {"group": run[0][2], "vessels": [vessel], "members": [g[2] for g in run],
            "start": run[0][0], "end": max(g[1] for g in run), "rows": [g[3] for g in run]}


def _band(minutes: float) -> str:
    return "dur_1-3h" if minutes < 180 else ("dur_3-12h" if minutes < 720 else "dur_12-24h")


def build_frame(inventory: dict, *, gap_minutes, stationary_max_km, slices: dict, in_core) -> dict:
    if type(gap_minutes) is not int or gap_minutes <= 0:
        raise ValueError("review_unit_gap_minutes must be a positive whole number of minutes")
    if (type(stationary_max_km) not in (int, float) or not math.isfinite(stationary_max_km)
            or stationary_max_km < 0):
        raise ValueError("review_stationary_max_km must be a nonnegative number")
    windows = {name: (_epoch(w["start"]), _epoch(w["end"])) for name, w in slices.items()}
    units, excluded_events = group_units(inventory, gap_s=gap_minutes * 60, in_core=in_core)

    frame, members, excluded, excluded_gaps = [], {}, Counter(), 0
    gaps_by_slice = Counter()
    for u in units:
        # The slice comes first, so a unit outside every slice is never counted as an abstention.
        home = next((n for n, (s, e) in sorted(windows.items()) if s <= u["start"] < e), None)
        covs = {r["coverage_status"] for r in u["rows"]}
        if home is None:
            stratum = "outside_slices"
        elif u["end"] > windows[home][1]:
            stratum = "straddles_slice"
        elif FLAGGED in covs:
            sup = [r for r in u["rows"] if r["coverage_status"] == FLAGGED]
            kind = "all_supported" if covs == {FLAGGED} else "mixed"
            still = all(r["evidence"]["endpoint_separation_km"] is not None
                        and r["evidence"]["endpoint_separation_km"] <= stationary_max_km for r in sup)
            longest = max(r["evidence"]["duration_minutes"] for r in sup)
            stratum = f"flagged:{kind}|{'stationary' if still else 'moving'}|{_band(longest)}"
        elif covs == {DROP}:
            stratum = "unflagged:coverage_drop"
        elif covs == {UNKNOWN}:
            stratum = "abstention_only"
        else:
            stratum = "contains_abstention"
        if home is not None and stratum != "straddles_slice":
            gaps_by_slice[home] += len(u["members"])
        if ":" not in stratum:
            excluded[stratum] += 1
            excluded_gaps += len(u["members"])
            continue
        frame.append({"id": u["group"], "group": u["group"], "vessels": u["vessels"],
                      "slice": home, "stratum": stratum})
        members[u["group"]] = u["members"]
    eligible = sum(len(u["members"]) for u in units)
    if eligible + sum(excluded_events.values()) != inventory["count"]:
        raise ValueError("event accounting does not balance")
    return {"kind": "gs06_review_frame",
            "rules": {"review_unit_gap_minutes": gap_minutes, "review_stationary_max_km": stationary_max_km},
            "source_snapshot": inventory["source_snapshot"], "config_hash": inventory["config_hash"],
            "receipt_sha256": inventory["receipt_sha256"],
            "counts": {"events": inventory["count"], "eligible_gaps": eligible, "units": len(units),
                       "excluded_unit_gaps": excluded_gaps, "gaps_by_slice": dict(sorted(gaps_by_slice.items()))},
            "excluded_events": dict(excluded_events),
            "units": sorted(frame, key=lambda x: x["id"]), "members": members,
            "excluded": dict(excluded)}


SUB_MIN_MINUTES, SUB_MAX_MINUTES = 30, 60  # declared on #11 (PO item 7)


def _sub_band(minutes: float) -> str:
    return "dur_30-45m" if minutes < 45 else "dur_45-60m"


def build_subthreshold_frame(inventory: dict, *, gap_minutes, stationary_max_km, slices: dict,
                             in_core) -> dict:
    """U2 frame from a 30-minute GS-06 run (declared on #11; see the module docstring)."""
    if type(gap_minutes) is not int or gap_minutes <= 0:
        raise ValueError("review_unit_gap_minutes must be a positive whole number of minutes")
    if (type(stationary_max_km) not in (int, float) or not math.isfinite(stationary_max_km)
            or stationary_max_km < 0):
        raise ValueError("review_stationary_max_km must be a nonnegative number")
    if inventory.get("detector") != "gs06":
        raise ValueError("review units are built from a gs06 development inventory")
    windows = {name: (_epoch(w["start"]), _epoch(w["end"])) for name, w in slices.items()}
    by_vessel, excluded_events, long_silences = defaultdict(list), Counter(), 0
    for item in inventory["units"]:
        row = item["evidence"]
        start = _epoch(row["window_start"])
        end = _epoch(row["window_end"]) if row.get("window_end") else None
        if row["status"] == "final" and end is not None and (end - start) < SUB_MIN_MINUTES * 60:
            raise ValueError("a silence under 30 minutes: not a 30-minute run")
        vessel = row["participants"][0]
        if row["status"] == "censored":
            # Length unknown: counted as censored (never reviewed) and blocks the vessel from its start.
            excluded_events["censored"] += 1
            by_vessel[vessel].append((start, math.inf, None, row))
            continue
        if (end - start) >= SUB_MAX_MINUTES * 60:
            long_silences += 1
            by_vessel[vessel].append((start, end, None, row))
            continue
        why = _eligibility(row, in_core)
        if why is not None:
            excluded_events[why] += 1
            continue
        by_vessel[vessel].append((start, end, item["review_ref"], row))
    frame, members, excluded, excluded_silences, units = [], {}, Counter(), 0, 0
    for vessel in sorted(by_vessel):
        gaps = sorted(by_vessel[vessel], key=lambda g: (g[0], g[1], g[2] or ""))
        runs, run = [], [gaps[0]]
        for g in gaps[1:]:
            if g[0] - max(x[1] for x in run) <= gap_minutes * 60:
                run.append(g)
            else:
                runs.append(run)
                run = [g]
        runs.append(run)
        for run in runs:
            subs = [g for g in run if g[2] is not None]
            if not subs:
                continue
            units += 1
            start, end = subs[0][0], max(g[1] for g in subs)  # the reviewed silences' own extent
            home = next((n for n, (s, e) in sorted(windows.items()) if s <= start < e), None)
            if home is None:
                stratum = "outside_slices"
            elif end > windows[home][1]:
                stratum = "straddles_slice"
            elif len(subs) != len(run):
                stratum = "touches_60min_gap"
            else:
                still = all(g[3]["evidence"]["endpoint_separation_km"] is not None
                            and g[3]["evidence"]["endpoint_separation_km"] <= stationary_max_km for g in subs)
                longest = max((g[1] - g[0]) / 60 for g in subs)
                stratum = f"unflagged:subthreshold|{'stationary' if still else 'moving'}|{_sub_band(longest)}"
            if ":" not in stratum:
                excluded[stratum] += 1
                excluded_silences += len(subs)
                continue
            frame.append({"id": subs[0][2], "group": subs[0][2], "vessels": [vessel],
                          "slice": home, "stratum": stratum})
            members[subs[0][2]] = [g[2] for g in subs]
    eligible = sum(1 for v in by_vessel.values() for g in v if g[2] is not None)
    if eligible + sum(excluded_events.values()) + long_silences != inventory["count"]:
        raise ValueError("event accounting does not balance")
    return {"kind": "gs06_review_frame", "frame": "subthreshold",
            "rules": {"review_unit_gap_minutes": gap_minutes, "review_stationary_max_km": stationary_max_km,
                      "subthreshold_minutes": [SUB_MIN_MINUTES, SUB_MAX_MINUTES]},
            "source_snapshot": inventory["source_snapshot"], "config_hash": inventory["config_hash"],
            "receipt_sha256": inventory["receipt_sha256"],
            "counts": {"events": inventory["count"], "silences_60_min_or_more": long_silences,
                       "eligible_subthreshold": eligible, "units": units,
                       "excluded_unit_silences": excluded_silences},
            "excluded_events": dict(excluded_events),
            "units": sorted(frame, key=lambda x: x["id"]), "members": members,
            "excluded": dict(excluded)}


def summary(frame: dict) -> dict:
    """Identifier-free counts: no MMSIs and no refs."""
    by = Counter((u["slice"], u["stratum"]) for u in frame["units"])
    return {"kind": "gs06_review_frame_summary", "frame": frame.get("frame", "flagged_and_u1"),
            "rules": frame["rules"],
            "source_snapshot": frame["source_snapshot"], "config_hash": frame["config_hash"],
            "receipt_sha256": frame["receipt_sha256"], "counts": frame["counts"],
            "excluded_events": dict(sorted(frame["excluded_events"].items())),
            "frame_units": len(frame["units"]),
            "flagged": sum(u["stratum"].startswith("flagged:") for u in frame["units"]),
            "unflagged": sum(u["stratum"].startswith("unflagged:") for u in frame["units"]),
            "by_slice_and_stratum": {f"{s} {t}": n for (s, t), n in sorted(by.items())},
            "excluded": dict(sorted(frame["excluded"].items())),
            "member_gaps": sum(len(m) for m in frame["members"].values())}
