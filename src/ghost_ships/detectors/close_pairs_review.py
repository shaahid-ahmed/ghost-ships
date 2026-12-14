"""GS-07 review units for the GS-10 protocol (T2 slice; rules agreed on #11).

Input is a GS-10 development inventory of GS-07 segments
(``ghost_ships.validation.development.inventory(..., detector="gs07")``), so every member keeps
the exact ``gs07-artifact:`` ref GS-10 computes and the segment file has already been checked
against the reviewed receipt digest. Output is a frame whose ``units`` have exactly the fields
``validation.manifest.prepare`` accepts (``id``, ``group``, ``vessels``, ``slice``, ``stratum``).

* **Grouping.** A review unit is a maximal run of one unordered pair's segments in which each
  next segment starts at most ``review_unit_gap_minutes`` (config, ``validation``) after the
  previous one ends. ``group`` (and ``id``) is the earliest member's ref; ``members`` lists all.
* **Flagged** units have any ``candidate`` member: ``flagged:all_candidate`` or
  ``flagged:mixed``, by the longest candidate supported span (2-4 h, 4-8 h, 8-24 h) and by
  cluster degree, the larger number of distinct candidate partners of either vessel in the
  inventory (1, 2-3, 4+). Members with ``open`` or ``unknown`` stay in a flagged unit.
* **N1** (``unflagged:n1_fragmented``): every member is ``below_min_span`` but the grouped extent
  (first start to last end) reaches ``encounter_min_hours``: a pattern the 5-minute contact-gap
  rule may have split. N2 (threshold near-misses) needs a detector re-run and is not built here.
* **Excluded, counted, never negatives:** ``abstention_only`` (only ``unknown``),
  ``censored_open`` (only ``open``, or ``open`` with ``unknown``), ``contains_abstention``
  (fragments plus ``unknown``/``open``), ``short_proximity`` (fragments under the minimum span),
  ``outside_slices`` and ``straddles_slice`` (a unit belongs to the slice holding its first start
  and must end inside it).

Slice windows are the protocol's; region references are not checked here (one-region input).
The frame holds MMSIs and refs: keep it private. ``summary`` is identifier-free.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone
import math

FLAGGED_STATUS = "candidate"
SHORT_STATUS = "below_min_span"


def _epoch(ts) -> float:
    if not isinstance(ts, str):
        raise ValueError(f"timestamp {ts!r} is not a string")
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc).timestamp()


def params_from_config(cfg: dict) -> dict:
    gap = (cfg.get("validation") or {}).get("review_unit_gap_minutes")
    if gap is None:
        raise ValueError("config lacks validation.review_unit_gap_minutes (no silent default)")
    return {"gap_minutes": gap, "min_span_hours": cfg["encounter_min_hours"]}


def group_units(inventory: dict, *, gap_s: float) -> list:
    if inventory.get("detector") != "gs07":
        raise ValueError("review units are built from a gs07 development inventory")
    by_pair = defaultdict(list)
    for item in inventory["units"]:
        row = item["evidence"]
        pair = tuple(sorted(row["participants"]))
        by_pair[pair].append((_epoch(row["window_start"]), _epoch(row["window_end"]),
                              item["review_ref"], row))
    units = []
    for pair in sorted(by_pair):
        segs = sorted(by_pair[pair], key=lambda s: (s[0], s[1], s[2]))
        run = [segs[0]]
        for s in segs[1:]:
            if s[0] - max(x[1] for x in run) <= gap_s:
                run.append(s)
            else:
                units.append(_unit(pair, run))
                run = [s]
        units.append(_unit(pair, run))
    return units


def _unit(pair, run) -> dict:
    return {"group": run[0][2], "vessels": list(pair), "members": [s[2] for s in run],
            "start": run[0][0], "end": max(s[1] for s in run), "rows": [s[3] for s in run]}


def _band(hours: float) -> str:
    return "span_2-4h" if hours < 4 else ("span_4-8h" if hours < 8 else "span_8-24h")


def _degree(n: int) -> str:
    return "degree_1" if n <= 1 else ("degree_2-3" if n <= 3 else "degree_4+")


def build_frame(inventory: dict, *, gap_minutes, min_span_hours, slices: dict) -> dict:
    if type(gap_minutes) is not int or gap_minutes <= 0:
        raise ValueError("review_unit_gap_minutes must be a positive whole number of minutes")
    if type(min_span_hours) not in (int, float) or not math.isfinite(min_span_hours) or min_span_hours <= 0:
        raise ValueError("min_span_hours must be a positive number")
    windows = {name: (_epoch(w["start"]), _epoch(w["end"])) for name, w in slices.items()}
    units = group_units(inventory, gap_s=gap_minutes * 60)
    partners = defaultdict(set)
    for item in inventory["units"]:
        row = item["evidence"]
        if row["status"] == FLAGGED_STATUS:
            a, b = row["participants"]
            partners[a].add(b)
            partners[b].add(a)

    frame, members, excluded, excluded_segments = [], {}, Counter(), 0
    for u in units:
        statuses = {r["status"] for r in u["rows"]}
        if FLAGGED_STATUS in statuses:
            longest = max(r["supported_hours"] for r in u["rows"] if r["status"] == FLAGGED_STATUS)
            kind = "all_candidate" if statuses == {FLAGGED_STATUS} else "mixed"
            degree = max(len(partners[v]) for v in u["vessels"])
            stratum = f"flagged:{kind}|{_band(longest)}|{_degree(degree)}"
        elif statuses == {SHORT_STATUS}:
            stratum = ("unflagged:n1_fragmented" if u["end"] - u["start"] >= min_span_hours * 3600
                       else "short_proximity")
        elif statuses == {"unknown"}:
            stratum = "abstention_only"
        elif statuses <= {"open", "unknown"}:
            stratum = "censored_open"
        else:
            stratum = "contains_abstention"
        if ":" in stratum:
            home = next((n for n, (s, e) in sorted(windows.items()) if s <= u["start"] < e), None)
            if home is None:
                stratum = "outside_slices"
            elif u["end"] > windows[home][1]:
                stratum = "straddles_slice"
        if ":" not in stratum:
            excluded[stratum] += 1
            excluded_segments += len(u["members"])
            continue
        frame.append({"id": u["group"], "group": u["group"], "vessels": u["vessels"],
                      "slice": home, "stratum": stratum})
        members[u["group"]] = u["members"]
    return {"kind": "gs07_review_frame", "rules": {"review_unit_gap_minutes": gap_minutes,
                                                  "min_span_hours": min_span_hours},
            "source_snapshot": inventory["source_snapshot"], "config_hash": inventory["config_hash"],
            "receipt_sha256": inventory["receipt_sha256"],
            "counts": {"segments": inventory["count"], "units": len(units),
                       "excluded_segments": excluded_segments},
            "units": sorted(frame, key=lambda x: x["id"]), "members": members,
            "excluded": dict(excluded)}


def summary(frame: dict) -> dict:
    """Identifier-free counts: no MMSIs and no refs."""
    by = Counter((u["slice"], u["stratum"]) for u in frame["units"])
    return {"kind": "gs07_review_frame_summary", "rules": frame["rules"],
            "source_snapshot": frame["source_snapshot"], "config_hash": frame["config_hash"],
            "receipt_sha256": frame["receipt_sha256"], "counts": frame["counts"],
            "frame_units": len(frame["units"]),
            "flagged": sum(u["stratum"].startswith("flagged:") for u in frame["units"]),
            "unflagged": sum(u["stratum"].startswith("unflagged:") for u in frame["units"]),
            "by_slice_and_stratum": {f"{s} {t}": n for (s, t), n in sorted(by.items())},
            "excluded": dict(sorted(frame["excluded"].items())),
            "member_segments": sum(len(m) for m in frame["members"].values())}
