"""GS-17 partial U3 slice: replay console snapshot from a paired GS-09 transitions export.

PO decisions on #18 (2026-12-14):
* The per-transition export is **T4's**: ``scripts/gs09_file_replay_seam_day.py`` will add a
  private ``--transitions-out`` JSONL, paired to the same run's identifier-free receipt by
  SHA-256 and count. This module only *validates and displays* that pair; it never re-runs or
  infers transitions. Until a reviewed paired export exists, the console runs on
  ``synthetic_fixture()``, labelled ``SYNTHETIC_FIXTURE`` everywhere.
* The three metrics are **per-run phase runtimes** (acquisition = local Parquet read and
  validation, processing = in-memory replay, finalization = GS-06 seam execution), not
  event-to-alert delays or sink acknowledgement latency. No per-alert value is derived.
* No eviction is invented: the file replay emits none, and the console says so. Replay
  transitions (``provisional``/``unknown``/``retracted``) and seam dispositions
  (``final``/``censored``/``held``) stay separate and are linked only by equal alert IDs.
  A ``refused`` seam is a failed run and is refused here, never displayed per alert.
* The per-day panel reads ``docs/gs14_completeness_2024.json`` (GS-14 checker, T1) and GS-05
  publication receipts as **separate sources**; an unrecognised GS-14 file is shown as a fault.

Proposed export format (``gs09-transitions-v1``) for T4's PR, one JSON object per line. The first
line is ``{"record": "envelope", "schema", "source_snapshot", "source_generation", "day",
"window_start", "window_end", "config_hash", "rows": {"total", "clean"}}`` and must equal the
receipt's ``source``, ``config_hash`` and ``rows``. The window must be non-empty and inside one
UTC day, whose date is ``day``; every record's times fall in the half-open ``[window_start,
window_end)``; each record's interval is ordered (start before end). The envelope (and receipt)
also carry ``"replay_clock": {"base_clock", "first_event", "last_event"}``: ``at`` is **replay
UTC** (``replay/state.py``), so it must lie in ``[base_clock, base_clock + (last_event -
first_event)]`` (arrival to flush, as ``driver._plan`` defines it), and, mapped back through the
driver's own arrival formula, a transition is announced no earlier than its silence began or the
report that closed or retracted it. Source and replay timestamps are never compared directly. Then ``{"record": "replay", "status", "mmsi", "alert_id", "window_start", "window_end", "at"}`` and
``{"record": "seam", "disposition", "mmsi", "alert_id", "event_id", "window_start",
"window_end", "coverage_status"}`` (``event_id`` only on ``final``; coverage a GS-06 state on
``final``, ``unknown`` on ``censored``, null on ``held``). The receipt gains ``config_hash`` and
``transitions_export``: ``{"schema", "sha256", "count", "by_record"}`` (counts per record type).
"""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import re

EXPORT_SCHEMA = "gs09-transitions-v1"
REPLAY_STATUSES = ("provisional", "unknown", "retracted")
SEAM_DISPOSITIONS = ("final", "censored", "held")
EVICTION = "eviction not modeled in this bounded file replay"
RUNTIME_NOTE = ("Phase runtimes, measured per run of a bounded file replay (not per alert): acquisition = local Parquet read "
                "and validation, processing = in-memory replay, finalization = GS-06 seam execution. "
                "These are not event-to-alert delays or sink acknowledgement times.")
# Reviewed receipt with a paired export: none yet. Set by the PR that commits T4's reviewed run.
ANCHOR = None
_MMSI = re.compile(r"\d{9}")
_TS = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\+00:00|Z)")
COVERAGE = ("supported", "coverage_drop", "unknown")  # coverage_gaps.COVERAGE_STATES
ENVELOPE_SOURCE = ("source_snapshot", "source_generation", "day", "window_start", "window_end")


def _ts(x, what, allow_none=False):
    """A real UTC calendar time (shape and calendar), or None where allowed; returns epoch seconds."""
    if x is None and allow_none:
        return None
    if not (isinstance(x, str) and _TS.fullmatch(x)):
        raise ValueError(f"{what} is not a UTC timestamp")
    try:
        t = datetime.fromisoformat(x.replace("Z", "+00:00"))
    except ValueError:
        raise ValueError(f"{what} is not a UTC timestamp (not a calendar time)") from None
    if t.utcoffset() != timedelta(0):
        raise ValueError(f"{what} is not a UTC timestamp")
    return t.astimezone(timezone.utc).timestamp()


def _check_receipt(r: dict) -> None:
    if r.get("status") != "passed" or not r.get("checks") or not all(v is True for v in r["checks"].values()):
        raise ValueError("GS-09 run did not pass all its checks; nothing is displayed")
    f = r["finalization"]
    if f.get("refused") != 0 or r.get("finalization_error") is not None:
        raise ValueError("a refused or failed seam run is not displayable")
    if f["finalized"] + f["held"] != f["closed_gaps"]:
        raise ValueError("seam accounting does not balance")
    if not r.get("replay", {}).get("batch_parity_matches_independent_recompute"):
        raise ValueError("replay batch parity did not pass")


def _parse(blob: bytes, receipt: dict) -> list:
    ex = receipt.get("transitions_export") or {}
    if ex.get("schema") != EXPORT_SCHEMA:
        raise ValueError("receipt has no paired gs09-transitions-v1 export")
    if hashlib.sha256(blob).hexdigest() != ex.get("sha256"):
        raise ValueError("export bytes differ from the receipt's transitions_export.sha256")
    lines = [json.loads(x) for x in blob.decode("utf-8").splitlines() if x.strip()]
    if len(lines) != ex.get("count"):
        raise ValueError("export line count differs from the receipt")
    by_record = dict(Counter(x.get("record") for x in lines))
    if by_record != ex.get("by_record"):
        raise ValueError(f"export by_record {ex.get('by_record')} differs from its records {by_record}")
    # Same-run binding (#100 review): the export's own envelope must carry the receipt's source,
    # config and row counts, so a digest alone cannot pair an export with another run's receipt.
    env = lines[0] if lines else {}
    if env.get("record") != "envelope" or by_record.get("envelope") != 1:
        raise ValueError("export must start with exactly one envelope record")
    if set(env) != {"record", "schema", *ENVELOPE_SOURCE, "config_hash", "rows", "replay_clock"}:
        raise ValueError("envelope fields differ from gs09-transitions-v1")
    src = receipt.get("source") or {}
    want = {**{k: src.get(k) for k in ENVELOPE_SOURCE}, "config_hash": receipt.get("config_hash"),
            "rows": {k: (receipt.get("rows") or {}).get(k) for k in ("total", "clean")}, "schema": EXPORT_SCHEMA,
            "replay_clock": receipt.get("replay_clock")}
    got = {k: env[k] for k in want}
    if got != want:
        raise ValueError(f"export envelope differs from the receipt in {sorted(k for k in want if got[k] != want[k])}")
    lo, hi = _ts(env["window_start"], "envelope window_start"), _ts(env["window_end"], "envelope window_end")
    if not lo < hi:
        raise ValueError("envelope window is empty or reversed")
    first_day = datetime.fromtimestamp(lo, timezone.utc).date()
    if datetime.fromtimestamp(hi - 1e-6, timezone.utc).date() != first_day:
        raise ValueError("envelope window spans more than one UTC day")
    if env["day"] != first_day.isoformat():
        raise ValueError("envelope day is not the UTC date of its window")
    # Replay clock (replay/state.py, driver._plan): ``at`` is replay UTC, never source UTC.
    # arrival = base_clock + (event_time - first_event); flush_at = base_clock + (last_event - first_event).
    rc = env["replay_clock"]
    if not (isinstance(rc, dict) and set(rc) == {"base_clock", "first_event", "last_event"}):
        raise ValueError("envelope replay_clock needs base_clock, first_event and last_event")
    base = _ts(rc["base_clock"], "replay_clock base_clock")
    first_e, last_e = _ts(rc["first_event"], "replay_clock first_event"), _ts(rc["last_event"], "replay_clock last_event")
    if not (lo <= first_e <= last_e < hi):
        raise ValueError("replay_clock first/last events are not ordered inside the source window")
    flush = base + (last_e - first_e)
    lines = lines[1:]
    def inside(v, what, allow_none=False):
        """Half-open [window_start, window_end): the producer's slice excludes its end."""
        t = _ts(v, what, allow_none)
        if t is not None and not lo <= t < hi:
            raise ValueError(f"{what} {v} is outside the export window")
        return t
    def ordered(x):
        ws, we = _ts(x["window_start"], "window_start", True), _ts(x["window_end"], "window_end", True)
        if ws is not None and we is not None and not ws < we:
            raise ValueError("record interval is reversed or empty (window_start must precede window_end)")
        return ws, we
    for x in lines:
        if not (isinstance(x.get("mmsi"), str) and _MMSI.fullmatch(x["mmsi"])):
            raise ValueError("export record needs a nine-digit mmsi")
        if x.get("record") == "replay":
            if set(x) != {"record", "status", "mmsi", "alert_id", "window_start", "window_end", "at"}:
                raise ValueError("replay record fields differ from gs09-transitions-v1")
            if x["status"] not in REPLAY_STATUSES:
                raise ValueError(f"replay status {x['status']!r} is not emitted by the file replay")
            if not (isinstance(x["alert_id"], str) and x["alert_id"]):
                raise ValueError("replay record needs an alert_id")
            inside(x["window_start"], "window_start", True)
            inside(x["window_end"], "window_end", True)
            at = _ts(x["at"], "at")
            if not base <= at <= flush:
                raise ValueError(f"at {x['at']} is outside the replay clock range [base_clock, flush]")
            ws, we = ordered(x)
            at_source = first_e + (at - base)  # the driver's arrival mapping, inverted
            if we is not None and at_source < we:
                raise ValueError("a closed or retracted gap is announced before the report that ended it")
            if ws is not None and at_source < ws:
                raise ValueError("a replay alert is announced before its silence began")
        elif x.get("record") == "seam":
            if set(x) != {"record", "disposition", "mmsi", "alert_id", "event_id", "window_start",
                          "window_end", "coverage_status"}:
                raise ValueError("seam record fields differ from gs09-transitions-v1")
            if x["disposition"] not in SEAM_DISPOSITIONS:
                raise ValueError(f"seam disposition {x['disposition']!r} is not displayable")
            if (x["alert_id"] is None) != (x["disposition"] == "held"):
                raise ValueError("held gaps have no alert_id; final/censored events need one")
            d = x["disposition"]
            if d == "final":
                if not (isinstance(x["event_id"], str) and x["event_id"]):
                    raise ValueError("a final event needs an event_id")
                if x["coverage_status"] not in COVERAGE:
                    raise ValueError(f"final coverage {x['coverage_status']!r} is not a GS-06 coverage state")
            elif x["event_id"] is not None:
                raise ValueError(f"a {d} outcome carries no event_id")
            elif d == "censored" and x["coverage_status"] != "unknown":
                raise ValueError("a censored outcome has coverage unknown")
            elif d == "held" and x["coverage_status"] is not None:
                raise ValueError("a held gap has no coverage")
            inside(x["window_start"], "window_start")
            inside(x["window_end"], "window_end", d == "censored")
            ordered(x)
        else:
            raise ValueError("unknown export record type")
    return lines


def _feed(lines: list) -> tuple[list, list, dict]:
    replay = [x for x in lines if x["record"] == "replay"]
    seam = [x for x in lines if x["record"] == "seam"]
    by_alert = {}
    for t in sorted(replay, key=lambda t: (t["at"], t["alert_id"], t["status"])):
        item = by_alert.setdefault(t["alert_id"], {"alert_id": t["alert_id"], "mmsi": t["mmsi"],
                                                   "replay": [], "seam": None})
        if item["mmsi"] != t["mmsi"]:
            raise ValueError("one alert_id appears for two vessels")
        item["replay"].append({k: t[k] for k in ("status", "window_start", "window_end", "at")})
    held = []
    for s in seam:
        out = {k: s[k] for k in ("disposition", "alert_id", "event_id", "window_start", "window_end",
                                 "coverage_status")}
        if s["disposition"] == "held":
            held.append(dict(out, mmsi=s["mmsi"]))
            continue
        item = by_alert.get(s["alert_id"])
        if s["disposition"] == "final":
            closed = item and any(t["status"] == "unknown" and t["window_start"] == s["window_start"]
                                  and t["window_end"] == s["window_end"] for t in item["replay"])
            if not closed or item["mmsi"] != s["mmsi"]:
                raise ValueError("a final event has no replay closed-gap alert with the same id and window")
        if item is None:
            item = by_alert.setdefault(s["alert_id"], {"alert_id": s["alert_id"], "mmsi": s["mmsi"],
                                                       "replay": [], "seam": None})
        if item["mmsi"] != s["mmsi"]:
            raise ValueError("a seam outcome is linked to an alert of another vessel")
        if item["seam"] is not None:
            raise ValueError("two seam outcomes for one alert_id")
        item["seam"] = out
    counts = {"replay_by_status": dict(Counter(t["status"] for t in replay)),
              "seam_by_disposition": {d: sum(s["disposition"] == d for s in seam) for d in SEAM_DISPOSITIONS}}
    feed = sorted(by_alert.values(), key=lambda a: ((a["replay"][0]["at"] if a["replay"] else a["seam"]["window_start"]),
                                                    a["alert_id"]))
    return feed, sorted(held, key=lambda h: (h["window_start"], h["mmsi"])), counts


GS14_KEYS = ("kind", "year", "status", "days_expected", "days_evaluated_once", "days_missing", "missing_days",
             "duplicated_days", "problems", "runs_rejected", "runs_accepted", "rule", "config_hash")
NO_PUBLICATION = "no publication in supplied receipts"


def _days_2024(values) -> set | None:
    """Unique, real 2024 calendar dates, or None."""
    out = set()
    for v in values:
        try:
            d = date.fromisoformat(v)
        except (TypeError, ValueError):
            return None
        if d.year != 2024 or d.isoformat() != v or v in out:
            return None
        out.add(v)
    return out


def _gs14_fault(g: dict) -> str | None:
    missing = [k for k in GS14_KEYS if k not in g]
    if missing:
        return f"missing keys {missing}"
    if g["kind"] != "gs14_completeness" or g["year"] != 2024 or g["days_expected"] != 366:
        return "not a 2024 gs14_completeness file with 366 expected days"
    if not all(type(g[k]) is int and g[k] >= 0 for k in ("days_evaluated_once", "days_missing")):
        return "day counts are not non-negative integers"
    if not (isinstance(g["missing_days"], list) and isinstance(g["duplicated_days"], dict)
            and isinstance(g["problems"], list) and isinstance(g["runs_rejected"], dict)):
        return "missing_days, duplicated_days, problems or runs_rejected has the wrong type"
    miss, dup = _days_2024(g["missing_days"]), _days_2024(list(g["duplicated_days"]))
    if miss is None or dup is None or miss & dup:
        return "missing_days / duplicated_days are not unique, real, disjoint 2024 dates"
    if len(miss) != g["days_missing"]:
        return "missing_days does not match days_missing"
    if g["days_evaluated_once"] + g["days_missing"] + len(dup) != g["days_expected"]:
        return "evaluated once + missing + duplicated does not equal 366"
    clear = not (g["days_missing"] or dup or g["problems"] or g["runs_rejected"])
    if g["status"] not in ("complete", "incomplete") or (g["status"] == "complete") != clear:
        return f"status {g['status']!r} contradicts its missing/duplicated days, problems or rejected runs"
    if not (isinstance(g["rule"], str) and g["rule"].strip() and isinstance(g["config_hash"], str)):
        return "rule or config_hash missing"
    return None


def day_panel(gs14: dict, gs05_runs: list) -> dict:
    """GS-14 checker and GS-05 publications as separate, source-labelled facts per 2024 day."""
    published = []
    for run in gs05_runs:
        gen = run.get("generation", "")
        m = re.fullmatch(r"silver-(\d{4}-\d{2}-\d{2})", gen)
        if run.get("status") == "passed" and run.get("generation_present") is True and m:
            published.append({"day": m.group(1), "generation": gen, "source_snapshot": run["source_snapshot"]})
    gs05 = {"source": "GS-05 publication receipts supplied to this build (published silver generations)",
            "published": published,
            "note": "A receipt proves its own published day; days without one are unknown, not unpublished."}
    fault = _gs14_fault(gs14)
    if fault:
        return {"gs14": {"source": "docs/gs14_completeness_2024.json",
                         "fault": f"GS-14 completeness file not recognised ({fault}); nothing shown"},
                "gs05": gs05, "days": []}
    missing, dup = set(gs14["missing_days"]), set(gs14["duplicated_days"])
    pub = {p["day"] for p in published}
    days = []
    for n in range(366):
        day = (date(2024, 1, 1) + timedelta(n)).isoformat()
        state = ("no accepted run" if day in missing else
                 "evaluated by more than one run" if day in dup else "evaluated")
        days.append({"day": day, "gs14": state, "gs05": "published" if day in pub else NO_PUBLICATION})
    if sum(d["gs14"] == "evaluated" for d in days) != gs14["days_evaluated_once"]:
        return {"gs14": {"source": "docs/gs14_completeness_2024.json",
                         "fault": "evaluated days do not reconcile with days_evaluated_once; nothing shown"},
                "gs05": gs05, "days": []}
    g = {"source": "docs/gs14_completeness_2024.json (GS-14 checker, T1)", "status": gs14["status"],
         "headline": f"{gs14['status'].upper()}: {gs14['days_evaluated_once']} of {gs14['days_expected']} days evaluated",
         "rule": gs14["rule"], "evaluated": gs14["days_evaluated_once"], "missing": gs14["days_missing"],
         "duplicated": len(dup), "problems": gs14["problems"], "runs_rejected": gs14["runs_rejected"],
         "config_hash": gs14["config_hash"], "runs_accepted": gs14["runs_accepted"],
         "note": "Days without an accepted run are not evaluated; that says nothing about AIS on those days. "
                 "Baseline days outside 2024 are context only and never count toward the 366."}
    return {"gs14": g, "gs05": gs05, "days": days}


def build_snapshot(receipt: dict, export: bytes, *, synthetic: bool, receipt_sha256: str | None = None,
                   gs14: dict | None = None, gs05_runs: list | None = None) -> dict:
    _check_receipt(receipt)
    lines = _parse(export, receipt)
    feed, held, counts = _feed(lines)
    f = receipt["finalization"]
    if counts["replay_by_status"] != receipt["replay"]["by_status"]:
        raise ValueError("replay transitions by status differ from the receipt")
    if sum(counts["replay_by_status"].values()) != receipt["replay"]["transitions_total"]:
        raise ValueError("replay transition total differs from the receipt")
    if counts["seam_by_disposition"] != {"final": f["finalized"], "censored": f["censored"], "held": f["held"]}:
        raise ValueError("seam dispositions differ from the receipt")
    finals = Counter(a["seam"]["coverage_status"] for a in feed if a["seam"] and a["seam"]["disposition"] == "final")
    canonical = {k: finals.get(k, 0) for k in COVERAGE}
    if (set(finals) - set(COVERAGE) or set(f["by_coverage"]) != set(COVERAGE) or canonical != f["by_coverage"]
            or sum(finals.values()) != f["finalized"]):
        raise ValueError("final events by coverage differ from the receipt")
    src = receipt["source"]
    window = f"{src['window_start']} to {src['window_end']}"
    if synthetic:
        prov = "SYNTHETIC_FIXTURE"
        banner = ("SYNTHETIC FIXTURE — not a real GS-09 export: generated alerts in the proposed "
                  "gs09-transitions-v1 format, to exercise the console until T4's paired export exists. "
                  "Bounded file replay; partial U3 slice.")
    elif ANCHOR is not None and receipt_sha256 == ANCHOR:
        prov = "PILOT_SAMPLE"
        banner = (f"PILOT SAMPLE — reviewed GS-09 file replay of {window} (generation "
                  f"{src.get('source_generation')}); bounded file replay, not a live feed; partial U3 slice.")
    else:
        prov = "UNVERIFIED_RUN"
        banner = (f"UNVERIFIED RUN — paired GS-09 export of {window}, but its receipt is not a reviewed, "
                  "pinned one. Do not treat as evidence. Bounded file replay; partial U3 slice.")
    m = receipt["metrics"]
    if gs14 is None:
        from pathlib import Path
        root = Path(__file__).resolve().parents[3] / "docs"
        gs14 = json.loads((root / "gs14_completeness_2024.json").read_text())
        gs05_runs = [json.loads((root / "gs05_publish_silver_day_run.json").read_text())]
    return {"data_provenance": prov, "banner": banner, "scope": receipt.get("scope"),
            "source": src, "receipt_status": receipt["status"],
            "phase_runtimes": {"seconds": {"acquisition": m["acquisition_seconds"],
                                           "processing": m["processing_seconds"],
                                           "finalization": m["finalization_seconds"]},
                               "note": RUNTIME_NOTE},
            "eviction": EVICTION, "counts": counts, "feed": feed, "held": held,
            "days": day_panel(gs14, gs05_runs or [])}


def synthetic_fixture() -> tuple[dict, str]:
    """A small, internally consistent receipt + export in gs09-transitions-v1. Synthetic only."""
    def t(h, m=0):  # source-event UTC
        return f"2024-01-02T{h:02d}:{m:02d}:00+00:00"
    def rt(h, m=0):  # replay UTC: base_clock + (source - first_event), as the driver emits it
        return f"2026-12-14T{h:02d}:{m:02d}:00+00:00"
    aid = lambda s: hashlib.sha256(f"fixture-{s}".encode()).hexdigest()[:32]
    lines = []
    finals = [("367990001", 1, 3, "unknown"), ("367990002", 2, 5, "unknown"), ("367990003", 4, 6, "unknown")]
    for n, (mmsi, a, b, cov) in enumerate(finals):
        i = aid(f"gap{n}")
        lines.append({"record": "replay", "status": "unknown", "mmsi": mmsi, "alert_id": i,
                      "window_start": t(a), "window_end": t(b), "at": rt(b, 5)})
        lines.append({"record": "seam", "disposition": "final", "mmsi": mmsi, "alert_id": i,
                      "event_id": aid(f"event{n}"), "window_start": t(a), "window_end": t(b), "coverage_status": cov})
    for n, (mmsi, a) in enumerate([("367990004", 20), ("367990005", 21)]):
        i = aid(f"open{n}")
        lines.append({"record": "replay", "status": "provisional", "mmsi": mmsi, "alert_id": i,
                      "window_start": t(a), "window_end": None, "at": rt(a + 1)})
        lines.append({"record": "seam", "disposition": "censored", "mmsi": mmsi, "alert_id": i,
                      "event_id": None, "window_start": t(a), "window_end": None, "coverage_status": "unknown"})
    lines.append({"record": "replay", "status": "retracted", "mmsi": "367990006", "alert_id": aid("retract"),
                  "window_start": t(7), "window_end": t(7, 20), "at": rt(7, 21)})
    lines.append({"record": "seam", "disposition": "held", "mmsi": "367990007", "alert_id": None,
                  "event_id": None, "window_start": t(22), "window_end": t(23, 58), "coverage_status": None})
    source = {"day": "2024-01-02", "source_generation": "synthetic", "source_snapshot": "0" * 64,
              "window_start": "2024-01-02T00:00:00+00:00", "window_end": "2024-01-03T00:00:00+00:00"}
    rows = {"total": 40, "clean": 40}
    clock = {"base_clock": rt(0), "first_event": t(0), "last_event": t(23, 59)}
    envelope = {"record": "envelope", "schema": EXPORT_SCHEMA, **source, "config_hash": "f" * 16, "rows": rows,
                "replay_clock": clock}
    lines = [envelope] + lines
    text = "".join(json.dumps(x, sort_keys=True) + "\n" for x in lines)
    receipt = {
        "kind": "gs09_file_replay_seam_run", "status": "passed",
        "scope": "SYNTHETIC FIXTURE for the U3 console; not a GS-09 run",
        "checks": {"batch_parity_matches_independent_recompute": True, "finalization_balance": True,
                   "identifier_free": True, "no_final_or_censored_from_replay": True},
        "finalization": {"by_coverage": {"coverage_drop": 0, "supported": 0, "unknown": 3}, "censored": 2,
                         "closed_gaps": 4, "finalized": 3, "held": 1, "refused": 0},
        "finalization_error": None,
        "metrics": {"acquisition_seconds": 0.5, "processing_seconds": 0.5, "finalization_seconds": 3.0},
        "replay": {"batch_parity_matches_independent_recompute": True,
                   "by_status": {"unknown": 3, "provisional": 2, "retracted": 1}, "transitions_total": 6},
        "source": source, "rows": rows, "config_hash": "f" * 16, "replay_clock": clock,
        "transitions_export": {"schema": EXPORT_SCHEMA, "sha256": hashlib.sha256(text.encode()).hexdigest(),
                               "count": len(lines), "by_record": {"envelope": 1, "replay": 6, "seam": 6}},
    }
    return receipt, text
