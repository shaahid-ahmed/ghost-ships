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

Proposed export format (``gs09-transitions-v1``) for T4's PR, one JSON object per line:
``{"record": "replay", "status", "mmsi", "alert_id", "window_start", "window_end", "at"}`` and
``{"record": "seam", "disposition", "mmsi", "alert_id", "event_id", "window_start",
"window_end", "coverage_status"}``; the receipt gains ``transitions_export``:
``{"schema", "sha256", "count", "by_record"}``.
"""
from __future__ import annotations

from collections import Counter
from datetime import date, timedelta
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


def _ts(x, what, allow_none=False):
    if x is None and allow_none:
        return
    if not (isinstance(x, str) and _TS.fullmatch(x)):
        raise ValueError(f"{what} is not a UTC timestamp")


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
            _ts(x["window_start"], "window_start", True)
            _ts(x["window_end"], "window_end", True)
            _ts(x["at"], "at")
        elif x.get("record") == "seam":
            if set(x) != {"record", "disposition", "mmsi", "alert_id", "event_id", "window_start",
                          "window_end", "coverage_status"}:
                raise ValueError("seam record fields differ from gs09-transitions-v1")
            if x["disposition"] not in SEAM_DISPOSITIONS:
                raise ValueError(f"seam disposition {x['disposition']!r} is not displayable")
            if (x["alert_id"] is None) != (x["disposition"] == "held"):
                raise ValueError("held gaps have no alert_id; final/censored events need one")
            _ts(x["window_start"], "window_start")
            _ts(x["window_end"], "window_end", x["disposition"] == "censored")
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
        if item["seam"] is not None:
            raise ValueError("two seam outcomes for one alert_id")
        item["seam"] = out
    counts = {"replay_by_status": dict(Counter(t["status"] for t in replay)),
              "seam_by_disposition": {d: sum(s["disposition"] == d for s in seam) for d in SEAM_DISPOSITIONS}}
    feed = sorted(by_alert.values(), key=lambda a: ((a["replay"][0]["at"] if a["replay"] else a["seam"]["window_start"]),
                                                    a["alert_id"]))
    return feed, sorted(held, key=lambda h: (h["window_start"], h["mmsi"])), counts


def day_panel(gs14: dict, gs05_runs: list) -> dict:
    """GS-14 checker and GS-05 publications as separate, source-labelled facts per 2024 day."""
    published = []
    for run in gs05_runs:
        gen = run.get("generation", "")
        m = re.fullmatch(r"silver-(\d{4}-\d{2}-\d{2})", gen)
        if run.get("status") == "passed" and run.get("generation_present") is True and m:
            published.append({"day": m.group(1), "generation": gen, "source_snapshot": run["source_snapshot"]})
    gs05 = {"source": "GS-05 publication receipts (published silver generations)", "published": published}
    ok = (gs14.get("kind") == "gs14_completeness" and gs14.get("year") == 2024
          and isinstance(gs14.get("days_evaluated_once"), int) and isinstance(gs14.get("days_missing"), int)
          and gs14["days_evaluated_once"] + gs14["days_missing"] == gs14.get("days_expected")
          and len(gs14.get("missing_days", [])) == gs14["days_missing"]
          and all(str(d).startswith("2024-") for d in gs14.get("missing_days", [])))
    if not ok:
        return {"gs14": {"source": "docs/gs14_completeness_2024.json",
                         "fault": "GS-14 completeness file not recognised (kind, year or day counts); nothing shown"},
                "gs05": gs05, "days": []}
    missing = set(gs14["missing_days"])
    pub = {p["day"] for p in published}
    first = date(2024, 1, 1)
    days = [{"day": (first + timedelta(n)).isoformat(),
             "gs14": "no accepted run" if (first + timedelta(n)).isoformat() in missing else "evaluated",
             "gs05": "published" if (first + timedelta(n)).isoformat() in pub else "not published"}
            for n in range(gs14["days_expected"])]
    g = {"source": "docs/gs14_completeness_2024.json (GS-14 checker, T1)", "status": gs14["status"],
         "headline": f"{gs14['status'].upper()}: {gs14['days_evaluated_once']} of {gs14['days_expected']} days evaluated",
         "rule": gs14["rule"], "evaluated": gs14["days_evaluated_once"], "missing": gs14["days_missing"],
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
    if {k: finals.get(k, 0) for k in f["by_coverage"]} != f["by_coverage"]:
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
    def t(h, m=0):
        return f"2024-01-02T{h:02d}:{m:02d}:00+00:00"
    aid = lambda s: hashlib.sha256(f"fixture-{s}".encode()).hexdigest()[:32]
    lines = []
    finals = [("367990001", 1, 3, "unknown"), ("367990002", 2, 5, "unknown"), ("367990003", 4, 6, "unknown")]
    for n, (mmsi, a, b, cov) in enumerate(finals):
        i = aid(f"gap{n}")
        lines.append({"record": "replay", "status": "unknown", "mmsi": mmsi, "alert_id": i,
                      "window_start": t(a), "window_end": t(b), "at": t(b, 5)})
        lines.append({"record": "seam", "disposition": "final", "mmsi": mmsi, "alert_id": i,
                      "event_id": aid(f"event{n}"), "window_start": t(a), "window_end": t(b), "coverage_status": cov})
    for n, (mmsi, a) in enumerate([("367990004", 20), ("367990005", 21)]):
        i = aid(f"open{n}")
        lines.append({"record": "replay", "status": "provisional", "mmsi": mmsi, "alert_id": i,
                      "window_start": t(a), "window_end": None, "at": t(a + 1)})
        lines.append({"record": "seam", "disposition": "censored", "mmsi": mmsi, "alert_id": i,
                      "event_id": None, "window_start": t(a), "window_end": None, "coverage_status": "unknown"})
    lines.append({"record": "replay", "status": "retracted", "mmsi": "367990006", "alert_id": aid("retract"),
                  "window_start": t(7), "window_end": t(7, 20), "at": t(7, 21)})
    lines.append({"record": "seam", "disposition": "held", "mmsi": "367990007", "alert_id": None,
                  "event_id": None, "window_start": t(22), "window_end": t(23, 58), "coverage_status": None})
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
        "source": {"day": "2024-01-02", "source_generation": "synthetic", "source_snapshot": "0" * 64,
                   "window_start": "2024-01-02T00:00:00+00:00", "window_end": "2024-01-03T00:00:00+00:00"},
        "transitions_export": {"schema": EXPORT_SCHEMA, "sha256": hashlib.sha256(text.encode()).hexdigest(),
                               "count": len(lines), "by_record": {"replay": 6, "seam": 6}},
    }
    return receipt, text
