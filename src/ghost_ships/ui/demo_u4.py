"""GS-17 U4 bounded demo build: five per-question views from committed, identifier-free receipts.

Every number on the page comes from a named path in a committed receipt under ``docs/``. The
build records, per number, the receipt file, its sha256 and the JSON path; a ratio records its
numerator and denominator paths. Nothing is typed in by hand, so a receipt change shows up as a
changed page (or a refused build), never as a stale figure.

Scope is what the receipts hold: one development month (GS-06, 2024-02) and single days
(GS-07, GS-08, GS-09 on 2024-01-02). It is **not** a full-year demo: GS-14 records 29 of 366
days evaluated, and the page says so. GFW agreement is not measured; the panel states the
recorded limits of the GS-04 probe and credits Global Fishing Watch.
"""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

SCHEMA = "gs17-u4-demo-v1"
NINE_DIGITS = re.compile(r"(?<![0-9A-Za-z])\d{9}(?![0-9A-Za-z])")

# label, receipt (under docs/), JSON path. ("ratio", label, receipt, [num paths], [den paths]).
VIEWS = [
    {"id": "q1", "question": "Q1 Coverage-qualified gaps", "task": "GS-06 (T1)",
     "banner": "DEV MONTH (2024-02, 29 evaluation days, ny_bight)",
     "pages": [["u1_pilot_map.html", "U1 pilot map (2024-02-05, private local data)"]],
     "limits": "A gap is a silence in received AIS, not proof that a transponder was switched off. "
               "coverage_drop and unknown are abstentions, not negatives.",
     "metrics": [
         ("Evaluation days on YARN", "q1_month_run.json", "eval_days"),
         ("YARN application", "q1_month_run.json", "application_id"),
         ("Positions read", "q1_month_run.json", "rows_read"),
         ("Gap events (all buckets)", "q1_month_run.json", "events_total"),
         ("Counted gaps (final, both endpoints in core)", "q1_month_run.json", "in_study.counted_gaps"),
         ("… supported by nearby peers", "q1_month_run.json", "in_study.final_by_coverage.supported"),
         ("… coverage_drop (reception)", "q1_month_run.json", "in_study.final_by_coverage.coverage_drop"),
         ("… unknown (abstained)", "q1_month_run.json", "in_study.final_by_coverage.unknown"),
         ("Censored on evaluation days (outcome unknown)", "q1_month_run.json", "in_study.censored_on_eval_days"),
         ("Spark vs Python oracle: identical events", "q1_spark_parity.json", "identical"),
         ("Oracle events compared", "q1_spark_parity.json", "oracle_events"),
         ("Coverage grid (Hadoop Streaming) vs oracle: identical", "coverage_grid_yarn_runs.json",
          "accepted_run.parity_vs_oracle.identical"),
         ("Injected focal-only controls passed", "q1_injected_controls.json", "controls.focal_only.passed"),
         ("… of cases", "q1_injected_controls.json", "controls.focal_only.cases"),
         ("Injected local-outage controls passed", "q1_injected_controls.json", "controls.local_outage.passed"),
         ("… of cases", "q1_injected_controls.json", "controls.local_outage.cases"),
     ],
     "uncertainty": [
         ("Unknown share of counted gaps (receipt)", "q1_month_run.json", "in_study.unknown_fraction", "fraction"),
         ("ratio", "Abstained or censored share of counted + censored", "q1_month_run.json",
          ["in_study.final_by_coverage.unknown", "in_study.final_by_coverage.coverage_drop",
           "in_study.censored_on_eval_days"],
          ["in_study.counted_gaps", "in_study.censored_on_eval_days"]),
     ],
     "series": {"label": "Counted gaps per day by coverage class", "receipt": "q1_month_run.json",
                "path": "in_study.per_day", "keys": ["supported", "coverage_drop", "unknown"]}},
    {"id": "q2", "question": "Q2 Close-pair meetings", "task": "GS-07 (T2)",
     "banner": "PILOT SAMPLE (1 day 2024-01-02, ny_bight)",
     "pages": [["u2_close_pairs.html", "Close-pair map (private local data)"],
               ["u2_review.html", "U2 two-reviewer labelling workspace"]],
     "limits": "Two vessels observed close together for a while is proximity only, not proof of a "
               "transfer or any meeting purpose. Port context is unknown.",
     "metrics": [
         ("YARN application", "gs07_silver_day_parity_yarn_run.json", "application_id"),
         ("Positions in the source day", "gs07_silver_day_parity_yarn_run.json", "selection.input_rows"),
         ("Fixes selected (box, speed-eligible)", "gs07_silver_day_parity_yarn_run.json", "selection.selected"),
         ("Bucketed pair comparisons", "gs07_silver_day_parity_yarn_run.json", "summary.comparisons"),
         ("Exact contacts", "gs07_silver_day_parity_yarn_run.json", "summary.exact_contacts"),
         ("Whole-day parity with brute-force oracle", "gs07_silver_day_parity_yarn_run.json", "day_parity.equal"),
         ("Close-pair segments", "gs07_silver_day_parity_yarn_run.json", "summary.segments"),
         ("… candidate (≥ min span)", "gs07_silver_day_parity_yarn_run.json", "summary.segments_by_status.candidate"),
         ("… open (censored at day edge)", "gs07_silver_day_parity_yarn_run.json", "summary.segments_by_status.open"),
         ("Review units built", "gs07_review_frame_2024-01-02.json", "counts.units"),
         ("… flagged units", "gs07_review_frame_2024-01-02.json", "flagged"),
         ("… unflagged N1 (miss audit)", "gs07_review_frame_2024-01-02.json", "unflagged"),
         ("Spark run time (s)", "gs07_silver_day_parity_yarn_run.json", "seconds.total"),
     ],
     "uncertainty": [
         ("Segments with unknown evidence", "gs07_silver_day_parity_yarn_run.json",
          "summary.segments_by_evidence.unknown"),
         ("Units excluded as abstention-only", "gs07_review_frame_2024-01-02.json", "excluded.abstention_only"),
         ("Units excluded as containing an abstention", "gs07_review_frame_2024-01-02.json",
          "excluded.contains_abstention"),
     ]},
    {"id": "q3", "question": "Q3 Identity and position evidence", "task": "GS-08 (T3)",
     "banner": "PILOT SAMPLE (1 day 2024-01-02, all rows of the NOAA file)",
     "pages": [],
     "limits": "Candidates are position/identity inconsistencies for human review, not proof of "
               "spoofing, of a second transmitter or of a cloned hull. No GFW counterpart exists.",
     "metrics": [
         ("YARN application", "gs08_silver_day_yarn_run.json", "application_id"),
         ("Rows checked", "gs08_silver_day_yarn_run.json", "counts.rows"),
         ("Distinct MMSIs", "gs08_silver_day_yarn_run.json", "counts.mmsis"),
         ("Evidence events", "gs08_silver_day_yarn_run.json", "events.count"),
         ("Duplicate-record groups", "gs08_silver_day_yarn_run.json", "counts.duplicate_groups"),
         ("Same-time conflict groups", "gs08_silver_day_yarn_run.json", "counts.conflict_groups"),
         ("Persistent multi-track candidates", "gs08_silver_day_yarn_run.json", "counts.persistent_candidates"),
         ("Isolated implied-speed jumps (likely bad fixes)", "gs08_silver_day_yarn_run.json", "counts.isolated_jumps"),
         ("Spark run time (s)", "gs08_silver_day_yarn_run.json", "seconds.total"),
     ],
     "uncertainty": [
         ("Edges sensitive to the clock tolerance", "gs08_silver_day_yarn_run.json", "counts.edges_clock_sensitive"),
         ("Clock tolerance (s)", "gs08_silver_day_yarn_run.json", "params.clock_tolerance_s"),
     ]},
    {"id": "q4", "question": "Q4 Replay (provisional → final)", "task": "GS-09 (T4)",
     "banner": "PILOT SAMPLE (bounded partial-day file replay of 2024-01-02, coverage unknown)",
     "pages": [],
     "limits": "A file replay of one bounded subset, not a live feed or a deployed stream. Delay "
               "metrics are per run, not per alert. The file replay emits no eviction transition.",
     "metrics": [
         ("Replay status", "gs09_file_replay_seam_run.json", "status"),
         ("Rows replayed", "gs09_file_replay_seam_run.json", "rows.total"),
         ("Transitions emitted", "gs09_file_replay_seam_run.json", "replay.transitions_total"),
         ("Closed gaps reaching the GS-06 seam", "gs09_file_replay_seam_run.json", "finalization.closed_gaps"),
         ("… finalized", "gs09_file_replay_seam_run.json", "finalization.finalized"),
         ("… censored (visible, not dropped)", "gs09_file_replay_seam_run.json", "finalization.censored"),
         ("… held", "gs09_file_replay_seam_run.json", "finalization.held"),
         ("Batch parity with independent recompute", "gs09_file_replay_seam_run.json",
          "checks.batch_parity_matches_independent_recompute"),
         ("Acquisition delay (s, per run)", "gs09_file_replay_seam_run.json", "metrics.acquisition_seconds"),
         ("Processing delay (s, per run)", "gs09_file_replay_seam_run.json", "metrics.processing_seconds"),
         ("Finalization delay (s, per run)", "gs09_file_replay_seam_run.json", "metrics.finalization_seconds"),
     ],
     "uncertainty": [
         ("ratio", "Finalized events with coverage unknown", "gs09_file_replay_seam_run.json",
          ["finalization.by_coverage.unknown"], ["finalization.finalized"]),
     ]},
    {"id": "q5", "question": "Q5 Trust and scale", "task": "GS-10 / GS-11 (T5), GS-13 / GS-14",
     "banner": "BOUNDED (no full-year run; GS-14 status incomplete)",
     "pages": [["u2_review.html", "U2 calibration labelling (CALIBRATION, never holdout)"]],
     "limits": "Calibration labels check the rubric and the reviewers, not the detectors: no holdout "
               "estimate exists yet. Capacity numbers are a fit, not an approval to run the year.",
     "metrics": [
         ("Days of 2024 evaluated once", "gs14_completeness_2024.json", "days_evaluated_once"),
         ("… of days expected", "gs14_completeness_2024.json", "days_expected"),
         ("Full-year status", "gs14_completeness_2024.json", "status"),
         ("Capacity projection status", "gs13_capacity_projection.json", "status"),
         ("Local 3-day validation: rows", "pilot_validation_timing_2026-12-12.json", "total_rows"),
         ("… wall time (s)", "pilot_validation_timing_2026-12-12.json", "timing_seconds.wall"),
         ("Q1 month on YARN: read/parse/select (s)", "q1_month_run.json", "seconds.read_parse_select"),
         ("Q1 month on YARN: detect and write (s)", "q1_month_run.json", "seconds.detect_and_write"),
     ],
     "uncertainty": [
         ("ratio", "Share of 2024 evaluated", "gs14_completeness_2024.json",
          ["days_evaluated_once"], ["days_expected"]),
     ],
     "calibration": "u2_calibration_gs07_summary.json"},
]

GFW = {"receipt": "gfw_probe_acceptance_summary.json",
       "metrics": [("Probe status", "status"), ("Probe mode", "mode"),
                   ("Probe window start", "window.start"),
                   ("GFW gap events the API reported for the probe query", "datasets.gaps.total_reported"),
                   ("… fetched by the bounded probe", "datasets.gaps.fetched"),
                   ("… paging complete", "datasets.gaps.pagination_complete"),
                   ("GFW encounter events reported", "datasets.encounters.total_reported"),
                   ("… fetched", "datasets.encounters.fetched")],
       "blocker": "GFW agreement is not measured. GS-04 was a bounded access probe (a few events "
                  "per dataset, paging not complete); the matcher and the comparison belong to "
                  "GS-10, which is planned. Comparability is partial for Q1 and Q2 and absent for "
                  "Q3 (docs/gfw_probe.md). GFW events are the output of GFW's own algorithms, "
                  "not ground truth.",
       "credit": "Data: Global Fishing Watch (globalfishingwatch.org), public events API v5.0."}


def _get(doc, path: str):
    cur = doc
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            raise ValueError(f"receipt lacks {path!r}")
        cur = cur[part]
    return cur


def _scalar(value, where: str):
    if isinstance(value, bool) or value is None or isinstance(value, (int, float, str)):
        if isinstance(value, str) and NINE_DIGITS.search(value):
            raise ValueError(f"{where} holds a nine-digit identifier-like string")
        return value
    raise ValueError(f"{where} is not a scalar")


class _Receipts:
    def __init__(self, docs: Path):
        self.docs, self.cache = docs, {}

    def load(self, name: str):
        if name not in self.cache:
            raw = (self.docs / name).read_bytes()
            self.cache[name] = (json.loads(raw), hashlib.sha256(raw).hexdigest())
        return self.cache[name]


def _metric(rc: _Receipts, spec) -> dict:
    if spec[0] == "ratio":
        _, label, name, num, den = spec
        doc, sha = rc.load(name)
        vals = lambda ps: [_get(doc, p) for p in ps]
        n, d = vals(num), vals(den)
        if not all(type(x) in (int, float) for x in n + d) or sum(d) <= 0:
            raise ValueError(f"{name}: ratio inputs must be numbers with a positive denominator")
        return {"label": label, "value": round(sum(n) / sum(d), 4), "kind": "ratio",
                "receipt": f"docs/{name}", "receipt_sha256": sha, "numerator": num, "denominator": den}
    label, name, path, *fmt = spec
    doc, sha = rc.load(name)
    out = {"label": label, "value": _scalar(_get(doc, path), f"{name}:{path}"),
           "receipt": f"docs/{name}", "receipt_sha256": sha, "path": path}
    if fmt:
        if fmt != ["fraction"] or type(out["value"]) not in (int, float) or not 0 <= out["value"] <= 1:
            raise ValueError(f"{name}:{path} is not a fraction in [0, 1]")
        out["kind"] = "fraction"
    return out


def build(root: Path) -> dict:
    docs = Path(root) / "docs"
    rc = _Receipts(docs)
    views = []
    for v in VIEWS:
        out = {k: v[k] for k in ("id", "question", "task", "banner", "limits", "pages")}
        out["metrics"] = [_metric(rc, m) for m in v["metrics"]]
        out["uncertainty"] = [_metric(rc, m) for m in v["uncertainty"]]
        if "series" in v:
            s = v["series"]
            doc, sha = rc.load(s["receipt"])
            days = _get(doc, s["path"])
            out["series"] = {"label": s["label"], "receipt": f"docs/{s['receipt']}", "receipt_sha256": sha,
                             "path": s["path"], "keys": s["keys"],
                             "rows": [[day] + [int(days[day][k]) for k in s["keys"]] for day in sorted(days)]}
        if "calibration" in v:
            out["calibration"] = _calibration(docs, v["calibration"])
        views.append(out)
    doc, sha = rc.load(GFW["receipt"])
    gfw = {"receipt": f"docs/{GFW['receipt']}", "receipt_sha256": sha, "blocker": GFW["blocker"],
           "credit": GFW["credit"],
           "metrics": [{"label": label, "value": _scalar(_get(doc, p), p), "receipt": f"docs/{GFW['receipt']}",
                        "receipt_sha256": sha, "path": p} for label, p in GFW["metrics"]]}
    return {"schema": SCHEMA, "scope": "bounded: one development month and single days; not a full year",
            "views": views, "gfw": gfw}


def _calibration(docs: Path, name: str) -> dict:
    path = docs / name
    if not path.exists():
        return {"status": "pending", "text": "Two-reviewer calibration labels not merged yet."}
    raw = path.read_bytes()
    doc = json.loads(raw)
    if doc.get("kind") != "gs17_u2_calibration_summary":
        raise ValueError(f"{name} is not a U2 calibration summary")
    text = json.dumps(doc)
    if NINE_DIGITS.search(text) or "gs07-artifact:" in text or "gs06:" in text:
        raise ValueError(f"{name} must be identifier-free (no refs, no MMSIs)")
    return {"status": "merged", "receipt": f"docs/{name}", "receipt_sha256": hashlib.sha256(raw).hexdigest(),
            "summary": doc}


MERGE_SCHEMA = "gs17-u2-merge-v1"


def calibration_summary(merged: dict, *, protocol_id: str, reviewers: list) -> dict:
    """Identifier-free summary of a private U2 calibration merge: counts only, no unit refs or votes."""
    if merged.get("schema") != MERGE_SCHEMA or merged.get("mode") != "calibration":
        raise ValueError("only a U2 calibration merge can be summarised here")
    by_kind = {}
    for u in merged["units"]:
        kind = u["stratum"].split(":", 1)[0]
        label = u["label"] if u["label"] is not None else "unresolved"
        by_kind.setdefault(kind, {}).setdefault(label, 0)
        by_kind[kind][label] += 1
    unresolved = len(merged["unresolved"])
    return {"kind": "gs17_u2_calibration_summary", "mode": "calibration", "protocol_id": protocol_id,
            "reviewers": list(reviewers), "review_fingerprint": merged["review_fingerprint"],
            "evidence_bundle_sha256": merged["evidence_bundle_sha256"], "status": merged["status"],
            "units": len(merged["units"]), "unresolved": unresolved,
            "agreement_rate": merged["agreement_rate"],
            "labels_by_stratum_kind": {k: dict(sorted(v.items())) for k, v in sorted(by_kind.items())},
            "weighted": merged["weighted"],
            "weighted_note": ("not computed: GS-10 weights only fully resolved sets; "
                              f"{unresolved} unit(s) await adjudication") if unresolved else
                             "GS-10 weighted estimate over the calibration draw (not an evaluation result)"}


BANNED = ("smuggl", "illegal", "guilty", "crime", "criminal", "spoof", "dark fleet", "evad", "suspicious")


def page_problems(html: str) -> list:
    """Honesty checks for the static page (the data's limits text is checked in build tests)."""
    low = html.lower()
    out = [f"intent wording {w!r}" for w in BANNED if w in low]
    for need in ("Global Fishing Watch", "not a full year", "receipt", "unknown"):
        if need.lower() not in low:
            out.append(f"page lacks {need!r}")
    if NINE_DIGITS.search(html):
        out.append("page holds a nine-digit number")
    return out
