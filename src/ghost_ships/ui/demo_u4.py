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


def _eq(name: str, what: str, left, right) -> None:
    if left != right:
        raise ValueError(f"{name}: {what} does not balance ({left} != {right})")


def _q1(d, n):
    st, acc = d["in_study"], d["event_accounting"]
    by = st["final_by_coverage"]
    _eq(n, "counted gaps vs final_by_coverage", st["counted_gaps"], sum(by.values()))
    for k in by:
        _eq(n, f"per_day {k} vs final_by_coverage", sum(day.get(k, 0) for day in st["per_day"].values()), by[k])
    _eq(n, "event_accounting buckets vs total", sum(acc["buckets"].values()), acc["total"])
    _eq(n, "event_accounting total vs events_total", acc["total"], d["events_total"])
    _eq(n, "censored_on_eval_days", st["censored_on_eval_days"], acc["buckets"]["censored_on_eval_days"])
    _eq(n, "counted bucket", st["counted_gaps"], acc["buckets"]["counted"])
    _eq(n, "unknown_fraction", round(by["unknown"] / st["counted_gaps"], 4), st["unknown_fraction"])


def _controls(d, n):
    for k, c in d["controls"].items():
        if "passed" in c and not 0 <= c["passed"] <= c["cases"]:
            raise ValueError(f"{n}: controls.{k}.passed out of range")


def _gs07(d, n):
    sm, sel, dp = d["summary"], d["selection"], d["day_parity"]
    _eq(n, "segments vs events.count", sm["segments"], d["events"]["count"])
    _eq(n, "segments vs segments_by_status", sum(sm["segments_by_status"].values()), sm["segments"])
    _eq(n, "segments vs segments_by_evidence", sum(sm["segments_by_evidence"].values()), sm["segments"])
    if not sel["selected"] <= sel["in_box"] <= sel["input_rows"]:
        raise ValueError(f"{n}: selection counts do not balance")
    if dp["equal"] is not True or (dp["missing"], dp["extra"], dp["duplicates"]) != (0, 0, 0):
        raise ValueError(f"{n}: day parity does not balance")
    _eq(n, "day parity contacts", dp["oracle_contacts"], sm["exact_contacts"])


def _frame07(d, n):
    _eq(n, "flagged + unflagged vs frame_units", d["flagged"] + d["unflagged"], d["frame_units"])
    _eq(n, "strata vs frame_units", sum(d["by_slice_and_stratum"].values()), d["frame_units"])
    if d["frame_units"] > d["counts"]["units"]:
        raise ValueError(f"{n}: frame units do not balance")


def _gs08(d, n):
    _eq(n, "rows vs selection.input_rows", d["counts"]["rows"], d["selection"]["input_rows"])


def _gs09(d, n):
    f, r = d["finalization"], d["replay"]
    _eq(n, "by_coverage vs finalized", sum(f["by_coverage"].values()), f["finalized"])
    _eq(n, "finalized + held vs closed_gaps", f["finalized"] + f["held"], f["closed_gaps"])
    _eq(n, "transitions vs by_status", sum(r["by_status"].values()), r["transitions_total"])
    _eq(n, "censored vs provisional transitions", f["censored"], r["by_status"]["provisional"])


def _gs14(d, n):
    _eq(n, "evaluated + missing vs expected", d["days_evaluated_once"] + d["days_missing"], d["days_expected"])
    _eq(n, "missing_days list", len(d["missing_days"]), d["days_missing"])


def _gfw(d, n):
    for k in ("gaps", "encounters"):
        ds = d["datasets"][k]
        if not 0 <= ds["fetched"] <= ds["total_reported"]:
            raise ValueError(f"{n}: datasets.{k}.fetched out of range")


# Cross-field accounting checked before any value from these receipts is shown.
INVARIANTS = {"q1_month_run.json": _q1, "q1_injected_controls.json": _controls,
              "gs07_silver_day_parity_yarn_run.json": _gs07, "gs07_review_frame_2024-01-02.json": _frame07,
              "gs08_silver_day_yarn_run.json": _gs08, "gs09_file_replay_seam_run.json": _gs09,
              "gs14_completeness_2024.json": _gs14, "gfw_probe_acceptance_summary.json": _gfw}


class _Receipts:
    def __init__(self, docs: Path):
        self.docs, self.cache = docs, {}

    def load(self, name: str):
        if name not in self.cache:
            raw = (self.docs / name).read_bytes()
            doc = json.loads(raw)
            check = INVARIANTS.get(name)
            if check is not None:
                try:
                    check(doc, name)
                except (KeyError, TypeError, ZeroDivisionError) as exc:
                    raise ValueError(f"{name}: accounting fields missing, so it does not balance ({exc!r})")
            self.cache[name] = (doc, hashlib.sha256(raw).hexdigest())
        return self.cache[name]


def _metric(rc: _Receipts, spec) -> dict:
    if spec[0] == "ratio":
        _, label, name, num, den = spec
        doc, sha = rc.load(name)
        vals = lambda ps: [_get(doc, p) for p in ps]
        n, d = vals(num), vals(den)
        if not all(type(x) in (int, float) for x in n + d) or sum(d) <= 0:
            raise ValueError(f"{name}: ratio inputs must be numbers with a positive denominator")
        if not 0 <= sum(n) <= sum(d):
            raise ValueError(f"{name}: share {num} / {den} out of range [0, 1]")
        return {"label": label, "value": round(sum(n) / sum(d), 4), "kind": "ratio",
                "receipt": f"docs/{name}", "receipt_sha256": sha, "numerator": num, "denominator": den}
    label, name, path, *fmt = spec
    doc, sha = rc.load(name)
    out = {"label": label, "value": _scalar(_get(doc, path), f"{name}:{path}"),
           "receipt": f"docs/{name}", "receipt_sha256": sha, "path": path}
    if type(out["value"]) in (int, float) and out["value"] < 0:
        raise ValueError(f"{name}:{path} out of range (negative)")
    if fmt:
        if fmt != ["fraction"] or type(out["value"]) not in (int, float) or not 0 <= out["value"] <= 1:
            raise ValueError(f"{name}:{path} is not a fraction in [0, 1]")
        out["kind"] = "fraction"
    return out


def build(root: Path, public: bool = False) -> dict:
    """Page data from committed receipts. ``public=True`` marks the public preview build (no private maps or links)."""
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
    out = {"schema": SCHEMA, "scope": "bounded: one development month and single days; not a full year",
           "views": views, "gfw": gfw}
    if public:
        out["public"] = True
    return out


SUMMARY_KIND = "gs17_u2_calibration_summary"
SUMMARY_FIELDS = ("kind", "mode", "protocol_id", "reviewers", "review_fingerprint", "evidence_bundle_sha256",
                  "merged_sha256", "status", "units", "unresolved", "agreement_rate", "labels_by_stratum_kind",
                  "weighted", "weighted_note")
LABELS = ("pattern_supported", "pattern_not_supported", "insufficient_evidence", "unresolved")
STRATUM_KINDS = ("flagged", "unflagged")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
HANDLE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9-]{0,38}$")


def _check_summary(doc: dict) -> None:
    """Strict schema for the public calibration summary: exact fields, types and internal consistency."""
    if not isinstance(doc, dict) or set(doc) != set(SUMMARY_FIELDS):
        extra = sorted(set(doc) - set(SUMMARY_FIELDS)) if isinstance(doc, dict) else []
        raise ValueError(f"calibration summary has unexpected or missing fields {extra}")
    if doc["kind"] != SUMMARY_KIND or doc["mode"] != "calibration":
        raise ValueError("not a calibration summary")
    for k in ("review_fingerprint", "evidence_bundle_sha256", "merged_sha256"):
        if not isinstance(doc[k], str) or not HEX64.match(doc[k]):
            raise ValueError(f"calibration summary {k} is not a sha256")
    if not isinstance(doc["protocol_id"], str) or not re.match(r"^[A-Za-z0-9._-]{1,80}$", doc["protocol_id"]):
        raise ValueError("calibration summary protocol_id is malformed")
    rv = doc["reviewers"]
    if not (isinstance(rv, list) and len(rv) == 2 and len(set(rv)) == 2
            and all(isinstance(r, str) and HANDLE.match(r) for r in rv)):
        raise ValueError("calibration summary needs two distinct reviewer handles")
    units, unresolved, rate = doc["units"], doc["unresolved"], doc["agreement_rate"]
    if type(units) is not int or units <= 0 or type(unresolved) is not int or not 0 <= unresolved <= units:
        raise ValueError("calibration summary unit counts out of range")
    if type(rate) not in (int, float) or not 0 <= rate <= 1:
        raise ValueError("calibration summary agreement_rate out of range")
    by = doc["labels_by_stratum_kind"]
    if not isinstance(by, dict) or not set(by) <= set(STRATUM_KINDS) or not by:
        raise ValueError("calibration summary stratum kinds are unexpected")
    total = 0
    for counts in by.values():
        if not isinstance(counts, dict) or not set(counts) <= set(LABELS):
            raise ValueError("calibration summary labels are unexpected")
        if not all(type(c) is int and c > 0 for c in counts.values()):
            raise ValueError("calibration summary label counts out of range")
        total += sum(counts.values())
    _eq("calibration summary", "label counts vs units", total, units)
    _eq("calibration summary", "unresolved vs unresolved labels",
        sum(c.get("unresolved", 0) for c in by.values()), unresolved)
    if doc["status"] != ("needs_adjudication" if unresolved else "resolved"):
        raise ValueError("calibration summary status does not balance with unresolved")
    if (doc["weighted"] is None) != bool(unresolved):
        raise ValueError("calibration summary weighted estimate does not balance with unresolved")
    if doc["weighted"] is not None and not (isinstance(doc["weighted"], dict) and all(
            isinstance(k, str) and (v is None or type(v) in (int, float)) for k, v in doc["weighted"].items())):
        raise ValueError("calibration summary weighted estimate is not a flat numeric record")
    if not isinstance(doc["weighted_note"], str) or len(doc["weighted_note"]) > 200:
        raise ValueError("calibration summary weighted_note is malformed")


def _calibration(docs: Path, name: str) -> dict:
    path = docs / name
    if not path.exists():
        return {"status": "pending", "text": "Two-reviewer calibration labels not merged yet."}
    raw = path.read_bytes()
    doc = json.loads(raw)
    text = json.dumps(doc)
    if NINE_DIGITS.search(text) or "gs07-artifact:" in text or "gs06:" in text:
        raise ValueError(f"{name} must be identifier-free (no refs, no MMSIs)")
    _check_summary(doc)
    return {"status": "merged", "receipt": f"docs/{name}", "receipt_sha256": hashlib.sha256(raw).hexdigest(),
            "summary": {k: doc[k] for k in SUMMARY_FIELDS}}


MERGE_SCHEMA = "gs17-u2-merge-v1"


def calibration_summary(merged: dict, *, protocol_id: str, reviewers: list, merged_sha256: str = "0" * 64) -> dict:
    """Identifier-free summary of a private U2 calibration merge: counts only, no unit refs or votes.

    The merge is checked against itself first (non-empty, agreement recomputed from each unit's
    ``agreed`` flag, unresolved list equal to the units without a label). ``merged_sha256`` names the
    private merged file, so the summary can be re-derived from preserved evidence.
    """
    if merged.get("schema") != MERGE_SCHEMA or merged.get("mode") != "calibration":
        raise ValueError("only a U2 calibration merge can be summarised here")
    units = merged["units"]
    if not units:
        raise ValueError("an empty merge cannot be summarised")
    if merged["agreement_rate"] != sum(bool(u["agreed"]) for u in units) / len(units):
        raise ValueError("merge agreement_rate does not match its units")
    if sorted(merged["unresolved"]) != sorted(u["unit"] for u in units if u["label"] is None):
        raise ValueError("merge unresolved list does not match its units")
    by_kind = {}
    for u in units:
        kind = u["stratum"].split(":", 1)[0]
        label = u["label"] if u["label"] is not None else "unresolved"
        by_kind.setdefault(kind, {}).setdefault(label, 0)
        by_kind[kind][label] += 1
    unresolved = len(merged["unresolved"])
    out = {"kind": SUMMARY_KIND, "mode": "calibration", "protocol_id": protocol_id,
           "reviewers": list(reviewers), "review_fingerprint": merged["review_fingerprint"],
           "evidence_bundle_sha256": merged["evidence_bundle_sha256"], "merged_sha256": merged_sha256,
           "status": merged["status"], "units": len(units), "unresolved": unresolved,
           "agreement_rate": merged["agreement_rate"],
           "labels_by_stratum_kind": {k: dict(sorted(v.items())) for k, v in sorted(by_kind.items())},
           "weighted": merged["weighted"],
           "weighted_note": ("not computed: GS-10 weights only fully resolved sets; "
                             f"{unresolved} unit(s) await adjudication") if unresolved else
                            "GS-10 weighted estimate over the calibration draw (not an evaluation result)"}
    _check_summary(out)
    return out


BANNED = ("smuggl", "illegal", "guilty", "crime", "criminal", "spoof", "dark fleet", "evad", "suspicious")


def page_problems(html: str) -> list:
    """Honesty checks for the static page (the data's limits text is checked in build tests)."""
    low = html.lower()
    out = [f"intent wording {w!r}" for w in BANNED if w in low]
    for need in ("Global Fishing Watch", "not a full year", "receipt", "unknown", "local-only"):
        if need.lower() not in low:
            out.append(f"page lacks {need!r}")
    if NINE_DIGITS.search(html):
        out.append("page holds a nine-digit number")
    return out
