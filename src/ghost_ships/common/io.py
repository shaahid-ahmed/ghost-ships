"""Design contract for versioned events. Publishing is not implemented (GS-05).

Do not reinstate append mode: reruns need stable IDs, staging manifests and an
atomic publish step. These names describe a future schema, not validation code.
"""
from __future__ import annotations

EVENT_COLS = ["event_id", "alert_id", "schema_version", "detector", "detector_version",
              "config_hash", "source_snapshot", "run_id", "participants",
              "window_start", "window_end", "event_date", "geometry", "status",
              "coverage_status", "evidence_refs", "evidence", "triage_score",
              "limitations", "observed_at", "emitted_at"]


def lake_path(cfg: dict, layer: str) -> str:
    if layer not in {"raw", "bronze", "silver", "gold", "reference", "checkpoints"}:
        raise ValueError("unknown lake layer")
    root = cfg["data_root"]
    if not isinstance(root, str) or not root.strip():
        raise ValueError("data_root must be a nonempty local path or URI")
    return root.rstrip("/") + "/" + layer


def write_events(df, cfg: dict, detector: str):
    """Fail closed rather than duplicate events through blind append."""
    raise NotImplementedError(
        "GS-05: implement versioned snapshot publication and idempotent reruns; "
        "see PLAN.md section 4. No output was written."
    )
