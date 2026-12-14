"""Build a deliberately allowlisted public presentation site.

The landing page shows synthetic interface examples and identifier-free status receipts. The
``overview/`` page is the GS-17 U4 overview in public mode: real figures read from committed,
identifier-free receipts (``ghost_ships.ui.demo_u4``), with no private snapshot, map data, vessel
identifier or link to a private page.
"""

from __future__ import annotations

import argparse
from datetime import date, timedelta
import json
from pathlib import Path
import re
import shutil
import sys


SOURCE_FILES = ("index.html", "styles.css", "app.js")
OVERVIEW_PAGE = "dashboard/u4_demo.html"
ID_IN_STRING = re.compile(r"(?<![0-9A-Za-z])\d{9}(?![0-9A-Za-z])")


def _strings(value) -> list:
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        return [x for v in value.values() for x in _strings(v)]
    if isinstance(value, list):
        return [x for v in value for x in _strings(v)]
    return []


def _overview(root: Path) -> tuple[str, dict]:
    """The real-receipt overview page and its public data; refuses identifiers or private paths."""
    sys.path.insert(0, str(root / "src"))
    from ghost_ships.ui import demo_u4
    data = json.loads(json.dumps(demo_u4.build(root, public=True)))
    page = (root / OVERVIEW_PAGE).read_text(encoding="utf-8")
    strings = _strings(data)
    if any(ID_IN_STRING.search(v) or "hdfs://" in v for v in strings):
        raise ValueError("identifier or private storage path in public overview data")
    if re.search(r"(?<!\d)\d{9}(?!\d)|hdfs://", page):
        raise ValueError("identifier or private storage path in public overview page")
    return page, data


def _load(path: Path) -> dict:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"expected an object in {path.name}")
    return value


def _status(root: Path) -> dict:
    completeness = _load(root / "docs/gs14_completeness_2024.json")
    publish = _load(root / "docs/gs05_publish_silver_day_run.json")
    replay = _load(root / "docs/gs09_file_replay_seam_run.json")
    year = 2024
    expected = {date(year, 1, 1) + timedelta(days=i) for i in range(366)}
    if completeness.get("kind") != "gs14_completeness" or completeness.get("year") != year:
        raise ValueError("unexpected completeness receipt")
    if completeness.get("days_expected") != len(expected) or completeness.get("status") != "incomplete":
        raise ValueError("unreviewed year/status in completeness receipt")
    missing = completeness.get("missing_days")
    if not isinstance(missing, list) or not all(isinstance(day, str) for day in missing):
        raise ValueError("invalid missing-day list")
    try:
        missing_dates = [date.fromisoformat(day) for day in missing]
    except ValueError as exc:
        raise ValueError("invalid missing day") from exc
    if any(day.isoformat() != raw for day, raw in zip(missing_dates, missing)):
        raise ValueError("noncanonical missing day")
    if (not set(missing_dates) <= expected or len(set(missing_dates)) != len(missing_dates)
            or completeness.get("duplicated_days") or completeness.get("days_missing") != len(missing_dates)
            or completeness.get("days_evaluated_once") != len(expected) - len(missing_dates)):
        raise ValueError("evaluation count does not match complete 2024 calendar")
    if (publish.get("status") != "passed" or publish.get("generation_present") is not True
            or publish.get("positions_rows_ok") is not True or publish.get("selected_matches") is not True
            or publish.get("generation") != "silver-2024-01-02"
            or not isinstance(publish.get("positions_rows"), int)
            or publish["positions_rows"] <= 0):
        raise ValueError("silver publication receipt is not the pinned one-day run")
    finalization = replay.get("finalization", {})
    if (replay.get("kind") != "gs09_file_replay_seam_run" or replay.get("status") != "passed"
            or replay.get("finalization_error") is not None or not replay.get("checks")
            or not all(value is True for value in replay["checks"].values())
            or replay.get("source", {}).get("day") != "2024-01-02"
            or finalization.get("by_coverage", {}).get("supported") != 0
            or finalization.get("by_coverage", {}).get("coverage_drop") != 0
            or finalization.get("by_coverage", {}).get("unknown") != finalization.get("finalized")):
        raise ValueError("replay receipt is not the bounded unknown-coverage run")
    return {
        "year": year,
        "evaluation": {"accepted_days": completeness["days_evaluated_once"],
                       "expected_days": len(expected), "state": "incomplete"},
        "published_silver": {"day": "2024-01-02", "positions_rows": publish["positions_rows"]},
        "replay": {"scope": "bounded partial-day file replay", "coverage": "unknown"},
        "note": "Aggregate run receipts only. Not a full-year lake, full-year analysis, or live detection service.",
    }


def _examples(root: Path) -> dict:
    fixture = _load(root / "dashboard/fixtures/example_events.synthetic.json")
    if fixture.get("data_provenance") != "SYNTHETIC_FIXTURE" or not isinstance(fixture.get("events"), list):
        raise ValueError("not the labelled synthetic fixture")
    cases = []
    for index, event in enumerate(fixture["events"]):
        if event.get("synthetic") is not True or not isinstance(event.get("participants"), list):
            raise ValueError("an example is not marked synthetic")
        geometry = event.get("geometry")
        point = None
        if geometry is not None:
            coords = geometry.get("coordinates")
            if (geometry.get("type") != "Point" or not isinstance(coords, list) or len(coords) != 2
                    or not all(isinstance(v, (int, float)) for v in coords)):
                raise ValueError("invalid synthetic geometry")
            point = coords
        cases.append({
            "case": f"EXAMPLE {index + 1:02d}",
            "detector": event["detector"], "status": event["status"],
            "coverage": event["coverage_status"],
            "participants": [f"Example vessel {chr(65 + n)}" for n, _ in enumerate(event["participants"])],
            "start": event["window_start"], "end": event["window_end"],
            "point": point, "evidence": event["evidence"], "limitations": event["limitations"],
        })
    if len(cases) != 4:
        raise ValueError("unexpected synthetic fixture size")
    return {"provenance": "SYNTHETIC_FIXTURE", "warning": "Hand-written interface examples, not AIS observations, measurements, or findings.", "events": cases}


def build(root: Path, output: Path) -> None:
    """Validate source receipts first; only then copy a fixed public file allowlist."""
    root, output = root.resolve(), output.resolve()
    if output.exists():
        raise FileExistsError(f"refusing to replace existing site: {output}")
    status, examples = _status(root), _examples(root)
    for name in SOURCE_FILES:
        if not (root / "presentation-site" / name).is_file():
            raise ValueError(f"missing presentation asset: {name}")
    public_text = json.dumps({"status": status, "examples": examples}, ensure_ascii=False)
    public_text += "\n" + "\n".join((root / "presentation-site" / name).read_text(encoding="utf-8") for name in SOURCE_FILES)
    if re.search(r"(?<!\d)\d{9}(?!\d)|hdfs://|silver/heard_at/date=|-----BEGIN PRIVATE KEY-----|ghp_[A-Za-z0-9]+", public_text):
        raise ValueError("identifier or private storage path in public payload")
    overview_page, overview_data = _overview(root)
    output.mkdir(parents=True)
    (output / "data").mkdir()
    (output / "overview" / "data").mkdir(parents=True)
    (output / "overview" / "index.html").write_text(overview_page, encoding="utf-8")
    (output / "overview" / "data" / "u4_demo.json").write_text(json.dumps(overview_data, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    for name in SOURCE_FILES:
        shutil.copyfile(root / "presentation-site" / name, output / name)
    (output / "data/status.json").write_text(json.dumps(status, indent=2) + "\n", encoding="utf-8")
    (output / "data/examples.json").write_text(json.dumps(examples, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("presentation-dist"))
    args = parser.parse_args()
    build(Path(__file__).resolve().parents[1], args.output)
    print(f"Built allowlisted presentation in {args.output}")
