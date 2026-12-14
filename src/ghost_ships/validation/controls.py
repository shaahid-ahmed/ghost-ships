"""Report aggregate GS-06 injected control outcomes for development review."""
import argparse
import json


def summarize_controls(record):
    result = {key: record[key] for key in (
        "source_snapshot", "config_hash", "eval_date", "detector_version", "oracle_run", "status"
    )}
    controls = record["controls"]
    result["contrast"] = controls["contrast"]
    result["scenarios"] = {}
    for name in ("focal_only", "local_outage", "far_endpoints", "missing_day", "no_baseline"):
        row = controls[name]
        cases, exact, passed = (row[key] for key in ("cases", "recovered_exact", "passed"))
        if any(type(n) is not int for n in (cases, exact, passed)) or not 0 <= passed <= exact <= cases:
            raise ValueError(f"Invalid control counts for {name}")
        result["scenarios"][name] = dict(row, failed=cases-passed)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=argparse.FileType("r"))
    with parser.parse_args().summary as stream:
        print(json.dumps(summarize_controls(json.load(stream)), sort_keys=True))
