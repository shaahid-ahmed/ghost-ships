"""GS-13: measured full-year capacity projection for the 2024 lake.

NOT an approval. This turns the merged `lake.shard_plan` planner (unit-tested on
synthetic bytes) into a projection anchored to REAL measured physical-HDFS bytes,
and reports whether the 366-day lake fits current cluster capacity. The decision
to approve a full-year run remains the PO's, and requires the items listed in
`approval_blockers` below.

Measured inputs (replication 1; `hdfs dfs -du -s` / `-df` / `-count -q` on
nyu-dataproc-m, 2026-12-13):
  - raw (source ais-YYYY-MM-DD.csv.zst)      198,321,651 B  (2024-01-02)
  - typed_bronze (Parquet)                   669,366,909 B  (2024-01-02)
  - silver heard_at + positions              1,175,409,239 B (586,036,263 + 589,372,976)
  - quarantine                               0 B (measured: 0 structural rows over 4 real days)
  - cluster HDFS free                        1,419,047,407,616 B (~1.29 TiB; total 3.9 TiB, 63% used)
  - sn4272 home: 500 GiB quota, ~4.7 GiB used
Measured per-day row counts (four seasonally-spread real days):
  2024-01-02 7,292,731 | 2024-04-15 8,498,228 | 2024-07-15 9,842,280 | 2024-10-15 8,290,061

Projection method (explicit, bounded): per-stage bytes scale linearly with row
count; per-row bytes are taken from the 2024-01-02 anchor and applied to a
per-day ROW MODEL. Only four days are measured, so the year is modelled, not
censused: 'peak' sizes every day at the largest measured day (worst case),
'mean' at the mean of the four. gold is not built (0, flagged); replay
checkpoints are local scratch, outside the HDFS quota per the shard_plan
contract (0 here). old_new_snapshots = one extra silver generation coexisting
during the atomic publish swap.
"""
from __future__ import annotations

import argparse
import json
from datetime import date, timedelta

from ghost_ships.lake.shard_plan import DayPeak, OwnerCapacity, plan_owner_shards

# ---- measured physical bytes (replication 1), 2024-01-02 anchor ----
ANCHOR_DATE = "2024-01-02"
ANCHOR_ROWS = 7_292_731
MEASURED = {
    "raw": 198_321_651,
    "typed_bronze": 669_366_909,
    "silver": 586_036_263 + 589_372_976,  # heard_at + positions = 1,175,409,239
    "quarantine": 0,
}
SEASONAL_ROWS = {
    "2024-01-02": 7_292_731,
    "2024-04-15": 8_498_228,
    "2024-07-15": 9_842_280,
    "2024-10-15": 8_290_061,
}
CLUSTER_FREE_BYTES = 1_419_047_407_616        # hdfs dfs -df /  (Available)
HOME_QUOTA_BYTES = 500 * 2**30
SN4272_USED_BYTES = 5_046_586_572             # ~4.7 GiB measured home usage
MEASURED_AT = "2026-12-13"
GIB = 2**30


def per_row_bytes() -> dict:
    """Per-row physical bytes per stage, from the measured anchor day."""
    return {k: MEASURED[k] / ANCHOR_ROWS for k in ("raw", "typed_bronze", "silver")}


def day_components(rows: int, *, replication: int = 1,
                   keep_typed_bronze: bool = True, keep_old_new: bool = True) -> dict:
    """The 8 shard_plan components (physical peak bytes) for a day of `rows` rows.

    `keep_typed_bronze`/`keep_old_new` are retention-policy levers: dropping
    typed-bronze retention or publishing-then-deleting the old generation (no
    coexistence) each lower the per-day peak. gold=0 (not built); checkpoints=0
    (local scratch, outside HDFS quota).
    """
    pr = per_row_bytes()
    raw = round(pr["raw"] * rows)
    typed = round(pr["typed_bronze"] * rows) if keep_typed_bronze else 0
    silver = round(pr["silver"] * rows)
    old_new = silver if keep_old_new else 0
    quarantine = 0
    gold = 0
    checkpoints = 0
    base = raw + typed + silver + old_new + quarantine + gold + checkpoints
    replication_overhead = (replication - 1) * base
    return {
        "raw": raw, "typed_bronze": typed, "silver": silver,
        "quarantine": quarantine, "gold": gold, "checkpoints": checkpoints,
        "old_new_snapshots": old_new, "replication_overhead": replication_overhead,
    }


def all_2024_dates() -> list:
    return [(date(2024, 1, 1) + timedelta(days=n)).isoformat() for n in range(366)]


def build_year(rows_model: str, **kw) -> list:
    """366 DayPeak at a row model ('peak'=max measured day, 'mean'=mean of measured)."""
    if rows_model == "peak":
        rows = max(SEASONAL_ROWS.values())
    elif rows_model == "mean":
        rows = round(sum(SEASONAL_ROWS.values()) / len(SEASONAL_ROWS))
    else:
        raise ValueError("rows_model must be 'peak' or 'mean'")
    return [DayPeak(d, day_components(rows, **kw)) for d in all_2024_dates()]


def year_total_bytes(days: list) -> int:
    return sum(sum(d.components.values()) for d in days)


def evaluate_scenario(name: str, rows_model: str, replication: int,
                      keep_typed_bronze: bool, keep_old_new: bool) -> dict:
    """Total footprint for a retention/replication scenario, whether it fits
    cluster-wide free space, and whether the owner-shard planner accepts it
    (with a 100 GiB shared reserve). Shared free is the real binding limit here."""
    days = build_year(rows_model, replication=replication,
                      keep_typed_bronze=keep_typed_bronze, keep_old_new=keep_old_new)
    total = year_total_bytes(days)
    result = {
        "scenario": name,
        "rows_model": rows_model,
        "replication": replication,
        "keep_typed_bronze": keep_typed_bronze,
        "keep_old_new_coexistence": keep_old_new,
        "year_total_bytes": total,
        "year_total_gib": round(total / GIB, 1),
        "cluster_free_bytes": CLUSTER_FREE_BYTES,
        "cluster_free_gib": round(CLUSTER_FREE_BYTES / GIB, 1),
        "fits_cluster_free_raw": total <= CLUSTER_FREE_BYTES,
    }
    try:
        plan = plan_owner_shards(days, owners(measured_only=False),
                                 shared_free_bytes=CLUSTER_FREE_BYTES,
                                 shared_headroom_bytes=100 * GIB)
        result["planner"] = {
            "accepted": True,
            "status": plan.status,
            "year_complete": plan.year_complete,
            "owner_totals_gib": {k: round(v / GIB, 1) for k, v in plan.owner_totals.items()},
            "days_assigned": len(plan.assignments),
        }
    except ValueError as exc:
        result["planner"] = {"accepted": False, "error": str(exc)}
    return result


def owners(measured_only: bool) -> list:
    """Five owners. Only sn4272 is MEASURED; the other four are placeholders at
    the same quota with used=0 so a demonstrative assignment can run. The receipt
    flags them; real approval needs each owner's measured home usage."""
    reserve = 25 * GIB
    out = [OwnerCapacity("sn4272_nyu_edu", HOME_QUOTA_BYTES,
                         HOME_QUOTA_BYTES - SN4272_USED_BYTES, reserve,
                         measured_at=MEASURED_AT, used_bytes=SN4272_USED_BYTES)]
    for name in ("ak_t1_nyu_edu", "vv2466_nyu_edu", "vrathod_t3_nyu_edu", "sesh_t5_nyu_edu"):
        out.append(OwnerCapacity(name, HOME_QUOTA_BYTES, HOME_QUOTA_BYTES, reserve,
                                 measured_at=MEASURED_AT, used_bytes=0))
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    args = ap.parse_args(argv)

    scenarios = [
        evaluate_scenario("all_stages_peak_R1", "peak", 1, True, True),
        evaluate_scenario("all_stages_mean_R1", "mean", 1, True, True),
        evaluate_scenario("no_old_new_coexist_peak_R1", "peak", 1, True, False),
        evaluate_scenario("no_typed_retention_peak_R1", "peak", 1, False, True),
        evaluate_scenario("all_stages_peak_R3", "peak", 3, True, True),
    ]

    # Demonstrative owner assignment is now folded into each scenario's "planner".
    receipt = {
        "kind": "gs13_measured_capacity_projection",
        "status": "capacity_fit_only_NOT_approval",
        "measured_physical_bytes_replication_1": MEASURED,
        "measured_anchor": {"date": ANCHOR_DATE, "rows": ANCHOR_ROWS},
        "measured_seasonal_rows": SEASONAL_ROWS,
        "per_row_bytes": {k: round(v, 3) for k, v in per_row_bytes().items()},
        "cluster_free_bytes": CLUSTER_FREE_BYTES,
        "binding_limit": ("cluster-wide HDFS free space (~1.29 TiB), NOT the per-home "
                          "quotas (5 x 500 GiB = 2.5 TiB aggregate): the cluster is 63% full"),
        "scenarios": scenarios,
        "assumptions_and_bounds": [
            "Only 2024-01-02 stage bytes are measured; per-stage bytes assumed linear in row count.",
            "Only 4 of 366 days' row counts are measured; the year is MODELLED (peak/mean), not censused.",
            "gold is not built (0); replay checkpoints are local scratch (0, gated separately).",
            "4 of 5 owners are placeholders at 500 GiB/used=0, not measured homes.",
            "Measured cluster replication is 1; R=3 shown only as sensitivity.",
        ],
        "approval_blockers": [
            "Per-day row counts for the full 366 days (or a defensible seasonal model), not 4 samples.",
            "The other four owners' MEASURED home quota/free/used bytes.",
            "A retention decision: at peak sizing with typed-bronze retention AND old/new "
            "coexistence the year EXCEEDS current cluster free; publishing-then-deleting the "
            "old generation or not retaining typed bronze brings it under free space.",
            "A replication decision (R=1 measured; R=3 for durability roughly triples footprint and does not fit).",
            "gold sizing once a gold stage exists.",
        ],
    }
    with open(args.out, "w") as f:
        json.dump(receipt, f, indent=1, sort_keys=True)
        f.write("\n")
    print(f"wrote {args.out}")
    for s in scenarios:
        pl = "planner OK" if s["planner"]["accepted"] else "planner REJECTS"
        print(f"  {s['scenario']}: {s['year_total_gib']} GiB vs {s['cluster_free_gib']} GiB free "
              f"-> {'FITS' if s['fits_cluster_free_raw'] else 'EXCEEDS'} ({pl})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
