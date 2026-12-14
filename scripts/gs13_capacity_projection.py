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
  - vsr6010 home: 500 GiB quota, ~0.43 GiB used (hdfs -count -q, 2026-12-14; Gate 1/Shard 4 on #15)
Measured per-day row counts (four seasonally-spread real days):
  2024-01-02 7,292,731 | 2024-04-15 8,498,228 | 2024-07-15 9,842,280 | 2024-10-15 8,290,061

Projection method (explicit, bounded): per-stage bytes scale linearly with row
count; per-row bytes are taken from the 2024-01-02 anchor and applied to a
per-day ROW MODEL. Only four days are measured, so the year is modelled, not
censused: 'peak' sizes every day at the largest measured day (worst case),
'mean' at the mean of the four. gold is not built (0, flagged); replay
checkpoints are local scratch, outside the HDFS quota per the shard_plan
contract (0 here). #55 publishes per day: one extra silver day briefly
coexists during a swap IF a cleanup policy is implemented. #55 does not
delete old generations, so a prior generation per day can accumulate.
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
CLUSTER_FREE_BYTES = 1_419_047_407_616        # hdfs dfs -df /  (Available, 2026-12-14)
# nyu-dataproc-m: 4.0 T  2.6 T  1.3 T  63%  (hdfs://nyu-dataproc-m)
HEADROOM_FRACTION = 0.30                       # 30% reserved; from capacity_worksheet.md formula
HOME_QUOTA_BYTES = 500 * 2**30
SN4272_USED_BYTES = 4_998_187_013             # ~4.65 GiB; hdfs -count -q /user/sn4272_nyu_edu, 2026-12-14
AK12486_USED_BYTES = round(13.9 * 2**30)      # approximate: 13.9 G author-reported (q1_coverage_gaps.md)
VSR6010_USED_BYTES = 462_450_198              # ~0.431 GiB; hdfs -count -q /user/vsr6010_nyu_edu, 2026-12-14
MEASURED_AT = "2026-12-14"
GIB = 2**30


def per_row_bytes() -> dict:
    """Per-row physical bytes per stage, from the measured anchor day."""
    return {k: MEASURED[k] / ANCHOR_ROWS for k in ("raw", "typed_bronze", "silver")}


def day_components(rows: int, *, replication: int = 1,
                   keep_typed_bronze: bool = True, coexistence: str = "per_day") -> dict:
    """The 8 shard_plan components (physical peak bytes) for a day of `rows` rows.

    `coexistence` models old/new generation retention:
      - "per_day": a fresh first publish, or a proposed cleanup policy that
        deletes each old generation after swapping. #55 does NOT implement that
        cleanup. Only one day's transient silver copy is carried at year level.
      - "year_wide": one old silver generation remains for every day. Current
        #55 code permits this because it does not remove old generations.
    `keep_typed_bronze` drops typed-bronze retention. gold=0 (not built);
    checkpoints=0 (local scratch, outside HDFS quota).
    """
    if coexistence not in ("per_day", "year_wide"):
        raise ValueError("coexistence must be per_day or year_wide")
    pr = per_row_bytes()
    raw = round(pr["raw"] * rows)
    typed = round(pr["typed_bronze"] * rows) if keep_typed_bronze else 0
    silver = round(pr["silver"] * rows)
    old_new = silver if coexistence == "year_wide" else 0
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
                      keep_typed_bronze: bool, coexistence: str) -> dict:
    """Total footprint for a retention/replication/publish-model scenario, whether
    it fits cluster-wide free space, and whether the owner-shard planner accepts it
    (with a 100 GiB shared reserve). Shared free is the real binding limit here.

    For the per-day publish model, a single day mid-swap briefly holds two silver
    copies; that one-day transient (not carried on every day) is reported and is
    added to shared headroom, keeping the original 100 GiB reserve separate.
    """
    days = build_year(rows_model, replication=replication,
                      keep_typed_bronze=keep_typed_bronze, coexistence=coexistence)
    total = year_total_bytes(days)
    peak_rows = max(SEASONAL_ROWS.values())
    transient = (round(per_row_bytes()["silver"] * peak_rows) * replication
                 if coexistence == "per_day" else 0)
    result = {
        "scenario": name,
        "publish_model": ("per_day (conditional: fresh lake or cleanup, not implemented in #55)" if coexistence == "per_day"
                          else "one previous generation retained per day (#55 does not clean up)"),
        "rows_model": rows_model,
        "replication": replication,
        "keep_typed_bronze": keep_typed_bronze,
        "coexistence": coexistence,
        "year_total_bytes": total,
        "year_total_gib": round(total / GIB, 1),
        "one_day_republish_transient_gib": round(transient / GIB, 2),
        "cluster_free_bytes": CLUSTER_FREE_BYTES,
        "cluster_free_gib": round(CLUSTER_FREE_BYTES / GIB, 1),
        "fits_cluster_free_raw": total + transient <= CLUSTER_FREE_BYTES,
        "fits_with_100gib_reserve": total + transient + 100 * GIB <= CLUSTER_FREE_BYTES,
        "fits_with_30pct_headroom": total / (1 - HEADROOM_FRACTION) + transient <= CLUSTER_FREE_BYTES,
    }
    try:
        plan = plan_owner_shards(days, owners(measured_only=False),
                                 shared_free_bytes=CLUSTER_FREE_BYTES,
                                 shared_headroom_bytes=100 * GIB + transient)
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
    """Five owners. sn4272 directly measured; ak12486 author-reported 13.9 G
    (approximated as GiB). Three others are used=0 placeholders. This
    demonstrative assignment is not an approval for anyone else's quota."""
    reserve = 25 * GIB
    out = [
        OwnerCapacity("sn4272_nyu_edu", HOME_QUOTA_BYTES,
                      HOME_QUOTA_BYTES - SN4272_USED_BYTES, reserve,
                      measured_at=MEASURED_AT, used_bytes=SN4272_USED_BYTES),
        # ak12486 (Lane T1): 13.9 G used of 500 G, author-reported 2026-12-11
        # (merged docs/q1_coverage_gaps.md). Real, not a placeholder.
        OwnerCapacity("ak12486_nyu_edu", HOME_QUOTA_BYTES,
                      HOME_QUOTA_BYTES - AK12486_USED_BYTES, reserve,
                      measured_at="2026-12-11", used_bytes=AK12486_USED_BYTES),
        # vsr6010 (Lane T3): directly measured, hdfs -count -q /user/vsr6010_nyu_edu, 2026-12-14.
        # Gate 1 quota + Shard 4 consent given on #15.
        OwnerCapacity("vsr6010_nyu_edu", HOME_QUOTA_BYTES,
                      HOME_QUOTA_BYTES - VSR6010_USED_BYTES, reserve,
                      measured_at=MEASURED_AT, used_bytes=VSR6010_USED_BYTES),
    ]
    for name in ("vv2466_nyu_edu", "sm13107_nyu_edu"):
        out.append(OwnerCapacity(name, HOME_QUOTA_BYTES, HOME_QUOTA_BYTES, reserve,
                                 measured_at=MEASURED_AT, used_bytes=0))
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    args = ap.parse_args(argv)

    scenarios = [
        # Conditional first-publish/cleanup case; #55 does NOT delete old generations.
        evaluate_scenario("full_retention_per_day_publish_R1", "peak", 1, True, "per_day"),
        evaluate_scenario("full_retention_mean_rows_per_day_R1", "mean", 1, True, "per_day"),
        evaluate_scenario("no_typed_bronze_per_day_R1", "peak", 1, False, "per_day"),
        # One retained previous generation per day, permitted by current #55 code.
        evaluate_scenario("full_retention_prior_generation_each_day_R1", "peak", 1, True, "year_wide"),
        # Durability sensitivity.
        evaluate_scenario("full_retention_per_day_publish_R3", "peak", 3, True, "per_day"),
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
        "binding_limit": ("cluster-wide HDFS free space (~1.29 TiB) at measurement time, NOT the "
                          "per-home quotas (5 x 500 GiB = 2.5 TiB aggregate): the cluster is 63% full. "
                          "This is a snapshot of a SHARED cluster (other courses use it); the fit "
                          "verdicts hold as of 2026-12-14 only and must be re-measured immediately "
                          "before any full-year run."),
        "scenarios": scenarios,
        "key_finding": ("PO-approved scenario (mean rows, R1, per-day cleanup): 809.9 GiB steady-state "
                        "+ 1-day transient; applying the 30% headroom formula yields 1,157.0 GiB < "
                        "1,321.6 GiB cluster-free — FITS. The peak scenario (939.9 GiB) requires "
                        "1,342.7 GiB with 30% headroom, which EXCEEDS the measured cluster-free "
                        "snapshot; it is a sensitivity case only. Per-day cleanup must be implemented "
                        "before GS-14 authorises multi-day ingestion."),
        "assumptions_and_bounds": [
            "Only 2024-01-02 stage bytes are measured; per-stage bytes assumed linear in row count.",
            "Only 4 of 366 days' row counts are measured; the year is MODELLED (peak/mean), not censused.",
            "gold is not built (0); replay checkpoints are local scratch (0, gated separately).",
            "sn4272 and vsr6010 directly measured (2026-12-14); ak12486 author-reported 13.9 G used (approximated as GiB, 2026-12-11); vv2466/sm13107 remain used=0 placeholders (homes private; each owner must run hdfs -count -q themselves before participating in the shard plan — GS-14 stop gate; vsr6010 gave Gate 1 quota + Shard 4 consent on #15, 2026-12-14).",
            "Measured cluster replication is 1; R=3 shown only as sensitivity.",
            "Cluster free: 4.0 T / 2.6 T used / 1.3 T available (63% used); re-measured 2026-12-14 from hdfs dfs -df /; re-measure at run time.",
        ],
        "po_decisions_2026_12_14": [
            "APPROVED SCENARIO: mean rows, R1, per-day cleanup. 809.9 GiB steady-state; applying 30% headroom formula: 809.9 / 0.7 = 1,157.0 GiB < 1,321.6 GiB cluster-free (FITS). Cluster reading 2026-12-14: hdfs dfs -df /: 4.0 T  2.6 T  1.3 T  63%.",
            "PEAK SENSITIVITY: peak rows (939.9 GiB) requires 939.9 / 0.7 = 1,342.7 GiB with 30% headroom, which EXCEEDS 1,321.6 GiB. Peak is a worst-case reference only, not an approved scenario.",
            "REPLICATION: R=1 for academic coursework; matches what was measured.",
            "RETENTION/CLEANUP: Implement per-publish generation cleanup before GS-14 authorises multi-day ingestion; hdfs_publication.py has no cleanup today.",
            "PER-OWNER CEILING: 350 GiB committed+staging+old snapshots per owner. The demonstrative planner assignment packs all verified capacity into two owners (sn4272 and ak12486) with 0-usage placeholders for the other three. Each participating owner must confirm their shard assignment is within 350 GiB before the PO issues a run-release; the planner output is demonstrative, not a final binding assignment.",
            "OWNER CONSENT: Each consenting participant must confirm their own quota/free/used and explicitly consent to their shard assignment before it is finalised. ak12486's 13.9 G is author-reported and accepted as an order-of-magnitude reference; ak12486 must run hdfs dfs -count -q themselves and confirm.",
            "GOLD SIZING: 0 B (not built); re-evaluate after GS-10/GS-15.",
            "SPILL/SCRATCH: Per-day conversion scratch bounded at ~669 MiB (measured, local); replay checkpoints are local scratch only.",
            "HDFS PRINCIPALS: Confirmed from /user listing: sn4272_nyu_edu, ak12486_nyu_edu, vv2466_nyu_edu, vsr6010_nyu_edu, sm13107_nyu_edu.",
        ],
        "gs14_stop_gates": [
            "Each participating owner runs hdfs dfs -count -q /user/<HDFS_PRINCIPAL> themselves, confirms their shard assignment is within 350 GiB, and explicitly consents before the PO finalises.",
            "Generation cleanup is implemented, tested and verified on actual HDFS (not a local double) before the first full-year run.",
            "Prove cross-user read/traverse access with a small non-sensitive fixture on actual HDFS and review ACLs before any reader tries to access another owner's shard.",
            "Cluster-wide free space is re-measured at job launch; it must exceed approved-scenario total + transient + 30% headroom.",
            "Gold sizing is estimated from at least one actual detector-day run (GS-10/GS-15).",
            "PO issues a written GS-14 run-release decision after all stop gates are confirmed.",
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
