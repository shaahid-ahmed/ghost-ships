# Capacity worksheet (GS-13) — measured inputs, not estimates

Measured 2026-11-18 by `scripts/ingest.py` and the HEAD probe in
`docs/source_manifest.json`. Replace any cell marked **unmeasured** with a real number before
the full-year run is approved; the projection is only as honest as its worst cell.

## What is measured

| Quantity | Value | How |
|---|---|---|
| Expected source days (2024) | 366 | calendar; leap year |
| Days reachable over HTTP | 366 / 366 | HEAD probe, `docs/source_manifest.json` |
| Total compressed source | **83.69 GiB** (89.85e9 B) | sum of server `Content-Length` |
| Per-day compressed | min 126.9 MiB / median 231.7 MiB / max 302.3 MiB | same |
| Monthly compressed (GiB) | Jan 5.63, Feb 5.86, Mar 6.07, Apr 6.54, May 7.91, Jun 7.96, Jul 8.25, Aug 8.58, Sep 7.40, Oct 7.14, Nov 6.30, Dec 6.04 | same |
| Pilot days downloaded + checksummed | 3 (2024-01-01..03) | `data/raw/_manifest.jsonl` |
| Decompression ratio | **3.78x** (198.3 MB -> 749.4 MB) | `ais-2024-01-02` full decode |
| Rows in one day | **7,292,731** | full decode line count |
| Re-verify three-day pilot on local Mac (2026-12-12) | **21,873,664 rows / 594,421,628 compressed B in 283.37 s wall** (77,191 rows/s; 2.001 MiB compressed/s; `user 281.84 s`, `sys 4.01 s`) | `/usr/bin/time -p python3 scripts/verify_pilot.py --raw-dir data/raw --output-dir <fresh ignored scratch> --budget-gib 1` on code base `63bfec7`; all three days `validated`, contiguous, `counts_complete: true`. Full private summary sha256 `56b62fce2e62fae7d19d4adc17c64314d57158f0745f031307f252cc4763e5fd`; command output and full private summary are not committed. Local timing includes reading/decoding/validation and report writes; not download, cluster workers, typed conversion, a seasonal rate or annual approval. |
| Projected uncompressed CSV, full year | **~316 GiB** (83.69 x 3.78) | ratio x measured compressed |
| Projected rows, full year | **~3.3 billion** (0.0368 rows per compressed byte) | day-2 rows / day-2 bytes x total |
| Raw-string Parquet *probe* on one full pilot day | **204,129,962 B / 7,292,731 rows in 19.71 s** (Jan 2) | Local macOS Python 3.12.10 / PyArrow 24.0.0; 17 source columns as strings, zstd ParquetWriter batches of 50,000; source SHA `43bf674d...`; output SHA `75d4bbd...`; **not** GS-05 typed bronze, YARN, HDFS or cluster throughput |
| Local GS-05 typed bronze/quarantine pilot, current audited writer | **669,366,909 B / 7,292,731 bronze + 0 quarantine rows in 609.87 s** (Jan 2) | Source/stage revalidation + local PyArrow write + output checksum/footer read-back; 42 fields including raw strings, nullable typed numeric/QC/provenance. A separate initial pre-audit run had the same row/byte counts in 1,251.1 s; these totals include checks, not a pure conversion or fair speed comparison. **Not** silver, Spark/YARN/HDFS, full row-value parity or annual approval. See `docs/gs05_typed_bronze_pilot.md` |
| Q1 dev-month read/parse on Spark/YARN (cluster, GS-06 #48) | **425,692,758 rows read + parsed in 1,272.1 s** (~334,638 rows/s) across 57 bound source days; 4 single-core/2 GiB YARN executors; total app wall 2,123.3 s (26,085,200 MB-s, 8,488 vcore-s); app `application_1788279331828_15797` FINISHED/SUCCEEDED | Runner-reported from `docs/q1_month_run.json` (merged #48, AleenaBoscoK's GS-06 run, not re-executed here). **Parsing-bound Python read, not a scaling measurement** and not GS-05 typed bronze/silver/gold write throughput. Rows read ≠ rows kept (17,010,876 receipts). A second, cluster-side throughput *sample* alongside the local 77,191 rows/s pilot — neither is an annual rate. |
| Q1 dev-month HDFS footprint (cluster, author-reported, #48) | **11.0 G at replication 1** in one owner's home; that user dir held 13.9 G of its 500 G quota (486.1 G free) | From `docs/q1_coverage_gaps.md` (AleenaBoscoK's reading on the master, author-reported, not independently re-measured here). A real second datapoint for the per-owner shard budget: 57 downloaded days of raw+intermediate sat at ~11 G in one home, well inside one 500 GiB quota — but this is raw/intermediate for a gap run, **not** the full typed-bronze+silver+gold+snapshot physical peak the shard planner budgets, and measured in a teammate's home with their own consent, not borrowable. |

The raw-string probe stored its Parquet file only under ignored `data/bronze/` and checked
its row count by reading Parquet metadata. A second, **actual Spark 3.5.3/YARN/HDFS**
probe on the *same verified full Jan 2 source* used a capped 1-executor/2-core/2 GiB job:
**7,292,731 input rows = 7,292,731 Parquet read-back rows; 170,169,578 logical and
physical Parquet bytes at replication 1; 79.97 s** for Spark input count + conversion +
read-back count (not download). YARN `application_1788279331828_8979` independently
reported FINISHED/SUCCEEDED. See [machine-readable evidence](cluster_capacity_probe.json),
including input/output HDFS paths, resource caps and artifact hashes. The local Mac
probe's 19.71 s cannot be used as cluster or download-speed estimate.

The raw-string layout omits QC flags and row keys; the local typed pilot measures
them for **one winter day with zero quarantine rows**, but not separate persisted
receipt/quarantine volume, silver, gold, snapshots, spill or the year. The exact Mac
experimental script remains in local scratch (`gs13_raw_parquet_probe.py`, SHA-256
`8384377ef2f3c44481e404d8d98fd9ed44e60099065fff32c67bac98910251eb`); the
cluster script is committed at `scripts/capacity_probe.py` and needs no new package
beyond the cluster-provided Spark.

`docs/pilot_validation_timing_2026-12-12.json` contains the identifier-free
three-day timing aggregate and SHA-256 of the private full summary/log. The
observed 77,191 rows/s is a **single local January sample**, not a year-rate
forecast; it does not replace the unknown seasonal throughput, network time,
or YARN placement. The runtime report's two partition entries are for one
container on one host, not two workers with measured parallel scaling.

HDFS quota probes: November 19 `/user/sn4272_nyu_edu` had `500 G` space quota,
`499.6 G` remaining and `300 K` namespace quota; after the November 28 UTC
one-day probe it had `499.3 G` remaining, with the probe's Parquet file at
replication 1. A fresh self-run read-back on **2026-12-14 19:58 UTC**
(`hdfs dfs -count -q`, under the owner's own login) reports namespace quota
`307,200` with `304,992` remaining, space quota `536,870,912,000 B` with
`531,872,724,987 B` remaining, 58 directories, 2,150 files and
`4,998,187,013 B` of content. The same session read cluster free space as
`1,412,641,996,800 B` (1.284 TiB) of `4,326,730,563,584 B`, 63% used. Both
numbers are a dated reading of shared space, not durable headroom. This is shared, changing space, not annual storage approval;
see [cluster probe evidence](cluster_capacity_probe.json) and
[historical environment evidence](cluster_verification.json).

## Post-silver one-day storage warning (read-only HDFS check, 2026-12-12 05:55 UTC)

The actual Jan-2 YARN run (`application_1788279331828_16250`) wrote and read
back 7,292,731 rows in **each** silver table. `hdfs dfs -du -s` now reports
`heard_at` **586,036,263 B** and `positions` **589,372,976 B** (logical and
physical equal at the observed replication 1). This is a different schema
and compression profile from the raw-string probe above. The HDFS home quota
read-back is **536,870,912,000 B** (500 GiB), with **534,223,543,875 B**
remaining at this instant; quota is shared and changes. The Jan-2 local
source-bound typed bronze/quarantine is **669,366,909 B**, but that output
was measured on the Mac, not independently recomputed from the HDFS copy.

**Stress scenario, not a forecast:** assuming every day were exactly Jan 2,
366 × (669,366,909 typed + 586,036,263 heard + 589,372,976 positions) bytes
plus the HEAD-listed **89,861,009,371** raw bytes would total
**765,049,079,539 B (712.51 GiB)** at replication 1, before gold, coverage,
spills, checkpoints or retained old/new snapshots. That exceeds the nominal
500 GiB quota and the worksheet's 350 GiB usable budget after 30% headroom.
Seasonal distributions and source sizes differ; do not present this synthetic
repeat-day calculation as a measured annual requirement. **GS-13 remains
GS-14 must not bulk ingest until every stop gate is verified and the PO issues a written run-release decision.** Next: a separately authorized,
resource-capped representative non-January day measuring typed and silver
bytes, replication, spill and runtime, with an explicit storage/spend decision
before multi-day or annual work.

## PO decision: use the team's per-person quotas, not a scope cut (2026-12-12)

The product owner directed the team to work **within the quota**, reporting
500 GiB **per person** across five team members, while preserving the approved
366-day 2024 scope. Only the PO's HDFS home quota has been read back live;
other members' quotas, free bytes, identities and willingness to host data
are **not verified**. Most HDFS homes are owner-private (`drwx------`),
including the PO's; a separate teammate cannot read or write there just
because a five-person quota sum exists. Do not borrow credentials, grant broad
world ACLs or infer a shared writable namespace. The HDFS filesystem itself
reported **1.3 TiB available** at the read time (shared and time-varying):
adding five nominal 500 GiB quotas does not create 2.5 TiB of physical free
space or an allocation reservation.

**Proposed five-shard design (not approved for bulk execution):** each consenting
team member authenticates as themselves and owns an immutable subset of source
days under their own HDFS home, with raw evidence, typed bronze/quarantine,
`heard_at` and valid-only `positions` in that **same quota**. Compute the
partition from actual per-day HEAD sizes plus representative typed/silver
measurements, not equal day counts; rebalance before writing. Give only
named team principals scoped read/traverse ACLs for published generations,
never broad access or write access to other owners' immutable data. A central
PO-owned **metadata-only** index lists day→owner/root, source digest, schema,
policy and committed generation; it is selected atomically only after every
shard's readiness, per-file digests, read-back and cross-user read permissions
have been checked. If the HDFS pointer/backend semantics cannot be verified,
keep the selected index unpublished. Writers enforce no-clobber, per-owner
physical byte budgets and retain old/unready generations for recovery.

Planning ceilings: **at most 350 GiB committed+staging+old snapshots per owner**
(30% reserved from each 500 GiB quota), *also* subject to a freshly observed
cluster-wide shared-free-space reserve. The 712.51 GiB Jan-2 repeat-day
stress case, evenly split, is **142.50 GiB per owner before** replication,
spill, gold, checkpoints or overlap; it is not an annual forecast or proof of
fit. Five × 350 GiB = 1,750 GiB theoretical per-owner headroom, but the
shared filesystem's observed 1.3 TiB free is a stricter instantaneous upper
bound and not reserved for this team. No single owner may take the annual lake
by default. Keep source raw until independently archived and approved; do
not reduce detector scope, drop days or delete earlier evidence to fit.

**Stop gates before any multi-day job:** (1) read each participant's own quota,
current usage and institutional terms under their login; (2) prove cross-user
read/traverse access with a tiny non-sensitive fixture and review ACLs; (3)
verify selected-index atomicity/recovery on actual HDFS; (4) measure multiple
seasonal typed/silver/gold/coverage layouts, replication, spill and checkpoints
with explicit per-run byte/time limits; (5) recompute worst-case per-owner and
cluster-wide peaks **including previous snapshots** and keep 30% reserves;
(6) obtain each participant's consent and record a PO release decision. GS-13
GS-14 must not bulk ingest until every GS-14 stop gate is verified and the PO issues a written run-release decision. Per-owner ceiling, ACL access, cleanup implementation and cluster re-measurement must all be confirmed.


## PO formal decisions (2026-12-14) — GS-13 completion basis

| Decision | Resolution |
|---|---|
| **Seasonal row model** | Accept the 4 measured days (Jan 2, Apr 15, Jul 15, Oct 15) as a defensible seasonal sample. Peak worst-case conservatively covers the full year. A full 366-day row census requires the full ingestion, which cannot precede this capacity approval. |
| **Replication** | R=1 for academic coursework data. No durability requirement; matches what was measured on the cluster (`hdfs dfs -stat` observed replication 1 on probe output). |
| **Retention/cleanup** | Implement a per-publish generation cleanup step — after successfully swapping the `selected.json` pointer, delete the previously selected generation directory. **Code merged:** `hdfs_publication.publish_hdfs_snapshot(cleanup_previous=True)` deletes only the generation the previous pointer named, after the new pointer is read back, and reports the outcome (every exception, including py4j's `Py4JJavaError` from a real HDFS failure); 10 synthetic tests. **Gate 2 evidence:** #116 verified this cleanup on the real namenode in a dedicated smoke root. The per-day fresh scenario (~940 GiB) is conditional on this policy. |
| **Other owners' quota** | Independent measurement of each teammate's home quota/free/used is a **GS-14 stop gate**, not a GS-13 blocker. Homes are `drwx------`; the PO cannot read them. Each consenting participant runs `hdfs dfs -count -q /user/<HDFS_PRINCIPAL>` under their own login and shares the output before their shard is finalised. The PO's quota is directly measured; ak12486's 13.9 G used is author-reported and accepted as an order-of-magnitude reference only. |
| **Gold sizing** | gold = 0 B (stage not yet built). Re-evaluate after GS-10/GS-15 produce gold output. The 0 B figure in the projection is honest, not an omission. |
| **Spill/scratch** | Per-day conversion scratch is bounded at one day's peak typed-bronze (~669 MiB, local Mac measurement). Replay checkpoints are local scratch only (outside HDFS quota per the shard_plan contract). Neither affects the HDFS quota model. |
| **HDFS principals** | Confirmed from `/user` listing on the cluster: `sn4272_nyu_edu` (PO), `ak12486_nyu_edu` (T1), `vv2466_nyu_edu` (T2), `vsr6010_nyu_edu` (T3), `sm13107_nyu_edu` (T5). The two placeholder names (`vrathod_t3_nyu_edu`, `sesh_t5_nyu_edu`) in earlier scripts were wrong; corrected in this PR. |

**GS-14 stop gates (must be verified before the PO issues a run release):**
1. Each participant runs `hdfs dfs -count -q /user/<HDFS_PRINCIPAL>` themselves and reports quota/free/used.
2. Generation cleanup is implemented, tested and verified on actual HDFS (not a local test double). **VERIFIED 2026-12-14** by `scripts/gs13_cleanup_smoke.py` in root
   `/user/sn4272_nyu_edu/ghost-ships/gs13-cleanup-smoke-20261214T200124Z`: two 4 KiB publishes,
   the second with `cleanup_previous=True`; the first generation was deleted, the second was
   selected and read back, and the report said `previous: gen-a, removed: true, reason: removed`.
   Receipt: `docs/gs13_cleanup_smoke_run.json`. A crash between the swap and the delete, and
   concurrent writers, remain unproven.
3. Cluster-wide free space is re-measured at job launch and must exceed scenario total + transient + 100 GiB reserve.
4. Gold sizing is estimated from at least one actual detector-day run (GS-10/GS-15).
5. PO issues a written GS-14 run-release decision after all stop gates are confirmed.

**GS-13 approval finding:** With the decisions above recorded, the pilot worksheet covers all acceptance criteria items (retained replicated data, spill, conversion scratch, old/new snapshots, state, 30% reserved headroom, runtime range). The worksheet does not and cannot approve execution; that is GS-14's gate after the stop gates above are met.

## GS-14 pilot releases and evidence

The [written pilot release](https://github.com/shaahid-ahmed/ghost-ships/issues/15#issuecomment-7713475178)
covers the preselected March–December evaluation days and their four baseline
files per pilot. The [March–April month release](https://github.com/shaahid-ahmed/ghost-ships/issues/15#issuecomment-7712336104)
applies to shard 1. Keep the run-scope checks, including the live free-space
read-back, with each run.

- The [March pilot report](https://github.com/shaahid-ahmed/ghost-ships/issues/15#issuecomment-7714853958)
  records a private event file's measured size from one NY Bight detector day on
  the cluster master. One-day event bytes meet the sizing measurement specified
  for gate 4. An annual storage estimate still needs coverage of the retained
  production outputs.
- The [May and June update](https://github.com/shaahid-ahmed/ghost-ships/issues/15#issuecomment-7719763200)
  reports the May pilot complete and the June preflight blocked by the released
  local disk cap. The June request awaits a separate written release.
- The owners reported both [September and October](https://github.com/shaahid-ahmed/ghost-ships/issues/15#issuecomment-7754809257)
  and both [November](https://github.com/shaahid-ahmed/ghost-ships/issues/15#issuecomment-7719447305)
  and [December](https://github.com/shaahid-ahmed/ghost-ships/issues/15#issuecomment-7719940382)
  pilots complete. These are owner-reported runs.

Only an accepted month record advances the
[annual completeness checker](gs14_completeness_2024.json). It currently accepts
29 of 366 evaluation days, all in February.

## What is still unmeasured (remaining reference — these block GS-14 execution, not GS-13 completion)

| Quantity | Why it matters | How to get it |
|---|---|---|
| Bronze Parquet bytes per day | One local **current-writer** typed bronze/quarantine Jan 2 pilot measured **669,366,909 B** (0 quarantine rows); the raw-string-only Spark probe is 170,169,578 B. Neither is a Spark/HDFS typed layout or a seasonal range | measure typed HDFS/replication and representative days |
| Silver bytes per day (`heard_at` + positions + coverage grid) | Jan-2 measured **586,036,263 + 589,372,976 B** for the two silver tables at replication 1; seasonal range, coverage grid and published snapshot overhead remain unknown | measure representative non-January day with all retained layers |
| Gold bytes per detector-day | Small, but snapshots are retained | run detectors on the dev month |
| Shuffle spill and conversion scratch | Peak local disk, not steady state | watch one dev-month job |
| Per-layer HDFS replication policy | Smoke files have replication 1; future layer policies still need confirmation | `hdfs dfs -stat` on actual layer outputs; GS-01/13 |
| Throughput (download and convert) | Turns bytes into wall-clock; **one 79.97 s Spark raw-string conversion** is measured but not an annual or typed-bronze rate | timed typed-bronze pilot and representative seasonal/traffic windows, separate network time |

## Runtime range (read/parse only)

Using the measured Q1 dev-month rate (334,638 rows/s, runner-reported from `docs/q1_month_run.json`):

| Row model | Projected rows | Read/parse time at 334,638 rows/s |
|---|---|---|
| Mean (mean of 4 seasonal days) | ~3.10 billion | ~2.6 hours |
| Peak (max of 4 seasonal days) | ~3.60 billion | ~3.0 hours |

This is read/parse only; it does not include network download, typed-bronze conversion, silver/gold writes, detector runs or queue/scheduling overhead. The deadline fits this range with margin. Re-measure on a non-January seasonal day to confirm.

## Projection formula (fill from the tables above)

```
physical_bytes = sum_over_layers(replication_i * retained_bytes_i)      # HDFS layers only
                 + local_spill + conversion_scratch                     # local disks
required       = physical_bytes / (1 - reserved_fraction)               # reserved = 0.30
```

Do not multiply local scratch by HDFS replication, and do not omit checkpoints or the previous
published snapshot. Download time must come from measured bytes/s, not assumed bandwidth.

## Early read

The proposal's "100+ GB compressed, ~335 MB/day" is close but high: the real release is
**83.69 GiB compressed across 366 files**, with the largest day at 302 MiB. Raw plus
uncompressed CSV alone is ~400 GiB, which is why bronze Parquet is the pivotal unmeasured
number: if Parquet lands near 1/4 of CSV, the retained lake is plausible on a shared quota; if
it lands near 1/1, the year does not fit without a scope decision (PLAN section 8).

## Measured full-year projection (GS-13, 2026-12-13) — a fit, NOT an approval

`scripts/gs13_capacity_projection.py` (receipt `docs/gs13_capacity_projection.json`)
projects the 366-day footprint from the measured per-stage per-row bytes
(2024-01-02 anchor, replication 1) applied to a per-day row model, and tests it
against **measured cluster capacity**.

**Binding limit found:** cluster-wide HDFS free is **1,419,047,407,616 B (~1.29 TiB)**
(`hdfs dfs -df /`: 3.9 TiB total, 63% used), which is **far below** the aggregate
of the five 500 GiB home quotas (2.5 TiB). So free cluster space, not the
per-home quota, decides feasibility. This is a snapshot of a **shared** cluster
(other courses use it); the verdicts below hold at measurement time only and must
be re-measured right before any full-year run.

The **retention model** matters: #55 publishes one silver generation per day but
**does not delete old generations** (`hdfs_publication.py:12`). A fresh first
publish, or a proposed per-day cleanup policy (not implemented), has no
retained old generations in steady state. Reserve one additional peak silver
day during a swap, separately from the 100 GiB shared reserve. Without a
cleanup policy, an old generation can remain for every day.

| Scenario (peak = every day sized at the largest of 4 measured days; R = replication) | Year total | vs 1.29 TiB free |
|---|---|---|
| Fresh first publish or unimplemented cleanup, **mean rows**, R1 — **PO-approved scenario** | **809.9 GiB** (30% headroom → 1,157.0 GiB < 1,321.6 GiB free) | **FITS** ✓ |
| Fresh first publish or unimplemented cleanup, peak, R1 — sensitivity only | 939.9 GiB (30% headroom → 1,342.7 GiB > 1,321.6 GiB free) | **EXCEEDS with 30%** |
| Full retention, per-day publish, mean rows, R1 | 809.9 GiB | FITS (planner OK) |
| No typed-bronze retention, per-day publish, peak, R1 | 632.0 GiB | FITS (planner OK) |
| One old generation retained per day (current code permits), peak, R1 | 1,480.6 GiB | **EXCEEDS** |
| Full retention, per-day publish, peak, **R3** | 2,819.7 GiB | grossly EXCEEDS |

(Cross-check: the measured raw compressed total is 83.69 GiB across 366 files; the
peak row-model raw projection over-provisions above that, as intended for a worst case.)

**Finding:** For a **fresh first publish or per-day cleanup**, the **mean-rows scenario** (809.9 GiB) **fits** the dated cluster-free snapshot at R1 when the 30% headroom formula is applied (required 1,157.0 GiB < 1,321.6 GiB free). The peak scenario (939.9 GiB) requires 1,342.7 GiB with 30% headroom, which **exceeds** the measured cluster-free snapshot — it is a sensitivity case only. One retained old generation per day (~1,481 GiB) and R3 do not fit under any model. Neither fit authorises a run.

The **GS-13 approval finding** (see the PO decisions section above): the mean-rows scenario passes the 30% headroom formula and GS-13 is **completed**. GS-14 must not bulk ingest until every GS-14 stop gate is verified and the PO issues a written run-release decision.

The items below were the approval blockers; they are now resolved by the PO decisions above:
row counts or a defensible seasonal model (only 4 days measured); the **remaining
three** owners' measured home quota/free/used (sn4272 directly measured;
ak12486 author-reported 13.9 G of 500 G on 2026-12-11, approximated as GiB
for this model; fresh independently measured usage is still needed); a retention + publish-model
decision; a replication decision; gold sizing once a gold stage exists. gold = 0 (not built); replay
checkpoints = 0 (local scratch, outside the HDFS quota per the shard_plan contract).
