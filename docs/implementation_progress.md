# Implementation progress and handoff

## Main branch governance

GitHub protection for `main` is enabled and read-back verified: PR + one approval,
up-to-date passing `stdlib-tests`, stale-review dismissal, resolved conversations, and
administrator enforcement. Force pushes/deletion disabled. Snapshot:
main_branch_protection.json. PRs #28/#34 merged the bounded GS-05 adapters;
#40/#44/#47 added source-bound staging and typed row-value parity; #49/#51
landed the silver contracts, one-day YARN read-back and row-level quarantine.
GS-05 is **completed** (#55 published the selected HDFS generation with
crash/rerun recovery; #62 resolved the 2024-export sentinel/code authority
and real quarantine parity on a measured basis). Full-year execution and
GS-13 capacity approval remain separate, still-unmet delivery gates.

## README-per-PR policy

README now covers working commands, explicit implementation limits, the actual NYU runtime,
team handles/ownership, course weights and protected-branch workflow. Every PR must update
its content, including docs-only/config/test/dependency PRs. `scripts/check_readme_update.py`
is wired into the required `stdlib-tests` job. Eight real-Git-history tests cover positive
updates, missing changes, deletion, empty/whitespace-only content, uncommitted changes,
unrelated target-branch edits and unavailable refs. Human review still checks relevance.
Changes are on the current PR branch until approved and merged; no protection was weakened.

## Ownership

Active lane assignments were merged in PR #21. Shaahid owns T4 integration
(GS-05, GS-09 and GS-13); T1 owns GS-03 and GS-06. The GitHub issue assignee,
not the obsolete PO-hold sprint note, is the current assignment.

## GS-01 — completed

SSH via IAP/OS Login and two real Spark-on-YARN verifications passed. Initial smoke
(application_1788279331828_8374) and packaged runtime verification
(application_1788279331828_8390) both finished SUCCEEDED. Measured Spark 3.5.3 / Scala
2.12.18 / Hadoop 3.3.6 / Python 3.11.2 / Java 11.0.30, vendored Py4J/cloudpickle and
17 provided artifacts are pinned in configs/nyu-runtime.lock.json. The PyYAML 6.0.3
hash lock in requirements-core.lock installed cleanly on both driver and archived
worker environment. Packaging via scripts/build_package.py produces a deterministic
source-only ZIP; workers import every project module from that ZIP, validated by
mapPartitions probes on real executors. All HDFS layer and streaming checkpoint URIs
resolve under a single fully-qualified root, with traversal and authority checks.
Compose is archived as docs/archive/docker-compose.unverified.yml and is not a
supported runtime. Reports: docs/runtime_verification.json (full), docs/cluster_verification.json
(historical smoke), docs/runtime_setup.md and docs/nyu_environment.md. No AIS analysis claimed.

## GS-02 — completed

Hardened stdlib ingestion with integrated zstd decode, frozen snake_case header
(`mmsi,base_date_time,longitude,latitude,sog,cog,heading,vessel_name,imo,call_sign,vessel_type,status,length,width,draft,cargo,transceiver`)
and UTC provenance (InPort 73064 process step + July 2026 data dictionary). Byte budgets are
validated before network, HEAD failures and unknown sizes fail closed, and fetch HEAD/GET
ETag+length are bound and checked with If-Match whole-file GETs (no Range resume). Per-file
advisory locks serialize writers and manifest appends, orphan .part handling preserves evidence,
and atomic no-clobber publication protects existing files. Decoder window is capped at 128MiB
and records are bounded via streaming zstd with scratch-file stderr.

All three pilot days are contiguous, checksummed and exhaustively validated:
2024-01-01 7,293,408 rows, 196,492,824 bytes, sha256 04e80b2f2896...
2024-01-02 7,292,731 rows, 198,321,651 bytes, sha256 43bf674d...
2024-01-03 7,287,525 rows, 199,607,153 bytes, sha256 875bc315...
Total 21,873,664 rows, 594,421,628 bytes, contiguous and fully decoded (decoder rc 0).
Validation is bounded-memory and counts every row in disjoint field bins (valid/missing/
malformed/sentinel/invalid/format_unavailable), with receipt/position/QC dispositions
conserving totals. Every file was flagged only for missing/expected empty fields, never for
sentinel domains; outside-date and format-invalid counts are zero. Reports are aggregate
metadata in /tmp and docs/pilot_verification.json (summary) with provenance linkage. Corrupt,
truncated, same-size-corrupt, ETag-change, concurrent-lock and budget-overshoot fixtures all
pass (107 tests). No oversized download; retries restart whole files.

## GS-03 — completed (T1)

Reference-layer tooling is implemented: `scripts/fetch_reference.py` and
`ghost_ships.reference.layers` acquire or register the NGA World Port Index, USACE Principal
Ports, NOAA OCM Anchorages, Natural Earth 1:10m coastline and Marine Regions EEZ v12 into the
git-ignored `data/reference/`, measure CRS/footprint/version from the files, and write
metadata-only `docs/reference_layers.json`. Unknown coverage is an explicit `unknown` state,
including missing layers, positions outside a footprint and antimeridian-crossing footprints.
32 offline tests cover measurement, NAD83 vs WGS 84, unreadable formats, no-clobber
registration, atomic fetch, GeoPackage extents (including antimeridian wrap), Web Mercator
conversion, defective Esri polygon sets, incomplete or inconsistent service layers (partial set
without a truncation flag, missing/duplicate/unexpected IDs, count mismatch), metadata and item
errors, never-half-published re-fetches and honest not-acquired reporting.

Acquired 2026-11-23, measured from the files themselves:
- NOAA OCM Anchorages: GeoPackage, EPSG:4269 (NAD83), 679 indexed areas; footprint from the
  spatial index wraps the antimeridian (Guam 144.6 E to the US Virgin Islands 64.9 W, 13.4-60.7 N).
- Natural Earth 1:10m coastline: version 5.0.0-pre9 (from VERSION.txt), EPSG:4326.
- Marine Regions World EEZ v12: shapefile, EPSG:4326, CC BY 4.0 attribution recorded.

Acquired 2026-12-07: USACE Principal Ports (BTS NTAD, DOI 10.21949/1528014), the substitute the
PO approved on issue #4 while the World Port Index is unavailable. Fetched from the official BTS
FeatureServer as Esri JSON polygons in EPSG:3857 (service wkid 102100), together with the
service's layer description, object-ID list, count and the USDOT/BTS ArcGIS item (terms). Measured: 150 features, 448 rings, 550,394 vertices; native
extent in metres and a WGS 84 footprint of [-166.7748, 17.6235, -64.5127, 61.4840] (Alaska to
Puerto Rico) from the exact spherical Web Mercator inverse; version "CY 2023; service data last
edited 2026-07-14T16:21:10Z" from the layer metadata; SHA-256 of all five files; the item's
licence and acknowledgment text (no use restrictions; national scale, not for local-scale mapping;
acknowledge USACE/WCSC and BTS). All five files are staged and checked together before anything is
published: the features must be exactly the service's 150 unique OBJECTIDs (an unflagged partial
answer is rejected), and an HTML or ArcGIS error in any file, a truncated set, a non-polygon or
unsupported-CRS layer, open or short rings, bad coordinates, metadata without a data year or edit
date, or an item without terms all fail closed. PR #36 review fixes: completeness against the
service's ID list and count, metadata validated before publishing, item terms recorded.

NGA World Port Index remains `not_acquired`: msi.nga.mil returned HTTP 503 "under maintenance",
its direct `apology_objects/WPI.zip` link and the RIMES CKAN mirror of UpdatedPub150.csv returned
HTML error pages (rejected before copying), and later the host did not resolve. Principal Ports
lists only the 150 largest US ports, so a position outside its polygons has `unknown` port
context, never "far from port". GS-07 has not wired the layer in yet; its `>= 10 km from listed
port points` threshold was written for WPI points and needs a polygon-distance definition
before use.

## GS-05 — completed

A pure-Python row adapter preserves raw values, source-row identity and `heard_at`
receipts separately from positions; wrong-width and unusable-identity/time rows are marked
for quarantine, and unrecoverable CSV syntax still fails the day closed. The PO-approved
[GS-07 handoff](silver_positions_contract.md) fixes valid-only position fields and
T2-owned H3 derivation. A bounded in-memory `project_evidence` now exhausts its
input before returning, re-derives supplied rows from their raw fields, conserves
raw/bronze/quarantine/receipt/position counts,
retains bad-coordinate receipts, and computes exact raw-tuple multiplicity and
same-time positioned conflict flags without dropping any physical source key.
The proposed T1 [heard-at contract](silver_heard_at_contract.md) pins fields,
nullability and the conflict handoff for GS-06. The earlier actual-source
1,000-row prefix check predates this projection. Eight synthetic compressed
fixture tests cover input-set verification, including adversarial path, ETag
and during-validation manifest-append cases; the full local suite ran 362
tests (10 Spark skips). `verify_input_set` derives an input-set identifier from the latest GS-02 manifest
and revalidated full compressed archives; by itself it cannot bind arbitrary
projected rows to those bytes. The bounded in-memory projection is historical
context: persisted silver branches now exist in a one-day local writer and a
one-day YARN/HDFS run (see below), not as a selected HDFS snapshot.

Merged in PR #40, `lake.stage.stage_day` ties one day of raw evidence to
the compressed bytes actually fed to zstd. It verifies the GS-02 source set,
streams each physical adapted row into private JSONL, checks decoder/CSV EOF,
consumed-byte digest and source-day row count, then reserves a no-clobber
staging directory with an atomic readiness marker. An explicit byte budget
and free-space gate bound new JSONL output. Failed or interrupted private
stages remain for inspection; existing ready stages are read back against
their digest/count rather than overwritten.
The actual 2024-01-02 archive was refreshed through GS-02's existing-file
validation without downloading or modifying its compressed bytes, then staged:
**7,292,731 physical rows**, 7,292,731 bronze, 0 row quarantine; the JSONL is
**5,384,144,256 bytes**. A separate rerun revalidated the archive and read back
the JSONL digest and line count. This is a **large local staging artifact, not
typed Parquet or annual capacity evidence**. The source's latest manifest now
contains a successful full-day validation. Synthetic tests cover a changed
decoder input and edited existing stage. See [partial contract](gs05_evidence_contract.md).

The GS-03 prerequisite is complete (Principal Ports registered 2026-12-08);
the old row-contract work was independent of it. The one-day YARN/HDFS raw-string-only capacity probe
succeeded after NYU reauthentication; it does not implement GS-05 typed bronze.
The remaining GS-05 gate is **not** another local typed writer: #49 merged
the silver projection, durable local silver writer, event IDs/carry and local
snapshot publisher; #51 merged row-level quarantine (issue #22 closed). A
one-day YARN/HDFS silver write and read-back also succeeded. The merged
optional PyArrow writer converts the verified JSONL stage to
private typed bronze/quarantine Parquet with original strings, nullable parsed
numeric fields, UTC receipts, row provenance, a quarantine-reason manifest,
output byte budgets and no-clobber readiness. Synthetic tests include a real
outside-source-day quarantine and a bad-coordinate heard receipt. At the time of that writer
run this was not Spark/HDFS or a persisted silver handoff; see [typed pilot](gs05_typed_bronze_pilot.md).
The first 2024-01-02 local conversion (before post-audit code changes)
produced **7,292,731 bronze + 0 quarantine rows**, **669,366,909 Parquet
bytes** in **1,251.1 s**, including source/stage checks and footer/checksum
read-back. The **current audited writer** then completed a separate full-day
run in **609.87 s total**: the same row/byte counts, 7,292,731 receipts and
valid positions, ready marker, private permissions, and both output file hashes
verified again by read-back against its aggregate manifest. Neither timing is
a pure conversion benchmark or a cluster result. Before the new verifier,
these footer/hash checks alone did not establish decoded row-value parity.
This one winter day is not annual capacity evidence.
The read-only `verify_typed_day`, merged in #47, streams both
Parquet branches against each physical stage row, re-decodes the archive with a
consumed-byte hash, reconciles aggregate counts and rechecks source/stage files.
Synthetic tests reject resealed typed values, forged stages/aggregates, a
changed archive and a stage rewrite between passes. A complete 2024-01-02 run at `f934a76` compared all **7,292,731**
physical rows and decoded typed fields, recomputed 7,292,731 bronze/0 quarantine,
7,292,731 receipts and valid positions, and matched the stage/output digests in
**1,470.96 s** including source, stage, Parquet and archive read-backs. The
identifier-free aggregate is [gs05_parity_2024-01-02.json](gs05_parity_2024-01-02.json).
Zero real quarantine rows means that branch's value parity remains synthetic-
fixture-only. This local result is not silver, HDFS or annual capacity evidence.

Merged PR #49 adds the remaining local GS-05 contract code, with 34 Spark
and 573 total tests recorded at that PR's head (historical, not the current suite):
- `lake.silver_spark.project_silver_day` — a bounded, read-only **Spark**
  projection of one complete typed bronze day into `heard_at` (every usable
  receipt; invalid coordinates retained as null) and `positions` (valid-only),
  with global exact-raw-tuple `duplicate_multiplicity` and same-MMSI/time
  `same_time_conflict`; it rejects forged provenance, duplicate physical keys
  and any typed/raw mismatch before returning a branch.
- `lake.silver_day.write_silver_day` — persists both branches for one day as
  private Parquet after re-running the full source-bound typed parity audit:
  per-file checksums, a manifest, Spark read-back of exact counts/schema, a
  no-clobber destination, and a ready marker written only after an fsync of
  durable contents. A crash before the marker leaves an unready day for manual
  recovery (tested); reruns are no-clobber and reject tampered Parquet.
- `lake.event_identity` — pure deterministic scope-bound alert/final event IDs,
  provisional→final late-merge mapping without rewriting published IDs, and
  contiguous UTC day carry (incl. Dec 31→Jan 1; missing days marked unknown).
- `lake.publication` — a local POSIX atomic selected-snapshot publisher and
  recovery primitive (immutable generations, verified manifest, no-clobber,
  interrupted-rerun safe). **Not** HDFS atomicity.
- `lake.distributed_day` — a fail-closed one-day HDFS handoff planner (source
  digests, typed schema, counts, target URIs) that performs no cluster write.

The HDFS planner does not implement atomic selected-snapshot publication.
PR #51 merged row-level cleanly-framed blank and wrong-width quarantine
(closed #22), with legacy clean-day compatibility; non-UTF-8, syntax, header
and decoder errors still fail closed. The real Jan-2 day had zero quarantine,
so nonzero quarantine remains fixture-tested only.

GS-05 is now **completed** (PR #62). The two acceptance residuals that had
kept it open — the authoritative 2024-export sentinel/code mapping and real
row-level quarantine parity — are both resolved on a measured basis: a
four-day real-file scan (33,923,300 rows) showed the `csv2/csv2024` export
carries the 2025-present schema with blank-as-unavailable (zero legacy
`102.3`/`360.0`/`511` sentinels, zero out-of-domain values), and zero
structurally-malformed rows (so quarantine is a fixture-validated fail-safe
with no real rows to parity-test). Selected HDFS snapshot/recovery, atomic
publish and crash/rerun recovery were demonstrated on-cluster (#55).

Carried forward as explicit **out-of-acceptance** caveats (not GS-05 gates):
true simultaneous multi-host lock contention and stale-lock reclaim are
unproven, the manifest digest is not an immutability lease over later-streamed
bytes, and there is still **no full-year lake run or GS-13 capacity approval** —
full-year execution and capacity are GS-13/GS-14 delivery gates, not GS-05.

**Cluster-verified one-day silver (2026-12-12).** The Jan-2 typed bronze
(7,292,731 rows, source sha256 `43bf674d…`, snapshot `99d28685…`) was uploaded
to HDFS and `scripts/gs05_silver_day_yarn.py` ran `project_silver_day` on
**YARN** (`application_1788279331828_16250`, `master=yarn`, 4 executors, Spark
3.5.3). It wrote both silver branches to `hdfs:///user/sn4272_nyu_edu/ghost-ships/silver-runs/20261212T011353Z`
and read each back at exactly **7,292,731 `heard_at` / 7,292,731 `positions`**
with the frozen 15-column schema (1.1 GiB output; home quota 497.5 G free after).
`yarn application -status` independently reports FINISHED / SUCCEEDED
(`docs/gs05_silver_day_yarn_status.txt`); the receipt is
`docs/gs05_silver_day_yarn_run.json`. This proves the distributed projection and
HDFS read-back for one bounded day. It is **not** a published selected-snapshot
lake (the atomic pointer/recovery is local POSIX only), not a full-year run, and
not GS-13 capacity approval.

## GS-05 HDFS selected-generation protocol — draft branch only

A synthetic-only `lake.hdfs_publication` contract now exercises staging →
immutable generation selection, a selected pointer, read-back, and crash/rerun
cases. Link-aware path checks reject staged/generation/pointer symlinks and
ambiguous `?`/`#` URIs; changed or incomplete generations fail closed. This
contract **requires**, but does not supply or prove, a real HDFS backend with
atomic overwrite of the pointer, a cross-host lock, and an independent
source/table verifier. Its `atomic_overwrite=True` backend flag is an assertion,
not a cluster measurement. No HDFS pointer was published, no cross-user shard
index was selected, and no quota release follows. Keep GS-05 `in_progress`.

### GS-05 real HDFS backend + bounded on-cluster verification — this branch

`lake.hdfs_backend.HdfsBackend` now supplies a concrete, link-aware backend for
the above protocol (it does **not** reimplement the protocol's selection logic).
It reaches a real Hadoop `FileContext` through the PySpark JVM gateway: link-aware
`lstat` (`getFileLinkStatus`, non-following), exclusive create, same-filesystem
rename with and without `Options.Rename.OVERWRITE`, and a namenode-arbitrated
exclusive-create lock (`.publish.lock`). All raw JVM glue is isolated behind a
small `_Ops` surface so the adapter is testable in process. Targeted tests
(`tests/test_lake_hdfs_backend.py`, demonstrated RED→GREEN: 8 errors with the
module absent → 8 OK) run the **actual** `publish_hdfs_snapshot`/`read_hdfs_selected`
protocol through the adapter against an in-process FileContext emulation backed by
a temp dir with real OS symlinks.

A bounded on-cluster check (`scripts/gs05_hdfs_backend_cluster_check.py`, run with
a `local[1]` client driver on `nyu-dataproc-m`, Hadoop 3.3.6, tiny KB fixtures
under the caller's own HDFS home, all removed after; evidence in
`docs/gs05_hdfs_backend_cluster_run.json`) **PROVED on real HDFS**: (1) an atomic
selected-pointer swap via same-directory overwrite rename (old bytes fully
replaced, source pending file gone, no `.selected.pending` residue); (2)
crash/recovery — an exception before the pointer move left the prior selection
intact and non-corrupt with the half-published generation present-but-unselected,
and a rerun recovered to the new generation; (3) link-aware `lstat` classifying a
real directory/file; plus the all-or-nothing cross-directory generation rename and
single-process exclusive-create lock mutual exclusion.

**Honest boundaries (unproven obligations).** This HDFS has symlinks **disabled
server-side** (`createSymlink` → `UnsupportedOperationException: Symlinks not
supported`), so end-to-end symlink *rejection* is proven only by the local
emulation (real OS symlinks), not by a real HDFS symlink; the namespace is
inherently link-free. True simultaneous **multi-host lock contention was NOT
executed** — only single-process acquire/block/release — and a crashed holder's
stale lock is not auto-reclaimed (no lease/TTL). A pre-submit read-back hash does
not prove the bytes a later worker consumes. No full-year run, replication/spill
measurement, or GS-13 capacity approval. HDFS rename atomicity is real within a
namespace (demonstrated here); it does **not** hold for object-store filesystems
that emulate rename by copy. GS-05 remains `in_progress`.

**One-day HDFS selection, with pre-selection validation.** The first run
(`docs/gs05_publish_silver_day_run.json`) selected the real Jan-2 silver
generation and read back 7,292,731 rows per branch, but checked only the
`positions` schema and did so *after* moving the selected pointer. Its status
`passed` describes those original gates only. That JSON contains verbatim
runner fields plus explicitly labelled post-run annotations under `provenance`;
it must not be used as proof of a pre-selection validation.

A fresh, no-clobber run (`scripts/gs05_publish_silver_day.py`, raw **runner
printed** JSON `docs/gs05_publish_silver_day_preverified_run.json`) selected a
separate root `silver-lake-reviewed-2024-01-02` from the same source. **Before**
any pointer move, the real verifier required `_SUCCESS` in both branches,
7,292,731 rows in each, both exact frozen 15-column schemas, and every row's
`source_snapshot=99d28685…`, `source_sha256=43bf674d…`, `source_date` and `date`
2024-01-02 and matching source filename. The verifier is coded to reject
null/mismatched labels (negative-tested locally), and it required a non-null
HDFS checksum for every file in the live run, then repeated verification
after the rename and pointer selection. `preselection_verified=true`,
`postselection_verified=true`, `heard_at_schema_ok=true`, and `status=passed`;
the original YARN output remained intact. An independent `hdfs dfs -cat` of the
new selected pointer and `hdfs dfs -count` of the new generation confirmed the
expected generation/snapshot and 36 files / 1,175,409,239 B. The command used
`--master local[1] --deploy-mode client` on `nyu-dataproc-m` under the PO's own
HDFS home; those command/host details are explanatory metadata here, **not
runner fields in the JSON**. This remains one bounded day, not a full-year lake
or GS-13 approval. The row-label checks prove consistency with the declared
#49 receipt, not independent raw-archive authentication or a lease on bytes
later workers consume. The runner refuses an existing root without deletion.
The pre-selection Spark regressions are wired into the hosted `spark-parity`
job, so a green stdlib job with optional Spark skips cannot mask this gate.

## GS-06 — completed (T1)

Single-node reference detector implemented (`ghost_ships.detectors.coverage_gaps`), with exact
semantics in [q1_coverage_gaps.md](q1_coverage_gaps.md). 22 synthetic-fixture tests cover the
strict threshold, bad-coordinate receipts staying heard, focal exclusion, distinct peers, prior-only
weekly baseline, sparse traffic, simultaneous local outage, missing source days, far/no-position
endpoints, long gaps, right-censoring, chunked-vs-global parity, stable config-bound IDs and
fail-closed config. Mutation checks confirmed the key tests fail when focal exclusion, the strict
threshold, prior-only baseline or heard_at preservation is broken.

First real-data pilot (2024-02-05, New York Bight, 4 same-weekday baseline days, raw files via
`scripts/q1_pilot_run.py`, detector 0.2 after the PR #27 review): 94 counted gaps, 89 supported /
0 coverage_drop / 5 unknown; all 2,640 events reconciled to one disposition; source snapshot bound
to the 5 verified input hashes; 80 of 89 supported gaps are stationary (endpoints < 100 m apart).
Review fixes (peers only inside the silence, both endpoints, same-second conflicts abstain, ingest
timestamp rules) lowered peer counts in 85 gaps without changing any classification here.
Details and caveats in q1_coverage_gaps.md; aggregate record in q1_pilot_summary.json.

PySpark partitioned detector (`coverage_gaps_spark`) added: MMSI-partitioned windows for gaps,
bin x latitude-band join for distinct peers, decisions through the oracle's shared
`decide_coverage`. 7 parity tests (complete event equality on all fixture scenarios, random
multi-vessel data, partition counts, UDF vs built-in distance) pass locally with Spark 3.5.3;
hash-locked `requirements-dev.lock` and a `spark-parity` CI job added. Real-pilot parity on the
2024-02-05 NY Bight run: all 2,640 events identical between oracle and Spark (0 missing, 0 extra,
0 field differences; 30.6 s Spark detection, local mode); record in q1_spark_parity.json.

Coverage grid in Hadoop MapReduce (two Hadoop Streaming jobs: dedup (cell, bin, MMSI), then
count, with combiners and counters) and in Spark (`countDistinct`), sharing the GS-05 adapter's
row rules; new `coverage_grid_cell_deg: 0.1` in config and thresholds.md. Tests run the real
scripts under Hadoop's contract (splits, combiners, several reducers, byte-sorted shuffle, shipped
ZIP layout) and require MapReduce = Spark = oracle exactly; deliberate bugs are caught. Real day
2024-02-05: all 7,822,962 rows give the same 217,707 cell-bins in all three (0 differences; record in
coverage_grid_parity.json). Run on NYU Dataproc YARN (applications _14150/_14154): the cluster grid
is identical cell for cell. PR #32 review fixes: exact decimal cell edges, a line-framing check
(GS-05 multi-line CSV records would be split by Hadoop/Spark line readers), strict grid TSV reading.
Follow-up: the local runner enforces the line-framing precondition itself, not only the scripts. A first YARN run was wrong (combiner output re-split by Hadoop's default
reduce key setting) and was caught by the parity check; kept in coverage_grid_yarn_runs.json.

Whole pilot on Spark/YARN: `q1_spark_input` gives each raw HDFS day to one Spark task, which hashes
the exact bytes it parses and parses them with q1_pilot's reader and rules; the job requires those
hashes to equal the spec's before detection and again after output. `scripts/run_q1_spark_yarn.sh`
downloads, hash-checks and uploads the days and submits `scripts/q1_spark_yarn.py`;
`scripts/q1_yarn_parity.py` compares the result with the oracle run (13 checks; the runner's record
is cross-checked, not trusted). Application `application_1788279331828_14660` (2026-12-08 UTC):
36,320,724 rows read, consumed-byte hashes equal to the oracle's sources, the same 1,211,646
receipts, 386 focal vessels and per-day counts, and all 2,640 events identical (0 missing, 0 extra,
0 field differences). 232.7 s read/hash/parse/select and 71.1 s detection on the default 2
single-core executors; not a scaling measurement. 10 tests (parity on adversarial synthetic days,
end-to-end job, bytes changed after the spec, truncated day, each false comparator claim); planted
bugs are caught. PR #37 review fixes: source binding inside the job, runner claims verified, status
table recomputed; the first run (`_14646`, same events, pre-submit provenance only) is superseded.
Record in q1_spark_yarn_run.json.

Injected-omission controls on the real pilot traffic (rerun 2026-12-10 after PR #43 review; `q1_controls`,
`scripts/q1_injected_controls.py`): 30 densely reporting vessels had ~90 minutes of their own reports
deleted and 10 moving vessels likewise. All 40 injected gaps were recovered with exactly the injected
endpoints. Focal-only and local outage are judged against an independent reference prediction of
each gap's class (not only "never supported"): focal-only 28 `supported`, 2 `unknown` (sparse peers),
30/30 as predicted; simultaneous local outage 30/30 `coverage_drop` as predicted, so all 28 adequately
covered cases went `supported` -> `coverage_drop`. The verdict needs that positive contrast and the
full requested selection (30/30 near, 10/10 far, from 332 and 145 eligible vessels); a short selection
is `incomplete`, never a pass. Missing source day: 30/30 `unknown`
(`ingestion_hole`). Emptied baseline: 30/30 `unknown` (`zero_baseline`). Far endpoints: 10/10 `unknown`
(`endpoints_far_apart`). Each injected gap's classification on its exact neighbourhood subset equals
classification against all receipts (40/40). These are detector-correctness tests on injected
omissions, not recall or precision. 16 tests, including detectors that always say `unknown` or always
`supported` (both fail), no adequately covered case (fails) and a short selection (`incomplete`). Record in
q1_injected_controls.json.

Q1 dev month on Spark/YARN (2026-12-10; `scripts/q1_month.py`, two-pass read in `q1_spark_input`):
February 2024, NY Bight, all 29 days evaluated against a 28-day January baseline (dev window agreed by the
team). Application `application_1788279331828_15797` (runner-reported; a saved `yarn application -status`
shows FINISHED / SUCCEEDED, 2,123 s wall), 4 executors: 57 hash-bound days, 425,692,758 rows read,
17,010,876 receipts, 953 focal vessels, 15,808 events, each in exactly one bucket: 4,593 counted in the
study (final, February, both endpoints in the core box), 3,491 February finals with an endpoint outside
the core, 563 censored on February days, 6,813 finals and 348 censored on the January baseline days. Of
the 4,593: 3,474 `supported`, 47 `coverage_drop`, 1,072 `unknown` (23.3% of the 4,593; mostly `long_gap`,
then `sparse_peers`). 1,272 s read/parse and 847 s detection; not a scaling measurement. All 17 report
checks pass (the saved YARN status and the pilot run are both required: without either the report
is `incomplete`, tested), including that the run was a YARN application named in the runner log (a
`local[2]` run fails, tested) and the pilot day: all 94 gaps the one-day pilot counted on 2024-02-05 are reproduced
identically, and the 78 extra ones there all ended after the pilot's window end (2024-02-06 00:00 UTC;
58 on Feb 6, the rest by Feb 22): 70 right-censored in the pilot, 8 too close to its end to start a gap.
The exact spec is committed (q1_month_spec_2024-02.json) so every source hash can be checked against
NOAA; the application, timings and per-day counts are runner-reported. No month-long single-node oracle.
Not GS-13 capacity evidence: an unapproved historical experiment, not to be repeated before a
recorded PO authorization (see q1_coverage_gaps.md). Record in q1_month_run.json.

**GS-06 completed (acceptance met).** Each acceptance item has a merged test or run: prior-only
baseline, distinct peers excluding the focal vessel, endpoint locality, missing source days and the
`unknown` states are covered by the synthetic tests above (the key rules mutation-checked);
global-sort vs partitioned parity holds for chunked processing, for the Spark detector on synthetic
and real data, and on YARN for all 2,640 pilot events; the injected-omission controls pass on real
traffic (q1_injected_controls.json, verdict `passed`). The Q1 reader over GS-05 `silver/heard_at`
(`q1_silver_input`, #59) matched the raw-file path exactly on the one published day
(q1_silver_real_check_2024-01-02.json).

Carried forward, outside GS-06's acceptance: a Q1 run on a published GS-05 window (needs 29
evaluation plus 28 baseline published days; none exists yet), more regions and months, a scaling
measurement, injected controls on other days/regions/window lengths, holdout review of the
thresholds (GS-10) and the full-year run (GS-14).

## GS-09 — completed (replay state, driver, checkpoint, real-day slice, end-to-end seam run merged)

`replay.state` models one event-time-ordered MMSI with separate replay UTC
and historical source time. It emits provisional alerts after the strict
threshold, retracts on short returns, and records unresolved closed candidates
as `unknown`, **not** as GS-06 finals. A late earlier or contradictory
same-time receipt raises rather than silently discarding evidence. Fixture
checks cover future-only provisional invariance, duplicate handling and
missing source-window rejection. GS-09 is **`completed`** on the merged task
manifest (#85): the in-memory replay state, the file-source driver, durable
checkpoint, a real one-day slice, exact eligible-batch parity, the T4 alert-ID
slice, the GS-06/T1 coverage/finalization seam (#79), finalization metrics
(#81) and a runnable end-to-end file-replay entrypoint have landed. Completion
does not claim a full day, Spark/streaming or deployed replay,
sink-acknowledgement timing, or any `coverage_status` other than `unknown`
(the single-day run supplied no baseline day). GS-17/T2's deployed UI console
depends on GS-09 and must not be made a prerequisite of GS-09 itself.

### GS-09 exact eligible-batch parity (merged)

`ghost_ships.replay.driver.batch_alerts` recomputes, from scratch and sharing no
code with the stateful windowed engine, the alert set the replay must emit over
one verified day of eligible receipts. Working per MMSI over the event-time
sequence, it marks a closed candidate gap (`unknown`) for each consecutive pair
whose source silence strictly exceeds `min_gap_seconds`, but only once the
per-MMSI event-time watermark has advanced `allowed_lateness_seconds` past the
gap end (with positive allowed lateness, a gap ending at an MMSI's last
observed event is not released; with zero lateness it releases at the return);
and a single trailing open `provisional` for an MMSI's last event when the
**global** timeline extends more than `min_gap_seconds` past it. It never
produces `retracted` (a file replay has no idle tick before a short return) or
any `final`/`censored`/canonical event, and fails closed on a foreign snapshot
or a same-time conflict exactly as the engine does. The property
`batch_alerts(...) == replay_parity_keys(replay_day(...))` — compared on the
identity/semantic fingerprint, independent of the replay clock — holds for the
merged scenario at every window length. This is a stronger check than
window-length invariance (which only compares two windowings of the same
engine): it pins the state machine to the intended gap semantics. 7 tests cover
the scenario across windows, a multi-vessel mix of released/unreleased gaps and
trailing candidates, the exact release-watermark boundary (±1 s), the
fail-closed cases, the empty day, and a load-bearing check that dropping an
eligible vessel breaks parity (so the equality is not vacuously true). Still
replay-domain and `pending_gs06`: this is not detector accuracy, a full day, or
a live feed, and finalization metrics still await the GS-06 seam (GS-06/T1's
lane).

Following AleenaBoscoK's #71 review: the exact emission/release rule the oracle
reproduces (closed `unknown` released per MMSI at `>= allowed_lateness_seconds`
past the gap end; trailing `provisional` on the global timeline at
`> min_gap_seconds`; no `retracted` in a file replay) is now stated as a spec in
`docs/gs09_gs06_integration_contract.md`, so parity is a check against the spec,
not only against the engine. The PO has now settled the mapping choice: a
closed `unknown` mints the existing `kind="alert"` `episode_id` from the gap's
start Observation under the verified scope when no provisional preceded it,
and reuses the provisional ID otherwise. `replay.state` and the independent
`batch_alerts` oracle now agree on this ID in fixture tests; the window
identity is a verification key, not an alternative mapping scheme. Replay
still emits only `pending_gs06` and never a final/censored/canonical event.
The GS-06/T1 adapter and `finalize_window` integration remain outstanding.
`scripts/gs09_real_day_replay.py` now asserts and records
`batch_parity_matches_independent_recompute` and
`closed_unknown_alert_ids_present` without publishing the private IDs.
On 2026-12-14 UTC the retained #61 Jan-2 00:00–01:00 `heard_at` slice was
rerun locally from `heard_at_hour0.parquet` (SHA-256
`73771011ae110336fed09db4098a02b4017ad54fd73850146c098e055cf48563`),
not re-fetched from HDFS. The generated identifier-free receipt is
`docs/gs09_real_day_replay_alert_ids_run.json` (SHA-256
`c4750552782caef7d6faa36218734b198479bb6bdec92a6ba929298edaa64f7b`,
pinned in `tests/test_gs09_real_day_replay.py`). It agrees with #61 on its
source snapshot, observed window, 299,993 rows / 11,420 MMSIs, 53 conflicting
rows deferred, 299,940 clean rows, and 2,439 transitions (792 provisional,
1,647 unknown); the independent batch parity and all 1,647 closed-unknown
alert IDs passed. This is a local rerun of the *retained* bounded slice,
not a new cluster read, full-day result or GS-06 finalization. GS-09 later
completed in #85, once the GS-06 seam (#79), the finalization metrics (#81) and
the runnable file-replay entrypoint landed.
The GS-17/T2 deployed UI console comes after GS-09, not before it.

### GS-09 file-source replay driver + durable checkpoint (merged)

`ghost_ships.replay.driver` adds the Lane-S pieces the in-memory fixture lacked,
without entering GS-06's lane:

- **File source.** `read_heard_at_day` reads a *persisted* silver `heard_at` day
  (the frozen 15-column GS-05 contract, schema validated exactly via PyArrow)
  and returns deterministically ordered receipts. `replay_day` drives one
  `replay.state` per MMSI in strict source-event-time order.
- **Source-window verification.** The id scope is bound to the single verified
  `source_snapshot`; mixed snapshots in one day are rejected and a declared
  expected snapshot is enforced. `replay_day` additionally rejects any
  receipt whose snapshot differs from the verified source, and a restored
  checkpoint refuses a different snapshot, config hash, detector or version.
  Because every `alert_id` is an `episode_id` under that scope, a changed
  source cannot silently reuse an id.
- **Window invariance.** Receipts are grouped into contiguous event-time windows
  only for batching/checkpoint cadence; each receipt is its own replay tick and
  the trailing flush tick is global, so ordered alerts and final per-MMSI state
  do not depend on `window_seconds` (mirrors the GS-06 chunk-parity property).
- **Durable checkpoint/restore.** `save_checkpoint`/`load_checkpoint` persist
  per-MMSI state, the window cursor and already-emitted alert fingerprints with
  an atomic write + fsync. Restore reproduces identical state and resuming never
  re-emits or mutates a past alert. 15 targeted tests (gated on the optional
  PyArrow profile only for the file-read cases).

**Still fixture/contract-only or deferred.** No GS-06 coverage peer/baseline
classification, no canonical gap/final id, and **no `final`/`censored` event** is
emitted — every transition is `provisional`/`unknown`/`retracted` labelled
`pending_gs06` with `canonical_event_id = None`. The exact GS-06 interface the
replay will consume and its invariants are frozen in
`docs/gs09_gs06_integration_contract.md` (a doc contract, **not** an
implementation; GS-06/T1 owns it). Replay arrival time is a deterministic offset
of source event time, not a measured sink acknowledgement; trailing unconfirmed
closed gaps stay pending under the lateness watermark rather than being emitted.
No Spark, no live feed, no multi-vessel watermark, no deployed replay.

### GS-09 replay on REAL GS-05 output — bounded one-day slice (merged #61)

The driver had only ever run on PyArrow-written fixtures. Running it on the real
published Jan-2 silver `heard_at` (the reviewed generation `silver-2024-01-02`,
`source_snapshot 99d28685…`) surfaced and fixed two things fixtures hid:

1. **Timestamp contract mismatch (fixed).** GS-05 writes `event_time_utc` via
   Spark under a UTC session; by default it lands as `timestamp[ns]`, tz-**naive**
   (INT96). The driver's `_validate_schema` required `timestamp[us, tz=UTC]`, so
   it rejected real GS-05 output outright. The validator now accepts any
   timestamp precision with tz `UTC` or `None` (`read_heard_at_day` stamps UTC);
   a non-timestamp type is still rejected. Two regression tests pin this
   (`test_reads_real_gs05_style_naive_nanosecond_timestamps`,
   `test_non_timestamp_event_time_is_still_rejected`), now wired into the hosted
   `spark-parity` gate via `make test-spark`.
2. **Real same-time conflicts (fail-closed, deferred).** Real AIS contains
   same-event-time receipts for a vessel (GS-05 flags `same_time_conflict` /
   `duplicate_multiplicity`). The single-MMSI replay state refuses to fabricate
   an order and raises. The runner partitions MMSIs into clean vs conflicting,
   replays the clean set, and **counts** the conflicting ones (set aside whole,
   never dropped row-by-row). Resolving them needs a conflict policy and is
   deferred.

Evidence: `scripts/gs09_real_day_replay.py`, `docs/gs09_real_day_replay_run.json`,
status `passed`. On the first event-time hour of the real day — **299,993 rows /
11,420 MMSIs** — 1 MMSI (53 rows) was deferred for a same-time conflict and
**11,419 MMSIs / 299,940 rows** replayed. With a replay silence cadence of 600 s
(a replay parameter, **not** the GS-06 coverage threshold), it emitted **2,439
transitions: 792 `provisional`, 1,647 `unknown`, zero `final`/`censored`**
(acquisition 601–3595 s, median 1281 s). All invariants held on real rows: exact
frozen-schema validation, single `source_snapshot` binding, window-length
invariance (60 s vs single window: identical ordered alerts and final states),
and a mid-run checkpoint save→restore that reproduced identical state and
finished without re-emitting a past alert. Still bounded: one hour of one day,
no GS-06 classification/canonical id, no same-time-conflict policy, no Spark, no
live feed; this slice merged in #61 and GS-09 later completed in #85.

### GS-09 end-to-end bounded file replay → GS-06 seam (completed, #85)

`scripts/gs09_file_replay_seam_day.py` runs the whole pipeline on one verified
silver `heard_at` slice: PyArrow read plus exact schema validation
(acquisition), `replay_day` per MMSI (processing), then
`finalize_replay` from the GS-06 seam (finalization), with the three stopwatch
times recorded separately. The identifier-free receipt
`docs/gs09_file_replay_seam_run.json` (SHA-256 `8a0813a9…`, pinned in
`tests/test_gs09_file_replay_seam.py`, snapshot `99d28685…`) records 18,917
clean rows, 0 deferred conflict MMSIs, **3,141 replay transitions** (2,998
`unknown` + 143 `provisional`), 2,998 finalized, 152 held, 143 censored, 0
refused, with `finalized + held = closed_gaps = 3,150`; independent batch
parity held and `coverage_status` is `unknown` for every finalized event
because no baseline day was supplied. Not a full day, Spark run or live feed;
`Transition.finalization_seconds` stays `None` by design and
`finalize_window(published=…)` is still not populated from existing records.

## GS-13 — in progress, not approved

HEAD-probed all 366 source objects, 366 reachable, zero HEAD failures:
89,861,009,371 compressed bytes (83.69 GiB). Metadata (not AIS records) is recorded in
`source_manifest.json`. A HEAD response is not a successful full-year download.

The capacity worksheet now has measured compressed storage and one-day expansion inputs.
On November 27 a local Mac/PyArrow *raw-string-only* Parquet probe of the complete Jan 2
file produced 7,292,731 rows in 204,129,962 B (19.71 s local). On November 28 UTC,
a capped Spark/YARN/HDFS job on the same verified source wrote a different raw-string
Parquet layout: **7,292,731 input/read-back rows, 170,169,578 B, replication 1, 79.97 s**.
YARN application `application_1788279331828_8979` independently ended FINISHED/SUCCEEDED;
source SHA-256 and HDFS read-back matched the Jan 2 manifest. See [probe evidence](cluster_capacity_probe.json)
and [worksheet](capacity_worksheet.md) for scope and resource caps. Neither layout is
GS-05 typed bronze or annual throughput. HDFS home quota remained 500 G, 499.3 G free
at this new probe (shared, time-dependent). Annual bronze/silver/gold retained size,
shuffle spill, checkpoint/snapshot overhead and seasonal runtime remain unmeasured.
A measured but modelled full-year projection **merged in #64** (details below):
its cluster-free input is a dated reading of a shared filesystem, not durable
headroom. A fresh first publish or unimplemented per-day cleanup may fit at R1;
retaining one old generation per day (#55 has no cleanup) exceeds that snapshot.
The cleanup step now exists in code: `hdfs_publication.publish_hdfs_snapshot(...,
cleanup_previous=True)` deletes only the generation the previous pointer named, after
that pointer has been replaced and read back, and reports the outcome through
`cleanup_report` (`requested`, `previous`, `removed`, `reason`, `error`). It cannot touch
the selected generation, an older unselected directory, staging or anything behind a
link; a failed delete leaves the old directory as a reported orphan instead of undoing
the selection. Every exception is caught and reported, including py4j's `Py4JJavaError`, which
is what a real HDFS delete failure raises (it is an `Exception`, not an `OSError`); a report for a
run that stopped before the swap says `not reached`. Ten synthetic tests were observed failing
first.

**Verified on real HDFS 2026-12-14** (GS-14 stop gate 2). `scripts/gs13_cleanup_smoke.py`
published two 4 KiB generations into one new root
(`/user/sn4272_nyu_edu/ghost-ships/gs13-cleanup-smoke-20261214T200124Z`) through the real
`HdfsBackend` against `hdfs://nyu-dataproc-m`: the first with `cleanup_previous=False`, the
second with `cleanup_previous=True`. Result `status: passed`: the first generation is gone,
the second is selected and read back by `read_hdfs_selected`, staging is consumed, and the
second report is `previous: gen-a, removed: true, reason: removed`. Receipt (aggregate, no
credentials): `docs/gs13_cleanup_smoke_run.json`; six local tests cover the script itself.
Not proven by it: concurrent or multi-host writers, a crash between the pointer swap and the
delete, and any multi-day or annual ingest. The un-cleaned scenario is no longer the only
planning case, but no ingest is approved.
GS-13 stays `in_progress` and unapproved pending the PO's capacity decisions.
Full-year execution is **not approved**; no annual download was started.

## GS-08 — completed (T3), reference implementation, persisted-silver reader and one YARN day

`ghost_ships.detectors.identity_evidence` consumes GS-05 `silver/positions` rows through a
strict validator and keeps three paths separate: duplicates (same MMSI/second/point; row keys
and exact raw multiplicity retained), same-time conflicts (distinct points; separation only,
no speed, no winner; the GS-05 flag must match the recomputed one) and positive-dt implied
speed with a clock-bounded lower bound. Greedy speed-consistent track assignment separates an
`isolated_jump` from transient and persistent multi-track records. `static_identity_report`
reports provider-modified static identity limits from bronze rows; churn is `not_evaluated`
while `identity_churn_enabled` is false. Three provisional config keys were added with
rationale in `thresholds.md`: `identity_clock_tolerance_seconds: 1`,
`clone_min_track_fixes: 3`, `clone_min_alternations: 2`.

Evidence: 51 tests in `tests/test_identity_evidence.py`, written first and observed failing
(missing module), then passing. PR #39 review fixes (tests added first, observed failing):
track switches are counted between seconds, not flattened same-second points, with repeated
same-time conflicts counted separately as co-present seconds; a duplicated point inside a
conflict second keeps its duplicate record and per-position multiplicities. The probe was
re-run after the fixes with identical counts (the prefix has no same-time conflicts).
Second review: persistence is now bounded to episodes (`identity_episode_max_gap_minutes`,
provisional 10 min), so a return after a longer gap cannot add switches (the reviewer's
23-hour case is a regression test); inputs need a real calendar `source_date`, one
`source_snapshot` per call and one `source_sha256` per day, and the docs state these are
shape checks, not archive/row authenticity, until GS-05 binds rows to a verified lake.
Third review: the docs no longer claim a split pattern always leaves a speed edge. A slow
cross-gap pair is only counted, not reported, and there is no cross-window edge without
carried state; both silent cases are now regression tests. (The third-review text also said
a cross-gap edge appears only as `exceeds_review_threshold`; the fourth review below
corrected that, and a fifth review removed the same "only if" wording from the published
docs.) Fourth review: the returned
`CHECK_LIMITATIONS` text itself still claimed a cross-gap edge, when reported, is always
`exceeds_review_threshold`; a 601 s gap can instead have nominal speed just over the review
threshold while its clock-bounded lower bound (widened by `2 * identity_clock_tolerance_seconds`) sits just under it, which is `clock_sensitive`, not silent and not `exceeds_review_threshold`. The literal now says a cross-gap edge may land in either status, or not be reported at all, pinned by a regression test built to land exactly in that narrow band (nominal ~50.08 kn, lower bound ~49.92 kn at the default 1 s tolerance and 50 kn threshold). Fifth review: `docs/q3_identity_evidence.md` ("Split patterns") and the third-review sentence above still stated the edge as reported "only if" its clock-bounded speed exceeds the threshold; both now list all three outcomes (`exceeds_review_threshold`, `clock_sensitive`, nothing) and the q3 test list names the clock-sensitive regression test. Split-censoring PR (#46) reviews: a `split_patterns`/`censored_by_episode_gap` record is emitted only when the gap is load-bearing; the record carries `source_days` provenance and the run's `source_snapshot` (changing the snapshot alone now changes the record); and load-bearing is judged per pair of whole-run tracks, so a pattern complete inside one episode no longer suppresses an unrelated later split (the reviewer's prepend-a-complete-episode case is a regression test). Bounded
real-data probe on the first 200,000 rows of
2024-01-01 (00:00:00–00:47:13 UTC; archive SHA-256 matches the latest validated manifest
entry): 200,000 positions, 11,419 MMSIs, 0 duplicate and 0 conflict groups, 188,581
positive-dt pairs, 37 `exceeds_review_threshold`, 0 `clock_sensitive`, 2 `isolated_jump`,
6 multi-track records in 13,410 episodes, of which 3 `persistent_multi_track_candidate`,
and 1 `censored_by_episode_gap` split pattern (7 multi-track records before the episode
bound); the split count was re-run on 2026-12-13 after the per-pair load-bearing rule and
snapshot binding, all other counts unchanged. Prefix only, not
reviewed, provisional thresholds. Details: `docs/q3_identity_evidence.md`.

Run in the local Cowork VM on Python 3.10.12, where the full suite has one pre-existing
failure unrelated to GS-08 (`test_lake_views` expects Python 3.11 `fromisoformat` behaviour
for `20240102`); the project targets 3.11, where CI runs.

Full-day path: `identity_partitioned` (two passes over MMSI buckets) with 10 parity tests;
on the real 200,000-row prefix its result is identical to the in-memory path. The full
2024-01-01 run itself has not been made yet. Review of c92b9fd: `_read_bucket`'s parse
pass called `.read()` on the whole decompressed bucket before checking
`max_bucket_records`, so an oversized bucket was fully materialized in memory regardless
of the declared bound. Hashing now reads fixed 1 MiB binary chunks and parsing iterates
the text handle line by line, raising as soon as the record limit is exceeded before any
further line is pulled from the file; a new test instruments every character read and
confirms it stops far short of an oversized bucket's full content (reverting the fix
makes the same test read the whole bucket instead of stopping near the limit). The
full-day acceptance gate (a committed, identifier-free, source-bound aggregate with
pinned hash and test) is still unmet; the 200,000-row prefix remains the only committed
evidence, and no complete-day or GS-05-persisted run exists.

Stable event IDs and window-boundary censoring (branch `t3/gs-08-event-ids-window`): every
record has a deterministic `event_id` (detector, version, config hash, snapshot, kind, MMSI,
times, row keys); an optional declared window flags records within one episode gap of an edge
as `left_censored`/`right_censored` and counts edge episodes. Parity holds through the
partitioned full-day path (the full-day script declares the calendar day).

Local-mode Spark path (branch `t3/gs-08-spark`): `identity_evidence_spark` partitions by
MMSI and calls the reference's `check_identity_evidence` on executors, with exact parity
in 9 fixture tests (hosted `spark-parity` job) and on one author-reported local
200,000-row probe (`--spark-parity`, `local[2]`); the driver input requires an explicit
`max_rows` and the per-vessel executor buffer is bounded.

Persisted-silver reader (branch `t3/gs-08-silver-reader`): `identity_evidence_silver`
reads one GS-05 `silver/positions` day (frozen schema, UTC session, whole-second times,
one snapshot, whole-day row cap) straight into `check_identity_evidence_spark`, with
`scripts/gs08_silver_day.py`/`run_gs08_silver_yarn.sh` as the bounded one-day driver and
YARN runner (identifier-free receipt, private events, same split as GS-07's). Run for real
on YARN against GS-05's published 2024-01-02 day: `docs/gs08_silver_day_yarn_run.json`
(application `application_1788279331828_16639`, 7,292,731 rows, 15,123 MMSIs, 185 duplicate
groups, 18 conflict groups, 1,374 speed edges exceeding the review threshold, 132
multi-track records, 10 split_patterns records, 22 persistent candidates) paired with
`docs/gs08_silver_day_yarn_status.txt` (FINISHED/SUCCEEDED).

Remaining: cross-window state with GS-09 and chunk parity, class-sensitive thresholds and
sweeps, the versioned GS-05 event schema -- all explicitly out of GS-08's acceptance text
and deferred by PO choice, not blocking GS-08 completion.

**Owner-shard capacity planner (this branch).** Per the PO's direction to work
within the team's five separate 500 GiB quotas (not a scope cut),
`lake.shard_plan.plan_owner_shards` is a pure, deterministic, fail-closed
planner. It consumes explicit *measured physical HDFS peak* bytes per day
(raw, typed bronze, quarantine, silver, gold, checkpoints, replication
overhead and old/new snapshot coexistence), five individually measured owner
quotas/free/**already-used home bytes**/reserved-headroom each with a
syntactically validated, non-future measurement date (not independent proof),
and a shared-filesystem free + reserve cap; it packs largest-day-first
(best-fit) and returns date→owner assignments and per-owner totals. The binding
per-owner ceiling is `min(quota − used, free) − reserved_headroom`: existing
home usage is a measured input, so a 500 GiB-quota home already holding 14 GiB
is planned only for the ~486 GiB it can still accept, not the full quota (which
would raise `DSQuotaExceededException` mid-run). It refuses
missing/duplicate 2024 dates, fewer than five measured owners for a full year,
unmeasured/future/naive-timestamp owner inputs, usage already over quota,
headroom exceeding the remaining ceiling, and any owner or shared-free
oversubscription; a bounded pilot is labelled `pilot_*`. The
result status is explicitly `*_not_approval`. Packing is a deterministic
heuristic: a refusal means no fit was found by largest-first packing, **not**
proof that capacity is insufficient (a different assignment may exist). 19
fail-closed tests cover a synthetic 366-day year, skew-aware packing,
quota-as-binding-limit, existing-usage-as-binding-limit, best-fit-vs-worst-fit
placement, impossible/future/naive stamps, unknown/private/unmeasured quotas and
every cap. The byte inputs are synthetic placeholders: real per-owner quotas,
used bytes, seasonal
typed/silver/gold sizes, local spill/scratch (outside HDFS quota), cross-owner
read ACLs and the atomic selected index remain unverified. A capacity fit is
not a run authorization; GS-13 stays `in_progress`.
**Measured full-year projection (2026-12-13).** `scripts/gs13_capacity_projection.py`
replaces the planner's synthetic byte inputs with REAL measured physical-HDFS
bytes (2024-01-02 anchor at replication 1, `hdfs dfs -du -s`: raw 198,321,651;
typed bronze 669,366,909; silver 586,036,263 + 589,372,976; quarantine 0) scaled
over four measured seasonal days, and tests the year against measured cluster
free (`hdfs dfs -df /`: 3.9 TiB total, 1.29 TiB free). The binding limit is
cluster-wide free space, NOT the five 500 GiB home quotas (2.5 TiB aggregate):
the shared cluster is 63% full. On a fresh first publish or under unimplemented per-day cleanup, peak-sized
full retention at R1 is **939.9 GiB steady-state** plus one day's ~1.48 GiB
silver-swap transient; it fits while preserving a separate 100 GiB reserve.
Retaining an old silver generation per day (#55 does not clean up; 1,480.6 GiB) and per-day publish at R3
(2,819.7 GiB) do not fit. Receipt `docs/gs13_capacity_projection.json`;
worksheet `docs/capacity_worksheet.md`; 12 tests. **Fit is not approval**: only
4/366 row-count days and one day's stage bytes are measured; gold=0 (not built),
checkpoints=0 (local scratch). sn4272's usage is directly measured; ak12486's
13.9 G of 500 G (2026-12-11) is author-reported and approximated as GiB; the
other three owners are placeholders. The cluster-free snapshot must be re-read
before any full-year run. The PO still needs a defensible full-year row model,
independently measured current home quota/free/used readings, publish/retention
and replication decisions, and gold sizing. GS-13 stays `in_progress`.

## GS-06 → GS-09 seam — adapter (T1, #79) on the T4 alert IDs (#78)

PO decision (#71, #15): a closed file-replay `unknown` gets
`alert_id = episode_id(scope, (mmsi,), (gap_start_observation,), kind="alert")`, reusing a
provisional's ID when one was emitted. `(source_snapshot, MMSI, window_start, window_end)` is a
verification key, not the mapping key. T4 changes `replay.state`, `batch_alerts` and the
contract (#78); this GS-06-owned adapter (#79) is the other half.

`ghost_ships.detectors.gs06_replay_seam.finalize_replay` takes the replay's alerts, the same
verified receipts (`HeardRow`: silver row key and position), and the verified window and
available days. It does not live in, and is not imported by, `ghost_ships.replay`. For each
closed `unknown` it checks:
- the snapshot, config, detector and version match this GS-06 detector;
- the window is a closed gap between consecutive heard points in the receipts;
- the `alert_id` follows the PO recipe.

It then classifies coverage through the same `decide_coverage` path as `coverage_gaps.detect`,
and resolves the canonical ID with `finalize_window(alert_ids=(alert_id,))`. Every closed gap in
the receipts is either finalized or listed as `held` under the replay's lateness rule; a gap the
replay should have released but did not raises. Censoring uses the verified window end. It
fails closed on:
- same-time multi-row endpoints (the replay itself refuses them);
- sub-second times;
- receipts outside the window or on unavailable days;
- `retracted`, foreign snapshots and duplicate alerts.

Evidence (`tests/test_gs06_replay_seam.py`, 27 tests, real `replay_day` on synthetic fixtures):
- exact parity with `coverage_gaps.detect` on every vessel and field except IDs. The
  oracle's own IDs match exactly (`oracle_event_id`/`oracle_alert_id`). Cases: supported,
  coverage_drop, sparse peers, a missing baseline day, and a gap across a missing day;
- the same-time conflict case: `detect` marks `endpoint_conflict`, while the replay and the
  adapter both refuse;
- canonical IDs equal `episode_id(kind="event")` over the gap start and map the replay alert;
  they are stable across runs and change with the snapshot;
- lateness holds are accounted for, not lost;
- every fail-closed path. 17 planted bugs, one per rule, were all caught.

Since #78 the replay mints the closed-gap alert IDs itself, so the tests use its own output
with no stand-in: they check that its closed-gap IDs follow the PO recipe and that a closed gap
without one is still refused. PO answers on #79: keep `detect`'s IDs as `oracle_*`; finalize a
gap across a missing source day as `detect` does (coverage `unknown`, `ingestion_hole`); refusing
same-time multi-row endpoints is correct while the replay fails closed on them. Still open: a run
on a real silver day, and populating `finalize_window(published=…)` from existing records so late
evidence yields aliases.

Finalization metrics (PO decision on #81: aggregate counts, no timing; GS-09 keeps
`finalization_seconds = None` for file replays). `finalize_replay` also returns `metrics`:
- `closed_gaps`: every closed gap in the verified receipts, always equal to `finalized + held`
  (the adapter raises if it does not balance);
- `by_coverage`: `finalized` split over `supported` / `coverage_drop` / `unknown`, with every
  state present even when zero;
- `censored`: right-censored silences at the verified window end;
- `refused`: always 0 in a returned result, since any refusal raises `SeamError` for the whole
  run rather than dropping a gap.

The metrics hold no vessel identifiers. Tests check them against `coverage_gaps.detect` on the
supported, coverage-drop and sparse fixtures, a missing baseline day, and a lateness hold. 5
planted bugs (held, closed-gap, censored and coverage counts, and a missing zero state) were
all caught.

## Report drafts (T3 sections; GS-15 not started)

`docs/report/q3_identities.md` drafts the Q3 method (4.3) and results (5.3);
`docs/report/q5_gfw_and_validation.md` drafts T3's parts of 5.5 (GFW access and
comparability) and 7 (GFW eligible subset, Q3 confounds, source limits). Only recorded
figures are used: the GS-08 2024-01-01 prefix probe from PR #39 and the GS-04 acceptance and
2026-11-28 runs from `docs/gfw_probe.md` and the pinned acceptance summary (merged with
GS-04 close #38, figures rechecked after the merge); Q3 figures are labelled conditional on
PR #39. Full-day, dev-month and
year-wide Q3 results, unknown fractions, intervals and any GFW matching are listed as not run.
Update the Q3 parts when PR #39 merges. GS-15 itself remains `planned`.

## GS-07 — completed (T2)

**GS-07 completed (acceptance met).**
Each acceptance clause has merged tests or a merged run:
- *Conservative cover matches brute force; H3 or an equivalent, with brute-force parity.* The
  equivalent grid was accepted by the PO on #8. Synthetic brute-force parity covers poles,
  the antimeridian and cell/time-bin edges. On the real 2024-01-02 day it holds on the
  busiest window (3,130 = 3,130, #54) and over every selected fix (364,099 = 364,099, with
  0 missing, 0 extra and 0 duplicates, #66). The whole-day result is the completion gate the
  PO set on #8.
- *Exact filters, contact-break and boundary-state fixtures pass.* These are the exact
  haversine/time predicate tests, the gap-over-limit break, the boundary-straddling contact
  counted once, and window carry equal to a single pass.
- *Dense buckets profiled without silent truncation.* The crowded-bucket test is complete and
  profiled. The real day reports a largest bucket of 55 fixes. The reader refuses the whole
  day when more rows than the cap are selected.
- *Consume the valid-position GS-05 handoff.* `fix_from_position` checks all 15 contract
  columns, and the Spark reader reads the persisted silver day.
- *Same-time conflicts and missing SOG are `unknown`, and port context stays `unknown`.*
  Both are fixture-tested. On the real day, 238 segments carry `unknown` evidence, and every
  segment has `port_context: "unknown"`.

The YARN status of the guarded re-run (`_16555`) is the saved status file. The PO
independently checked the first run (`_16481`, #54) live but could not re-query `_16555`.
Completion means the close-pair search is exact and bounded on this evidence. It does not
mean the detector is accurate, and it says nothing about full-year scale. The carried-forward
items are listed at the end of this section.

### History: synthetic fixtures and one real YARN day

A pure-Python reference implementation is in `ghost_ships.detectors.close_pairs`:
- `fix_from_position` maps a GS-05 `silver/positions` row
  (`docs/silver_positions_contract.md`). It requires all 15 contract columns and fails
  closed on anything outside the contract:
  - an MMSI that is not a nine-digit string;
  - `source_row_key`, `source_snapshot` or `source_sha256` that is not 64 lowercase hex;
  - an empty `schema_version`;
  - a `date` partition that differs from the UTC date of `event_time_utc`;
  - a `source_date` that is not a real calendar day (e.g. `2024-99-99`, `2023-02-29`), or a
    `source_file` that is not exactly `ais-<source_date>.csv.zst`;
  - a malformed `qc_flags` or `duplicate_multiplicity`;
  - a non-canonical UTC time, an invalid position, or an implicit conflict flag.
  The snapshot is kept on each fix. `source_date` is deliberately not compared with
  `event_time_utc`: a source-day/timestamp mismatch is evidence to preserve, not a
  contract violation.
- Slow-fix screening with a reason recorded for every audited row. A known SOG above the
  limit is audited; a missing SOG is kept.
- Bucketed candidate generation over latitude bands, longitude cells and time bins. Each fix
  queries the exact bounding box of its spherical cap, so poles and the antimeridian are
  covered, and `ceil(tolerance / bin)` time bins on each side. The contract allows this
  "equivalent conservative cover" in place of H3, so `h3_resolution` is not used. The PO
  accepted this on #8 (option 1, 2026-12-13): the GS-07 acceptance text in `docs/tasks.json`,
  the board and PLAN now reads "H3 or an equivalent conservative cover, with brute-force
  parity", and `h3_resolution` is annotated (not removed) in config and `docs/thresholds.md`
  as not read by GS-07. Completion gate set by the PO: real-data parity across the whole
  2024-01-02 day from a bounded YARN run with an identifier-free receipt. The
  guarded whole-day evidence is recorded below; it verifies bounded search parity
  on that day and is the gate for the completion above. With the PO's authorization on #8, the GS-05 handoff sentence in `docs/tasks.json` and
  the board now reads "The spatial cover (H3 or an equivalent) is derived in GS-07, not
  persisted by GS-05."; GS-05's status and the rest of its acceptance are unchanged. Port context, stable IDs,
  `duplicate_multiplicity` and a sensitivity sweep are confirmed follow-ups, not gates.
- An exact haversine/time predicate with canonical pairs. A contact is `confident` only if
  both SOGs are known and slow and neither fix has `same_time_conflict`. Otherwise it is
  `unknown`, with its reasons recorded.
- Contact stitching with explicit report-time bounds, so the time tolerance never counts as
  observed duration. A contact pairs two reports at `lo <= hi`.
  - The gap before a new contact is `new.hi - max(lo so far)`, an upper bound on either
    vessel's unobserved time. It splits when that exceeds `encounter_max_contact_gap_minutes`.
  - The supported span is `max lo - min hi`, a lower bound on co-observation. A segment is a
    `candidate` only when that span is at least `encounter_min_hours`.
  - Unknown contacts are stitched on a separate track into `unknown` segments and can never
    extend, bridge or promote a confident segment.
- Window carry state: every fix within the time tolerance of the window end is carried,
  including fixes from earlier windows, so windows may be shorter than the tolerance. Each
  pair's last segment that could still be extended stays `open` (right-censored), on both tracks.
- Bucket-size, comparison and pair-count profiles. Crowded buckets are never capped.

PR #29 review fixes (all three blockers):
1. Temporal support. The reviewer's A@0/B@60 vs A@360/B@420 counterexample now splits.
   Asynchronous fixtures check the exact 5-minute (300 s merges, 301 s splits) and 2-hour
   (7170 s supported is not promoted, 7200 s is) boundaries.
2. Multi-window parity. The reviewer's 700 s tolerance with empty 300 s windows case now
   finds its contact. Randomised windowed runs equal single-pass output for widths 45–600 s,
   with tolerances of 60 and 700 s.
3. Contract validation, as listed above.
4. Second review: `source_date` must be a real day and equal the day in `source_file`
   (the reviewer's `2024-01-03` vs `ais-2024-01-02.csv.zst` and `2024-99-99` cases are
   rejected). A source day that differs from the event day is still accepted.

`tests/test_close_pairs.py` has 61 tests on synthetic fixtures:
- The covering matches an independent brute-force oracle exactly across the equator, mid and
  high latitudes, within 0.01 degrees of both poles, the antimeridian, band and cell edges,
  time-bin edges and mixed evidence.
- Inclusive threshold tests.
- Contact-break and no-bridging fixtures.
- Cross-midnight and short-window parity.
- A 200-vessel single bucket returns all 19,900 pairs.
- An end-to-end path from `adapt_row` → `position_view` → contacts.

Each of 28 deliberate mutations made the suite fail. Twelve target the review fixes:
- tolerance counted as gap
- span taken from the evidence extent
- report anchors swapped
- carrying only this window's fixes
- reach too short
- MMSI pattern relaxed
- provenance hex checks removed
- snapshot not required
- date unchecked
- multiplicity unchecked
- source day not parsed as a calendar date
- source_file/source_date agreement unchecked

The other 16 are the earlier covering, stitching, boundary and unknown-evidence mutations.

One-day silver reader and day run (PR #54, branch `t2/gs-07-silver-day`; **run once on YARN**,
see below). GS-05 now persists one `silver/positions` day on HDFS (PR #49:
2024-01-02, 7,292,731 rows, YARN app `_16250`). This adds:
- `close_pairs_silver.select_fixes` (Spark): requires the frozen 15-column positions schema
  and a UTC session; fails closed on rows from another day, sub-second times or mixed
  snapshots; keeps rows inside the study box widened by the contact radius whose speed could
  still form a contact (missing/NaN SOG kept, as in the reference screen); formats
  `event_time_utc` on the JVM in UTC (collecting a `TimestampType` into Python goes through
  the host timezone); fails the whole day over `encounter_silver_max_rows`; then passes every
  collected row through `fix_from_position`. The three selection counts and the row cap come
  from one aggregation scan; if the collected rows differ from that count (the input changed
  between scans), the day fails closed.
- `close_pairs_day`: `run_day` over contiguous windows with carry (open segments at the end
  of the day are reported `open`; window length does not change the result), `parity_window`
  against an all-pairs oracle (fails closed over `encounter_parity_max_fixes` rather than
  sampling), `busiest_window`, an identifier-free `summarize` and private `segment_record`s.
- `scripts/gs07_silver_day.py` and `scripts/run_gs07_silver_yarn.sh`: one bounded day and
  region on YARN; an identifier-free receipt plus a private events file (never committed),
  no overwrite, nonzero exit on parity failure, and a saved `yarn application -status`.
- Whole-day parity (PR #66, branch `t2/gs-07-parity-windows`; **run on YARN, see the second
  run below**): `close_pairs_day.day_parity` compares every
  contact held in a `run_day` result's segments with `_sweep`, a time-ordered oracle over all
  fixes that uses no spatial grid, time bins, windows or carry. Sorting only skips pairs that
  fail `|dt| <= tolerance`, and a test shows it equals the literal all-pairs oracle, including
  at exactly the tolerance. Equal means no missing, invented or double-counted contact, and
  the per-window profile counts sum to the number the segments hold (an aggregate check: a
  +1/-1 shift between two windows would not be detected).
  Review on #66 added two fail-closed guards. (1) Both oracles (`_sweep` and the busiest-window
  `_brute`) use `_oracle_eligible`, an eligibility rule written independently of
  `close_pairs.screen_fixes` and tested equal to it on every kind of value. A shared screen
  that silently dropped one valid vessel used to leave both parity checks equal with zero
  segments; now both fail. (2) Both checks raise on repeated row keys before comparing,
  because sets of row-key pairs would merge distinct contacts; the driver then exits nonzero
  without writing a receipt or events. This checks window boundaries and
  stitching, not just the covering. The driver records it as `day_parity` (with its time in
  `seconds.day_parity`) and fails unless both it and the busiest-window `parity` pass. A
  synthetic day at the real scale (174,026 fixes, 397 vessels clustered at berths) took about
  10 s on a laptop for 21.2 M pair checks and 614,354 contacts. There is no budget cap: the
  cost grows with fixes per tolerance interval and is reported as `pair_checks`.
- Tests: 25 pure-Python (`tests/test_close_pairs_day.py`) and 18 Spark
  (`tests/test_close_pairs_silver.py`, in `make test-spark` / hosted `spark-parity`), run
  locally on PySpark 3.5.3 with JDK 11. Each of 40 deliberate mutations of the reader, day
  run, whole-day oracle, its guards and driver made them fail, with an unmutated control passing. Five more pure-Python
  tests pin the committed receipt (below): paired with its saved YARN status, bound to the
  GS-05 day's row count and snapshot, internally consistent, current with config, and
  identifier-free. Each of 10 edits to copies of the receipt/status made them fail.

**YARN run, 2024-01-02, NY Bight (2026-12-12).** Run by T2 on NYU Dataproc from code
`7284855`, as `application_1788279331828_16481` (`master=yarn`, Spark 3.5.3, 4 executors x 2
cores requested by the runner; the saved `yarn application -status` reports FINISHED/SUCCEEDED; 45.8 s in the driver:
28.1 s read and select, 15.5 s day run). Input: the PO-made, ACL-restricted read-only copy of
the GS-05 #49 positions day (`hdfs:///tmp/ghost-ships-share-sn4272-vv2466-2024-01-02/positions`;
the PO checked all 17 Parquet part-file checksums against the original). The receipt binds it
to #49: 7,292,731 input rows, snapshot `99d28685…`.
- Selection: 243,714 rows in the widened box; 69,688 known-fast dropped; 174,026 fixes from
  397 vessels collected (cap 1,000,000).
- Day run (24 one-hour windows): 8,650,048 comparisons, 4,230,846 candidate pairs, 364,099
  exact contacts, largest bucket 55 fixes.
- 19,168 segments: 494 `candidate` (supported span >= 2 h; min 2.02 h, median 3.45 h, max
  21.42 h), 18,211 `below_min_span`, 230 `unknown` and 233 `open` at day end. 238 segments
  carry `unknown` evidence, all for missing SOG. All 19,168 touch the core box.
- Parity on the busiest 10-minute window (16:00-16:10 UTC, 1,429 fixes): bucketed and
  all-pairs contacts are both 3,130; 0 missing, 0 extra.
- Evidence: `docs/gs07_silver_day_yarn_run.json` (receipt, byte-identical to the cluster
  output) and `docs/gs07_silver_day_yarn_status.txt`. The segment file (MMSIs, events sha256
  `4f661a14…`) stays in the runner's private cluster home and is not committed.
- The committed receipt says `gs07_silver_day_ok_pending_yarn_status`: the string the driver
  at `7284855` wrote. It is left verbatim. It means the receipt does not self-certify; the saved
  status file is what shows SUCCEEDED, and `CommittedYarnRunTests` checks the pairing. Later
  drivers write `gs07_silver_day_ok_pair_with_yarn_status`, which says the same thing more plainly.
- The receipt's `audit` is empty because rows Spark drops as too fast never reach the
  Python screen; they are counted in `selection.sog_ineligible` instead.

**Second YARN run, same day, whole-day parity (2026-12-13, PR #66).** Run by T2 from code
`f52bdd9` (with both review guards) on the same restricted copy, as
`application_1788279331828_16555` (`master=yarn`, Spark 3.5.3; saved status
FINISHED/SUCCEEDED; 75.1 s in the driver: 30.1 s read and select, 15.2 s day run, 27.6 s
whole-day parity). It replaces an earlier run of the same day from `d031f67`, before the
guards (`application_1788279331828_16545`), whose receipt differed only in application id,
code sha and timings.
- `day_parity` over all 174,026 selected fixes: 20,977,459 pair checks; the time-sweep oracle,
  the segments and the summed per-window profiles each hold 364,099 contacts; 0 missing,
  0 extra, 0 duplicates. Both guards passed: row keys are unique, and the oracles' own
  eligibility kept every fix the shared screen kept. Window boundaries, carry and stitching
  lose or invent nothing on this day.
- Every other field matches the first run: selection, summary (19,168 segments, 494
  `candidate`), busiest-window parity (3,130 = 3,130), thresholds, config hash and events
  sha256 `4f661a14…`, so the code changes between `7284855` and `f52bdd9` changed no result.
- Evidence: `docs/gs07_silver_day_parity_yarn_run.json` (byte-identical cluster output) and
  `docs/gs07_silver_day_parity_yarn_status.txt`; the events file stays private on the cluster.
  `CommittedWholeDayParityRunTests` (7 tests: the 5 above re-run against this receipt, one
  overridden for its status and code, plus whole-day parity and reproduction of the first run)
  pins it; each of 10 edits to copies of the receipt/status made them fail.

Carried forward, outside GS-07's acceptance:
- One real day only. Whole-day parity holds on it (second run below); it shows the search
  equals an exact oracle, not that the detector is accurate.
- The core box includes New York Harbor and port context is `unknown`: long, slow contacts are
  likely berthed or anchored vessels. The 494 are proximity candidates for review, not
  encounters, transfers or intent.
- That every segment touches the core box is measured, not explained (the margin is ~500 m).
- One region (NY Bight) and one day only; the close-pair search runs on the Spark driver in
  pure Python, not distributed.
- No stable event IDs (GS-05 contract).
- `duplicate_multiplicity` is validated but unused: duplicate rows each count as a contact,
  which raises the contact count but not the supported span.
- Port context is `unknown` on every segment: the GS-03 Principal Ports layer is registered
  but not yet wired in.
- The bounded gap is deliberately strict. With asynchronous reports it can split pairs whose
  per-vessel gaps are just under the limit.
- No sensitivity sweep.
- No dev-month run. `docs/course_alignment.md` plans close-pair candidates over the dev month
  for Q2. That needs more published GS-05 days and is not a GS-07 gate.
- Not on the U1 map. The GS-17 close-pair map slice shows it (in progress; see the GS-17 section).

Nothing here measures detector accuracy, and a candidate segment is proximity only.

## GS-17 — in progress (T2): close-pair map slice toward U2

Started on the PO decision on #18 (2026-12-14): GS-17 is `in_progress` for this slice only, and
GS-17 completion stays gated on the full U2–U4 ladder (GS-09 and GS-10 included).
- `ghost_ships.ui.close_pair_display` re-derives, for each GS-07 segment, the two **observed**
  fixes of its closest contact and one `[seconds, metres]` separation point per contact. Each
  record repeats the segment's events fields and a `segment_key` (SHA-256 of its exact
  `events.jsonl` line), and the module fails closed when a contact row is missing, the contact
  count differs from `n_contacts`, or the recomputed closest separation differs from
  `min_dist_m`.
- `scripts/gs07_display_extract.py` (Spark) re-reads a silver day with the GS-07 reader and
  re-runs the day. It writes nothing unless the re-derived segments serialize to the reviewed
  `events.jsonl` digest, so the GS-07 evidence is unchanged; it writes no events file. Outputs:
  a private display file (MMSIs, mode 600) and an identifier-free display receipt.
- `ghost_ships.ui.close_pair_snapshot` / `scripts/build_close_pair_snapshot.py` check the display
  file against its receipt and the reviewed GS-07 receipt (digests, events count, snapshot,
  config hash, region (the extract's newer code is recorded, not required to match; the events digest binds it), per-status counts, whole-day contact total, record shape, unique
  keys). `PILOT_SAMPLE` needs both receipts to be the committed files with the reviewed digests
  pinned in `ANCHOR`; otherwise the snapshot is `UNVERIFIED_RUN` under a red banner.
- Gap layer (PO decision on #18, option (b), with T1's two conditions): the reviewed U1 pilot day
  (2024-02-05), built by the unchanged U1 builder (`ghost_ships.ui.snapshot`, same evidence
  contract and `PILOT_ANCHOR` digest check). `close_pair_snapshot` only checks it is a U1 document
  of gap-detector events with loaded dispositions, and gives it its own banner ("Q1 gaps:
  2024-02-05 (pilot day; close pairs: 2024-01-02) — …"). Not used: 2024-01-02 gaps, whose four-week
  baseline (December 2023) is outside the data, so every gap would be `unknown`.
  `build_close_pair_snapshot.py` picks, by default, the pilot run whose events match U1's
  reviewed `PILOT_ANCHOR`; if none does, it uses the newest run with a warning, and that layer
  builds as `UNVERIFIED_RUN`.
- `dashboard/u2_close_pairs.html`: one layer at a time, chosen with the Detector filter; the other
  layer is never drawn, and the banner always names the active layer's day and provenance.
  Close pairs: candidate view by default, all four statuses selectable and counted, separation
  chart. Gaps: every loaded disposition, `unknown` with its reason, censored listed without a
  position, endpoints only. At most `ui_max_events` markers per page with paging; every value
  escaped.
- Tests: `tests/test_ui_close_pairs.py` (display records, snapshot reconciliation and tamper
  cases, CLI, page copy, headless-browser default view/paging/escaping) and three Spark tests in
  `tests/test_close_pairs_silver.py`, plus a board status-line guard in `tests/test_doc_sync.py`.
  Mutation check: 34 deliberate mutations, re-run against the final code: 31 caught, 3 survivors judged not to be defects (an unbounded "next page", unreachable because the button is disabled on the last page; a page-side close-pair filter the builder already guarantees; a wording change in the not-loaded note).

**YARN display run, 2024-01-02 (2026-12-14).** Run by T2 from code `54cfde2` as
`application_1788279331828_16667` (`master=yarn`, Spark 3.5.3; saved status FINISHED/SUCCEEDED;
52.9 s) on the same restricted copy of the GS-05 positions day as the GS-07 runs.
- The re-derived segments serialized to the reviewed GS-07 events digest `4f661a14…`, so the
  extract describes exactly the reviewed segments; no events file was written.
- 19,168 display records: 494 `candidate`, 18,211 `below_min_span`, 230 `unknown`, 233 `open`
  (equal to the GS-07 summary); 364,099 separation points (equal to the whole-day parity
  contact total); 174,026 selected fixes; snapshot `99d28685…`; config hash `466568343ac0add1`.
- The private display file (MMSIs, sha256 `bbe589ee…`, 19.6 MB) stays on the cluster and in a
  git-ignored local path. Evidence: `docs/gs07_display_extract_yarn_run.json` and
  `docs/gs07_display_extract_yarn_status.txt` (verbatim), pinned in `close_pair_snapshot.ANCHOR`
  and by `TestCommittedDisplayRun`.
- Built locally with the reviewed U1 pilot run as the gap layer, both layers are `PILOT_SAMPLE`.
  In headless Chrome, on that verified build, the default view drew 494 candidate markers (cap 500); "all statuses" pages
  as 39 pages of at most 500; the gap layer drew 217 rows and 119 markers, as in U1.
- The real run exposed one builder mistake, fixed test-first: the builder required the extract's
  code sha to equal the GS-07 run's, but the extract necessarily runs newer code. The events
  digest is what binds the two; both code versions are now recorded.

Not done yet:
- The two layers are different days (close pairs 2024-01-02, gaps 2024-02-05). A same-day gap
  layer for 2024-01-02 would need December 2023 data for its baseline; that is not planned for
  this slice (T1: the 2023 file format is unchecked).
- Not U2 acceptance: no two-reviewer labelling or label export with sampling weights (GS-10), no
  dev-month output, one day and region only.

### GS-07 review units for GS-10 (T2 slice of GS-17; rules agreed on #11)

Seshank (T5) agreed on #11 to the GS-07 grouping proposed there (and Aleena's matching GS-06 one).
- `ghost_ships.detectors.close_pairs_review` consumes GS-10's `validation.development` inventory
  of a reviewed GS-07 segment file and returns manifest-ready units (`id`, `group`, `vessels`,
  `slice`, `stratum`) plus a private member list. Rules: one unordered pair's segments join while
  each next starts within `validation.review_unit_gap_minutes` (60) of the run's latest end;
  flagged = any `candidate` (`all_candidate`/`mixed` × span band × cluster degree); N1 = all
  `below_min_span` with grouped extent >= `encounter_min_hours`; excluded and counted:
  `abstention_only`, `censored_open`, `contains_abstention`, `short_proximity`,
  `outside_slices`, `straddles_slice`.
- `scripts/gs07_review_frame.py` checks the segment file against the reviewed receipt (through
  GS-10's inventory), then writes the frame once, owner-only, and an identifier-free summary.
- Reviewed 2024-01-02 day (`docs/gs07_review_frame_2024-01-02.json`, one `development` window):
  19,168 segments -> 4,556 units; 410 flagged (211 all-candidate, 199 mixed; span 211 / 147 / 52;
  degree 11 / 43 / 356) and 385 N1 in the frame; 3,473 short proximity, 195 containing an
  abstention, 55 censored and 38 abstention-only excluded. Sensitivity: 30 min -> 5,402 units
  (415 flagged), 120 min -> 3,682 (407).
- Correction: the counts first posted on #11 came from an ad-hoc script that measured the gap
  from the last-sorted segment's end, not the run's latest end. Overlapping segments of one pair
  (confident and unknown evidence are stitched separately) made it split more: 4,573 units and
  411 flagged instead of 4,556 and 410. The committed code is the rule as stated; #11 is corrected.
- Not done: N2 threshold near-misses (needs a detector re-run on the fix packet); no frozen
  calibration/holdout windows, rubric or reviewers (GS-10); nothing labelled. The shared key
  `review_unit_gap_minutes` needs the PO's approval.

### GS-06 review units for GS-10 (T1 slice; rules agreed on #11)

Seshank (T5) agreed on #11 to the GS-06 grouping proposed there; this is the GS-06 twin of
`close_pairs_review`.
- `ghost_ships.detectors.coverage_gaps_review` consumes GS-10's `validation.development`
  inventory of the reviewed GS-06 events (canonical-digest mode against `docs/q1_month_run.json`)
  and returns manifest-ready units (`id`, `group`, `vessels`, `slice`, `stratum`) plus a private
  member list.
- Eligible gaps follow the month report's `counted` rule per event: `final`, both endpoint
  positions inside the core box. Censored, position-less and outside-core events are counted at
  event level and never reviewed as negatives.
- One vessel's eligible gaps join while each next starts within
  `validation.review_unit_gap_minutes` (60) of the run's latest end.
- Flagged = any `supported` member: `all_supported`/`mixed` × `stationary`/`moving`
  (`validation.review_stationary_max_km`, 0.1) × the longest supported member's duration
  (1-3 h, 3-12 h, 12-24 h). U1 = all members `coverage_drop` (the miss audit of an outage
  attribution).
- Excluded and counted: `outside_slices` and `straddles_slice` (checked first, so a
  baseline-day unit is never called an abstention), then `abstention_only` and
  `contains_abstention`.
- `scripts/gs06_review_frame.py` checks the events against the reviewed record through GS-10's
  inventory, then writes the frame once, owner-only, and an identifier-free summary.
- February run (`docs/gs06_review_frame_2024-02.json`, one `development` window Feb 1 to Mar 1):
  15,808 events; 10,278 eligible gaps (911 censored, 4,618 outside the core and 1 without a
  position excluded); 7,805 units, of which 3,350 start in February. Frame: 2,691 flagged
  (2,527 all-supported, 164 mixed; 2,267 stationary, 424 moving; 460 / 1,284 / 947 by duration
  band) and 17 U1. Excluded: 632 abstention-only, 10 containing an abstention, 4,455 outside the
  slice (January baseline days). Sensitivity: 30 min -> 3,615 units (2,846 flagged), 120 min ->
  2,946 (2,398).
- Correction to #11: the counts first posted there (3,400 units at 60 min from 4,593 gaps) came
  from an ad-hoc grouping of the month's counted gaps only. The committed rule groups every
  eligible gap, so 139 February gaps that continue a unit begun on a January baseline day fall in
  `outside_slices` with that unit: February units hold 4,454 of the 4,593 counted gaps.
- Not done: U2 (30-60 min sub-threshold silences) needs a re-run of gap extraction on the
  receipts; no frozen calibration/holdout windows, rubric or reviewers (GS-10); nothing
  labelled. The shared key `review_stationary_max_km` (0.1) was approved by the PO on #97.

### GS-06 sub-threshold controls, U2 (T1 slice; PO item 7 and strata declared on #11)

The PO approved 30-60 min silences as a separate T1 slice on #11 (item 7): tests first, no change
to the 60-min detector default, strata declared before counting. The declaration was posted on
#11 before any count; this slice implements it as written.
- `coverage_gaps_review.build_subthreshold_frame` reads a GS-10 inventory of a GS-06 run whose
  only config change is `dark_gap_min_minutes: 30`. Silences of 30 to under 60 min are
  candidates; a silence under 30 min means it is not such a run, and nothing is built.
- Eligibility is the frame's own: `final`, both endpoint positions in the core box. Censored,
  position-less and outside-core silences are counted at event level and never reviewed.
- One vessel's eligible sub-threshold silences and all its silences of 60 min or more (censored
  ones block from their start) are grouped by `review_unit_gap_minutes` (60). Slices come first
  (`outside_slices`, `straddles_slice`, from the sub-threshold silences' own extent); then a unit
  holding any silence of 60 min or more is excluded as `touches_60min_gap`, so no vessel-time is
  reviewed in both frames.
- Strata (4): `unflagged:subthreshold|{stationary|moving}|{dur_30-45m|dur_45-60m}`, stationary
  when every member's endpoints are at most `review_stationary_max_km` (0.1 km) apart, band by the
  longest member. Coverage status is not a stratum and no flagged unit is relabelled.
- `scripts/gs06_review_frame.py --subthreshold` checks the events against the 30-min run's own
  record and refuses one whose `config_hash` is not the shared config's with only
  `dark_gap_min_minutes` at 30 (`103f1a7a9ad134a5`). The shared default stays 60
  (`00172a02a29e41bf`).
- Tests (`tests/test_coverage_gaps_review.py`, 11, observed failing first): declared strata,
  joining regardless of coverage, exclusion by a 60-min or censored silence, event-level
  accounting, manifest-shaped units with inventory refs, slices first, refusal of a non-30-min
  run, bad rules, identifier-free summary, unchanged default, and a CLI refusal of the 60-min
  record. 15 planted bugs, all caught.
- Not done: no real counts. The February 30-min re-run was released on #11 (next section) and has
  not run yet. Calibration slice only.

### GS-06 U2 re-run tooling (T1; PO release on #11, 2026-12-14)

The PO released one February 2024 re-run at `dark_gap_min_minutes: 30`, calibration slice only
([#11 release](https://github.com/shaahid-ahmed/ghost-ships/issues/11#issuecomment-7709778613)): reuse the reviewed February inputs byte by byte, do not re-stage raw,
write a new record and never `docs/q1_month_run.json`, and keep it refused as a GS-14 month. The
existing tools could not do that (the runner always staged raw into its new root; the only record
writer was `--write-doc`), so this slice adds:
- `q1_month.py respec --spec docs/q1_month_spec_2024-02.json --dark-gap-min-minutes 30 --out S`:
  the reviewed spec with only the threshold and its hash changed (`103f1a7a9ad134a5`); same days,
  files, SHA-256s and snapshot; nothing downloaded. The reviewed spec must still match its own
  config hash and snapshot; `provenance.derived_from` names it and its SHA-256.
  Before it writes anything (#113 review: check before the 11.7 GB re-hash and the YARN job), it
  refuses a threshold that is not below the reviewed default (only a sub-threshold control is
  released) and any source but the committed `docs/q1_month_spec_<month>.json`, byte for byte,
  whose SHA-256 is the `receipt.spec_sha256` of the passed month record `docs/q1_month_run.json`.
- `run_q1_spark_yarn.sh --reuse-raw hdfs://.../month-202402a/raw`: nothing fetched from NOAA and
  nothing uploaded, but a real read: every file is streamed from HDFS to the client and re-hashed
  against the spec before Spark starts (February: 57 files, 11,744,318,085 bytes; `hdfs dfs
  -checksum` is not SHA-256), and the Spark job reads and hashes the same bytes again. A missing
  file stops the run as "blocked" and any byte difference stops it to be reported. The runner now
  runs on bash 3.2 (macOS): `mapfile` is replaced by a read loop over a listed-days file, and a
  spec that cannot be listed stops the run. The runner record says `raw_reused_from` and lists each day's
  `read_from` with the check it really ran; `q1_yarn_parity` accepts that form only (another run's
  HDFS raw, not under the new root, no `uploaded_as`).
- `q1_month.py report --record-out R --spec-out S`: only for a derived spec; writes the report as
  a new write-once record labelled `record_kind: threshold_rerun`, `gs14_month: false`, with
  `derived_from`, plus the exact spec. It refuses the reviewed record and spec paths (even if
  absent), existing files and any failed check. Inside `docs/` it writes only the canonical
  `q1_month_run_<month>_dark_gap_<m>.json` / `q1_month_spec_<month>_dark_gap_<m>.json`. With no 30-min pilot run the record is
  `incomplete` by design; `--write-doc` refuses a derived spec. The spec it came from must be the
  committed `docs/q1_month_spec_<month>.json` with the SHA-256 `derived_from` names, and the
  derived spec must equal it except the threshold, its hash and provenance (#113 review). The spec
  and the record are written together: if the record cannot be written, the spec is removed.
- `gs14_completeness.check_run` refuses a `threshold_rerun` record by its kind, on top of the
  status and config-hash reasons.
- Tests (`tests/test_q1_threshold_rerun.py`, 24, observed failing first; the runner runs against
  stand-in `hdfs` and `spark-submit` with `mapfile`/`readarray` disabled, as on macOS bash 3.2, and
  a scan refuses bash-4-only constructs): respec changes only the threshold and refuses bad
  requests; write-once CLI; reused-raw runner records accepted and eight wrong claims refused;
  staged runs unchanged; the record is written once, labelled, beside the exact spec, never over the
  reviewed files, never after a failed check, never from a spec that is not the committed reviewed
  one with only the threshold changed (eleven cases), and never leaving a spec without its record;
  GS-14 refuses it; the runner reads in place, stages nothing, stops on a byte difference, a
  missing file or an unreadable spec and refuses bad `--reuse-raw` paths; respec refuses a
  non-lower threshold and every source but the committed reviewed spec (six cases), and inside
  `docs/` only the canonical names are written. 35 planted bugs, all caught. The first version (a371fd6) failed four runner tests on macOS bash 3.2 (`mapfile`), which
  CI's bash 5 did not show; caught in review.
- Capacity before launch (#11 item 5), measured 2026-12-14: `hdfs dfs -count -q /user/ak12486_nyu_edu`
  15,156,088,449 bytes used of a 536,870,912,000-byte quota; `hdfs dfs -df /` 1,412,694,687,744
  bytes available (63% used). The February raw (`month-202402a/raw`) holds its 57 files,
  11,744,318,085 bytes. Re-checked at launch.
- Not done: the run, its record and the identifier-free U2 summary (next PR). Not capacity
  evidence for the full year and not a release for any other month (#11 items 7-8).



### GS-06 U2 February 30-minute re-run and frame (T1; PO release on #11, 2026-12-14)

The one run the release allowed, made with the #113 tooling; no other month and no default changed.
- Spec: `q1_month.py respec --spec docs/q1_month_spec_2024-02.json --dark-gap-min-minutes 30`:
  config hash `103f1a7a9ad134a5` (from `00172a02a29e41bf`), 57 days, same files, SHA-256s and source
  snapshot `9624f0725a9aa26cf8ed0ac75278fa8892311a17b7d06d319ce0f610a3c32877`; spec sha256
  `ecf15bdfe800b4733ce81d8634e401b87d5bb9e1d1b0efdee13d071b2b751eee`.
- Capacity at launch (#11 item 5), read on the master just before: `hdfs dfs -count -q
  /user/ak12486_nyu_edu` 15,180,175,127 B used of 536,870,912,000; `hdfs dfs -df /`
  1,399,825,534,976 B available, 63% used.
- Run: `run_q1_spark_yarn.sh --reuse-raw .../q1-spark/month-202402a/raw --root
  .../q1-spark/feb-2024-dg30-20261214 --executors 4 --executor-memory 2g` (the reviewed February
  settings). All 57 raw files (11,744,318,085 B) were streamed from HDFS and matched the spec before
  Spark started; nothing was fetched or uploaded. YARN `application_1788279331828_16871`: FINISHED,
  SUCCEEDED, 1,712.3 s wall, 21,043,572 MB-seconds.
- Record: `report --record-out docs/q1_month_run_2024-02_dark_gap_30.json --spec-out
  docs/q1_month_spec_2024-02_dark_gap_30.json` (record sha256
  `c99caacccdd44d12e2e32e8c671e599b961fb28664b693561d2b9fb187f1492a`). All 16 checks pass; 25,651
  events, every one in one accounting bucket; 6,411 counted gaps (4,769 `supported`, 145
  `coverage_drop`, 1,497 `unknown`, unknown fraction 0.2335). Status `incomplete` (exit 3), missing
  only `pilot_run`: there is no 30-minute pilot, by design. `gs14_completeness` refuses the record for
  four reasons (threshold re-run, not passed, no preselected pilot day, another config);
  `docs/gs14_completeness_2024.json` is unchanged.
- Frame: `gs06_review_frame.py --subthreshold --record <the record> --slices` one `calibration`
  window (2024-02-01 to 2024-03-01, the record's region). 724 unflagged units holding 949 silences of
  30 to under 60 min: stationary 30–45 min 465, stationary 45–60 min 181, moving 30–45 min 46, moving
  45–60 min 32. Excluded (summary `excluded`): 365 touching a gap of 60 min or more, 3,755 outside the window.
  Summary (identifier-free) committed as `docs/gs06_u2_subthreshold_frame_2024-02.json` (receipt
  `5155f972…`). The private frame (MMSIs, sha256
  `42c7f3d23e976b3b71cc9312f3796f5f8ec75cff1bf501a0ad5edec93534178f`) and the record were handed to
  GS-10 in an owner-only HDFS folder with a one-user read ACL; the ACL is removed once copied.
- Not: pooled with the 60-minute strata, a GS-14 month, a detector accuracy result, capacity
  evidence for the year, or a release for any other month. No labels exist yet; the draw and the
  review are GS-10's.

### GS-14 one record per month (T1; PO review on #113, 2026-12-14)

`q1_month.py report --write-doc` wrote every month to the single constant `docs/q1_month_run.json`
with no month or existence check, so the first March report would have replaced the reviewed
February record, the only accepted run in `docs/gs14_completeness_2024.json`. The PO asked for this
before any Mar-Dec run reaches its report step. `write_month_doc` (called by `--write-doc`):
- writes `docs/q1_month_run_<month>.json` (`month_record_path`) and the exact spec bytes to
  `docs/q1_month_spec_<month>.json`, for a passed report only;
- refuses: the month that `docs/q1_month_run.json` already records (it stays February's reviewed
  record; an unreadable one stops the write), an existing record (write-once; opened with `x`, so
  one created after the check is not replaced either), a record file that holds another month, an
  existing spec with different bytes (an identical spec is kept and never rewritten), a month that
  is not a literal `YYYY-MM`, and a receipt whose `spec_file` is not the month's spec;
- writes the spec and the record together or not at all (a spec it created is removed if the
  record cannot be written); after a passed report a refusal exits 2.
`gs14_completeness.py` already takes one `--run RECORD SPEC` pair per month, so March is checked as
`--run docs/q1_month_run.json docs/q1_month_spec_2024-02.json --run docs/q1_month_run_2024-03.json
docs/q1_month_spec_2024-03.json`. Tests (`tests/test_q1_month_record_path.py`, 13, observed failing
first, including the CLI on a synthetic passed run): 15 planted bugs, all caught. No run or record
in this slice.


### GS-14 one pilot summary per month (T1; PO note on #117, 2026-12-14)

`q1_pilot_run.py --write-doc` (both the full run and `--from-run`) wrote every pilot to the fixed
path `docs/q1_pilot_summary.json`, February's reviewed pilot (2024-02-05) and the U1 snapshot's
trusted summary, with no existence or month check: the same defect #117 fixed for month records.
`write_pilot_doc` writes `docs/q1_pilot_summary_<month>.json` (`pilot_summary_path`), aggregate only
and without the private `run_dir`, opened with `x` (a file that appears after the check is not
replaced). It refuses an existing file, the month the reviewed `docs/q1_pilot_summary.json` records
(an unreadable reviewed file stops the write) and an evaluation date that is not a real ISO date;
a refusal exits 2. The GS-14 evidence for a month is still the month record's own `pilot_run` block;
the Mar–Dec pilots released on #15 do not use `--write-doc`. Tests
(`tests/test_q1_pilot_summary_path.py`, 9, observed failing first, including the `--from-run` CLI):
12 planted bugs, all caught. No pilot run or summary in this slice.

### U2 labelling workspace (GS-17; format and PO decisions on #11)

PO answers on #11 (2026-12-14), with T5 aligned: a calibration mode with its own seed; reason
codes as a list plus a note, joined into `resolve`'s reason; full blinding for flagged and
unflagged review; a thin T2 merge; holdout gated by `docs/gs10_approved_manifests.json`.
- `ghost_ships.ui.review_u2`: `calibration_draw` (largest-remainder allocation over the frame's
  strata, `sampling.draw_sample` with a seed that must differ from `sampling_seed`; refuses
  holdout units), `load_review_set` (calibration record, or a GS-10 manifest only if
  `manifest.read` reproduces it, it is `ready_for_owner_review` with a draw, and the PO listed its
  fingerprint), `build_bundle` (drawn units only; observations per member segment; no stratum,
  flagged/detector status, evidence label or degree; hash order), `merge` (two reviewers, exact
  coverage, protocol codes, same bundle hash, adjudicator not a reviewer; GS-10's `resolve`,
  `agreement_rate`, `weighted`; unresolved disagreements leave `needs_adjudication`).
- `dashboard/u2_review.html` and `scripts/u2_review.py` (`draw`, `bundle`, `merge`).
- Real calibration round from the 2024-01-02 development frame with the example protocol: 50
  units (30 flagged over 10 strata, 20 N1), 466 segments; headless Chrome: one reviewer labelled
  all 50 by keyboard and exported 50 votes; no blinded field on screen. Proportional allocation
  left 8 small flagged strata (14 units) undrawn: with 18 flagged strata and 30 draws, GS-10 may
  prefer fewer strata (asked on #93).
- Tests: `tests/test_u2_review.py`, 25, observed failing first. 31 mutations: 26 caught; 5
  equivalent, each caught by a later check (manifest status vs. draw, which `prepare` only sets
  together; unit-in-draw and label checks behind the coverage check and `resolve`; the
  same-reviewer check behind `resolve`'s two-reviewer rule; label-button gating behind `edit`'s
  reviewer check).
- Not done: real reviewers, GS-10's frozen rubric/codes/reviewers (the protocol file is an
  example), holdout (no manifest approved). Not U2 acceptance yet.

## GS-12 — completed (T2)

Completed on the product owner's decision on #13 (2026-12-12): the one-day pilot map meets
the GS-12 acceptance text as written; multi-day / dev-month views move to GS-17.

U0 synthetic-fixture review page exists. U1 (pilot map) merged via PR #33 and
is backed by a genuinely produced detector run, not hand-written records:

- `ghost_ships.ui.snapshot` / `scripts/build_ui_snapshot.py` read one finished GS-06 run
  (`events.jsonl` + `summary.json`). They fail closed unless the event count, source snapshot,
  detector version and config hash agree, `q1_pilot.summarize` reproduces the run's `in_study`
  block, and every event is shaped exactly as the gap detector emits it (PR #33 re-review): its
  id recomputes from the run's detector, version, config hash, source snapshot, MMSI and gap
  start; its `evidence_refs` are exactly the detector's `heard_at:<mmsi>:<epoch>` refs for that
  window; censored events have no `window_end` and no geometry; any geometry is exactly two
  finite in-range numeric `[lon, lat]` endpoints; limitations equal the detector's own caveat.
- Provenance (PR #33 review): internal consistency is not provenance. The label `PILOT_SAMPLE`
  ("real NOAA AIS") requires every link of the source chain to pass: the raw files on disk hash
  to the run's per-day `source_sha256`; the latest ingest-manifest row for each day is
  `complete`, from the NOAA source URL, with that hash; the hashes cover exactly the run's days
  and recompute its `source_snapshot`; and the run matches the expected pilot summary, which
  must be the committed trust anchor `docs/q1_pilot_summary.json` itself, with exactly the
  reviewed content digest pinned in `snapshot.PILOT_ANCHOR` (check `trusted_summary`); and the
  run's whole `events.jsonl` must have the pinned digest of the pilot's events (check
  `pinned_events`), so no event field — end time, endpoint, anything — can be edited under the
  real-data label. A caller-supplied `--expected-summary` (even an identical copy) or a locally
  edited anchor file yields `UNVERIFIED_RUN`. The digests live in reviewed code: this guards
  against changed data files, not changed code. Otherwise the snapshot is `UNVERIFIED_RUN` with the failing
  checks listed, and the page keeps a red banner. This is a local hash chain, not proof that
  the remote publisher is authentic. Every event gets the summary's disposition. Only evaluation-day events
  load; baseline-day events are counted in the manifest, not loaded.
- The manifest binds `events.jsonl` and `summary.json` by SHA-256 and states the display cap
  (`ui_max_events`, 500), truncation and the marker count. The snapshot is git-ignored
  (`dashboard/data/`) because it holds MMSIs.
- `dashboard/u1_pilot_map.html`: dependency-free SVG map with the Natural Earth 1:10m coastline
  clipped to the view (attributed; display only), the study core box, endpoint-only markers
  (no line through a gap), a gap-start time brush, detector/coverage/status/disposition filters
  and row↔map linking (explicit `aria-selected`/`aria-pressed` true/false). Every evidence
  panel shows a fixed "Candidate for human review only" disclaimer that no data can change. It
  escapes every snapshot value it inserts as HTML (coordinates included), so a hand-edited
  snapshot renders as text, not markup. It counts drawn markers against the manifest and turns the banner red on a mismatch. Without a
  snapshot it shows "NO SNAPSHOT LOADED" and no data. `make ui` binds to `127.0.0.1`.

Measured on 2026-12-04, rebuilt 2026-12-06 (verified source chain: all seven provenance checks
pass, and all 2,640 run events pass the per-event checks; an identical copy of the committed
summary at another path is labelled `UNVERIFIED_RUN`). A second `scripts/q1_pilot_run.py` replay
on 2026-12-06 produced a byte-identical `events.jsonl` (SHA-256 `2e426f8d…`), which is what makes
pinning its digest sound; that replay also builds as `PILOT_SAMPLE`, and moving one real endpoint
by 0.001° makes it `UNVERIFIED_RUN`. The five source days re-downloaded with SHA-256 matching
`docs/q1_pilot_summary.json`. A fresh `scripts/q1_pilot_run.py` reproduced the committed summary
exactly (source snapshot, 2,640 events, in-study block). The snapshot holds 217 evaluation-day
events: 94 in study, 25 with an endpoint outside the core, 98 censored. 119 markers; the 2,127
baseline-day and 296 other-day censored events are counted, not loaded. Headless Chrome
rendered "markers drawn: 119 = manifest 119".

Tests: 63 (`tests/test_ui_snapshot.py`, `tests/test_ui_u1.py`), synthetic runs only. Four
headless-Chrome tests (skipped when no Chrome/Chromium is installed) check row↔marker selection
by click, Enter and Space, the selected-row styling, the disclaimer, and the red/normal banner
for unverified/verified snapshots, and that injected markup in a hand-edited snapshot renders
as text. Each of 14 builder mutations, 14 mutations of the first review fixes, 14 of the
second-round fixes and 6 of the digest pinning made the suite fail (two further mutants were equivalent: a redundant
`isfinite` was removed; escaping inside the "counts match" branch cannot change output).

Limits of the delivered U1 (carried to GS-17 where they are scope):
- One evaluation day and one region. Multi-day / dev-month views, and how to display the
  February run's 4,593 in-study gaps against the 500-event cap, are GS-17 scope.
- Gap detector only. GS-07 close-pair events are not in U1; the GS-17 close-pair map slice
  shows them on a separate page (in progress).
- The browser tests run only where Chrome/Chromium is installed; elsewhere they are skipped.
- The dashboard stub `dashboard/app.py` still fails fast; U1 is a static page.
- The pinned digests cover exactly this pilot. A new pilot run (other day, region, detector
  version or config) builds as `UNVERIFIED_RUN` until its digests are reviewed into
  `PILOT_ANCHOR` together with its committed summary.

## GS-04 — completed (T3)

Authenticated v3 access, `:latest` resolving to v5.0, and complete pagination for gaps
(11,611 events) and encounters (9,394) were measured on 2026-11-28; port visits (1,078,333)
stayed partial. Review on PR #30 found unsupported claims, now fixed in the client and
withdrawn from the docs: encounter checks covered only one participant; the identity check
was an undated first-page field search; the v5.0 freeze was not enforced; pagination did not
compare entries with `total`; EEZ counts and NOAA presence were over-interpreted. The client
now pins and verifies `:v5.0`, fails closed on inconsistent pages, reports duplicates, checks
both encounter participants, and matches identities on dated `selfReportedInfo` records across
all result pages (pinned `public-global-vessel-identity:v5.0`; a capped search without a dated
match is inconclusive, never a non-match). Tiny authenticated run with the pinned client recorded 2026-12-07 (`--tiny`, 2024-01-01):
v5.0 reported for gaps, encounters and vessel identity; 3 pages × 2 per dataset with stable
totals (8,711 gaps, 3,082 encounters) and advancing offsets, intentionally not a full walk;
0 of 6 sampled events per dataset tagged US EEZ, which is not a negative finding; 5 of 5
sampled NOAA MMSIs had dated identity matches. A second review then required exact
dataset-identity checks, a mandatory identity-search version, vessel-search total
reconciliation (an empty page with a cursor fails) and explicit unknowns for missing encounter
partners; all are implemented with regression tests. `--tiny` was repeated with that client
at 16:48 UTC: status ok, exact dataset identity for gaps, encounters and vessel identity, all 5
identity searches reconciled with `total`, same counts as before; no live encounter-partner
lookup yet (no US-tagged encounter sampled). A third, self-review pass then added page
contiguity and a running-count bound to the event walk, a separate `ssvid_undated` identity
outcome, UTC parsing of identity dates, and a refusal to combine `--tiny` with options it
overrides; `--tiny` with that client (commit `9a7f141`) at 17:38 UTC held every check with the
same counts, superseding the 16:48 and 15:37 runs. A fourth, independent review then made the
probe report `partial`/`error` (exit 1) when any dataset fails, narrowed the encounters
fallback to unknown-dataset answers, rejected unpinned `--datasets` versions, recorded
`client_commit`/`client_dirty` in timestamped never-overwritten summaries, stated the US scope
(8456 + 8453; Alaska 8463 excluded to match NOAA), took `pagination_checks` from the checks the
client ran, and tightened identity date edges and UTC window buckets; a further pass made `ok`
also require a complete NOAA membership check, uncapped identity searches and a full identity
sample, and checks dataset identity and the running count on every page; these are unit-tested
(including end-to-end `main()` tests) and not yet run live. `configs/config.yaml` changes
`gfw_dataset_version` from `null` to `v5.0` with a comment; as a shared file it needs the config
owner's review, and the GS-04 status lines in `docs/tasks.json`, `docs/execution_board.md` and
`docs/data_dictionary.md` need the board owner's sign-off (both approved and merged in PR #30).
**Acceptance run** (2026-12-08 03:34 UTC, `--tiny`, from the merged client `c8f88d3`, clean tree,
recorded in the summary, committed as `docs/gfw_probe_acceptance_summary.json`, SHA-256
`166953b180a4713d…`, pinned by a test): status `ok`; exact v5.0 dataset identity on every page for gaps,
encounters and vessel identity; bounded paging held (8,711 gaps, 3,082 encounters, 6 fetched
each, 0 duplicate or missing IDs); 5 of 5 NOAA MMSIs with dated identity matches, 0 errors or
inconclusive. GS-04 acceptance is met; it supersedes the 17:38, 16:48 and 15:37 runs. Recorded
limits, not negatives: no live encounter-partner lookup yet (none sampled); NOAA lacks GFW's
satellite-reception variables. Still open beyond acceptance: region-filtered port-visit walk;
a full-window re-run with the fixed client before GS-10; GS-10 matching.

### January 2024 baseline source prep (T4; not a GS-14 run)

The GS-02 `file_name(date)` whitelist admits just 2023-12-04…2023-12-31 outside
2024; `file_url(date)` derives `csv2023` or `csv2024` after validation. The GS-02
planner, fetcher and manifest and GS-05 source-set URL check share it. The 2024
`year_dates()` enumeration and GS-14's 366 evaluation days do not expand.
The official December 2023 index lists all 31 daily archives; the pinned listing
and Dec 4/31 HEAD responses are in `noaa_listing_snapshot_2023_12.json`.
Bounded HTTP Range requests of **1 MiB compressed per file** on Dec 4 and 31
decoded 34,881 and 36,414 complete prefix records respectively. Their first
headers match the frozen 17 columns; the five defensive numeric-sentinel fields
had zero sentinel occurrences in these *prefixes* and blanks were present in
speed/course/heading (`gs14_dec2023_prefix_probe.json`). The zstd frames were
intentionally incomplete: no claim about whole-day sentinel prevalence, full
validation, or the 28 baseline files follows. No bulk download or YARN run was
made. T1's January template/pre-I/O validation is a separate PR; GS-14 remains
planned pending its capacity, per-owner consent, ACL and retention stop gates.

## GS-14 — planned (T1); completion checker ahead of the full-year run

GS-14 stays **planned**: it depends on GS-10 and GS-13, and no full-year run exists. This slice
adds the check the full-year claim must pass, so it is settled before the runs exist.

`ghost_ships.detectors.gs14_completeness` (CLI `scripts/gs14_completeness.py`) reads committed
GS-06 month runs, each a `yarn_month` report record plus its `q1_month_spec`, and nothing else:
no data, no cluster. A run counts only if all of these hold:
- the record passed with every check true, and its `receipt.spec_sha256` is the SHA-256 of the
  exact spec file given (the spec is parsed from those bytes);
- the snapshot recomputed from the spec's per-day hashes equals the spec's and the record's;
- record and spec agree on month, config hash, detector version and region;
- the evaluation days are the whole month and the baseline is the `coverage_baseline_days` days
  before it (28 today), read from `configs/config.yaml` rather than restated in code;
- the run's config hash equals the hash of that same config;
- the source days are exactly baseline plus evaluation days, each with a lowercase SHA-256.

Across counted runs there must be one detector version, config hash and region, and one SHA-256
per source day wherever it appears (and equal to an optional release manifest). The year is
`complete` only if each of the 366 days of 2024, Feb 29 included, is evaluated by exactly one
counted run. Otherwise it is `incomplete`, with the missing, duplicated and rejected days
listed: **a missing day blocks the full-year claim**. The verdict also records the boundary
context: January's December-2023 baseline days with their hashes, and each month's censored
events, including year-end censoring from the December run.

Evidence: 17 tests (`tests/test_gs14_completeness.py`) cover a synthetic complete leap year,
a missing month, a leap day dropped from a run, a month evaluated twice, runs outside 2024,
failed or edited records, snapshot/config/region/month disagreements, a wrong baseline,
malformed or extra source hashes, cross-run hash conflicts, the manifest check, CLI exit codes,
and the real February record. 21 planted bugs, one per rule, were each caught by the tests.
On the merged February run (`docs/q1_month_run.json` + `docs/q1_month_spec_2024-02.json`) the
committed verdict `docs/gs14_completeness_2024.json` (aggregate only) is: run accepted,
**29/366 days evaluated, 337 missing, status `incomplete`**, as it should be.

Not covered here: running the remaining eleven months (GS-13 capacity approval comes first),
the release-wide source manifest that `--source-manifest` would check against, and the
detector-output side of reconciliation beyond the per-run event accounting the record carries.

### January baseline input (T1; ingest contract agreed on #15, merged in #98)

January 2024's 28-day coverage baseline is 2023-12-04 to 2023-12-31. NOAA publishes those days
under `csv2/csv2023/` with the 2024 naming. Only the two sampled prefixes (1 MiB each of
2023-12-04 and 2023-12-31, `docs/gs14_dec2023_prefix_probe.json`, #98) are known to match the
frozen 17-column header; the other days and the complete files have not been validated. T4's
ingest and source-manifest side merged in #98 (`download.file_name` accepts 2023-12-04..2023-12-31
and 2024; `download.file_url` returns the per-year URL); this slice is the `q1_month.py` side.
- `make_template` builds each file entry from `dl.file_name(day)` and `dl.file_url(day)`; the
  evaluation month must be a literal `2024-MM`.
- `prepare` calls `check_template_days` after the config-hash check and before any disk or
  network work: evaluation, baseline and available days must equal those derived from the month
  and the template's (hash-checked) config, every day must pass `dl.file_name`, there is exactly
  one file entry per day, and each entry's name and URL equal the ingest's own. Nothing is
  rewritten.
- Tests (`tests/test_q1_month.py`, observed failing first): the January template (baseline from
  `csv2023/`, evaluation from `csv2024/`); February unchanged; a 29-day baseline (Dec 3) refused;
  months outside 2024 refused; `prepare` on January with a fake downloader, accepted by
  `q1_spark_yarn.check_spec`; 14 refused templates (Dec 3, 2023-01-01, a 2023 evaluation day or
  month, malformed or impossible day keys, a 2023 day at `csv2024/` and the reverse, a foreign
  host, another day's file name, a missing or extra entry, a dropped baseline day, a 29-day
  baseline with a recomputed hash), each with no download and no disk check; and a synthetic
  January run whose one gap starts at 00:30 on 2024-01-01 after a track heard since 22:00 on
  2023-12-31, counted on January 1 by the month report. 11 planted bugs: 10 caught; 1 equivalent
  (dropping the explicit per-day `file_name` call, which the name check repeats).
- Not done: no December files downloaded and no January run (GS-14 storage/access gates, #15).
  PO decision on #15: every evaluation month needs one preselected, independently run and
  reviewed pilot day inside that month. The 2024-02-05 pilot applies only to February; January
  without its own pilot is `incomplete`.

### Pilot days preselected (T1; PO rule on #15)

The PO decided on #15 that every evaluation month needs one preselected, independently run and
reviewed pilot day inside it; the 2024-02-05 pilot applies only to February. A pilot day only
counts as preselected if it is fixed before any month output exists, so:
- `scripts/gs14_pilot_days.py` reads the calendar and a seed only (no AIS data, detector output
  or run record). February keeps 2024-02-05; every other month's day is
  `month_days[int(sha256("gs14-pilot-v1|<seed>|<YYYY-MM>"), 16) % len(month_days)]`.
- Seed 6513 gives `docs/gs14_pilot_days_2024.json`: 2024-01-09, 02-05, 03-17, 04-17, 05-09,
  06-28, 07-16, 08-06, 09-02, 10-24, 11-14, 12-19. The file is written once (`O_EXCL`);
  `--check` recomputes it from its own seed and exits 1 on any difference.
- Tests (`tests/test_gs14_pilot_days.py`, 8, observed failing first): one day inside each month,
  February fixed, deterministic and seed-dependent, every day of a month reachable (incl.
  2024-02-29), no file read during selection, bad seeds refused, the committed file recomputes,
  edits caught by `--check`, write-once CLI. 7 planted bugs, all caught.
- Signed off by the PO on #15 (2026-12-14); see "Pilot days signed off" below. No pilot or month
  run yet (GS-14 gates). Enforcement: next section.

### Pilot-day enforcement (T1; PO gate on #103)

The PO asked on #103 that the selection be a gate before any month run counts as complete.
- `q1_month report` adds `pilot_is_preselected`: the pilot run's evaluation day must equal the
  month's day in `docs/gs14_pilot_days_2024.json` (`--pilot-days`), so a month with a
  substitute pilot reports `failed`. Follow-up to the #107 review: a missing selection file is
  evidence not available, so the month is `incomplete` with `pilot_days` in `missing_evidence`;
  an unreadable, wrong-kind or month-less file is `failed`. `pilot_day_check.preselected_problem`
  names which (`missing`, `unreadable: <error>`, `not a gs14_pilot_days record`,
  `no pilot day listed for <month>`), and is null when the day was read.
- `gs14_completeness.check_year` takes the selection as a required argument (CLI `--pilot-days`,
  default the committed file), validates its shape (2024, one day inside each month) and rejects
  any month whose recorded `pilot_day_check.day` is not its preselected day. Because it reads the
  pilot day already in each month record, records written before the new report check are held
  to the rule as well. The verdict records the rule, seed and days it checked against.
- Re-running the checker on the committed February record: still accepted (pilot 2024-02-05),
  29 of 366 days, `incomplete`; `docs/gs14_completeness_2024.json` changes only by the new
  `pilot_days` block.
- Tests (observed failing first): report passes with the preselected pilot and fails for another
  preselected day, a missing record and a wrong-kind record; the year rejects a month with another
  pilot day or without a pilot check, records the days, refuses five unusable selections, and the
  committed February record meets the rule. 9 planted bugs, all caught.
- The days it enforces are signed off (next section); seed recomputation stays in
  `gs14_pilot_days.py --check`.

### Pilot days signed off (PO, #15, 2026-12-14)

The PO approved `docs/gs14_pilot_days_2024.json` as the preselected pilot days
([#15 comment](https://github.com/shaahid-ahmed/ghost-ships/issues/15#issuecomment-7709688397)).
Anchor: sha256 `4f0041527db5785622bdcfbe64728cf6df16e3d708c74fe285634b6709c5296b` (file
introduced in `777e604`). The PO checked it independently: the hash recomputed on `origin/main`,
the 11 seeded days recomputed without calling `gs14_pilot_days.py`, `--check` returning
`{"ok": true, "problems": []}`, and February kept at 2024-02-05 (`method: fixed`) with
`docs/gs14_completeness_2024.json` still `incomplete`, 29/366. The sign-off is bounded:
1. It fixes the days, nothing more. It authorizes no pilot run and no month run. Silver exists
   for 2024-01-02 only, so the January pilot (2024-01-09) cannot run today, and the GS-13 stop
   gates still bind every multi-day Mar–Dec run.
2. No re-picking after data. If a preselected day is missing, damaged or unusable in the source,
   its month stays `incomplete`; no day is substituted because of what a day shows.
3. A change is a new sign-off. Any byte change to the file, including its `decision` text,
   invalidates this approval. A replacement needs the new sha256 and a reason that does not
   depend on that month's output, proposed before any run on that month.
4. The February rule stands: 2024-02-05 is the February pilot only and counts for no other month.

## Other gates

### Public presentation preview (T4; not GS-17 U3 acceptance)

`presentation-site/` is a static, allowlisted demonstration surface. Its build
reads the identifier-free GS-14 completeness, GS-05 publication and GS-09
file-replay receipts for bounded aggregate progress; the four interactive
examples come only from the existing U0 **synthetic** fixture and have
pseudonymous vessel labels. The Render Blueprint publishes only the generated
`presentation-dist/`, never the repo root, `dashboard/data/`, AIS files or real
transition exports. Local build and browser verification do not establish a
live Render deployment. The yearly evaluation remains 29/366, one silver day
has been published, and the replay is a partial-day file run, not a live feed.
The draft U3 PR and its outstanding review changes are independent of this
presentation preview. The full-year/deployed-demo gate remains open.

GS-00 completed with deadline, approved scope and roster recorded; GS-16 completed in #87
for the actual section-specific contribution/checkpoint/submission rules. GS-01 completed
with locked runtime verification; GS-02 completed with frozen pilot verification and
an explicit carry-over: authoritative sentinel null-mapping remains unconfirmed and is
carried to GS-05 as flags-only. GS-04 completed; see its section above.

## Next implementation order

1. GS-05 persisted, typed bronze/quarantine and `heard_at`/valid-position silver; measure full-day Parquet read-back and storage (including explicit sentinel row-quarantine vs fail-closed design).
2. Integrate published GS-05 receipts and positions with GS-06/GS-07 and U1; the existing U1 pilot map uses a separate GS-06 run, not lake silver.
3. After validated prerequisites, implement remaining detector families, full-year replay and cluster/scale studies.
