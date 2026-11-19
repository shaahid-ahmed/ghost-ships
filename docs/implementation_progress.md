# Implementation progress and handoff

## Main branch governance

GitHub protection for `main` is enabled and read-back verified: PR + one approval,
up-to-date passing `stdlib-tests`, stale-review dismissal, resolved conversations, and
administrator enforcement. Force pushes/deletion disabled. Snapshot:
main_branch_protection.json. No direct test push was attempted, and no PR was merged.
Repository administrators retain the ability to change settings; agents must not weaken them.

## README-per-PR policy

README now covers working commands, explicit implementation limits, the actual NYU runtime,
team handles/ownership, course weights and protected-branch workflow. Every PR must update
its content, including docs-only/config/test/dependency PRs. `scripts/check_readme_update.py`
is wired into the required `stdlib-tests` job. Eight real-Git-history tests cover positive
updates, missing changes, deletion, empty/whitespace-only content, uncommitted changes,
unrelated target-branch edits and unavailable refs. Human review still checks relevance.
Changes are on the current PR branch until approved and merged; no protection was weakened.

## Ownership

Product owner Shaahid requested all issues remain assigned to `shaahid-ahmed` during this
implementation pass. Intended lanes are in AGENTS.md; no reassignment has been applied.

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

## GS-13 — in progress, not approved

HEAD-probed all 366 source objects, 366 reachable, zero HEAD failures:
89,861,009,371 compressed bytes (83.69 GiB). Metadata (not AIS records) is recorded in
`source_manifest.json`. A HEAD response is not a successful full-year download.

The capacity worksheet now has measured compressed storage and one-day expansion inputs.
HDFS home quota is now measured (500 G, 499.6 G remaining at probe time); smoke files use
replication 1. Bronze/silver/gold size, shuffle spill, per-layer replication policy and
throughput ranges remain unmeasured. Full-year execution is not approved. No annual download was started.

## GS-12 — still in progress

U0 synthetic-fixture review page exists. No real gold snapshot or U1 map exists. Pilot
source downloads must not be relabelled as detector findings to make U1 appear complete.

## Other gates

GS-16 is now in progress: the PO supplied grading weights and learning objectives, recorded in
docs/course_alignment.md and docs/technology_alignment.md. GS-00/GS-16 still need the actual
deadline, project-specific framework mandates, submission rules and named role approval. GS-01
is now completed with locked runtime verification; GS-02 is completed with frozen pilot verification (header/budget/locks/decode) and an explicit carry-over: authoritative sentinel null-mapping remains unconfirmed and is carried to GS-05 as flags-only. GS-04 needs authenticated GFW access.

## Next implementation order

1. GS-05 typed evidence-preserving bronze and `heard_at` branch; measure Parquet size (includes explicit sentinel row-quarantine vs fail-closed design).
2. Build U1 from genuinely produced pilot outputs, not hand-written candidate records.
3. Only after prerequisite evidence, implement detector families and cluster/scale studies.
