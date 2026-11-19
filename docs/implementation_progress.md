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

## GS-01 — in progress, real cluster smoke verified

SSH to NYU Dataproc through IAP/OS Login succeeded. Spark 3.5.3, Scala 2.12.18,
Hadoop 3.3.6, Python 3.11.2 and Java 11.0.30 were measured. The 100-row synthetic
Spark/YARN -> HDFS/Parquet -> Spark roundtrip passed, and YARN independently confirmed
application_1788279331828_8374 FINISHED/SUCCEEDED. Details in nyu_environment.md and
cluster_verification.json; output is retained. Dependency locks, connector inventory,
project executor-import tests and configured URI integration still block GS-01 completion.
JupyterHub linkage remains unverified. No AIS cluster job has run.

## GS-02 — in progress, not complete

Implemented a stdlib ingestion CLI (`scripts/ingest.py` and `ghost_ships.ingest.download`):
explicit byte budget, validated 2024 date tokens, per-file retries, atomic completion, local
SHA-256 recording, source-size checks on existing files, checksum comparison with prior
manifest entries and immutable-existing-file behavior. Unknown source sizes now block the
budget instead of being treated as zero. Eleven isolated ingestion tests pass.

Real pilot (January 1–3, 2024) downloaded locally; raw data and manifests remain git-ignored.
All three passed `zstd -t`, producing 2,246,737,746 decoded bytes. Real row counts excluding
headers: 7,293,408 / 7,292,731 / 7,287,525, respectively (21,873,664 total).
Compressed size is 594,421,628 bytes. SHA-256 prefixes: Jan 1 `04e80b2f2896`, Jan 2
`43bf674d62fd`, Jan 3 `875bc3159ef4`. Re-running `--fetch` preserved all files and rechecked
sizes and hashes; `--reconcile` reports all 3 complete, zero failed, zero missing.

The source header differs from the proposal: snake_case; longitude BEFORE latitude.
The two-million-row Jan 2 prefix profile is reproducible with `scripts/profile_pilot.py`;
it is time-of-day biased, not representative annual statistics. Rates and caveats are
in `pilot_profile.json` and the updated data dictionary. Failed SOG parses include blanks.

### Remaining before GS-02 can close

- Integrate decoder/CSV-header checks into completion (currently `zstd -t` is a separate step).
- Reconciliation must use the latest record per date and verify file existence/hash on disk;
  historical successful rows alone cannot establish current completeness.
- Concurrent-writer exclusion and change-of-ETag protection across HEAD/GET.
- Full-row parse/sentinel disposition and provenance for all 3 pilot days, not just prefix stats.
- Retries restart files; HTTP Range resume is not implemented and must not be advertised.
- Unknown units/sentinels need authoritative source verification before freezing M1 contracts.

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
deadline, project-specific framework mandates, submission rules and named role approval. GS-01 has a verified actual cluster smoke run but still needs the
project dependency/connector lock, packaging and executor-import checks. GS-04 needs authenticated GFW access. None is marked done by this pass.

## Next implementation order

1. Close GS-02 integrity/reconciliation gaps above, then freeze pilot parse dispositions.
2. GS-05 typed evidence-preserving bronze and `heard_at` branch; measure Parquet size.
3. Build U1 from genuinely produced pilot outputs, not hand-written candidate records.
4. Only after prerequisite evidence, implement detector families and cluster/scale studies.
