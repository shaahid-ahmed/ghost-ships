# GS-08 development-window share for GS-10/GS-11 (T5)

T3 (`vrathod07`), in response to a request relayed from Seshank
(`sm13107_nyu_edu`, T5, owner of GS-10 #11 and GS-11 #12), now that GS-08 is
completed and merged (#77). This records what was produced, how, and what is
still provisional, so GS-10/GS-11 can judge whether and how to use it.

## What exists and where

Two new scripts, both reading the already-committed GS-08 cluster-run evidence
(`docs/gs08_silver_day_yarn_run.json` / `docs/gs08_silver_day_yarn_status.txt`,
application `application_1788279331828_16639`, the real published GS-05 day
`2024-01-02`) rather than rerunning Spark — `identity_evidence_spark.check_identity_evidence_spark`
does not accept a `window` argument yet, so a window-bound Spark run is not
available; both pieces below slice already-computed, already-validated output.

- `scripts/gs08_dev_window_slice.py` filters a full-day GS-08 run's private
  `events.jsonl`/`receipt.json` down to one bounded UTC window, dropping (not
  partially reporting) any record whose relevant time(s) straddle the window
  boundary. Produces a filtered, still-private `events.jsonl` (has MMSIs) and
  an identifier-free summary receipt (counts, `config_hash`, `source_snapshot`,
  event digest). Tests: `tests/test_gs08_dev_window_slice.py` (16 cases).
- `scripts/gs11_dev_window_packet.py` reads GS-05's published silver day with
  `identity_evidence_silver.select_positions_day` (the same frozen-schema, UTC,
  whole-day validation GS-08's own reader uses) and packages the same window's
  raw position rows as one JSON packet: `population`, `source_snapshot`,
  `window_start`/`window_end`, and `rows`, each with exactly
  `identity_evidence_spark.POSITION_FIELDS` (15 fields, matching GS-11's
  request). Tests: `tests/test_gs11_dev_window_packet.py` (5 cases, Spark).

## Chosen window — provisional, not a frozen split

**There is no frozen development/holdout split for this project yet.**
`configs/config.yaml` states additional calibration/holdout windows must be
selected and frozen at M0, and GS-10 (`planned`, owns this) has not done so.
Absent an instruction to the contrary, this window reuses GS-09's own already-
established bounded real-data precedent (`docs/implementation_progress.md`):
the first event-time hour of the published day,
**`2024-01-02T00:00:00Z` to `2024-01-02T01:00:00Z`** — chosen only to avoid
introducing a fourth inconsistent "development window" convention into the
project, not because it is an authoritative boundary. Both scripts, and every
receipt/packet they emit, say this explicitly. Treat it as provisional until
GS-10 freezes the real protocol.

## `validation.development` does not yet accept GS-08

`ghost_ships.validation.development.inventory` (GS-10's own ingestion CLI) is
currently hardcoded to `detector in {"gs06", "gs07"}`
(`src/ghost_ships/validation/development.py`); it will refuse a `--detector
gs08` call outright. Whoever adopts GS-08's events.jsonl into that pipeline
needs to add `gs08` support (and decide its `digest_mode` — this handoff's
own sha256 digest is byte-exact over the filtered, MMSI/event_id-sorted
JSONL this script writes, not GS-06's canonical-event-order convention) before
`validation.development` can run against it.

## No `benchmark.q3` module exists yet

`ghost_ships.benchmark` currently has `q1` (GS-06) and `q2` (GS-07) adapters
only (`docs/gs11_handoff.md`); there is no `q3` GS-08 adapter. The packet
schema above follows the field list Seshank's request specified for the
future q3 module, not either existing adapter's input format (q1's bounded
`Fix`/`receipts` shape is far simpler and lacks the duplicate/conflict/qc
fields GS-08's detector needs).

## Sharing mechanism

Both outputs are placed under a private HDFS path and shared read-only via
POSIX ACL, the same mechanism used earlier for the GS-07 shared-folder
handoff:

```bash
hdfs dfs -mkdir -p /tmp/ghost-ships-gs08-dev-window-vsr6010-2024-01-02
hdfs dfs -put dev-window-events.jsonl dev-window-receipt.json \
            dev-window-packet.json \
            /tmp/ghost-ships-gs08-dev-window-vsr6010-2024-01-02/
hdfs dfs -setfacl -R -m user:sm13107_nyu_edu:r-x \
    /tmp/ghost-ships-gs08-dev-window-vsr6010-2024-01-02
hdfs dfs -setfacl -R -m default:user:sm13107_nyu_edu:r-x \
    /tmp/ghost-ships-gs08-dev-window-vsr6010-2024-01-02
```

`dev-window-events.jsonl` and `dev-window-packet.json` both contain vessel
identifiers (MMSIs); only the receipt is identifier-free. Handle all three
exactly like every other GS-08 private artifact: HDFS/ACL'd sharing to the
named recipient only, never committed to the repository.
