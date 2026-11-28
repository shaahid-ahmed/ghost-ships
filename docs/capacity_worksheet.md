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
| Projected uncompressed CSV, full year | **~316 GiB** (83.69 x 3.78) | ratio x measured compressed |
| Projected rows, full year | **~3.3 billion** (0.0368 rows per compressed byte) | day-2 rows / day-2 bytes x total |
| Raw-string Parquet *probe* on one full pilot day | **204,129,962 B / 7,292,731 rows in 19.71 s** (Jan 2) | Local macOS Python 3.12.10 / PyArrow 24.0.0; 17 source columns as strings, zstd ParquetWriter batches of 50,000; source SHA `43bf674d...`; output SHA `75d4bbd...`; **not** GS-05 typed bronze, YARN, HDFS or cluster throughput |

The raw-string probe stored its Parquet file only under ignored `data/bronze/` and checked
its row count by reading Parquet metadata. It measures one layout for one winter day,
**not** the retention cost of QC flags, row keys, receipt/quarantine branches, silver,
gold, snapshots, spill or the year. Its 19.71 s local-Mac timing cannot be used as a
cluster or download-speed estimate. The exact experimental script is retained in local
scratch (`gs13_raw_parquet_probe.py`, SHA-256 `8384377ef2f3c44481e404d8d98fd9ed44e60099065fff32c67bac98910251eb`),
not shipped as an application dependency; rerun needs PyArrow 24.0.0 separately.

HDFS quota probe (November 19, 2026 UTC): `/user/sn4272_nyu_edu` has `500 G` space
quota, `499.6 G` remaining and `300 K` namespace quota at measurement time. Tiny smoke
Parquet files were observed at replication 1. This is not full-year storage approval;
see [environment evidence](cluster_verification.json).

## What is still unmeasured (blocks the gate)

| Quantity | Why it matters | How to get it |
|---|---|---|
| Bronze Parquet bytes per day | Parquet + dictionary encoding usually beats CSV by a large factor; the whole storage plan hinges on it | convert one pilot day, measure the directory |
| Silver bytes per day (tracks + `heard_at` + coverage grid) | Adds derived columns and a second layout | build one pilot day (GS-05) |
| Gold bytes per detector-day | Small, but snapshots are retained | run detectors on the dev month |
| Shuffle spill and conversion scratch | Peak local disk, not steady state | watch one dev-month job |
| Per-layer HDFS replication policy | Smoke files have replication 1; future layer policies still need confirmation | `hdfs dfs -stat` on actual layer outputs; GS-01/13 |
| Throughput (download and convert) | Turns bytes into wall-clock | timed pilot runs |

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
