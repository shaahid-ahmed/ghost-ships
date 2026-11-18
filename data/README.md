# Lake layout and provenance

Contents are ignored by git. No AIS data were downloaded by the plan review.

- `raw/`: complete immutable published `.csv.zst` files plus verified ingestion manifests;
  these are already NOAA-processed, not the original NMEA broadcasts.
- `bronze/`: parsed/typed rows, quarantine and provenance; physical partition by UTC date.
- `silver/`: separate observation-QC tracks, identity-evidence and coverage datasets;
  derive evidence before dropping suspect fixes. H3 is an index column.
- `gold/`: immutable versioned event snapshots + validation and atomic publish manifests.
  Never blind-append reruns. Full contract is in PLAN section 4.
- `checkpoints/`: durable streaming state; not removed by ordinary cleanup.
- `reference/`: versioned contextual layers with license/provenance records.

Rebuild from versioned inputs into a NEW snapshot. Retain the last good published
snapshot until recovery checks pass. Storage retention must be included in the budget.
