# Reference layers (GS-03)

Owner: T1. Machine-readable record: [reference_layers.json](reference_layers.json), written by
`python3 scripts/fetch_reference.py --report` from files actually on disk. Files themselves stay
in the git-ignored `data/reference/`; this repository never redistributes them.

| Layer | Use | Licence | How to acquire |
|---|---|---|---|
| NGA World Port Index (Pub 150) | distance to listed ports for the GS-07 port-context flag | US Government work, public domain | manual: download the WPI CSV from msi.nga.mil (during portal maintenance: `Publications/apology_objects/WPI.zip`), then `--register wpi <file>` |
| NOAA OCM Anchorages (InPort 48849) | designated anchorage areas as a waiting/anchoring confound | CC0 1.0 | `--fetch anchorages` |
| Natural Earth 1:10m coastline | display and coarse context only | public domain | `--fetch coastline` |
| Marine Regions World EEZ v12 | map/report geography | CC BY 4.0 (attribution required) | manual: download form on marineregions.org, then `--register eez <zip>` |

```bash
python3 scripts/fetch_reference.py --list
python3 scripts/fetch_reference.py --fetch anchorages coastline
python3 scripts/fetch_reference.py --register wpi ~/Downloads/UpdatedPub150.csv
python3 scripts/fetch_reference.py --register eez ~/Downloads/World_EEZ_v12_20231025.zip
python3 scripts/fetch_reference.py --report
```

## Current status (2026-11-23)

Anchorages, coastline and EEZ are acquired with measured CRS and footprints. The World Port Index
is `not_acquired`: msi.nga.mil is under maintenance and both its direct CSV link and a known mirror
returned HTML error pages. Until a port layer is acquired, port context is `unknown`, never
"far from port". See implementation_progress.md for the fallback plan.

## What is measured vs declared

Footprint and CRS are read from the files: the shapefile header bounding box, the `.prj` datum, a GeoPackage's own extent tables or spatial index (with antimeridian wrap, so Guam-to-Caribbean is not read as the whole globe),
Natural Earth's `VERSION.txt`, or the min/max of CSV coordinates. If a format cannot be read with
the standard library (for example a file geodatabase), the footprint falls back to the
publisher's declared extent and is labelled `declared:publisher_metadata`. Nothing is filled from
memory. A layer that has not been acquired is `not_acquired` with null measurements.

## Unknown coverage is explicit

`ghost_ships.reference.layers.coverage_status(record, lat, lon)` returns `in_footprint` only when
an acquired layer's footprint contains the position. A missing layer, an unmeasured footprint, a
bad position or a point outside the footprint returns `unknown`. Footprints that cross the
antimeridian are handled. `unknown` must stay visible downstream
(`encounter_unknown_port_policy: retain_with_unknown_context`): it is never "far from port".

Being inside a footprint only means the layer could have listed something there. Absence from the
World Port Index or from designated anchorages is not evidence that a position is offshore or that
vessels do not anchor there; informal anchoring, lightering and waiting areas are not in any layer.

## Attribution

Credit every layer that appears in a figure, the UI or the report, using the `attribution` text
in reference_layers.json. Marine Regions requires attribution under CC BY 4.0. These layers are
geographic context only and never a proxy for AIS receiver coverage.
