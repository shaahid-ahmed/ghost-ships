# Reference layers (GS-03)

Owner: T1. Machine-readable record: [reference_layers.json](reference_layers.json), written by
`python3 scripts/fetch_reference.py --report` from files actually on disk. Files themselves stay
in the git-ignored `data/reference/`; this repository never redistributes them.

| Layer | Use | Licence | How to acquire |
|---|---|---|---|
| NGA World Port Index (Pub 150) | distance to listed ports for the GS-07 port-context flag | US Government work, public domain | manual: download the WPI CSV from msi.nga.mil (during portal maintenance: `Publications/apology_objects/WPI.zip`), then `--register wpi <file>` |
| USACE Principal Ports (BTS NTAD) | PO-approved port-context substitute while WPI is unavailable (issue #4) | Publicly available without use restrictions (BTS item terms); national scale, not for local-scale mapping; acknowledge USACE/WCSC and BTS | `--fetch principal_ports` |
| NOAA OCM Anchorages (InPort 48849) | designated anchorage areas as a waiting/anchoring confound | CC0 1.0 | `--fetch anchorages` |
| Natural Earth 1:10m coastline | display and coarse context only | public domain | `--fetch coastline` |
| Marine Regions World EEZ v12 | map/report geography | CC BY 4.0 (attribution required) | manual: download form on marineregions.org, then `--register eez <zip>` |

```bash
python3 scripts/fetch_reference.py --list
python3 scripts/fetch_reference.py --fetch anchorages coastline principal_ports
python3 scripts/fetch_reference.py --register wpi ~/Downloads/UpdatedPub150.csv
python3 scripts/fetch_reference.py --register eez ~/Downloads/World_EEZ_v12_20231025.zip
python3 scripts/fetch_reference.py --report
```

## Current status (2026-12-07)

Anchorages, coastline and EEZ were acquired on 2026-11-23 and USACE Principal Ports on 2026-12-07,
all with measured CRS and footprints. The World Port Index is `not_acquired`: msi.nga.mil was under
maintenance, its direct CSV link and a known mirror returned HTML error pages, and the host later
stopped resolving.

## USACE Principal Ports (substitute port layer)

Source: the official BTS National Transportation Atlas Database service
(https://doi.org/10.21949/1528014), not a third-party copy (some copies are points, not
polygons). The fetch saves five files: the feature set as Esri JSON (`outSR=3857`, ordered by
`OBJECTID`); the layer's own description (type, geometry, object-ID field, data year, and
`editingInfo.dataLastEditDate` for the measured version); the service's object-ID list
(`returnIdsOnly`) and count (`returnCountOnly`); and the USDOT/BTS ArcGIS item
(https://www.arcgis.com/sharing/rest/content/items/e3b6065cce144be8a13a59e03c4195fe?f=json),
whose licence and acknowledgment text is recorded with each fetch.

All five are downloaded into a private staging folder and checked together; nothing is published
into `data/reference/principal_ports/` unless every check passes, and an existing file with
different content is never replaced (move the old folder aside to re-fetch a changed service).

- **What it is:** the 150 principal US ports by CY 2023 total tonnage, as USACE port-limit
  polygons. Port limits are statistical/political boundaries, not berths or water areas.
- **CRS:** EPSG:3857 (service wkid 102100). Coordinates are converted to WGS 84 with the exact
  spherical inverse (R = 6,378,137 m): lon = x/R, lat = 2·atan(e^(y/R)) − π/2. The measured
  footprint agrees with the service's declared extent.
- **Measured:** 150 features, 448 rings, 550,394 vertices; footprint
  [-166.7748, 17.6235, -64.5127, 61.4840]; version "CY 2023; service data last edited
  2026-07-14T16:21:10Z"; SHA-256 of all five files in reference_layers.json (`service_check`).
- **Complete layer, not just a valid one:** the features' `OBJECTID`s must be unique integers and
  exactly the service's ID list, whose length must equal the service's count. A valid but partial
  answer without a truncation flag is rejected, as are missing, duplicate or unexpected IDs.
- **Fails closed:** an HTML or ArcGIS error response for any of the five files, a truncated set
  (`exceededTransferLimit`), a non-polygon layer, an unsupported CRS, open or short rings,
  non-finite or out-of-range coordinates, an empty set, layer metadata without a data year or
  last-edit date, or an item that does not describe this service or publishes no terms.
- **Terms:** publicly available without use restrictions (USDOT/BTS item); developed for national
  scale, and the publisher says it may not suit local-scale mapping. Acknowledge USACE (Navigation
  and Civil Works Decision Support Center / Waterborne Commerce Statistics Center) and BTS as
  distributor. The item's exact text is in reference_layers.json.
- **Limits:** other US ports, terminals, harbours and marinas are absent, and there are no
  non-US ports. Inside a polygon means "within listed port limits"; outside means `unknown`,
  never "far from port". Polygon edges are national-scale, so "within port limits" is coarse
  context, not a precise boundary test. GS-07 thresholds written for WPI points (`>= 10 km from listed port
  points`) need a polygon-distance definition before this layer is used.

## What is measured vs declared

Footprint and CRS are read from the files: the shapefile header bounding box, the `.prj` datum, every vertex of an Esri JSON polygon set (converted from Web Mercator), a GeoPackage's own extent tables or spatial index (with antimeridian wrap, so Guam-to-Caribbean is not read as the whole globe),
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
World Port Index, from Principal Ports or from designated anchorages is not evidence that a position is offshore or that
vessels do not anchor there; informal anchoring, lightering and waiting areas are not in any layer.

## Attribution

Credit every layer that appears in a figure, the UI or the report, using the `attribution` text
in reference_layers.json. Marine Regions requires attribution under CC BY 4.0. These layers are
geographic context only and never a proxy for AIS receiver coverage.
