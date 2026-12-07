"""GS-03 reference layers: acquisition metadata and coverage status, not detector logic.

Reference files live under data/reference/ (git-ignored) and are never redistributed.
Only metadata (version, CRS, footprint, licence, attribution, checksum) is committed, in
docs/reference_layers.json. Footprints and CRS are measured from the files where the format
allows it; anything not measured is left null, never filled from memory.

Outside a layer's footprint, or for a layer that was not acquired, context is "unknown":
absence from the World Port Index or from designated anchorages is NOT evidence that a
position is offshore or that no anchoring area exists there.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import os
import pathlib
import re
import shutil
import sqlite3
import struct
import tempfile
import time
import urllib.request
import zipfile

USER_AGENT = "ghost-ships-reference/0.1 (CS-GY 6513 coursework)"
MAX_BYTES = 512 << 20  # guard: no reference download should approach this
COVERAGE_STATES = ("in_footprint", "unknown")

LAYERS = {
    "wpi": {
        "title": "World Port Index (Pub 150)",
        "publisher": "National Geospatial-Intelligence Agency (NGA), Maritime Safety Information",
        "use": "distance to listed ports (GS-07 port-context flag)",
        "source_page": "https://msi.nga.mil/Publications/WPI",
        "download_mode": "manual",
        "download_url": None,
        "manual_steps": "Download the World Port Index CSV from the source page (during NGA portal "
                        "maintenance the page links it as https://msi.nga.mil/Publications/apology_objects/"
                        "WPI.zip), then run --register wpi <path>.",
        "license": "US Government work; public domain in the US (17 U.S.C. 105)",
        "license_url": None,
        "attribution": "World Port Index (Pub 150), National Geospatial-Intelligence Agency.",
        "declared_version": None,
        "declared_crs": None,
        "declared_bbox": None,
        "limitations": [
            "Lists major ports and terminals only; small harbours, marinas and informal "
            "anchorages are missing.",
            "Point locations: harbour extent is not represented, so distance-to-port is "
            "distance to a single listed point.",
            "Not an anchorage mask: 'far from a listed port' does not mean offshore.",
        ],
    },
    "anchorages": {
        "title": "Anchorages (NOAA InPort 48849)",
        "publisher": "NOAA Office for Coastal Management",
        "use": "designated anchorage areas as a waiting/anchoring confound for GS-07",
        "source_page": "https://www.fisheries.noaa.gov/inport/item/48849",
        "download_mode": "fetch",
        "download_url": "https://marinecadastre.gov/downloads/data/mc/Anchorage.zip",
        "manual_steps": None,
        "license": "CC0 1.0 Universal (public domain dedication)",
        "license_url": "https://creativecommons.org/publicdomain/zero/1.0/",
        "attribution": "Office for Coastal Management, Anchorages, "
                       "https://www.fisheries.noaa.gov/inport/item/48849.",
        "declared_version": "2023-10-25 (InPort publication date)",
        "declared_crs": "EPSG:4269 (NAD83) per InPort metadata",
        "declared_bbox": [-161.0, 16.0, 146.0, 61.0],
        "limitations": [
            "Designated anchorage areas only (33 CFR Parts 110/150/165/166 and NOAA ENCs); "
            "informal anchoring, lightering and waiting areas are not represented.",
            "Inland lake anchorages were excluded by the publisher.",
            "US waters only: outside the footprint, anchorage context is unknown, not absent.",
            "Publisher lists no planned maintenance; areas changed after 2023-10 are missing.",
            "NAD83 and WGS 84 differ by metres, negligible against km-scale thresholds but "
            "recorded rather than ignored.",
        ],
    },
    "coastline": {
        "title": "Natural Earth 1:10m coastline",
        "publisher": "Natural Earth (NACIS)",
        "use": "display and coarse coastline context only",
        "source_page": "https://www.naturalearthdata.com/downloads/10m-physical-vectors/10m-coastline/",
        "download_mode": "fetch",
        "download_url": "https://naciscdn.org/naturalearth/10m/physical/ne_10m_coastline.zip",
        "manual_steps": None,
        "license": "Public domain",
        "license_url": "https://www.naturalearthdata.com/about/terms-of-use/",
        "attribution": "Made with Natural Earth. Free vector and raster map data @ naturalearthdata.com.",
        "declared_version": None,
        "declared_crs": "EPSG:4326 (WGS 84)",
        "declared_bbox": None,
        "limitations": [
            "1:10,000,000 generalisation: not authoritative for nearshore or inland-water "
            "validity, so it must never be used to reject AIS positions.",
            "Coastline only: no harbour, river or estuary detail.",
        ],
    },
    "principal_ports": {
        "title": "Principal Ports (NTAD), USACE port-limit polygons",
        "publisher": "U.S. Army Corps of Engineers (USACE) Navigation Data Center; distributed by "
                     "USDOT Bureau of Transportation Statistics (BTS), National Transportation Atlas Database",
        "use": "port context for GS-07 (PO-approved substitute while the NGA World Port Index is "
               "unavailable; recorded on GS-03 issue #4, 2026-11-30)",
        "source_page": "https://doi.org/10.21949/1528014",
        "download_mode": "fetch",
        "download_url": "https://services7.arcgis.com/n1YM8pTrFmm7L4hs/ArcGIS/rest/services/Principal_Ports/FeatureServer/0/query?where=1%3D1&outFields=*&returnGeometry=true"
                        "&outSR=3857&orderByFields=OBJECTID&f=json",
        "download_name": "principal_ports_features.esrijson",
        "metadata_url": "https://services7.arcgis.com/n1YM8pTrFmm7L4hs/ArcGIS/rest/services/Principal_Ports/FeatureServer/0?f=json",
        "metadata_name": "principal_ports_layer.json",
        "manual_steps": None,
        "license": "US Government work, not protected by US copyright (17 U.S.C. 101/105); NTAD "
                   "states unrestricted public use. Service copyright text: U.S. Army Corps of Engineers",
        "license_url": "https://catalog.data.gov/dataset/principal-ports5",
        "attribution": "U.S. Army Corps of Engineers (USACE) Navigation Data Center and U.S. Department "
                       "of Transportation, Bureau of Transportation Statistics (distributor), National "
                       "Transportation Atlas Database: Principal Ports, https://doi.org/10.21949/1528014.",
        "declared_version": "CY 2023 tonnage (per service description)",
        "declared_crs": "EPSG:3857 (WGS 84 / Pseudo-Mercator; service wkid 102100)",
        "declared_bbox": [-166.774838883283, 17.6234713274883, -64.5126717687684, 61.4840445473463],
        "limitations": [
            "The 150 principal US ports by CY 2023 total tonnage only; other ports, terminals, "
            "harbours and marinas are absent, so missing port context is unknown, never 'far from port'.",
            "Polygons are USACE port limits (political/statistical boundaries), not berths or water "
            "areas; a position inside a polygon is 'within listed port limits', nothing more.",
            "US ports only; the list changes year to year with tonnage.",
            "Stored in Web Mercator (EPSG:3857); converted to WGS 84 longitude/latitude with the "
            "exact spherical inverse before any comparison with AIS positions.",
        ],
    },
    "eez": {
        "title": "Marine Regions World EEZ v12",
        "publisher": "Flanders Marine Institute (VLIZ), Marine Regions",
        "use": "geographic context for maps and report figures",
        "source_page": "https://www.marineregions.org/downloads.php",
        "download_mode": "manual",
        "download_url": None,
        "manual_steps": "Download 'World EEZ v12' (2023-10-25) shapefile from the source page "
                        "(requires the short download form), then run --register eez <zip>.",
        "license": "CC BY 4.0",
        "license_url": "https://creativecommons.org/licenses/by/4.0/",
        "attribution": "Flanders Marine Institute (2023). Maritime Boundaries Geodatabase: "
                       "Maritime Boundaries and Exclusive Economic Zones (200NM), version 12. "
                       "Available online at https://www.marineregions.org/.",
        "declared_version": "v12 (2023-10-25)",
        "declared_crs": "EPSG:4326 (WGS 84)",
        "declared_bbox": None,
        "limitations": [
            "Marine Regions EEZs include internal and archipelagic waters, a deviation from "
            "the UNCLOS EEZ definition.",
            "Not for legal or navigational use; geographic context only, never a proxy for "
            "AIS receiver coverage.",
        ],
    },
}


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _crs_from_prj(text: str) -> str:
    t = text.replace(" ", "_").upper()
    if "NORTH_AMERICAN_1983" in t or "NAD83" in t or "NAD_1983" in t:
        return "EPSG:4269 (NAD83)"
    if "WGS_1984" in t or "WGS_84" in t or "WGS84" in t:
        return "EPSG:4326 (WGS 84)"
    return "unrecognised: " + text.strip()[:120]


def _shp_bbox(header: bytes) -> list[float]:
    if len(header) < 68 or struct.unpack(">i", header[:4])[0] != 9994:
        raise ValueError("not a shapefile main header")
    xmin, ymin, xmax, ymax = struct.unpack("<4d", header[36:68])
    return [round(v, 6) for v in (xmin, ymin, xmax, ymax)]


def _csv_footprint(stream) -> dict:
    reader = csv.DictReader(stream)
    fields = {f.lower().strip(): f for f in (reader.fieldnames or [])}
    lat = next((fields[k] for k in fields if k in ("latitude", "lat") or k.startswith("latitude")), None)
    lon = next((fields[k] for k in fields if k in ("longitude", "lon", "long") or k.startswith("longitude")), None)
    if not lat or not lon:
        raise ValueError("CSV has no latitude/longitude columns; cannot measure footprint")
    rows = missing = 0
    box = [math.inf, math.inf, -math.inf, -math.inf]
    for row in reader:
        rows += 1
        try:
            y, x = float(row[lat]), float(row[lon])
        except (TypeError, ValueError):
            missing += 1
            continue
        if not (math.isfinite(x) and math.isfinite(y) and -180 <= x <= 180 and -90 <= y <= 90):
            missing += 1
            continue
        box = [min(box[0], x), min(box[1], y), max(box[2], x), max(box[3], y)]
    return {"rows": rows, "rows_without_coordinates": missing,
            "measured_bbox": None if rows == missing else [round(v, 6) for v in box]}


def lon_extent(intervals) -> tuple[float, float]:
    """Smallest (west, east) longitude arc covering all intervals; west > east means it wraps 180."""
    spans = sorted((float(a), float(b)) for a, b in intervals)
    merged = []
    for a, b in spans:
        if merged and a <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], b)
        else:
            merged.append([a, b])
    # Largest empty gap on the circle; the gap across +/-180 is (last end -> first start + 360).
    best_gap, west, east = (merged[0][0] + 360) - merged[-1][1], merged[0][0], merged[-1][1]
    for (a0, b0), (a1, b1) in zip(merged, merged[1:]):
        if a1 - b0 > best_gap:
            best_gap, west, east = a1 - b0, a1, b0
    return west, east


EPSG_NAMES = {4326: "EPSG:4326 (WGS 84)", 4269: "EPSG:4269 (NAD83)",
              3857: "EPSG:3857 (WGS 84 / Pseudo-Mercator)", 102100: "EPSG:3857 (WGS 84 / Pseudo-Mercator)"}
WEB_MERCATOR_R = 6378137.0  # EPSG:3857 sphere radius (metres)


def mercator_to_lonlat(x: float, y: float) -> tuple[float, float]:
    """Exact spherical inverse of EPSG:3857 (the projection is defined on this sphere)."""
    lon = math.degrees(x / WEB_MERCATOR_R)
    lat = math.degrees(2 * math.atan(math.exp(y / WEB_MERCATOR_R)) - math.pi / 2)
    return lon, lat


def lonlat_to_mercator(lon: float, lat: float) -> tuple[float, float]:
    return (WEB_MERCATOR_R * math.radians(lon),
            WEB_MERCATOR_R * math.log(math.tan(math.pi / 4 + math.radians(lat) / 2)))


def _esri_json_polygons(data: bytes) -> dict:
    """Validate an ArcGIS FeatureSet of polygons and measure it; any defect fails closed."""
    try:
        doc = json.loads(data)
    except (UnicodeDecodeError, ValueError) as exc:
        raise ValueError("not an ArcGIS JSON FeatureSet") from exc
    if not isinstance(doc, dict) or "features" not in doc:
        raise ValueError("not an ArcGIS JSON FeatureSet (no 'features'); an error page?")
    if "error" in doc:
        raise ValueError(f"ArcGIS service error: {str(doc['error'])[:200]}")
    if doc.get("exceededTransferLimit"):
        raise ValueError("service truncated the feature set (exceededTransferLimit); incomplete layer")
    if doc.get("geometryType") != "esriGeometryPolygon":
        raise ValueError(f"expected polygons, got {doc.get('geometryType')!r}")
    sr = doc.get("spatialReference") or {}
    wkid = sr.get("latestWkid") or sr.get("wkid")
    if wkid not in (3857, 102100, 4326):
        raise ValueError(f"unsupported spatial reference {sr!r}")
    mercator = wkid in (3857, 102100)
    features, rings, vertices = doc["features"], 0, 0
    native = [math.inf, math.inf, -math.inf, -math.inf]
    lon_spans, lats = [], []
    for i, feature in enumerate(features):
        geometry = (feature or {}).get("geometry") or {}
        feature_rings = geometry.get("rings")
        if not feature_rings:
            raise ValueError(f"feature {i} has no polygon rings")
        xs, ys = [], []
        for ring in feature_rings:
            if len(ring) < 4 or ring[0][:2] != ring[-1][:2]:
                raise ValueError(f"feature {i}: polygon ring is not closed or has < 4 points")
            for point in ring:
                x, y = float(point[0]), float(point[1])
                if not (math.isfinite(x) and math.isfinite(y)):
                    raise ValueError(f"feature {i}: non-finite coordinate")
                xs.append(x)
                ys.append(y)
            rings += 1
            vertices += len(ring)
        native = [min(native[0], min(xs)), min(native[1], min(ys)), max(native[2], max(xs)), max(native[3], max(ys))]
        if mercator:
            (w, s_), (e, n) = mercator_to_lonlat(min(xs), min(ys)), mercator_to_lonlat(max(xs), max(ys))
        else:
            w, s_, e, n = min(xs), min(ys), max(xs), max(ys)
        if not (-180 <= w <= e <= 180 and -90 <= s_ <= n <= 90):
            raise ValueError(f"feature {i}: coordinates outside the valid lon/lat range")
        lon_spans.append((w, e))
        lats += [s_, n]
    if not features:
        raise ValueError("feature set is empty")
    west, east = lon_extent(lon_spans)
    return {"format": "esri_json_polygons", "rows": len(features), "rows_without_coordinates": 0,
            "rings": rings, "vertices": vertices,
            "measured_crs": EPSG_NAMES[wkid],
            "measured_native_bbox": [round(v, 4) for v in native] if mercator else None,
            "measured_bbox": [round(v, 6) for v in (west, min(lats), east, max(lats))],
            "footprint_source": "measured:esri_polygons" + (" (EPSG:3857 -> WGS 84, spherical inverse)"
                                                           if mercator else "")}


def _layer_metadata_version(path: pathlib.Path) -> str | None:
    """Version from the service's own layer metadata: data year in the description + last edit."""
    try:
        meta = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    year = re.search(r"\bCY\s?(\d{4})\b", str(meta.get("description", "")))
    edited = (meta.get("editingInfo") or {}).get("dataLastEditDate")
    parts = []
    if year:
        parts.append(f"CY {year.group(1)}")
    if isinstance(edited, (int, float)):
        parts.append("service data last edited " + time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(edited / 1000)))
    return "; ".join(parts) or None


def _gpkg_extent(data: bytes) -> dict:
    """Read extent and CRS from a GeoPackage's own tables (it is SQLite underneath)."""
    with tempfile.TemporaryDirectory() as tmp:
        db = pathlib.Path(tmp) / "layer.gpkg"
        db.write_bytes(data)
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            index_boxes = []
            has_geom = con.execute("SELECT 1 FROM sqlite_master WHERE name = 'gpkg_geometry_columns'").fetchone()
            geom_cols = con.execute("SELECT table_name, column_name FROM gpkg_geometry_columns").fetchall() \
                if has_geom else []
            for table, column in geom_cols:
                name = f"rtree_{table}_{column}"
                if con.execute("SELECT 1 FROM sqlite_master WHERE name = ?", (name,)).fetchone():
                    index_boxes += con.execute(
                        f'SELECT minx, maxx, miny, maxy FROM "{name}" WHERE minx IS NOT NULL').fetchall()
            rows = con.execute(
                "SELECT c.min_x, c.min_y, c.max_x, c.max_y, s.organization, s.organization_coordsys_id "
                "FROM gpkg_contents c LEFT JOIN gpkg_spatial_ref_sys s ON c.srs_id = s.srs_id "
                "WHERE c.data_type = 'features'").fetchall()
        finally:
            con.close()
    boxes = [r[:4] for r in rows if None not in r[:4]]
    crs = {f"{(r[4] or '').upper()}:{r[5]}" for r in rows}
    out = {"measured_bbox": None, "measured_crs": None, "footprint_source": None}
    if not boxes and index_boxes:
        west, east = lon_extent((b[0], b[1]) for b in index_boxes)
        out["measured_bbox"] = [round(v, 6) for v in (west, min(b[2] for b in index_boxes),
                                                       east, max(b[3] for b in index_boxes))]
        out["footprint_source"] = "measured:gpkg_rtree"
    elif boxes:
        out["measured_bbox"] = [round(v, 6) for v in (min(b[0] for b in boxes), min(b[1] for b in boxes),
                                                       max(b[2] for b in boxes), max(b[3] for b in boxes))]
        out["footprint_source"] = "measured:gpkg_contents"
    if len(crs) == 1:
        org, _, code = crs.pop().partition(":")
        out["measured_crs"] = EPSG_NAMES.get(int(code), f"{org}:{code}") if org == "EPSG" and code.isdigit() \
            else f"unrecognised: {org}:{code}"
    elif crs:
        out["measured_crs"] = "unrecognised: mixed CRS " + ",".join(sorted(crs))
    return out


def inspect_file(path: pathlib.Path) -> dict:
    """Measure what the file itself says. Unknown stays None."""
    path = pathlib.Path(path)
    info = {"format": None, "members": [], "measured_bbox": None, "measured_crs": None,
            "measured_version": None, "footprint_source": None}
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as archive:
            names = [n for n in archive.namelist() if not n.endswith("/")]
            info["members"] = sorted(names)[:50]
            shps = [n for n in names if n.lower().endswith(".shp")]
            versions = [n for n in names if n.lower().endswith("version.txt")]
            if versions:
                info["measured_version"] = archive.read(versions[0]).decode("utf-8", "replace").strip()[:40]
            if shps:
                info["format"] = "shapefile"
                boxes = [_shp_bbox(archive.open(n).read(100)) for n in shps]
                info["measured_bbox"] = [min(b[0] for b in boxes), min(b[1] for b in boxes),
                                         max(b[2] for b in boxes), max(b[3] for b in boxes)]
                info["footprint_source"] = "measured:shp_header"
                prj = shps[0][:-4] + ".prj"
                prj = next((n for n in names if n.lower() == prj.lower()), None)
                if prj:
                    info["measured_crs"] = _crs_from_prj(archive.read(prj).decode("utf-8", "replace"))
            elif any(n.lower().endswith(".gpkg") for n in names):
                info["format"] = "geopackage"
                member = next(n for n in names if n.lower().endswith(".gpkg"))
                info.update(_gpkg_extent(archive.read(member)))
            elif any(".gdb/" in n.lower() for n in names):
                info["format"] = "file_geodatabase"  # stdlib cannot read extents; left unmeasured
            elif any(n.lower().endswith(".csv") for n in names):
                member = next(n for n in names if n.lower().endswith(".csv"))
                info["format"] = "csv"
                with archive.open(member) as raw:
                    info.update(_csv_footprint(io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")))
                info["footprint_source"] = "measured:csv_coordinates" if info["measured_bbox"] else None
            else:
                info["format"] = "unrecognised_zip"
        return info
    if path.suffix.lower() in (".esrijson", ".json"):
        info.update(_esri_json_polygons(path.read_bytes()))
        return info
    if path.suffix.lower() == ".csv":
        info["format"] = "csv"
        with open(path, encoding="utf-8-sig", newline="") as fh:
            info.update(_csv_footprint(fh))
        info["footprint_source"] = "measured:csv_coordinates" if info["measured_bbox"] else None
        return info
    raise ValueError(f"unsupported reference file type: {path.name}")


def coverage_status(record: dict | None, lat: float, lon: float) -> str:
    """'in_footprint' only when an acquired layer's footprint contains the position.

    Everything else is 'unknown': a missing layer, an unmeasured footprint, a bad position or
    a point outside the footprint. Callers must keep 'unknown' visible, never coerce it to
    'far from port' or 'no anchorage'.
    """
    if not record or record.get("status") != "acquired" or not record.get("footprint"):
        return "unknown"
    try:
        lat, lon = float(lat), float(lon)
    except (TypeError, ValueError):
        return "unknown"
    if not (math.isfinite(lat) and math.isfinite(lon) and -90 <= lat <= 90 and -180 <= lon <= 180):
        return "unknown"
    west, south, east, north = record["footprint"]
    if not south <= lat <= north:
        return "unknown"
    inside = west <= lon <= east if west <= east else (lon >= west or lon <= east)
    return "in_footprint" if inside else "unknown"


def _record(name: str, stored: pathlib.Path, *, retrieved_at: str, method: str, source: str) -> dict:
    spec = LAYERS[name]
    info = inspect_file(stored)
    footprint, fp_source = info["measured_bbox"], info["footprint_source"]
    if footprint is None and spec["declared_bbox"]:
        footprint, fp_source = spec["declared_bbox"], "declared:publisher_metadata"
    meta = stored.parent / spec["metadata_name"] if spec.get("metadata_name") else None
    meta_version = _layer_metadata_version(meta) if meta and meta.exists() else None
    if meta_version:
        info["measured_version"] = meta_version
    return {
        "layer": name, "status": "acquired", "retrieved_at": retrieved_at, "method": method,
        "source": source, "file": stored.name, "bytes": stored.stat().st_size,
        "sha256": sha256_file(stored), "format": info["format"],
        "version": info["measured_version"] or spec["declared_version"],
        "version_source": ("measured:service_layer_metadata" if meta_version else
                           "measured:VERSION.txt" if info["measured_version"] else
                           ("declared" if spec["declared_version"] else None)),
        "measured_crs": info["measured_crs"], "declared_crs": spec["declared_crs"],
        "footprint": footprint, "footprint_source": fp_source,
        "rows": info.get("rows"), "rows_without_coordinates": info.get("rows_without_coordinates"),
        "members": info["members"], "rings": info.get("rings"), "vertices": info.get("vertices"),
        "measured_native_bbox": info.get("measured_native_bbox"),
        "metadata_file": meta.name if meta_version else None,
        "metadata_sha256": sha256_file(meta) if meta_version else None,
    }


def _publish(src: pathlib.Path, dest: pathlib.Path) -> None:
    """Copy into the reference dir without ever replacing a different existing file."""
    if dest.exists():
        if sha256_file(dest) != sha256_file(src):
            raise FileExistsError(f"{dest} already exists with different content; preserved")
        return
    part = dest.with_name(dest.name + ".part")
    shutil.copyfile(src, part)
    os.link(part, dest)  # no-clobber publish
    part.unlink()


def register(name: str, src, ref_dir, *, retrieved_at: str | None = None,
             source: str | None = None) -> dict:
    """Record a manually downloaded file. The original download is copied, never moved."""
    spec = LAYERS[name]
    src = pathlib.Path(src)
    if not src.is_file():
        raise FileNotFoundError(src)
    inspect_file(src)  # reject error pages and unreadable files before anything is copied
    dest_dir = pathlib.Path(ref_dir) / name
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / src.name
    _publish(src, dest)
    return _record(name, dest, retrieved_at=retrieved_at or _now(), method="manual",
                   source=source or spec["source_page"])


def fetch(name: str, ref_dir, *, opener=urllib.request.urlopen, retrieved_at: str | None = None) -> dict:
    spec = LAYERS[name]
    if spec["download_mode"] != "fetch":
        raise ValueError(f"{name} is a manual download: {spec['manual_steps']}")
    dest_dir = pathlib.Path(ref_dir) / name
    dest_dir.mkdir(parents=True, exist_ok=True)
    if spec.get("metadata_url"):
        _download(spec["metadata_url"], dest_dir / spec["metadata_name"], opener)
    url = spec["download_url"]
    dest = dest_dir / (spec.get("download_name") or url.rsplit("/", 1)[-1])
    _download(url, dest, opener, check=inspect_file)
    return _record(name, dest, retrieved_at=retrieved_at or _now(), method="fetch", source=url)


def _download(url: str, dest: pathlib.Path, opener, check=None) -> None:
    """Atomic, size-guarded download; never replaces an existing file; optional content check."""
    if not dest.exists():
        part = dest.with_name(dest.name + ".part")
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with opener(req, timeout=300) as resp:
                if getattr(resp, "status", 200) != 200:
                    raise OSError(f"HTTP {resp.status} for {url}")
                expected = resp.headers.get("Content-Length")
                got = 0
                with open(part, "wb") as out:
                    while True:
                        block = resp.read(1 << 20)
                        if not block:
                            break
                        got += len(block)
                        if got > MAX_BYTES:
                            raise OSError("download exceeds the reference size guard")
                        out.write(block)
            if expected is not None and int(expected) != got:
                raise OSError(f"size mismatch: got {got}, server said {expected}")
            if got == 0:
                raise OSError("empty download")
            if check:
                staged = part.with_name(part.name[:-len(".part")] + ".staged" + dest.suffix)
                os.link(part, staged)
                try:
                    check(staged)  # reject error pages / truncated sets before publishing
                finally:
                    staged.unlink(missing_ok=True)
            os.link(part, dest)
        finally:
            part.unlink(missing_ok=True)


def build_report(manifest_rows: list[dict], *, generated_at: str | None = None) -> dict:
    """Committed metadata: latest acquired record per layer, or an explicit not_acquired row."""
    latest = {}
    for row in manifest_rows:
        if row.get("layer") in LAYERS and row.get("status") == "acquired":
            latest[row["layer"]] = row
    layers = {}
    for name, spec in LAYERS.items():
        row = latest.get(name)
        base = {k: spec[k] for k in ("title", "publisher", "use", "source_page", "license",
                                     "license_url", "attribution", "limitations", "download_mode")}
        measured_keys = ("retrieved_at", "method", "source", "file", "bytes", "sha256", "format", "version",
                         "version_source", "measured_crs", "footprint", "footprint_source",
                         "rows", "rows_without_coordinates", "rings", "vertices", "measured_native_bbox",
                         "metadata_file", "metadata_sha256")
        if row:
            base.update(status="acquired", declared_crs=spec["declared_crs"],
                        **{k: row.get(k) for k in measured_keys})
        else:
            base.update(status="not_acquired", declared_crs=spec["declared_crs"],
                        **{k: None for k in measured_keys})
        base["outside_footprint"] = "unknown"
        layers[name] = base
    return {"generated_at": generated_at or _now(),
            "scope": "metadata only; reference files are git-ignored under data/reference/",
            "coverage_states": list(COVERAGE_STATES), "layers": layers}


def read_manifest(path: pathlib.Path) -> list[dict]:
    path = pathlib.Path(path)
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def append_manifest(path: pathlib.Path, record: dict) -> None:
    path = pathlib.Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a") as fh:
        fh.write(json.dumps(record, sort_keys=True) + "\n")


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
