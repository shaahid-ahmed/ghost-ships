"""GS-03 reference layers: measured metadata, explicit unknown coverage. No network."""
import io
import json
import math
from pathlib import Path
import struct
import sys
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from ghost_ships.reference import layers as ref  # noqa: E402

WGS84_PRJ = ('GEOGCS["GCS_WGS_1984",DATUM["D_WGS_1984",SPHEROID["WGS_1984",6378137.0,'
             '298.257223563]],PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]]')
NAD83_PRJ = ('GEOGCS["GCS_North_American_1983",DATUM["D_North_American_1983",SPHEROID['
             '"GRS_1980",6378137.0,298.257222101]],PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]]')


def shp_header(xmin, ymin, xmax, ymax, shape_type=3):
    head = struct.pack(">i", 9994) + b"\0" * 20 + struct.pack(">i", 50)
    head += struct.pack("<ii", 1000, shape_type) + struct.pack("<4d", xmin, ymin, xmax, ymax)
    return head + struct.pack("<4d", 0, 0, 0, 0)


def make_zip(path, members):
    with zipfile.ZipFile(path, "w") as archive:
        for name, data in members.items():
            archive.writestr(name, data)
    return path


class TestLayerSpecs(unittest.TestCase):
    def test_every_layer_records_terms_and_limits(self):
        self.assertEqual(set(ref.LAYERS), {"wpi", "anchorages", "coastline", "principal_ports", "eez"})
        for name, spec in ref.LAYERS.items():
            with self.subTest(layer=name):
                for key in ("title", "publisher", "source_page", "license", "attribution", "use"):
                    self.assertTrue(str(spec[key]).strip(), key)
                self.assertIn(spec["download_mode"], {"fetch", "manual"})
                self.assertGreaterEqual(len(spec["limitations"]), 2)
                if spec["download_mode"] == "fetch":
                    self.assertTrue(spec["download_url"].startswith("https://"))

    def test_anchorage_layer_states_what_it_cannot_see(self):
        text = " ".join(ref.LAYERS["anchorages"]["limitations"]).lower()
        self.assertIn("informal", text)
        self.assertIn("unknown", text)


class TestInspection(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())

    def test_shapefile_footprint_crs_and_version_are_measured(self):
        z = make_zip(self.tmp / "ne.zip", {
            "ne_10m_coastline.shp": shp_header(-180, -85.2, 180, 83.6),
            "ne_10m_coastline.prj": WGS84_PRJ,
            "ne_10m_coastline.VERSION.txt": "5.1.1\n"})
        info = ref.inspect_file(z)
        self.assertEqual(info["measured_bbox"], [-180.0, -85.2, 180.0, 83.6])
        self.assertEqual(info["measured_crs"], "EPSG:4326 (WGS 84)")
        self.assertEqual(info["measured_version"], "5.1.1")
        self.assertEqual(info["footprint_source"], "measured:shp_header")
        self.assertEqual(info["format"], "shapefile")

    def test_nad83_is_not_reported_as_wgs84(self):
        z = make_zip(self.tmp / "anch.zip", {"a/Anchorage.shp": shp_header(-160, 17, 145, 60, 5),
                                            "a/Anchorage.prj": NAD83_PRJ})
        self.assertEqual(ref.inspect_file(z)["measured_crs"], "EPSG:4269 (NAD83)")

    def test_unrecognised_prj_is_flagged_not_guessed(self):
        z = make_zip(self.tmp / "x.zip", {"x.shp": shp_header(0, 0, 1, 1),
                                         "x.prj": 'PROJCS["Some_Local_Grid"]'})
        self.assertTrue(ref.inspect_file(z)["measured_crs"].startswith("unrecognised"))

    def test_geodatabase_footprint_is_marked_declared_not_measured(self):
        z = make_zip(self.tmp / "g.zip", {"Anchorage.gdb/a00000001.gdbtable": b"\0" * 40})
        info = ref.inspect_file(z)
        self.assertEqual(info["format"], "file_geodatabase")
        self.assertIsNone(info["measured_bbox"])
        self.assertIsNone(info["footprint_source"])

    def test_geopackage_extent_and_crs_are_measured(self):
        import sqlite3
        gpkg = self.tmp / "Anchorage.gpkg"
        con = sqlite3.connect(gpkg)
        con.execute("CREATE TABLE gpkg_spatial_ref_sys (srs_name TEXT, srs_id INTEGER, organization TEXT,"
                    " organization_coordsys_id INTEGER, definition TEXT)")
        con.execute("CREATE TABLE gpkg_contents (table_name TEXT, data_type TEXT, identifier TEXT,"
                    " min_x REAL, min_y REAL, max_x REAL, max_y REAL, srs_id INTEGER)")
        con.execute("INSERT INTO gpkg_spatial_ref_sys VALUES ('NAD83', 4269, 'EPSG', 4269, 'GEOGCS[NAD83]')")
        con.execute("INSERT INTO gpkg_contents VALUES ('Anchorage','features','Anchorage',-158.1,17.9,-64.5,48.9,4269)")
        con.commit(); con.close()
        z = make_zip(self.tmp / "Anchorage.zip", {"Anchorage.gpkg": gpkg.read_bytes()})
        info = ref.inspect_file(z)
        self.assertEqual(info["format"], "geopackage")
        self.assertEqual(info["measured_bbox"], [-158.1, 17.9, -64.5, 48.9])
        self.assertEqual(info["measured_crs"], "EPSG:4269 (NAD83)")
        self.assertEqual(info["footprint_source"], "measured:gpkg_contents")

    def test_geopackage_without_contents_extent_uses_spatial_index_and_wraps(self):
        import sqlite3
        gpkg = self.tmp / "Anchorage.gpkg"
        con = sqlite3.connect(gpkg)
        con.execute("CREATE TABLE gpkg_spatial_ref_sys (srs_name TEXT, srs_id INTEGER, organization TEXT,"
                    " organization_coordsys_id INTEGER, definition TEXT)")
        con.execute("CREATE TABLE gpkg_contents (table_name TEXT, data_type TEXT, identifier TEXT,"
                    " min_x REAL, min_y REAL, max_x REAL, max_y REAL, srs_id INTEGER)")
        con.execute("CREATE TABLE gpkg_geometry_columns (table_name TEXT, column_name TEXT,"
                    " geometry_type_name TEXT, srs_id INTEGER)")
        con.execute("CREATE TABLE rtree_Anchorage_shape (id INTEGER, minx REAL, maxx REAL, miny REAL, maxy REAL)")
        con.execute("INSERT INTO gpkg_spatial_ref_sys VALUES ('NAD83', 4269, 'EPSG', 4269, '')")
        con.execute("INSERT INTO gpkg_contents VALUES ('Anchorage','features','A',NULL,NULL,NULL,NULL,4269)")
        con.execute("INSERT INTO gpkg_geometry_columns VALUES ('Anchorage','shape','MULTIPOLYGON',4269)")
        con.executemany("INSERT INTO rtree_Anchorage_shape VALUES (?,?,?,?,?)", [
            (1, -159.7, -157.0, 19.0, 22.0),   # Hawaii
            (2, -124.0, -70.0, 25.0, 48.0),    # CONUS
            (3, 144.6, 145.6, 13.4, 15.0)])    # Guam
        con.commit(); con.close()
        z = make_zip(self.tmp / "Anchorage.zip", {"Anchorage.gpkg": gpkg.read_bytes()})
        info = ref.inspect_file(z)
        self.assertEqual(info["footprint_source"], "measured:gpkg_rtree")
        self.assertEqual(info["measured_bbox"], [144.6, 13.4, -70.0, 48.0])  # wraps across 180
        rec = {"status": "acquired", "footprint": info["measured_bbox"]}
        self.assertEqual(ref.coverage_status(rec, 45.0, 10.0), "unknown")  # Europe is not covered
        self.assertEqual(ref.coverage_status(rec, 21.0, -158.0), "in_footprint")

    def test_wrapped_extent_keeps_plain_box_when_no_dateline_crossing(self):
        self.assertEqual(ref.lon_extent([(-80, -70), (-60, -50)]), (-80, -50))
        self.assertEqual(ref.lon_extent([(170, 175), (-178, -170)]), (170, -170))

    def test_csv_port_footprint_is_measured(self):
        p = self.tmp / "UpdatedPub150.csv"
        p.write_text("World Port Index Number,Main Port Name,Latitude,Longitude\n"
                     "1,A,40.7,-74.0\n2,B,-33.9,151.2\n3,C,,\n")
        info = ref.inspect_file(p)
        self.assertEqual(info["format"], "csv")
        self.assertEqual(info["rows"], 3)
        self.assertEqual(info["rows_without_coordinates"], 1)
        self.assertEqual(info["measured_bbox"], [-74.0, -33.9, 151.2, 40.7])

    def test_csv_without_coordinate_columns_fails_loudly(self):
        p = self.tmp / "bad.csv"
        p.write_text("name,x\nA,1\n")
        with self.assertRaisesRegex(ValueError, "latitude"):
            ref.inspect_file(p)


class TestCoverage(unittest.TestCase):
    def record(self, bbox, status="acquired"):
        return {"status": status, "footprint": bbox}

    def test_missing_or_unacquired_layer_is_unknown(self):
        self.assertEqual(ref.coverage_status(None, 40.0, -74.0), "unknown")
        self.assertEqual(ref.coverage_status(self.record([-80, 30, -70, 45], "not_acquired"), 40, -74), "unknown")
        self.assertEqual(ref.coverage_status(self.record(None), 40, -74), "unknown")

    def test_outside_footprint_or_bad_position_is_unknown_not_far_from_port(self):
        rec = self.record([-80, 30, -70, 45])
        self.assertEqual(ref.coverage_status(rec, 40, -74), "in_footprint")
        self.assertEqual(ref.coverage_status(rec, 10, -74), "unknown")
        self.assertEqual(ref.coverage_status(rec, math.nan, -74), "unknown")
        self.assertEqual(ref.coverage_status(rec, 91, -74), "unknown")

    def test_dateline_crossing_footprint(self):
        rec = self.record([144, 13, -64, 61])  # west > east: wraps across 180
        self.assertEqual(ref.coverage_status(rec, 20, 170), "in_footprint")
        self.assertEqual(ref.coverage_status(rec, 20, -150), "in_footprint")
        self.assertEqual(ref.coverage_status(rec, 20, 0), "unknown")


def merc(lon, lat):
    return list(ref.lonlat_to_mercator(lon, lat))


def square(lon, lat, d=0.05):
    ring = [merc(lon - d, lat - d), merc(lon + d, lat - d), merc(lon + d, lat + d), merc(lon - d, lat + d)]
    return ring + [ring[0]]


def feature_set(features, **extra):
    doc = {"geometryType": "esriGeometryPolygon", "objectIdFieldName": "OBJECTID",
           "spatialReference": {"wkid": 102100, "latestWkid": 3857}, "features": features}
    doc.update(extra)
    return json.dumps(doc).encode()


NY = {"attributes": {"OBJECTID": 1, "PORTNAME": "Port of New York and New Jersey", "RANK": 3},
      "geometry": {"rings": [square(-74.05, 40.65)]}}
ANC = {"attributes": {"OBJECTID": 2, "PORTNAME": "Anchorage, AK", "RANK": 90},
       "geometry": {"rings": [square(-149.9, 61.23), square(-149.7, 61.1, 0.01)]}}
PORTS = feature_set([NY, ANC])
META = {"name": "Principal_Ports", "type": "Feature Layer", "geometryType": "esriGeometryPolygon",
        "objectIdField": "OBJECTID", "description": "Principal ports ... tonnage summaries ... for CY 2023.",
        "editingInfo": {"dataLastEditDate": 1784046070000}}
ITEM = {"id": ref.PP_ITEM, "url": ref.PP_LAYER, "modified": 1793753037000,
        "licenseInfo": "<div>Publicly available without use restrictions; national scale, not for "
                       "local-scale mapping.</div>",
        "accessInformation": "<span>Acknowledgment of USACE &amp; BTS</span>"}


def service(features=PORTS, meta=META, ids=(1, 2), count=2, item=ITEM):
    """Responses of the five URLs a principal_ports fetch reads (bytes, or a dict to encode)."""
    enc = lambda v: v if isinstance(v, bytes) else json.dumps(v).encode()
    return {"features": enc(features), "meta": enc(meta), "item": enc(item),
            "ids": enc({"objectIdFieldName": "OBJECTID", "objectIds": list(ids)} if isinstance(ids, tuple) else ids),
            "count": enc({"count": count} if isinstance(count, int) else count)}


def responder(by_url):
    class Resp(io.BytesIO):
        status = 200

        def __init__(self, data):
            super().__init__(data)
            self.headers = {"Content-Length": str(len(data))}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            self.close()

    def opener(req, timeout=None):
        url = req.full_url
        if "/sharing/rest/content/items/" in url:
            return Resp(by_url["item"])
        if "returnIdsOnly=true" in url:
            return Resp(by_url["ids"])
        if "returnCountOnly=true" in url:
            return Resp(by_url["count"])
        return Resp(by_url["features"] if "/query" in url else by_url["meta"])
    return opener


class TestPrincipalPorts(unittest.TestCase):
    """USACE principal ports: EPSG:3857 polygons, measured and converted to WGS 84 (PO, GS-03 #4)."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.ref_dir = self.tmp / "data/reference"

    def test_web_mercator_inverse_is_exact_on_known_points(self):
        edge = 20037508.342789244
        self.assertEqual(ref.mercator_to_lonlat(0.0, 0.0), (0.0, 0.0))
        self.assertAlmostEqual(ref.mercator_to_lonlat(edge, 0)[0], 180.0, places=9)
        self.assertAlmostEqual(ref.mercator_to_lonlat(0, edge)[1], 85.0511287798066, places=9)
        for lon, lat in ((-74.006, 40.7128), (-157.86, 21.31), (-166.53, 53.89), (-64.51, 17.62)):
            back = ref.mercator_to_lonlat(*ref.lonlat_to_mercator(lon, lat))
            self.assertAlmostEqual(back[0], lon, places=9)
            self.assertAlmostEqual(back[1], lat, places=9)
        # the service's advertised extent converts to the data.gov declared bbox
        west, south = ref.mercator_to_lonlat(-18565289.717, 1993523.1208)
        east, north = ref.mercator_to_lonlat(-7181517.7713, 8737821.7476)
        declared = ref.LAYERS["principal_ports"]["declared_bbox"]
        for got, want in zip((west, south, east, north), declared):
            self.assertAlmostEqual(got, want, places=4)

    def test_polygon_feature_set_is_measured_in_wgs84(self):
        path = self.tmp / "principal_ports_features.esrijson"
        path.write_bytes(PORTS)
        info = ref.inspect_file(path)
        self.assertEqual(info["format"], "esri_json_polygons")
        self.assertEqual(info["measured_crs"], "EPSG:3857 (WGS 84 / Pseudo-Mercator)")
        self.assertEqual((info["rows"], info["rings"], info["vertices"]), (2, 3, 15))
        west, south, east, north = info["measured_bbox"]
        self.assertAlmostEqual(west, -149.95, places=6)
        self.assertAlmostEqual(east, -74.0, places=6)
        self.assertAlmostEqual(south, 40.6, places=6)
        self.assertAlmostEqual(north, 61.28, places=6)
        self.assertLess(info["measured_native_bbox"][0], -1.6e7)  # metres, not degrees
        self.assertIn("spherical inverse", info["footprint_source"])

    def test_defective_feature_sets_fail_closed(self):
        ring = square(-74, 40.6)
        cases = {
            "truncated": feature_set([{"geometry": {"rings": [ring]}}], exceededTransferLimit=True),
            "error": json.dumps({"error": {"code": 400, "message": "Invalid query"}, "features": []}).encode(),
            "points": json.dumps({"geometryType": "esriGeometryPoint", "spatialReference": {"wkid": 3857},
                                  "features": [{"geometry": {"x": 0, "y": 0}}]}).encode(),
            "open ring": feature_set([{"geometry": {"rings": [ring[:-1]]}}]),
            "empty": feature_set([]),
            "no geometry": feature_set([{"attributes": {}}]),
            "nan": feature_set([{"geometry": {"rings": [[[float("nan"), 0]] * 4]}}]).replace(b"NaN", b"NaN"),
            "unknown CRS": json.dumps({"geometryType": "esriGeometryPolygon", "spatialReference": {"wkid": 2263},
                                       "features": [{"geometry": {"rings": [ring]}}]}).encode(),
            "html": b"<!DOCTYPE html><html>Service unavailable</html>",
        }
        for name, data in cases.items():
            path = self.tmp / f"{name.replace(' ', '_')}.esrijson"
            path.write_bytes(data)
            with self.subTest(case=name), self.assertRaises(ValueError):
                ref.inspect_file(path)

    def test_fetch_records_measured_version_footprint_and_both_checksums(self):
        rec = ref.fetch("principal_ports", self.ref_dir, retrieved_at="2026-12-07T00:00:00Z",
                        opener=responder(service()))
        self.assertEqual(rec["status"], "acquired")
        self.assertEqual(rec["file"], "principal_ports_features.esrijson")
        self.assertEqual(rec["version"], "CY 2023; service data last edited 2026-07-14T16:21:10Z")
        self.assertEqual(rec["version_source"], "measured:service_layer_metadata")
        self.assertRegex(rec["sha256"], r"^[0-9a-f]{64}$")
        self.assertRegex(rec["metadata_sha256"], r"^[0-9a-f]{64}$")
        self.assertEqual(rec["rows"], 2)
        self.assertTrue(rec["footprint_source"].startswith("measured:"))
        self.assertIn("outSR=3857", rec["source"])
        check = rec["service_check"]
        self.assertEqual((check["objectid_field"], check["service_count"], check["features_matched"]),
                         ("OBJECTID", 2, 2))
        self.assertEqual(check["item_id"], ref.PP_ITEM)
        self.assertEqual(check["license_text"],
                         "Publicly available without use restrictions; national scale, not for local-scale mapping.")
        self.assertEqual(check["attribution_text"], "Acknowledgment of USACE & BTS")
        self.assertEqual(sorted(check["files"]), sorted(
            ["principal_ports_features.esrijson", "principal_ports_layer.json", "principal_ports_ids.json",
             "principal_ports_count.json", "principal_ports_item.json"]))
        self.assertEqual(check["files"]["principal_ports_layer.json"], rec["metadata_sha256"])
        report = ref.build_report([rec], generated_at="t")["layers"]
        self.assertEqual(report["principal_ports"]["status"], "acquired")
        self.assertEqual(report["principal_ports"]["service_check"], check)
        self.assertEqual(report["wpi"]["status"], "not_acquired", "WPI stays not_acquired")

    def assert_nothing_published(self):
        folder = self.ref_dir / "principal_ports"
        self.assertEqual([p.name for p in folder.iterdir()] if folder.exists() else [], [])

    def test_truncated_download_is_never_published(self):
        bad = feature_set([{"attributes": {"OBJECTID": 1}, "geometry": {"rings": [square(-74, 40.6)]}}],
                          exceededTransferLimit=True)
        with self.assertRaisesRegex(ValueError, "exceededTransferLimit"):
            ref.fetch("principal_ports", self.ref_dir, retrieved_at="t", opener=responder(service(features=bad)))
        self.assert_nothing_published()

    def test_incomplete_or_inconsistent_layers_are_never_published(self):
        """Review case: one valid polygon, no truncation flag, while the service lists more."""
        cases = {
            "unflagged partial set": (service(features=feature_set([NY])), "not the whole layer"),
            "duplicate feature ID": (service(features=feature_set([NY, dict(ANC, attributes={"OBJECTID": 1})]),
                                             ids=(1,), count=1), "duplicate OBJECTID"),
            "feature without ID": (service(features=feature_set([NY, dict(ANC, attributes={})])), "no integer"),
            "unexpected feature ID": (service(features=feature_set(
                [NY, dict(ANC, attributes={"OBJECTID": 7})])), "not the whole layer"),
            "duplicate service ID": (service(ids=(1, 1), count=2), "duplicates"),
            "count disagrees": (service(count=3), "disagrees"),
            "ID list error": (service(ids={"error": {"code": 400}}), "service error"),
            "ID list for another field": (service(ids={"objectIdFieldName": "FID", "objectIds": [1, 2]}),
                                          "integer list"),
        }
        for name, (responses, message) in cases.items():
            with self.subTest(case=name):
                with self.assertRaisesRegex(ValueError, message):
                    ref.fetch("principal_ports", self.ref_dir, retrieved_at="t", opener=responder(responses))
                self.assert_nothing_published()

    def test_bad_metadata_or_terms_are_never_published(self):
        """Review case: a metadata error payload beside valid features must not be acquired."""
        no_date = dict(META, editingInfo={})
        cases = {
            "metadata error": (service(meta={"error": {"code": 403}}), "service error"),
            "metadata html": (service(meta=b"<html>Service unavailable</html>"), "not ArcGIS JSON"),
            "no last edit date": (service(meta=no_date), "last-edit"),
            "no data year": (service(meta=dict(META, description="Principal ports")), "data year"),
            "points layer": (service(meta=dict(META, geometryType="esriGeometryPoint")), "polygon feature layer"),
            "item for another service": (service(item=dict(ITEM, url="https://example.com/x")), "does not describe"),
            "item without terms": (service(item=dict(ITEM, licenseInfo="")), "no licence"),
            "item error": (service(item={"error": {"code": 498}}), "service error"),
        }
        for name, (responses, message) in cases.items():
            with self.subTest(case=name):
                with self.assertRaisesRegex(ValueError, message):
                    ref.fetch("principal_ports", self.ref_dir, retrieved_at="t", opener=responder(responses))
                self.assert_nothing_published()

    def test_refetch_never_replaces_different_existing_files(self):
        ref.fetch("principal_ports", self.ref_dir, retrieved_at="t", opener=responder(service()))
        folder = self.ref_dir / "principal_ports"
        before = {p.name: p.read_bytes() for p in folder.iterdir()}
        ref.fetch("principal_ports", self.ref_dir, retrieved_at="t", opener=responder(service()))  # same: fine
        changed = dict(META, editingInfo={"dataLastEditDate": 1790000000000})
        with self.assertRaises(FileExistsError):
            ref.fetch("principal_ports", self.ref_dir, retrieved_at="t", opener=responder(service(meta=changed)))
        self.assertEqual({p.name: p.read_bytes() for p in folder.iterdir()}, before)
        # a conflict in a later file must not leave earlier missing files half-published
        (folder / "principal_ports_ids.json").unlink()
        (folder / "principal_ports_count.json").unlink()
        newer = dict(ITEM, modified=1799999999000)
        with self.assertRaises(FileExistsError):
            ref.fetch("principal_ports", self.ref_dir, retrieved_at="t", opener=responder(service(item=newer)))
        self.assertFalse((folder / "principal_ports_ids.json").exists())
        self.assertFalse((folder / "principal_ports_count.json").exists())

    def test_record_rechecks_files_on_disk(self):
        rec = ref.fetch("principal_ports", self.ref_dir, retrieved_at="t", opener=responder(service()))
        folder = self.ref_dir / "principal_ports"
        (folder / "principal_ports_ids.json").unlink()
        with self.assertRaisesRegex(ValueError, "missing"):
            ref._record("principal_ports", folder / rec["file"], retrieved_at="t", method="fetch", source="x")

    def test_footprint_coverage_and_limits_never_mean_far_from_port(self):
        path = self.tmp / "principal_ports_features.esrijson"
        path.write_bytes(PORTS)
        record = {"status": "acquired", "footprint": ref.inspect_file(path)["measured_bbox"]}
        self.assertEqual(ref.coverage_status(record, 40.65, -74.05), "in_footprint")
        self.assertEqual(ref.coverage_status(record, 51.5, -0.1), "unknown")  # London: outside, unknown
        text = " ".join(ref.LAYERS["principal_ports"]["limitations"]).lower()
        self.assertIn("unknown", text)
        self.assertIn("never 'far from port'", text)
        self.assertIn("150", text)
        self.assertIn("local-scale mapping", text)
        spec = ref.LAYERS["principal_ports"]
        self.assertIn("BTS", spec["attribution"])
        self.assertIn("Waterborne Commerce Statistics Center", spec["attribution"])
        self.assertEqual(spec["license_url"], f"https://www.arcgis.com/sharing/rest/content/items/{ref.PP_ITEM}?f=json")


class TestRegisterAndReport(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.ref_dir = self.tmp / "data/reference"

    def test_register_copies_without_touching_source_and_never_overwrites(self):
        src = self.tmp / "UpdatedPub150.csv"
        src.write_text("Latitude,Longitude\n1,2\n")
        before = src.read_bytes()
        rec = ref.register("wpi", src, self.ref_dir, retrieved_at="2026-11-23T00:00:00Z")
        self.assertEqual(rec["status"], "acquired")
        self.assertRegex(rec["sha256"], r"^[0-9a-f]{64}$")
        self.assertEqual(src.read_bytes(), before)
        self.assertTrue((self.ref_dir / "wpi" / src.name).exists())
        src.write_text("Latitude,Longitude\n3,4\n")  # different content, same name
        with self.assertRaisesRegex(FileExistsError, "different"):
            ref.register("wpi", src, self.ref_dir, retrieved_at="2026-11-23T00:00:00Z")

    def test_error_page_is_rejected_before_it_reaches_the_reference_dir(self):
        src = self.tmp / "WPI.zip"
        src.write_text("<!DOCTYPE html><html>Under maintenance</html>")
        with self.assertRaisesRegex(ValueError, "unsupported"):
            ref.register("wpi", src, self.ref_dir, retrieved_at="t")
        self.assertFalse((self.ref_dir / "wpi" / "WPI.zip").exists())

    def test_register_records_the_actual_download_source(self):
        src = self.tmp / "UpdatedPub150.csv"
        src.write_text("Latitude,Longitude\n1,2\n")
        mirror = "https://mirror.example/updatedpub150.csv"
        rec = ref.register("wpi", src, self.ref_dir, retrieved_at="t", source=mirror)
        self.assertEqual(rec["source"], mirror)
        report = ref.build_report([rec], generated_at="t")
        self.assertEqual(report["layers"]["wpi"]["source"], mirror)

    def test_unknown_layer_is_rejected(self):
        with self.assertRaises(KeyError):
            ref.register("roads", self.tmp / "x.csv", self.ref_dir, retrieved_at="t")

    def test_fetch_refuses_manual_layers(self):
        with self.assertRaisesRegex(ValueError, "manual"):
            ref.fetch("eez", self.ref_dir, opener=lambda *a, **k: None)

    def test_fetch_is_atomic_and_registers(self):
        body = io.BytesIO()
        with zipfile.ZipFile(body, "w") as archive:
            archive.writestr("ne_10m_coastline.shp", shp_header(-180, -85, 180, 83))
            archive.writestr("ne_10m_coastline.prj", WGS84_PRJ)
        payload = body.getvalue()

        class Resp(io.BytesIO):
            status = 200
            headers = {"Content-Length": str(len(payload))}
            def __enter__(self): return self
            def __exit__(self, *a): self.close()

        rec = ref.fetch("coastline", self.ref_dir, opener=lambda req, timeout=None: Resp(payload),
                        retrieved_at="2026-11-23T00:00:00Z")
        self.assertEqual(rec["status"], "acquired")
        self.assertEqual(rec["measured_crs"], "EPSG:4326 (WGS 84)")
        self.assertFalse(list((self.ref_dir / "coastline").glob("*.part")))

    def test_report_marks_unacquired_layers_without_inventing_measurements(self):
        report = ref.build_report([], generated_at="2026-11-23T00:00:00Z")
        for name in ref.LAYERS:
            row = report["layers"][name]
            self.assertEqual(row["status"], "not_acquired")
            self.assertIsNone(row["sha256"])
            self.assertIsNone(row["footprint"])

    def test_committed_reference_doc_is_consistent(self):
        doc = json.loads((ROOT / "docs/reference_layers.json").read_text())
        self.assertEqual(set(doc["layers"]), set(ref.LAYERS))
        for name, row in doc["layers"].items():
            with self.subTest(layer=name):
                self.assertTrue(row["license"] and row["attribution"])
                if row["status"] == "acquired":
                    self.assertRegex(row["sha256"], r"^[0-9a-f]{64}$")
                    self.assertTrue(row["footprint_source"])
                else:
                    self.assertIsNone(row["sha256"])


if __name__ == "__main__":
    unittest.main()
