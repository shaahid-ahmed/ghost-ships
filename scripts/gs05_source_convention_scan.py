"""Measure the real 2024 csv2 export: unavailability convention + structural anomalies.

Item 1 (sentinel authority): per numeric field, how is "unavailable" represented in
the real data — blank/null (current-schema convention) vs the legacy exact sentinels
(sog 102.3, cog 360.0, heading 511) — and how many values fall outside the Jul-2026
dictionary's Valid Domain. Item 2 (quarantine): rows whose CSV field count != 17, and
fully blank rows (the only things the structural quarantine branch acts on).
"""
import csv, io, json, sys
from pyspark.sql import SparkSession

EXPECTED_HEADER = ["mmsi","base_date_time","longitude","latitude","sog","cog","heading",
    "vessel_name","imo","call_sign","vessel_type","status","length","width","draft","cargo","transceiver"]

paths = sys.argv[1:]
spark = (SparkSession.builder.appName("gs05-sentinel-scan")
         .config("spark.sql.session.timeZone","UTC").getOrCreate())
sc = spark.sparkContext

def scan_line(line):
    # returns a dict of tallies for one physical line
    t = {}
    if line == "":
        return [("blank_line", 1)]
    try:
        fields = next(csv.reader(io.StringIO(line)))
    except Exception:
        return [("unparseable_line", 1)]
    n = len(fields)
    out = [("nfields_%d" % n, 1), ("rows", 1)]
    if n != 17:
        out.append(("structural_anomaly", 1))
        return out
    # idx: longitude2 latitude3 sog4 cog5 heading6
    def tally(name, raw, sentinel, dom_lo, dom_hi):
        res=[]
        v = raw.strip()
        if v == "":
            res.append((name+"_blank",1)); return res
        try:
            x = float(v)
        except ValueError:
            res.append((name+"_nonnumeric",1)); return res
        if sentinel is not None and x == sentinel:
            res.append((name+"_legacy_sentinel",1))
        if dom_lo <= x <= dom_hi:
            res.append((name+"_in_domain",1))
        else:
            res.append((name+"_out_of_domain",1))
        return res
    out += tally("sog", fields[4], 102.3, 0.0, 99.9)
    out += tally("cog", fields[5], 360.0, 0.0, 359.9)
    out += tally("heading", fields[6], 511.0, 0.0, 359.0)
    out += tally("lon", fields[2], 181.0, -179.99999, 179.99999)
    out += tally("lat", fields[3], 91.0, -89.99999, 89.99999)
    return out

per_path = {}
for p in paths:
    rdd = sc.textFile(p)
    header = rdd.first()
    body = rdd.filter(lambda ln: ln != header)
    counts = body.flatMap(scan_line).reduceByKey(lambda a,b: a+b).collectAsMap()
    per_path[p] = {"header_ok": header.split(",") == EXPECTED_HEADER,
                   "header": header, "counts": {k:int(v) for k,v in counts.items()}}
    print("SCAN_PATH " + json.dumps({"path": p, **per_path[p]}, sort_keys=True))

print("SENTINEL_SCAN_RESULT=" + json.dumps(per_path, sort_keys=True))
spark.stop()
