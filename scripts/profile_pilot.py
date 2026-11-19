
import csv, io, subprocess, collections, statistics, json, sys
p = subprocess.Popen(["zstd","-dc",sys.argv[1] if len(sys.argv) > 1 else "data/raw/ais-2024-01-02.csv.zst"], stdout=subprocess.PIPE)
rdr = csv.DictReader(io.TextIOWrapper(p.stdout, newline=""))
cols = rdr.fieldnames
n = 0
empty = collections.Counter()
nonnum = collections.Counter()
mmsi_len = collections.Counter()
types = collections.Counter()
transceiver = collections.Counter()
status_vals = collections.Counter()
per_mmsi = collections.Counter()
lat_min=lon_min=9e9; lat_max=lon_max=-9e9
sog_max=-9e9; zero_pos=0
imo_prefixed=0
for row in rdr:
    n += 1
    for c in cols:
        if row[c] == "" or row[c] is None:
            empty[c] += 1
    per_mmsi[row["mmsi"]] += 1
    mmsi_len[len(row["mmsi"])] += 1
    types[row["vessel_type"]] += 1
    transceiver[row["transceiver"]] += 1
    status_vals[row["status"]] += 1
    if row["imo"].startswith("IMO"): imo_prefixed += 1
    try:
        la=float(row["latitude"]); lo=float(row["longitude"])
        lat_min=min(lat_min,la); lat_max=max(lat_max,la)
        lon_min=min(lon_min,lo); lon_max=max(lon_max,lo)
        if la==0 and lo==0: zero_pos+=1
    except ValueError: nonnum["latlon"]+=1
    try:
        s=float(row["sog"]); sog_max=max(sog_max,s)
    except ValueError: nonnum["sog"]+=1
    if n >= 2_000_000: break
p.stdout.close(); p.terminate()
out = {
 "columns": cols, "rows_profiled": n,
 "empty_rate": {c: round(empty[c]/n,4) for c in cols if empty[c]},
 "unparsable": dict(nonnum),
 "mmsi_length_counts": dict(mmsi_len),
 "distinct_mmsi_in_sample": len(per_mmsi),
 "reports_per_mmsi_median": statistics.median(per_mmsi.values()),
 "reports_per_mmsi_p95": sorted(per_mmsi.values())[int(.95*len(per_mmsi))],
 "transceiver_counts": dict(transceiver.most_common(6)),
 "top_vessel_type_codes": dict(types.most_common(8)),
 "top_status_codes": dict(status_vals.most_common(8)),
 "lat_range": [lat_min, lat_max], "lon_range": [lon_min, lon_max],
 "zero_zero_positions": zero_pos, "sog_max": sog_max,
 "imo_prefixed_rate": round(imo_prefixed/n,4),
}
print(json.dumps(out, indent=2))
