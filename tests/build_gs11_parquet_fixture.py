"""Run with PYTHONPATH pointing at the GS-05 checkout that defines the schema."""
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from ghost_ships.lake.parquet_day import _schema


def build(path):
    schema = _schema(pa)
    rows = []
    for i in range(3):
        row = {f.name: None for f in schema}
        row.update(source_date="2024-01-01", source_file="synthetic", source_sha256="0"*64,
                   source_snapshot="fixture", source_row_key=str(i), source_ordinal=i+1,
                   schema_version="fixture", disposition="quarantine" if i == 2 else "bronze",
                   has_valid_position=i == 0, qc_flags=[] if i == 0 else ["fixture"],
                   reason="wrong_field_count" if i == 2 else None,
                   raw_fields=["short"] if i == 2 else None)
        if i < 2:
            row.update(mmsi="000000001", raw_mmsi="000000001",
                       parsed_lat=40.25 if i == 0 else None,
                       event_time_utc=datetime(2024, 1, 1, microsecond=i+1, tzinfo=timezone.utc))
        rows.append(row)
    with Path(path).open("xb") as stream:
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), stream)


if __name__ == "__main__":
    build(sys.argv[1])
