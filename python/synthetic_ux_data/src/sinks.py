"""Écrivains en flux : JSONL (éventuellement gzip, avec empreinte SHA-256), CSV, Parquet (pyarrow optionnel)."""
from __future__ import annotations

import csv
import gzip
import hashlib
import json
from pathlib import Path

from .common import iso_ms, parse_iso_ms
from .event_schema import FIELDS

_ENC = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"))
dumps = _ENC.encode


class JsonlSink:
    def __init__(self, path: Path, compress: bool = False):
        self.path = Path(path)
        self.fh = gzip.open(self.path, "wb", compresslevel=3) if compress else open(self.path, "wb")
        self.sha = hashlib.sha256()   # empreinte du contenu NON compressé (indépendante des métadonnées gzip)
        self.count = 0

    def write_line(self, line: str):
        b = line.encode("utf-8")
        self.fh.write(b)
        self.sha.update(b)
        self.count += 1

    def close(self):
        self.fh.close()

    @property
    def sha256(self):
        return self.sha.hexdigest()


class CsvSink:
    def __init__(self, path: Path, columns: list[str]):
        self.fh = open(path, "w", newline="", encoding="utf-8")
        self.w = csv.writer(self.fh, lineterminator="\n")
        self.columns = columns
        self.w.writerow(columns)
        self.count = 0

    def write(self, row: dict):
        self.w.writerow([row[c] for c in self.columns])
        self.count += 1

    def write_values(self, values):
        self.w.writerow(values)
        self.count += 1

    def close(self):
        self.fh.close()


def pyarrow_available() -> bool:
    try:
        import pyarrow  # noqa: F401
        import pyarrow.parquet  # noqa: F401
        return True
    except Exception:
        return False


class ParquetSink:
    """Parquet par groupes de lignes. `properties` est stocké en chaîne JSON (portable Spark 3.3 / ClickHouse)."""

    def __init__(self, path: Path, row_group_size: int = 100_000):
        import pyarrow as pa
        import pyarrow.parquet as pq
        self.pa = pa
        self.row_group_size = row_group_size
        fields = []
        for f in FIELDS:
            t = {"string": pa.string(), "int": pa.int32(), "bool": pa.bool_(), "timestamp": pa.timestamp("ms", tz="UTC")}[f.dtype]
            fields.append(pa.field(f.name, t, nullable=f.nullable))
        fields.append(pa.field("properties", pa.string(), nullable=False))
        self.schema = pa.schema(fields)
        self.writer = pq.ParquetWriter(str(path), self.schema, compression="snappy")
        self.buf = {f.name: [] for f in FIELDS}
        self.buf["properties"] = []
        self.count = 0

    def add(self, rec: dict, event_ms: int, collector_ms: int, props_json: str):
        for f in FIELDS:
            n = f.name
            if n == "event_timestamp":
                self.buf[n].append(event_ms)
            elif n == "collector_timestamp":
                self.buf[n].append(collector_ms)
            else:
                self.buf[n].append(rec[n])
        self.buf["properties"].append(props_json)
        self.count += 1
        if len(self.buf["properties"]) >= self.row_group_size:
            self._flush()

    def _flush(self):
        pa = self.pa
        if not self.buf["properties"]:
            return
        arrays = []
        for fld in self.schema:
            vals = self.buf[fld.name]
            if pa.types.is_timestamp(fld.type):
                arrays.append(pa.array(vals, type=pa.int64()).cast(fld.type))
            else:
                arrays.append(pa.array(vals, type=fld.type))
        self.writer.write_table(pa.Table.from_arrays(arrays, schema=self.schema))
        for k in self.buf:
            self.buf[k] = []

    def close(self):
        self._flush()
        self.writer.close()


def convert_jsonl_to_parquet(src: Path, dst: Path, row_group_size: int = 100_000) -> int:
    """Convertit un events.jsonl(.gz) existant en Parquet (même ordre, mêmes valeurs)."""
    if not pyarrow_available():
        raise RuntimeError("pyarrow est requis : pip install pyarrow")
    opener = gzip.open if str(src).endswith(".gz") else open
    sink = ParquetSink(dst, row_group_size)
    with opener(src, "rt", encoding="utf-8") as fh:
        for line in fh:
            rec = json.loads(line)
            props = rec.pop("properties")
            ets = parse_iso_ms(rec["event_timestamp"])
            cts = parse_iso_ms(rec["collector_timestamp"])
            sink.add(rec, ets, cts, dumps(props))
    sink.close()
    return sink.count


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="Convertit events.jsonl(.gz) en Parquet")
    ap.add_argument("src")
    ap.add_argument("dst")
    a = ap.parse_args()
    print(convert_jsonl_to_parquet(Path(a.src), Path(a.dst)), "lignes écrites")
