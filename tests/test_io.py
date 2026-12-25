"""End-to-end differential tests for `bts` CSV and Parquet loading.

Generates Parquet files with pyarrow, Polars, and DuckDB (nulls, int64/int32/uint32, float64/float32,
NaN/inf/-0.0, timestamps in ns/us/ms with and without UTC, dates, tricky strings, multiple row groups
and pages, SNAPPY/ZSTD/GZIP/uncompressed, V1/V2 pages, dictionary/plain/delta/byte-stream-split
encodings) plus CSV files, runs the `bts` binary on them, and checks every output cell exactly
against values read independently with pyarrow.

Run:  ./.venv/bin/python tests/test_io.py [-k SUBSTRING] [--keep] [--no-build]
"""
import argparse
import csv
import datetime as dt
import io
import json
import math
import os
import pathlib
import random
import shutil
import struct
import subprocess
import sys
import tempfile
import traceback

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

ROOT = pathlib.Path(__file__).resolve().parents[1]
BTS = ROOT / "bts"


def find_blood():
    """The Blood compiler: $BLOOD, else the pinned ./.toolchain/bin/blood, else `blood` on PATH."""
    env = os.environ.get("BLOOD")
    if env:
        return pathlib.Path(env)
    local = ROOT / ".toolchain" / "bin" / "blood"
    if local.exists():
        return local
    found = shutil.which("blood")
    return pathlib.Path(found) if found else None


BLOOD = find_blood()

N_ROWS = 5000
STRINGS = [
    "plain", "with,comma", 'with "quotes"', "multi\nline", "crlf\r\nline", "", "NA", "null",
    "naïve café ✓", " padded ", "tab\there", "x" * 300, "\"", ",", "NaN", "123",
]
UNIT_PER_SEC = {"s": 1, "ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}
UNIT_DIGITS = {"s": 0, "ms": 3, "us": 6, "ns": 9}


# ------------------------------------------------------------------------------------------------
# Expected-value formatting (mirrors src/format.blood)
# ------------------------------------------------------------------------------------------------

def iso(v, unit):
    per = UNIT_PER_SEC[unit]
    secs, frac = divmod(v, per)
    days, sod = divmod(secs, 86400)
    d = dt.date(1970, 1, 1) + dt.timedelta(days=days)
    s = f"{d.year:04d}-{d.month:02d}-{d.day:02d}T{sod // 3600:02d}:{sod // 60 % 60:02d}:{sod % 60:02d}"
    if UNIT_DIGITS[unit]:
        s += "." + str(frac).rjust(UNIT_DIGITS[unit], "0")
    return s


def same_float(a, b):
    if math.isnan(a) or math.isnan(b):
        return math.isnan(a) and math.isnan(b)
    return a == b and math.copysign(1.0, a) == math.copysign(1.0, b)


# ------------------------------------------------------------------------------------------------
# Data generation
# ------------------------------------------------------------------------------------------------

def make_table(n, seed=7):
    rnd = random.Random(seed)

    def maybe(v, p=0.1):
        return None if rnd.random() < p else v

    base_us = 1_704_067_200_000_000  # 2024-01-01
    t = base_us
    ts_us = []
    for _ in range(n):
        t += rnd.randint(0, 2_000_000)
        ts_us.append(t)
    specials = [float("nan"), float("inf"), float("-inf"), -0.0, 0.0, 1e300, 5e-324, -1.5e-7, 1e16]
    f64 = []
    for i in range(n):
        if i < len(specials):
            f64.append(specials[i])
        else:
            f64.append(maybe(rnd.uniform(-1e6, 1e6)))
    i64_extremes = [2**63 - 1, -(2**63), 0, -1, 1]
    i64 = [i64_extremes[i] if i < len(i64_extremes) else maybe(rnd.randint(-(2**62), 2**62)) for i in range(n)]
    return pa.table({
        "ts": pa.array(ts_us, pa.timestamp("us")),
        "ts_ns": pa.array([maybe(rnd.randint(-(2**62), 2**62)) for _ in range(n)], pa.timestamp("ns")),
        "ts_ms_utc": pa.array([maybe(rnd.randint(-10**13, 10**13)) for _ in range(n)], pa.timestamp("ms", tz="UTC")),
        "i64": pa.array(i64, pa.int64()),
        "i32": pa.array([maybe(rnd.randint(-(2**31), 2**31 - 1)) for _ in range(n)], pa.int32()),
        "u32": pa.array([rnd.randint(0, 2**32 - 1) for _ in range(n)], pa.uint32()),
        "f64": pa.array(f64, pa.float64()),
        "f32": pa.array([maybe(struct.unpack("f", struct.pack("f", rnd.uniform(-1e4, 1e4)))[0]) for _ in range(n)], pa.float32()),
        "s": pa.array([maybe(rnd.choice(STRINGS)) for _ in range(n)], pa.string()),
        "cat": pa.array([f"sym{rnd.randint(0, 20)}" for _ in range(n)], pa.string()),
        "uniq": pa.array([f"id-{i:07d}-{rnd.randint(0, 10**9)}" for i in range(n)], pa.string()),
        "day": pa.array([maybe(rnd.randint(-30000, 30000)) for _ in range(n)], pa.date32()),
        "all_null": pa.array([None] * n, pa.int64()),
    })


def write_pyarrow(tbl, d):
    files = {}
    variants = {
        "pa_default": {},
        "pa_zstd": {"compression": "zstd"},
        "pa_gzip": {"compression": "gzip"},
        "pa_none_plain": {"compression": "none", "use_dictionary": False},
        "pa_v2": {"data_page_version": "2.0", "compression": "zstd"},
        "pa_smallpages_rg": {"data_page_size": 2048, "row_group_size": 1500, "write_statistics": False},
        "pa_dict_fallback": {"dictionary_pagesize_limit": 512, "data_page_size": 4096},
        "pa_delta": {
            "use_dictionary": False,
            "data_page_version": "2.0",
            "column_encoding": {
                "ts": "DELTA_BINARY_PACKED", "ts_ns": "DELTA_BINARY_PACKED", "i64": "DELTA_BINARY_PACKED",
                "i32": "DELTA_BINARY_PACKED", "u32": "DELTA_BINARY_PACKED", "day": "DELTA_BINARY_PACKED",
                "s": "DELTA_LENGTH_BYTE_ARRAY", "cat": "DELTA_BYTE_ARRAY", "uniq": "DELTA_BYTE_ARRAY",
                "f64": "BYTE_STREAM_SPLIT", "f32": "BYTE_STREAM_SPLIT",
            },
        },
    }
    for name, kw in variants.items():
        p = d / f"{name}.parquet"
        pq.write_table(tbl, p, **kw)
        files[name] = p
    return files


def write_polars(tbl, d):
    files = {}
    df = pl.from_arrow(tbl)
    variants = {
        "pl_default": {},
        "pl_snappy": {"compression": "snappy"},
        "pl_uncompressed_rg": {"compression": "uncompressed", "row_group_size": 1200, "statistics": False},
        "pl_gzip": {"compression": "gzip"},
    }
    for name, kw in variants.items():
        p = d / f"{name}.parquet"
        df.write_parquet(p, **kw)
        files[name] = p
    return files


def write_duckdb(tbl, d):
    files = {}
    con = duckdb.connect()
    con.register("t", tbl)
    variants = {
        "dd_default": "",
        "dd_zstd_rg": ", COMPRESSION zstd, ROW_GROUP_SIZE 2048",
        "dd_v2": ", PARQUET_VERSION V2",
        "dd_uncompressed": ", COMPRESSION uncompressed",
    }
    for name, extra in variants.items():
        p = d / f"{name}.parquet"
        con.execute(f"COPY t TO '{p}' (FORMAT parquet{extra})")
        files[name] = p
    con.close()
    return files


# ------------------------------------------------------------------------------------------------
# Expected values from an independent reader (pyarrow), using the file's own stored types
# ------------------------------------------------------------------------------------------------

def stored_kind(pf, name):
    """bts type label for column `name` from the Parquet schema (not the restored Arrow schema)."""
    idx = [pf.metadata.schema.column(i).name for i in range(pf.metadata.num_columns)].index(name)
    col = pf.metadata.schema.column(idx)
    lt = json.loads(col.logical_type.to_json()) if col.logical_type.type != "NONE" else {}
    ct = col.converted_type
    phys = col.physical_type
    if lt.get("Type") == "Timestamp":
        unit = {"milliseconds": "ms", "microseconds": "us", "nanoseconds": "ns"}[lt["timeUnit"]]
        return f"timestamp[{unit}]"
    if ct == "TIMESTAMP_MILLIS":
        return "timestamp[ms]"
    if ct == "TIMESTAMP_MICROS":
        return "timestamp[us]"
    if lt.get("Type") == "Date" or ct == "DATE":
        return "timestamp[s]"
    if phys == "BOOLEAN":
        return "bool"
    if phys in ("INT32", "INT64"):
        return "i64"
    if phys in ("FLOAT", "DOUBLE"):
        return "f64"
    if phys == "BYTE_ARRAY":
        return "str"
    raise AssertionError(f"unexpected stored type for {name}: {phys} {lt} {ct}")


def expected_columns(path, names=None):
    """{name: (bts_type, [python values or None])} with timestamps as int ticks of the stored unit."""
    pf = pq.ParquetFile(path)
    try:
        tbl = pf.read(columns=names)
    except OSError:
        # pyarrow 27 rejects DuckDB's 33-bit INT32 DELTA_BINARY_PACKED miniblocks; Polars reads them.
        tbl = pl.read_parquet(path, columns=names).to_arrow()
    out = {}
    for name in tbl.column_names:
        kind = stored_kind(pf, name)
        arr = tbl.column(name)
        if kind.startswith("timestamp["):
            unit = kind[len("timestamp["):-1]
            if pa.types.is_date32(arr.type):
                vals = [None if v is None else v * 86400 for v in arr.cast(pa.int32()).to_pylist()]
            else:
                vals = pc.cast(arr, pa.timestamp(unit, tz=arr.type.tz)).cast(pa.int64()).to_pylist()
            out[name] = (kind, vals)
        elif kind == "f64":
            out[name] = (kind, arr.cast(pa.float64()).to_pylist())
        elif kind == "i64":
            out[name] = (kind, arr.cast(pa.int64()).to_pylist())
        elif kind == "bool":
            out[name] = (kind, arr.to_pylist())
        else:
            out[name] = (kind, arr.cast(pa.string()).to_pylist())
    return out


def parse_csv_exact(text):
    """RFC 4180 parser that keeps the null/empty distinction: unquoted empty -> None, "" -> ''."""
    rows, row, i, n = [], [], 0, len(text)
    if n == 0:
        return rows
    while True:
        if i < n and text[i] == '"':
            j, buf = i + 1, []
            while True:
                q = text.index('"', j)
                buf.append(text[j:q])
                if q + 1 < n and text[q + 1] == '"':
                    buf.append('"')
                    j = q + 2
                else:
                    i = q + 1
                    break
            row.append("".join(buf))
        else:
            j = i
            while j < n and text[j] not in ',\n':
                j += 1
            row.append(text[i:j] if j > i else None)
            i = j
        if i >= n:
            rows.append(row)
            return rows
        if text[i] == ",":
            i += 1
            continue
        assert text[i] == "\n", f"bad char {text[i]!r} at {i}"
        rows.append(row)
        row = []
        i += 1
        if i >= n:
            return rows


def check_csv_cells(text, expected, order, nrows=None):
    rows = parse_csv_exact(text)
    if order == [] and rows == [[None]]:
        rows = [[]]
    assert rows, "empty output"
    assert rows[0] == order, f"header {rows[0]} != {order}"
    body = rows[1:]
    want_n = len(expected[order[0]][1]) if order else 0
    if nrows is not None:
        want_n = min(want_n, nrows)
    assert len(body) == want_n, f"row count {len(body)} != {want_n}"
    for j, name in enumerate(order):
        kind, vals = expected[name]
        for i in range(want_n):
            got = body[i][j]
            want = vals[i]
            ctx = f"column {name!r} row {i}: got {got!r}, want {want!r}"
            if want is None:
                assert got is None, ctx
            elif kind == "i64":
                assert got == str(want), ctx
            elif kind == "bool":
                assert got == ("true" if want else "false"), ctx
            elif kind == "f64":
                assert got is not None and same_float(float(got), want), ctx
            elif kind.startswith("timestamp["):
                assert got == iso(want, kind[len("timestamp["):-1]), ctx
            else:
                assert got == want, ctx


# ------------------------------------------------------------------------------------------------
# Harness
# ------------------------------------------------------------------------------------------------

def run_bts(*args, ok=True):
    p = subprocess.run([str(BTS), *map(str, args)], capture_output=True)
    if ok and p.returncode != 0:
        raise AssertionError(f"bts {' '.join(map(str, args))} failed ({p.returncode}): {p.stderr.decode(errors='replace')}")
    return p


def bts_csv(*args):
    return run_bts("head", *args, "--format", "csv").stdout.decode("utf-8")


def info_types(path, *extra):
    """{column: type} parsed from `bts info` output."""
    out = run_bts("info", path, *extra).stdout.decode("utf-8").splitlines()
    start = next(i for i, l in enumerate(out) if l.startswith("column "))
    res = {}
    for line in out[start + 2:]:
        if not line.strip() or line.startswith("note:"):
            break
        parts = line.split()
        res[parts[0]] = parts[1]
    return res


TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


class Ctx:
    def __init__(self, tmp):
        self.tmp = tmp
        self.tbl = make_table(N_ROWS)
        pdir = tmp / "parquet"
        pdir.mkdir()
        self.parquet = {}
        self.parquet.update(write_pyarrow(self.tbl, pdir))
        self.parquet.update(write_polars(self.tbl, pdir))
        self.parquet.update(write_duckdb(self.tbl, pdir))


# --- Parquet ------------------------------------------------------------------------------------

@test
def parquet_all_writers_exact(ctx):
    for name, path in ctx.parquet.items():
        exp = expected_columns(path)
        order = list(exp.keys())
        text = bts_csv(path, "-n", N_ROWS + 10)
        try:
            check_csv_cells(text, exp, order)
        except AssertionError as e:
            raise AssertionError(f"{name}: {e}") from None


@test
def parquet_info_types_match_stored_schema(ctx):
    for name, path in ctx.parquet.items():
        exp = expected_columns(path)
        got = info_types(path)
        want = {k: v[0] for k, v in exp.items()}
        assert got == want, f"{name}: info types {got} != {want}"
        out = run_bts("info", path).stdout.decode()
        assert f"rows: {N_ROWS}" in out, f"{name}: {out}"


@test
def parquet_multiple_row_groups_present(ctx):
    for name in ("pa_smallpages_rg", "pl_uncompressed_rg", "dd_zstd_rg"):
        md = pq.ParquetFile(ctx.parquet[name]).metadata
        assert md.num_row_groups > 1, f"{name} has {md.num_row_groups} row groups"
        out = run_bts("info", ctx.parquet[name]).stdout.decode()
        assert f"row_groups: {md.num_row_groups}" in out


@test
def parquet_column_selection_and_limit(ctx):
    for name in ("pa_default", "pl_default", "dd_v2", "pa_smallpages_rg"):
        path = ctx.parquet[name]
        cols = ["uniq", "ts", "f64", "s"]
        exp = expected_columns(path, cols)
        for n in (0, 1, 7, 1499, 1500, 1501, 4999):
            text = bts_csv(path, "-n", n, "--cols", ",".join(cols))
            check_csv_cells(text, exp, cols, nrows=n)


@test
def parquet_output_file_matches_stdout(ctx):
    path = ctx.parquet["pa_zstd"]
    out = ctx.tmp / "out.csv"
    run_bts("head", path, "-n", 100, "-o", out)
    assert out.read_bytes() == run_bts("head", path, "-n", 100, "--format", "csv").stdout


@test
def output_to_dev_null_fifo_and_stdout(ctx):
    """-o works for character devices, FIFOs, and '-' (stdout), not only regular files."""
    import threading
    path = ctx.parquet["pa_default"]
    want = run_bts("head", path, "-n", 50, "--format", "csv").stdout
    for cmd in (["head", path, "-n", 50], ["groupby", path, "--by", "cat", "--col", "i64", "--ops", "count"]):
        p = run_bts(*cmd, "-o", "/dev/null")
        assert p.returncode == 0 and p.stdout == b"" and p.stderr == b"", p.stderr
    assert run_bts("head", path, "-n", 50, "-o", "-").stdout == want
    fifo = ctx.tmp / "out.fifo"
    os.mkfifo(fifo)
    got = []
    reader = threading.Thread(target=lambda: got.append(open(fifo, "rb").read()))
    reader.start()
    run_bts("head", path, "-n", 50, "-o", fifo)
    reader.join(timeout=30)
    assert got and got[0] == want, "FIFO output differs"
    # A regular file is still replaced whole (atomic temp-file rename).
    reg = ctx.tmp / "reg.csv"
    reg.write_bytes(b"x" * 100000)
    run_bts("head", path, "-n", 50, "-o", reg)
    assert reg.read_bytes() == want
    p = run_bts("head", path, "-o", ctx.tmp / "no_such_dir" / "x.csv", ok=False)
    assert p.returncode == 1 and b"no such file" in p.stderr, p.stderr


@test
def parquet_table_format_runs(ctx):
    p = run_bts("head", ctx.parquet["dd_default"], "-n", 5)
    text = p.stdout.decode("utf-8")
    lines = text.splitlines()
    assert lines[0].split()[:3] == ["ts", "ts_ns", "ts_ms_utc"], lines[0]
    assert lines[1].split()[0] == "timestamp[us]"
    assert lines[-1] == f"[{N_ROWS} rows x 13 columns, showing 5]" or lines[-1] == "[5 rows x 13 columns]", lines[-1]


@test
def parquet_unsupported_and_malformed(ctx):
    d = ctx.tmp / "bad"
    d.mkdir()
    pq.write_table(pa.table({"ok": [1, 2], "flag": [True, False]}), d / "bool.parquet")
    # BOOLEAN is supported now (see types_all_writers_exact); DECIMAL below still is not.
    assert bts_csv(d / "bool.parquet") == "ok,flag\n1,true\n2,false\n"
    assert bts_csv(d / "bool.parquet", "--cols", "ok") == "ok\n1\n2\n"
    pq.write_table(pa.table({"l": [[1], [2, 3]]}), d / "list.parquet")
    p = run_bts("head", d / "list.parquet", ok=False)
    assert p.returncode == 1 and b"nested" in p.stderr, p.stderr
    pq.write_table(pa.table({"d": pa.array([1], pa.decimal128(10, 2))}), d / "dec.parquet")
    p = run_bts("head", d / "dec.parquet", ok=False)
    assert p.returncode == 1 and b"DECIMAL" in p.stderr, p.stderr
    pq.write_table(pa.table({"t": pa.array([1], pa.timestamp("ns"))}), d / "i96.parquet", use_deprecated_int96_timestamps=True)
    p = run_bts("head", d / "i96.parquet", ok=False)
    assert p.returncode == 1 and b"INT96" in p.stderr, p.stderr
    try:
        pq.write_table(pa.table({"x": [1, 2]}), d / "lz4.parquet", compression="lz4")
        p = run_bts("head", d / "lz4.parquet", ok=False)
        assert p.returncode == 1 and b"LZ4" in p.stderr, p.stderr
    except pa.ArrowNotImplementedError:
        pass
    good = ctx.parquet["pa_default"].read_bytes()
    for cut in (4, 12, len(good) // 3, len(good) // 2, len(good) - 9, len(good) - 1):
        (d / "trunc.parquet").write_bytes(good[:cut])
        p = run_bts("head", d / "trunc.parquet", ok=False)
        assert p.returncode == 1, (cut, p.returncode, p.stderr)
    # Corrupt the middle of the file: must be a clean error or (rarely) a decode, never a crash.
    for k in range(40):
        b = bytearray(good)
        pos = random.Random(k).randrange(4, len(b) - 8)
        b[pos] ^= 0xA5
        (d / "flip.parquet").write_bytes(b)
        p = run_bts("head", d / "flip.parquet", "-n", 3, ok=False)
        assert p.returncode in (0, 1), (pos, p.returncode, p.stderr)
    p = run_bts("head", d / "missing.parquet", ok=False)
    assert p.returncode == 1 and b"no such file" in p.stderr


@test
def parquet_empty_and_one_row(ctx):
    d = ctx.tmp / "small"
    d.mkdir()
    pq.write_table(ctx.tbl.slice(0, 0), d / "empty.parquet")
    pq.write_table(ctx.tbl.slice(0, 1), d / "one.parquet")
    exp = expected_columns(d / "empty.parquet")
    check_csv_cells(bts_csv(d / "empty.parquet"), exp, list(exp))
    exp = expected_columns(d / "one.parquet")
    check_csv_cells(bts_csv(d / "one.parquet"), exp, list(exp))


def make_types_table(n, seed=11):
    """bool, every integer width (signed and unsigned, UINT64 within i64), float32, date32."""
    rnd = random.Random(seed)

    def maybe(v, p=0.15):
        return None if rnd.random() < p else v

    return pa.table({
        "b": pa.array([maybe(rnd.random() < 0.5) for _ in range(n)], pa.bool_()),
        "b_dense": pa.array([i % 3 == 0 for i in range(n)], pa.bool_()),
        "i8": pa.array([maybe(rnd.randint(-128, 127)) for _ in range(n)], pa.int8()),
        "i16": pa.array([maybe(rnd.randint(-(2**15), 2**15 - 1)) for _ in range(n)], pa.int16()),
        "i32": pa.array([maybe(rnd.randint(-(2**31), 2**31 - 1)) for _ in range(n)], pa.int32()),
        "u8": pa.array([maybe(rnd.randint(0, 255)) for _ in range(n)], pa.uint8()),
        "u16": pa.array([maybe(rnd.randint(0, 2**16 - 1)) for _ in range(n)], pa.uint16()),
        "u32": pa.array([maybe(rnd.choice([0, 2**31, 2**32 - 1, rnd.randint(0, 2**32 - 1)])) for _ in range(n)], pa.uint32()),
        "u64": pa.array([maybe(rnd.choice([0, 2**63 - 1, rnd.randint(0, 2**63 - 1)])) for _ in range(n)], pa.uint64()),
        "f32": pa.array([maybe(struct.unpack("f", struct.pack("f", rnd.uniform(-1e6, 1e6)))[0]) for _ in range(n)], pa.float32()),
        "day": pa.array([maybe(rnd.randint(-40000, 40000)) for _ in range(n)], pa.date32()),
    })


@test
def types_all_writers_exact(ctx):
    """bool, INT8/16/32, UINT8/16/32/64, FLOAT and DATE from pyarrow (V1/V2, dict/plain/RLE),
    Polars, and DuckDB load with the right bts types and exact values."""
    d = ctx.tmp / "types"
    d.mkdir()
    tbl = make_types_table(3000)
    files = {}
    for name, kw in {
        "pa_default": {},
        "pa_plain_v1": {"use_dictionary": False, "column_encoding": {"b": "PLAIN", "b_dense": "PLAIN"}},
        "pa_v2_rle": {"data_page_version": "2.0", "use_dictionary": False, "compression": "zstd",
                      "column_encoding": {"b": "RLE", "b_dense": "RLE"}},
        "pa_small_pages": {"data_page_size": 512, "row_group_size": 700},
    }.items():
        files[name] = d / f"{name}.parquet"
        pq.write_table(tbl, files[name], **kw)
    files["pl_default"] = d / "pl.parquet"
    pl.from_arrow(tbl).write_parquet(files["pl_default"])
    files["pl_rg"] = d / "pl_rg.parquet"
    pl.from_arrow(tbl).write_parquet(files["pl_rg"], row_group_size=500, compression="uncompressed")
    con = duckdb.connect()
    con.register("t", tbl)
    for name, extra in {"dd_default": "", "dd_v2": ", PARQUET_VERSION V2"}.items():
        files[name] = d / f"{name}.parquet"
        con.execute(f"COPY t TO '{files[name]}' (FORMAT parquet{extra})")
    con.close()
    want_types = {"b": "bool", "b_dense": "bool", "i8": "i64", "i16": "i64", "i32": "i64", "u8": "i64",
                  "u16": "i64", "u32": "i64", "u64": "i64", "f32": "f64", "day": "timestamp[s]"}
    for name, path in files.items():
        exp = expected_columns(path)
        assert {k: v[0] for k, v in exp.items()} == want_types, (name, exp.keys())
        assert info_types(path) == want_types, name
        try:
            check_csv_cells(bts_csv(path, "-n", 5000), exp, list(want_types))
        except AssertionError as e:
            raise AssertionError(f"{name}: {e}") from None


@test
def parquet_uint64_overflow_is_an_error(ctx):
    d = ctx.tmp / "u64"
    d.mkdir()
    pq.write_table(pa.table({"u": pa.array([5, None, 2**63 - 1], pa.uint64())}), d / "fits.parquet")
    assert bts_csv(d / "fits.parquet") == f"u\n5\n\n{2**63 - 1}\n"
    for big in (2**63, 2**64 - 1):
        tbl = pa.table({"k": [1, 2, 3], "u": pa.array([1, None, big], pa.uint64())})
        for writer in ("pyarrow", "duckdb"):
            path = d / f"big_{writer}.parquet"
            if writer == "pyarrow":
                pq.write_table(tbl, path)
            else:
                con = duckdb.connect()
                con.register("t", tbl)
                con.execute(f"COPY t TO '{path}' (FORMAT parquet)")
                con.close()
            p = run_bts("head", path, ok=False)
            assert p.returncode == 1 and b"u64 > i64::MAX" in p.stderr and str(big).encode() in p.stderr, p.stderr
            # Other columns, and the rows before the big value, still load.
            assert bts_csv(path, "--cols", "k") == "k\n1\n2\n3\n"
            assert bts_csv(path, "-n", 2) == "k,u\n1,1\n2,\n"
            p = run_bts("groupby", path, "--by", "k", "--col", "u", "--ops", "sum", ok=False)
            assert p.returncode == 1 and b"u64 > i64::MAX" in p.stderr, p.stderr


@test
def csv_bool_columns(ctx):
    p = ctx.tmp / "bools.csv"
    p.write_bytes(b"k,flag,mixed,word\n1,true,true,truthy\n2,FALSE,1,x\n3,,0,y\n4,True,NA,z\n")
    assert info_types(p) == {"k": "i64", "flag": "bool", "mixed": "str", "word": "str"}
    assert bts_csv(p) == "k,flag,mixed,word\n1,true,true,truthy\n2,false,1,x\n3,,0,y\n4,true,,z\n"
    # A bool key column groups (false, true, then the null group).
    out = run_bts("groupby", p, "--by", "flag", "--col", "k", "--ops", "sum,count", "--format", "csv").stdout
    assert out == b"flag,k_sum,k_count\nfalse,2,1\ntrue,5,2\n,3,1\n", out
    # Parquet bool -> CSV -> bts reproduces the same text.
    tbl = make_types_table(500)
    src = ctx.tmp / "bools.parquet"
    pq.write_table(tbl.select(["b", "b_dense", "i8"]), src)
    first = bts_csv(src, "-n", 1000)
    mid = ctx.tmp / "bools_rt.csv"
    mid.write_text(first)
    assert bts_csv(mid, "-n", 1000) == first


# --- Parquet writing ----------------------------------------------------------------------------

def written_expectation(src, names=None):
    """{name: (arrow type, values)} that bts must write for the columns of Parquet file `src`."""
    want = {}
    for name, (kind, vals) in expected_columns(src, names).items():
        if kind == "timestamp[s]":
            want[name] = (pa.timestamp("ms"), [None if v is None else v * 1000 for v in vals])
        elif kind.startswith("timestamp["):
            want[name] = (pa.timestamp(kind[len("timestamp["):-1]), vals)
        else:
            want[name] = ({"i64": pa.int64(), "f64": pa.float64(), "str": pa.string(), "bool": pa.bool_()}[kind], vals)
    return want


def read_back(path):
    """{reader: arrow table} for pyarrow, Polars and DuckDB."""
    con = duckdb.connect()
    dd = con.sql(f"SELECT * FROM read_parquet('{path}')").arrow().read_all()
    con.close()
    return {"pyarrow": pq.read_table(path), "polars": pl.read_parquet(path).to_arrow(), "duckdb": dd}


def check_written(path, want, label):
    """Every reader sees exactly the expected column names, types, values and nulls."""
    for reader, tbl in read_back(path).items():
        ctx = f"{label} via {reader}"
        assert tbl.column_names == list(want), f"{ctx}: columns {tbl.column_names} != {list(want)}"
        for name, (typ, vals) in want.items():
            col = tbl.column(name)
            got_type = col.type
            if pa.types.is_large_string(got_type) or pa.types.is_string_view(got_type):
                col, got_type = col.cast(pa.string()), pa.string()
            if reader == "duckdb" and typ == pa.timestamp("ms") and got_type == pa.timestamp("us"):
                # DuckDB reads every TIMESTAMP(MILLIS) column (pyarrow's too) as its microsecond
                # TIMESTAMP; casting back to ms is exact (it fails on any sub-ms remainder).
                col, got_type = col.cast(pa.timestamp("ms")), typ
            assert got_type == typ, f"{ctx}: column {name} type {got_type} != {typ}"
            got = col.cast(pa.int64()).to_pylist() if pa.types.is_timestamp(typ) else col.to_pylist()
            assert len(got) == len(vals), f"{ctx}: {name} has {len(got)} rows, want {len(vals)}"
            for i, (g, w) in enumerate(zip(got, vals)):
                if w is None or g is None:
                    assert g is None and w is None, f"{ctx}: {name}[{i}] {g!r} != {w!r}"
                elif typ == pa.float64():
                    assert same_float(g, w), f"{ctx}: {name}[{i}] {g!r} != {w!r}"
                else:
                    assert g == w, f"{ctx}: {name}[{i}] {g!r} != {w!r}"


@test
def parquet_write_all_types_exact_in_three_readers(ctx):
    """bts -o x.parquet output is read identically by pyarrow, Polars and DuckDB (every type and
    timestamp unit, nulls, NaN/inf/-0.0, extreme ints, tricky strings, an all-null column)."""
    d = ctx.tmp / "pqw"
    d.mkdir()
    types_src = d / "types_src.parquet"
    pq.write_table(make_types_table(3000), types_src)
    for src_name, src in (("main", ctx.parquet["pa_default"]), ("types", types_src)):
        want = written_expectation(src)
        n = len(next(iter(want.values()))[1])
        for comp, extra in (("snappy", []), ("none", ["--compression", "none"]), ("default", [])):
            out = d / f"{src_name}_{comp}.parquet"
            run_bts("head", src, "-n", n, "-o", out, *extra)
            md = pq.ParquetFile(out).metadata
            codec = md.row_group(0).column(0).compression
            assert codec == ("UNCOMPRESSED" if comp == "none" else "SNAPPY"), (comp, codec)
            assert md.created_by.startswith("bts version"), md.created_by
            check_written(out, want, f"{src_name}/{comp}")
            # bts reads its own output back exactly (s timestamps come back as ms, so skip them).
            same = ",".join(k for k, (t, _) in want.items() if t != pa.timestamp("ms") or k != "day")
            assert bts_csv(out, "-n", n, "--cols", same) == bts_csv(src, "-n", n, "--cols", same), src_name


@test
def parquet_write_empty_one_row_and_large(ctx):
    d = ctx.tmp / "pqw_sizes"
    d.mkdir()
    src = ctx.parquet["pa_default"]
    for n in (0, 1, 2):
        out = d / f"n{n}.parquet"
        run_bts("head", src, "-n", n, "-o", out)
        want = {k: (t, v[:n]) for k, (t, v) in written_expectation(src).items()}
        check_written(out, want, f"{n} rows")
        assert pq.ParquetFile(out).metadata.num_rows == n
    # Header-only CSV -> empty Parquet with str columns.
    (d / "hdr.csv").write_bytes(b"a,b\n")
    run_bts("head", d / "hdr.csv", "-o", d / "hdr.parquet")
    check_written(d / "hdr.parquet", {"a": (pa.string(), []), "b": (pa.string(), [])}, "header-only")
    # 2.5M rows: three 1Mi-row row groups, several pages per chunk, nulls; checked whole.
    rnd = random.Random(5)
    n = 2_500_000
    big = pa.table({
        "ts": pa.array(range(10**15, 10**15 + n * 7, 7), pa.timestamp("ns")),
        "k": pa.array([None if i % 101 == 0 else f"k{i % 977}" for i in range(n)], pa.string()),
        "x": pa.array([None if i % 13 == 0 else i * 0.5 for i in range(n)], pa.float64()),
        "q": pa.array([rnd.randrange(-10**12, 10**12) for _ in range(n)], pa.int64()),
        "b": pa.array([None if i % 17 == 0 else i % 3 == 0 for i in range(n)], pa.bool_()),
    })
    pq.write_table(big, d / "big_src.parquet")
    out = d / "big.parquet"
    run_bts("head", d / "big_src.parquet", "-n", n, "-o", out)
    md = pq.ParquetFile(out).metadata
    assert md.num_rows == n and md.num_row_groups == 3, (md.num_rows, md.num_row_groups)
    assert pq.read_table(out).equals(big), "pyarrow read differs"
    assert pl.read_parquet(out).equals(pl.from_arrow(big)), "polars read differs"
    con = duckdb.connect()
    con.register("src", big)
    diff = con.sql(f"SELECT count(*) FROM (SELECT * FROM read_parquet('{out}') EXCEPT ALL SELECT * FROM src)").fetchall()[0][0]
    stats = con.sql(f"SELECT count(*), count(k), count(x), sum(q), count(b) FROM read_parquet('{out}')").fetchall()[0]
    want_stats = con.sql("SELECT count(*), count(k), count(x), sum(q), count(b) FROM src").fetchall()[0]
    con.close()
    assert diff == 0 and stats == want_stats, (diff, stats, want_stats)


@test
def parquet_write_cli_options_and_ops(ctx):
    d = ctx.tmp / "pqw_cli"
    d.mkdir()
    src = ctx.parquet["pa_default"]
    ref = d / "ref.parquet"
    run_bts("head", src, "-n", 500, "-o", ref)
    # --format parquet: to stdout, to '-', to /dev/null, and to a file without the extension.
    assert run_bts("head", src, "-n", 500, "--format", "parquet").stdout == ref.read_bytes()
    assert run_bts("head", src, "-n", 500, "--format", "parquet", "-o", "-").stdout == ref.read_bytes()
    run_bts("head", src, "-n", 500, "--format", "parquet", "-o", "/dev/null")
    run_bts("head", src, "-n", 500, "--format", "parquet", "-o", d / "noext.out")
    assert (d / "noext.out").read_bytes() == ref.read_bytes()
    # An explicit --format csv wins over the .parquet extension.
    run_bts("head", src, "-n", 5, "--format", "csv", "-o", d / "really_csv.parquet")
    assert (d / "really_csv.parquet").read_bytes().startswith(b"ts,")
    for bad in (["--compression", "zstd", "-o", d / "x.parquet"], ["--compression", "none"],
                ["--compression", "none", "-o", d / "x.csv"], ["--format", "parquet", "-o", d / "x.parquet", "--format", "csv"]):
        p = run_bts("head", src, *bad, ok=False)
        assert p.returncode == 2, (bad, p.stderr)
    # Every query command writes Parquet that matches its CSV output.
    trades = d / "trades.parquet"
    pq.write_table(pa.table({
        "ts": pa.array(range(0, 600_000_000, 1_000_000), pa.timestamp("us")),
        "k": pa.array([f"k{i % 7}" for i in range(600)]),
        "x": pa.array([None if i % 11 == 0 else i * 0.25 for i in range(600)]),
        "flag": pa.array([i % 2 == 0 for i in range(600)]),
    }), trades)
    queries = [
        ["groupby", trades, "--by", "k", "--col", "x", "--ops", "sum,count,mean,min,max"],
        ["groupby", trades, "--by", "flag", "--col", "x", "--ops", "count"],
        ["bars", trades, "--ts", "ts", "--every", "1m", "--price", "x", "--by", "k"],
        ["rolling", trades, "--col", "x", "--window", "5", "--ops", "sum,mean", "--by", "k", "--keep", "ts,k,flag,x"],
        ["asof", trades, trades, "--on", "ts", "--by", "k", "--right-cols", "x,flag"],
    ]
    for q in queries:
        out = d / f"{q[0]}.parquet"
        run_bts(*q, "-o", out)
        csv_text = run_bts(*q, "--format", "csv").stdout.decode()
        assert bts_csv(out, "-n", 10**6) == csv_text, q
        tbl = pq.read_table(out)
        assert tbl.num_rows == len(csv_text.splitlines()) - 1, q


# --- CSV ----------------------------------------------------------------------------------------

def write_csv_rows(path, header, rows, lineterminator="\n"):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator=lineterminator)
        w.writerow(header)
        for r in rows:
            w.writerow(["" if v is None else v for v in r])


@test
def csv_typed_inference_and_values(ctx):
    rnd = random.Random(3)
    rows = []
    for i in range(2000):
        rows.append([
            i * 3 - 1000,
            None if i % 9 == 0 else rnd.randint(-(2**63), 2**63 - 1),
            None if i % 7 == 0 else repr(rnd.uniform(-1e9, 1e9)),
            rnd.choice(["NaN", "inf", "-inf", "1.5", "2", "-0.0"]),
            rnd.choice([s for s in STRINGS if s not in ("", "NA", "null")]),
        ])
    for term in ("\n", "\r\n"):
        p = ctx.tmp / f"typed{len(term)}.csv"
        write_csv_rows(p, ["a", "b", "c", "d", "e"], rows, term)
        assert info_types(p) == {"a": "i64", "b": "i64", "c": "f64", "d": "f64", "e": "str"}
        exp = {
            "a": ("i64", [r[0] for r in rows]),
            "b": ("i64", [r[1] for r in rows]),
            "c": ("f64", [None if r[2] is None else float(r[2]) for r in rows]),
            "d": ("f64", [float(r[3]) for r in rows]),
            "e": ("str", [r[4] for r in rows]),
        }
        check_csv_cells(bts_csv(p, "-n", 5000), exp, ["a", "b", "c", "d", "e"])
        check_csv_cells(bts_csv(p, "-n", 17, "--cols", "e,a"), exp, ["e", "a"], nrows=17)


@test
def csv_nulls_and_quoting(ctx):
    p = ctx.tmp / "nulls.csv"
    p.write_bytes(
        b'i,f,s\n'
        b'1,1.5,x\n'
        b',,\n'
        b'NA,null,NULL\n'
        b'N/A,NaN,""\n'
        b'"2","",\"NA\"\n'
        b'3,4,"a ""q"", b"\n'
    )
    text = bts_csv(p)
    assert text == 'i,f,s\n1,1.5,x\n,,\n,,\n,NaN,""\n2,,"NA"\n3,4.0,"a ""q"", b"\n', text
    # Idempotent: bts output read by bts reproduces itself exactly.
    q = ctx.tmp / "nulls2.csv"
    q.write_text(text, encoding="utf-8")
    assert bts_csv(q) == text


@test
def csv_edge_files(ctx):
    d = ctx.tmp / "edge"
    d.mkdir()
    (d / "empty.csv").write_bytes(b"")
    p = run_bts("info", d / "empty.csv")
    assert b"rows: 0" in p.stdout and b"columns: 0" in p.stdout
    assert bts_csv(d / "empty.csv") == "\n"
    (d / "header.csv").write_bytes(b"a,b\n")
    assert bts_csv(d / "header.csv") == "a,b\n"
    (d / "one.csv").write_bytes(b"a,b\n1,x")
    assert bts_csv(d / "one.csv") == "a,b\n1,x\n"
    (d / "ragged.csv").write_bytes(b"a,b\n1,2\n3\n")
    p = run_bts("head", d / "ragged.csv", ok=False)
    assert p.returncode == 1 and b"line 3" in p.stderr, p.stderr
    (d / "unterminated.csv").write_bytes(b'a\n"abc\n')
    p = run_bts("head", d / "unterminated.csv", ok=False)
    assert p.returncode == 1 and b"unterminated" in p.stderr, p.stderr
    (d / "t.tsv").write_bytes(b"a\tb\n1\thello, world\n")
    assert bts_csv(d / "t.tsv") == 'a,b\n1,"hello, world"\n'
    (d / "semi.csv").write_bytes(b"a;b\n1;2\n")
    assert bts_csv(d / "semi.csv", "--delim", ";") == "a,b\n1,2\n"
    (d / "nohdr.csv").write_bytes(b"1,2\n3,4\n")
    assert bts_csv(d / "nohdr.csv", "--no-header") == "column_1,column_2\n1,2\n3,4\n"
    p = run_bts("head", d / "one.csv", "--cols", "zz", ok=False)
    assert p.returncode == 1 and b"zz" in p.stderr and b"available: a, b" in p.stderr
    p = run_bts("head", d / "one.csv", "--format", "json", ok=False)
    assert p.returncode == 2
    p = run_bts("frobnicate", d / "one.csv", ok=False)
    assert p.returncode == 2


def run_bts_stdin(data, *args, ok=True):
    p = subprocess.run([str(BTS), *map(str, args)], input=data, capture_output=True)
    if ok and p.returncode != 0:
        raise AssertionError(f"bts {' '.join(map(str, args))} < stdin failed ({p.returncode}): {p.stderr.decode(errors='replace')}")
    return p


@test
def stdin_input_for_every_command(ctx):
    """'-' reads CSV (or Parquet) from standard input; results match reading the file."""
    pq_path = ctx.parquet["pa_default"]
    csv_text = bts_csv(pq_path, "-n", N_ROWS, "--cols", "ts,cat,i64,f64,s")
    csv_path = ctx.tmp / "stdin_src.csv"
    csv_path.write_text(csv_text, encoding="utf-8")
    data = csv_text.encode("utf-8")
    cases = [
        ["head", "{}", "-n", "100", "--ts", "ts", "--format", "csv"],
        ["info", "{}", "--ts", "ts"],
        ["groupby", "{}", "--by", "cat", "--col", "i64", "--ops", "count,min,max", "--format", "csv"],
        ["bars", "{}", "--ts", "ts", "--every", "1m", "--price", "f64", "--by", "cat", "--format", "csv"],
        ["rolling", "{}", "--col", "f64", "--window", "5", "--ops", "sum,max", "--ts", "ts", "--format", "csv"],
    ]
    for case in cases:
        from_file = run_bts(*[str(csv_path) if a == "{}" else a for a in case]).stdout
        from_stdin = run_bts_stdin(data, *["-" if a == "{}" else a for a in case]).stdout
        if case[0] == "info":
            from_file = from_file.replace(str(csv_path).encode(), b"-")
        assert from_stdin == from_file, case
    # Parquet bytes on stdin are detected by their magic too.
    assert run_bts_stdin(pq_path.read_bytes(), "head", "-", "-n", 7, "--format", "csv").stdout == \
        run_bts("head", pq_path, "-n", 7, "--format", "csv").stdout
    # asof: either side may be '-', not both.
    left = ctx.tmp / "stdin_left.csv"
    left.write_text(bts_csv(pq_path, "-n", 300, "--cols", "ts,cat"), encoding="utf-8")
    want = run_bts("asof", left, csv_path, "--on", "ts", "--by", "cat", "--format", "csv").stdout
    assert run_bts_stdin(left.read_bytes(), "asof", "-", csv_path, "--on", "ts", "--by", "cat", "--format", "csv").stdout == want
    assert run_bts_stdin(data, "asof", left, "-", "--on", "ts", "--by", "cat", "--format", "csv").stdout == want
    p = run_bts_stdin(data, "asof", "-", "-", "--on", "ts", ok=False)
    assert p.returncode == 2 and b"only one of LEFT and RIGHT" in p.stderr, p.stderr
    # Empty stdin is an empty CSV; a CSV parse error names the line.
    assert run_bts_stdin(b"", "head", "-", "--format", "csv").stdout == b"\n"
    p = run_bts_stdin(b"a,b\n1,2\n3\n", "head", "-", ok=False)
    assert p.returncode == 1 and b"line 3" in p.stderr, p.stderr
    p = run_bts_stdin(pq_path.read_bytes()[:100], "head", "-", ok=False)
    assert p.returncode == 1 and b"<stdin>" in p.stderr, p.stderr


@test
def csv_delimiters_and_tsv(ctx):
    d = ctx.tmp / "delims"
    d.mkdir()
    rows = [["k", "v", "s"], ["1", "2.5", "x y"], ["2", "", "has,comma"], ["3", "-1", "z"]]
    want = 'k,v,s\n1,2.5,x y\n2,,"has,comma"\n3,-1.0,z\n'
    for delim, flag in [("|", "|"), (";", ";"), ("\t", "tab"), ("\t", "\\t"), ("\t", "\t"), (":", ":")]:
        text = "\n".join(delim.join(f'"{c}"' if delim == "," and "," in c else c for c in r) for r in rows) + "\n"
        p = d / "in.txt"
        p.write_text(text)
        assert bts_csv(p, "--delimiter", flag) == want, (delim, flag)
        assert bts_csv(p, "--delim", flag) == want, (delim, flag)
        assert run_bts_stdin(text.encode(), "head", "-", "--delimiter", flag, "--format", "csv").stdout.decode() == want
    tsv = d / "t.tsv"
    tsv.write_text("\n".join("\t".join(r) for r in rows) + "\n")
    assert bts_csv(tsv) == want  # .tsv defaults to tabs
    pipe_tsv = d / "pipes.tsv"
    pipe_tsv.write_text("\n".join("|".join(r) for r in rows) + "\n")
    assert bts_csv(pipe_tsv, "--delimiter", "|") == want  # an explicit delimiter wins
    for bad in ["ab", "", '"']:
        p = run_bts("head", tsv, "--delimiter", bad, ok=False)
        assert p.returncode == 2 and b"--delimiter" in p.stderr, (bad, p.stderr)
    p = run_bts("head", tsv, "--delimiter", ";", "--delim", ";", ok=False)
    assert p.returncode == 2 and b"not both" in p.stderr, p.stderr
    p = run_bts("head", ctx.parquet["pa_default"], "--delimiter", ";", ok=False)
    assert p.returncode == 2 and b"do not apply to Parquet" in p.stderr, p.stderr
    # -o x.tsv writes tab-separated output that reads back (and pyarrow agrees).
    out = d / "out.tsv"
    run_bts("head", tsv, "-o", out)
    assert out.read_text() == want.replace(",", "\t").replace('"has\tcomma"', "has,comma")
    assert bts_csv(out) == want
    got = pacsv.read_csv(out, parse_options=pacsv.ParseOptions(delimiter="\t"))
    assert got.column("s").to_pylist() == ["x y", "has,comma", "z"]


@test
def csv_timestamps(ctx):
    p = ctx.tmp / "ts.csv"
    p.write_bytes(
        b"t,v\n"
        b"2024-01-02T03:04:05.123456,1\n"
        b"2024-01-02 03:04:05Z,2\n"
        b"2024-01-02T05:04:05+02:00,3\n"
        b"1704164645000000,4\n"
        b",5\n"
        b"1969-12-31T23:59:59.999999,6\n"
    )
    text = bts_csv(p, "--ts", "t")
    assert text == (
        "t,v\n2024-01-02T03:04:05.123456,1\n2024-01-02T03:04:05.000000,2\n2024-01-02T03:04:05.000000,3\n"
        "2024-01-02T03:04:05.000000,4\n,5\n1969-12-31T23:59:59.999999,6\n"
    ), text
    assert info_types(p, "--ts", "t") == {"t": "timestamp[us]", "v": "i64"}
    p2 = run_bts("head", p, "--ts", "t", "--ts-unit", "ms", ok=False)
    assert p2.returncode == 1 and b"finer than" in p2.stderr, p2.stderr
    assert bts_csv(p, "--ts", "t", "--ts-unit", "ns", "-n", 1) == "t,v\n2024-01-02T03:04:05.123456000,1\n"
    (ctx.tmp / "badts.csv").write_bytes(b"t\n2024-02-30\n")
    p3 = run_bts("head", ctx.tmp / "badts.csv", "--ts", "t", ok=False)
    assert p3.returncode == 1 and b"line 2" in p3.stderr, p3.stderr


@test
def roundtrip_parquet_to_csv_to_bts(ctx):
    """Parquet -> bts CSV -> bts (CSV reader, --ts) -> CSV must be byte-identical, per time unit."""
    path = ctx.parquet["pa_default"]
    groups = [
        (["ts", "i64", "f64", "s", "cat", "u32", "all_null"], "us", ["ts"]),
        (["ts_ns", "i32", "f32", "uniq"], "ns", ["ts_ns"]),
        (["ts_ms_utc", "s"], "ms", ["ts_ms_utc"]),
        (["day"], "s", ["day"]),
    ]
    for cols, unit, ts_cols in groups:
        first = bts_csv(path, "-n", N_ROWS, "--cols", ",".join(cols))
        mid = ctx.tmp / f"rt_{unit}.csv"
        mid.write_text(first, encoding="utf-8")
        second = bts_csv(mid, "-n", N_ROWS, "--ts", ",".join(ts_cols), "--ts-unit", unit)
        # (An all-null column re-reads as str, but its cells are all empty either way.)
        assert first == second, f"round trip differs for {cols}"


@test
def csv_output_reads_back_in_pyarrow(ctx):
    """bts CSV output is standard: pyarrow's CSV reader recovers the original Parquet values."""
    path = ctx.parquet["pa_default"]
    cols = ["ts", "ts_ns", "i64", "i32", "f64", "s", "uniq"]
    text = bts_csv(path, "-n", N_ROWS, "--cols", ",".join(cols))
    exp = expected_columns(path, cols)
    types = {"ts": pa.timestamp("us"), "ts_ns": pa.timestamp("ns"), "i64": pa.int64(), "i32": pa.int64(),
             "f64": pa.float64(), "s": pa.string(), "uniq": pa.string()}
    got = pacsv.read_csv(
        io.BytesIO(text.encode("utf-8")),
        parse_options=pacsv.ParseOptions(newlines_in_values=True),
        convert_options=pacsv.ConvertOptions(
            column_types=types,
            null_values=["", "NA", "N/A", "null", "NULL"],
            strings_can_be_null=True,
            quoted_strings_can_be_null=False,
        ),
    )
    for c in cols:
        kind, want = exp[c]
        have = got.column(c).cast(pa.int64()).to_pylist() if kind.startswith("timestamp") else got.column(c).to_pylist()
        for i, (a, b) in enumerate(zip(have, want)):
            if kind == "f64" and a is not None and b is not None:
                assert same_float(a, b), (c, i, a, b)
            else:
                assert a == b, (c, i, a, b)


# ------------------------------------------------------------------------------------------------

def ensure_built(no_build):
    srcs = list((ROOT / "src").rglob("*.blood")) + list((ROOT / "cli").rglob("*.blood"))
    srcs += [ROOT / "package.blood", ROOT / "cli" / "package.blood"]
    srcs += [p for p in [ROOT / "workspace.blood"] if p.exists()]
    newest = max(p.stat().st_mtime for p in srcs)
    if BTS.exists() and (no_build or BTS.stat().st_mtime >= newest):
        return
    if BLOOD is None:
        sys.exit("bts needs building but no Blood compiler was found: set BLOOD=/path/to/blood, "
                 "put `blood` on PATH, or install it as ./.toolchain/bin/blood")
    print(f"building bts (release) with {BLOOD}...", flush=True)
    subprocess.run([str(BLOOD), "build", "bts.main", "--release", "-o", "bts"], cwd=ROOT, check=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("-k", default="")
    ap.add_argument("--keep", action="store_true", help="keep the temporary directory")
    ap.add_argument("--no-build", action="store_true")
    args = ap.parse_args()
    ensure_built(args.no_build)
    scratch = ROOT / "bench" / "tmp"
    scratch.mkdir(parents=True, exist_ok=True)
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="bts-test-", dir=scratch))
    failed = 0
    try:
        ctx = Ctx(tmp)
        for fn in TESTS:
            if args.k not in fn.__name__:
                continue
            try:
                fn(ctx)
                print(f"ok    {fn.__name__}")
            except Exception:
                failed += 1
                print(f"FAIL  {fn.__name__}")
                traceback.print_exc(limit=3)
    finally:
        if args.keep:
            print(f"kept {tmp}")
        else:
            shutil.rmtree(tmp, ignore_errors=True)
    total = sum(1 for fn in TESTS if args.k in fn.__name__)
    print(f"{total - failed}/{total} passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
