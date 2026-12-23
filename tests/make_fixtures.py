"""Generate the small Parquet fixtures used by the native Blood tests (src/parquet_io_tests.blood).

Run with:  ./.venv/bin/python tests/make_fixtures.py
The files are committed; rerun only when changing fixtures (and update the Blood tests).
"""
import decimal
import pathlib

import pyarrow as pa
import pyarrow.parquet as pq

OUT = pathlib.Path(__file__).resolve().parent / "fixtures"

SYMS = ["a", "b,c", 'say "hi"', "", None, "naïve", "x\ny", "tail "]


def basic_table(n):
    """Deterministic table; formulas are mirrored in src/parquet_io_tests.blood."""
    ts = [1_700_000_000_000_000_000 + i * 1_000_000_123 for i in range(n)]
    ids = [None if i % 4 == 1 else i * 1000 - 3000 for i in range(n)]
    px = []
    for i in range(n):
        if i % 10 == 3:
            px.append(float("nan"))
        elif i % 10 == 5:
            px.append(None)
        elif i % 10 == 7:
            px.append(float("-inf"))
        else:
            px.append(i * 0.25)
    sym = [SYMS[i % len(SYMS)] for i in range(n)]
    small = [-i for i in range(n)]
    f32 = [1.5 * i for i in range(n)]
    return pa.table({
        "ts": pa.array(ts, pa.timestamp("ns")),
        "id": pa.array(ids, pa.int64()),
        "px": pa.array(px, pa.float64()),
        "sym": pa.array(sym, pa.string()),
        "small": pa.array(small, pa.int32()),
        "f32": pa.array(f32, pa.float32()),
    })


def bool_values(n):
    """Formula mirrored in src/parquet_io_tests.blood: null when i % 7 == 3, else i % 3 == 0."""
    return [None if i % 7 == 3 else i % 3 == 0 for i in range(n)]


def write_type_fixtures():
    """BOOLEAN (V1 PLAIN, V2 RLE), every integer width, UINT64 in range and out of range."""
    n = 100
    widths = pa.table({
        "b": pa.array(bool_values(n), pa.bool_()),
        "b_req": pa.array([i % 2 == 1 for i in range(n)], pa.bool_()),
        "i8": pa.array([(i * 37) % 256 - 128 for i in range(n)], pa.int8()),
        "i16": pa.array([(i * 977) % 65536 - 32768 for i in range(n)], pa.int16()),
        "i32": pa.array([None if i % 5 == 0 else i * 21_474_836 - 2_147_483_648 for i in range(n)], pa.int32()),
        "u8": pa.array([(i * 37) % 256 for i in range(n)], pa.uint8()),
        "u16": pa.array([(i * 977) % 65536 for i in range(n)], pa.uint16()),
        "u32": pa.array([(i * 42_949_672) % 4_294_967_296 for i in range(n)], pa.uint32()),
        "u64": pa.array([None if i % 9 == 4 else i * 92_233_720_368_547_758 for i in range(n)], pa.uint64()),
        "f32": pa.array([i * 0.5 - 10.0 for i in range(n)], pa.float32()),
        "d": pa.array([None if i % 6 == 2 else i * 400 - 20_000 for i in range(n)], pa.date32()),
    }, schema=pa.schema([
        pa.field("b", pa.bool_()), pa.field("b_req", pa.bool_(), nullable=False),
        pa.field("i8", pa.int8()), pa.field("i16", pa.int16()), pa.field("i32", pa.int32()),
        pa.field("u8", pa.uint8()), pa.field("u16", pa.uint16()), pa.field("u32", pa.uint32()),
        pa.field("u64", pa.uint64()), pa.field("f32", pa.float32()), pa.field("d", pa.date32()),
    ]))
    pq.write_table(widths, OUT / "types_v1.parquet", use_dictionary=False, row_group_size=40,
                   column_encoding={"b": "PLAIN", "b_req": "PLAIN"})
    pq.write_table(widths, OUT / "types_v2_rle.parquet", data_page_version="2.0", use_dictionary=False,
                   column_encoding={"b": "RLE", "b_req": "RLE"}, compression="snappy")
    big = pa.table({
        "u": pa.array([1, None, 2**63 - 1, 2**63, 2**64 - 1], pa.uint64()),
        "ok": pa.array([1, 2, 3, 4, 5], pa.int64()),
    })
    pq.write_table(big, OUT / "u64_overflow.parquet", use_dictionary=False)


def main():
    OUT.mkdir(exist_ok=True)
    t10 = basic_table(10)
    # Multiple row groups, dictionary pages, SNAPPY, nulls in id/px/sym.
    pq.write_table(t10, OUT / "basic_snappy_rg.parquet", row_group_size=4)
    # One row.
    pq.write_table(basic_table(1), OUT / "one_row.parquet")
    # Zero rows.
    pq.write_table(basic_table(0), OUT / "empty.parquet")
    # DataPageV2 + ZSTD + delta / byte-stream-split encodings, several pages.
    t300 = basic_table(300).append_column("sym2", pa.array([f"key-{i // 3:05d}" for i in range(300)], pa.string()))
    pq.write_table(
        t300,
        OUT / "v2_zstd_delta.parquet",
        compression="zstd",
        data_page_version="2.0",
        use_dictionary=False,
        column_encoding={
            "ts": "DELTA_BINARY_PACKED",
            "id": "DELTA_BINARY_PACKED",
            "small": "DELTA_BINARY_PACKED",
            "sym": "DELTA_LENGTH_BYTE_ARRAY",
            "sym2": "DELTA_BYTE_ARRAY",
            "px": "BYTE_STREAM_SPLIT",
            "f32": "BYTE_STREAM_SPLIT",
        },
        data_page_size=256,
        row_group_size=128,
    )
    # GZIP, PLAIN only, V1 pages; DATE, TIMESTAMP(ms), UINT32.
    t_gz = pa.table({
        "d": pa.array([0, 1, -1, 19723], pa.date32()),
        "ms": pa.array([0, 1_700_000_000_123, -1, None], pa.timestamp("ms")),
        "u32": pa.array([0, 1, 4_294_967_295, 2_147_483_648], pa.uint32()),
    })
    pq.write_table(t_gz, OUT / "gzip_plain.parquet", compression="gzip", use_dictionary=False)
    # Unsupported types alongside a supported one.
    t_bad = pa.table({
        "ok": pa.array([1, 2], pa.int64()),
        "flag": pa.array([True, False], pa.bool_()),
        "dec": pa.array([decimal.Decimal("1.25"), decimal.Decimal("2.50")], pa.decimal128(5, 2)),
        "u64": pa.array([1, 2], pa.uint64()),
    })
    pq.write_table(t_bad, OUT / "unsupported_types.parquet")
    # Nested list column.
    pq.write_table(pa.table({"ok": [1, 2], "lst": [[1], [2, 3]]}), OUT / "nested.parquet")
    # Legacy INT96 timestamps.
    pq.write_table(
        pa.table({"t": pa.array([0, 1], pa.timestamp("ns"))}),
        OUT / "int96.parquet",
        use_deprecated_int96_timestamps=True,
    )
    # DuckDB V2: INT32 DELTA_BINARY_PACKED with 33-bit miniblocks (deltas computed in 64-bit).
    import duckdb
    # Distinct full-range values (so DuckDB picks DELTA over a dictionary); formula mirrored in Blood.
    i32 = [((i * 2_654_435_761) % 4_294_967_296) - 2_147_483_648 for i in range(1000)]
    con = duckdb.connect()
    con.register("t", pa.table({"v": pa.array(i32, pa.int32()), "u": pa.array([x & 0xFFFFFFFF for x in i32], pa.uint32())}))
    con.execute(f"COPY t TO '{OUT / 'duckdb_delta33.parquet'}' (FORMAT parquet, PARQUET_VERSION V2)")
    con.close()
    write_type_fixtures()
    for p in sorted(OUT.glob("*.parquet")):
        print(p.name, p.stat().st_size)


if __name__ == "__main__":
    main()
