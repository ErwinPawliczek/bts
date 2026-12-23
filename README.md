# bts — Blood Time-Series analytics

`bts` is a columnar time-series analytics library and CLI written in
[Blood](https://github.com/anomalyco/blood) 0.0.19. Stage 1 provides the data model, a pure-Blood
Parquet column loader, a fast CSV reader/writer, and an aligned terminal table printer.

## Build

```sh
./.toolchain/bin/blood check                 # type/ownership check
./.toolchain/bin/blood test                  # native unit tests (45)
./.toolchain/bin/blood build --release -o bts
./.venv/bin/python tests/test_io.py          # end-to-end differential tests (builds bts if stale)
```

## CLI

```text
bts info FILE [CSV options]
bts head FILE [-n N] [--cols c1,c2] [--format table|csv] [-o OUT.csv] [CSV options]

CSV options: --delim C|tab   --no-header   --ts c1,c2   --ts-unit ns|us|ms|s
```

`FILE` is Parquet when it starts with the `PAR1` magic, otherwise CSV (`.tsv` defaults to tabs).
Exit status is 0 on success, 1 on errors (bad files, unsupported features), 2 on usage errors.

```text
$ bts head trades.parquet -n 3 --cols ts,sym,px
ts                          sym   px
timestamp[us]               str   f64
--------------------------  ----  -----
2024-01-01T09:30:00.000000  AAPL  187.5
2024-01-01T09:30:00.001250  MSFT  371.2
2024-01-01T09:30:00.002000  null  187.6
[1000000 rows x 3 columns, showing 3]
```

`bts info` on Parquet reads only the footer and lists each column's `bts` type (or why it is
unsupported), null count from statistics, physical/logical type, codecs, and encodings. On CSV it
loads the file and reports types, null counts, and whether integer/timestamp columns are sorted.

## Library

All public items live in namespace `bts` (`src/`):

| Item | Purpose |
|---|---|
| `ColType` | `Int64`, `Float64`, `Timestamp { unit: TimeUnit }` (`Ns`/`Us`/`Ms`/`S`), `Utf8` |
| `NullBitmap` | Arrow-layout validity bits; a column's `validity` is `.None` when it has no nulls |
| `ValidityBuilder` | allocation-free until the first null |
| `StringCol` | flat `bytes: Vec<u8>` + `offsets: Vec<u64>` (n + 1) — no per-row allocation |
| `ColumnData` / `Column` | typed vectors (`Vec<i64>`, `Vec<f64>`, `StringCol`); null slots hold 0 / 0.0 / "" |
| `Table` | `num_rows`, `num_cols`, `names`, `col(name)`, `col_index`, `push_column`, `slice`, `head`, `select` |
| `BtsError` | every failure, with `message()` |
| `read_parquet(path, ParquetOptions)` / `decode_parquet(bytes, label, opts)` | column-pruned Parquet load (`columns`, `max_rows`) |
| `parquet_info(bytes, label)` | footer-only metadata summary |
| `read_csv(path, CsvOptions)` / `parse_csv(bytes, opts)` | typed CSV load (`delimiter`, `has_header`, `columns`, `timestamp_cols`, `ts_unit`, `max_rows`) |
| `write_csv`, `write_csv_rows`, `write_csv_file` | CSV output |
| `render_table` | aligned terminal table |
| `parse_iso_timestamp`, `push_timestamp`, `push_f64` | value parsing/formatting |

## Parquet support

Pure Blood, no FFI. Only the requested columns' chunks are decoded, directly into vectors
pre-sized from the footer's row counts; reading stops at the first row groups that cover `max_rows`.

| Area | Supported |
|---|---|
| Writers tested | pyarrow 27, Polars 2.2, DuckDB 2.0 (defaults and many option variants) |
| Compression | UNCOMPRESSED, SNAPPY, ZSTD, GZIP |
| Encodings | PLAIN, PLAIN_DICTIONARY / RLE_DICTIONARY (incl. dictionary fallback), DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY, BYTE_STREAM_SPLIT |
| Pages | DataPage V1, DataPageV2, DictionaryPage; multiple pages and row groups |
| Nulls | REQUIRED and OPTIONAL columns (definition levels → `NullBitmap`) |
| Types | INT32 → Int64 (UINT8/16/32 via u32), INT64 → Int64, FLOAT/DOUBLE → Float64, BYTE_ARRAY (plain/STRING/ENUM/JSON) → Utf8, TIMESTAMP(ms/us/ns) and TIMESTAMP_MILLIS/MICROS → Timestamp, DATE → Timestamp[s] |

Rejected with a descriptive error (never decoded wrongly): BOOLEAN, INT96, FIXED_LEN_BYTE_ARRAY,
DECIMAL, TIME, INTERVAL, UINT64, BSON, nested/REPEATED schemas, LZ4/BROTLI/LZO, encrypted files.
Use `--cols` to load the supported columns of a file that also holds unsupported ones (nested
schemas are rejected for the whole file). Malformed files fail cleanly; the unit tests sweep
truncations and byte flips to check that nothing traps.

## CSV rules

- Types are inferred from **every** row (first pass), then cells are parsed straight into typed,
  pre-sized columns (second pass) with no per-cell allocation for numbers: all-integer columns are
  `Int64`, numeric columns with any float are `Float64`, anything else is `Utf8` (keeping the
  original text). All-null and header-only columns are `Utf8`. `--ts` columns are timestamps:
  integer cells count `--ts-unit` ticks; text cells are ISO-8601 (`YYYY-MM-DD[(T| )HH:MM[:SS[.f]]][Z|±HH[:MM]]`,
  offsets converted to UTC; fractions finer than the unit are an error, never truncated).
- Null: an unquoted empty cell or unquoted `null`, `NULL`, `NA`, `N/A`. A quoted cell is literal
  text in string columns (`""` is the empty string, `"NA"` is two letters); in numeric columns
  quoted numbers are numbers. `NaN`, `inf`, `-inf` are float values, not nulls.
- Accepts LF and CRLF, quoted fields with embedded delimiters/quotes/newlines, a UTF-8 BOM, and a
  missing final newline. Blank lines are skipped in multi-column files. Ragged rows, unterminated
  quotes, and text after a closing quote are errors with a line number.
- The writer prints nulls as empty cells, floats in shortest round-trip form, timestamps as
  ISO-8601 with the unit's fractional digits, and quotes empty strings, null tokens, and text
  containing the delimiter, a quote, CR, or LF — so `bts` CSV output reads back exactly
  (verified by `tests/test_io.py`, including Parquet → CSV → CSV byte-identity and pyarrow re-reads).

## Correctness rules

Unsupported inputs fail loudly. Time-series kernels (later stages) require sorted timestamps;
Stage 1 provides `Column.is_sorted()` and `bts info` reports sortedness for CSV columns so unsorted
input can be detected and either sorted (`--sort`) or rejected.

## Performance (Stage 1, single-threaded)

10M rows (`ts` timestamp[us], `id` int64, `px` float64, `sym` string; 222 MB Snappy Parquet,
381 MB CSV) on a shared, heavily loaded machine (numbers are indicative):

| Load | bts | pyarrow (1 thread) | Polars (multi-thread) |
|---|---|---|---|
| Parquet, all columns | ~0.95 s | 0.80 s | 0.43 s |
| CSV, all columns (3 cols, no ts) | ~3.6 s (two passes, whole-file inference) | 2.97 s | 0.44 s |

## Layout

```
package.blood          package `bts`, entry `bts.main`
src/main.blood         CLI
src/error.blood        BtsError
src/column.blood       TimeUnit, ColType, NullBitmap, ValidityBuilder, StringCol, ColumnData, Column
src/table.blood        Table
src/format.blood       civil dates, ISO-8601 timestamps, float formatting
src/csv_io.blood       CSV reader/writer, table printer
src/parquet_io.blood   Parquet type mapping, loader, metadata summary
src/pq/                Parquet internals (namespace bts.pq), adapted from Blood pkg/parquet (MIT)
src/*_tests.blood      native unit tests
tests/test_io.py       end-to-end differential tests (pyarrow, Polars, DuckDB)
tests/make_fixtures.py regenerates tests/fixtures/*.parquet used by the native tests
```

## Third-party code

`src/pq/` adapts code from Blood's `pkg/parquet` (Copyright (c) 2026 Anomaly, MIT License). See
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) for the file-by-file list, changes, and the full
license text.
