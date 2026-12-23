# bts — Blood Time-Series analytics

`bts` is a columnar time-series analytics library and CLI written in
[Blood](https://github.com/anomalyco/blood) 0.0.19. Stage 1 provides the data model, a pure-Blood
Parquet column loader, a fast CSV reader/writer, and an aligned terminal table printer. Stage 2 adds
the time-series operations: backward as-of join, OHLCV time bars, rolling windows, and hash group-by.

## Build

```sh
./.toolchain/bin/blood check                 # type/ownership check
./.toolchain/bin/blood lint                  # 0 findings (also clean under `lint --dead`)
./.toolchain/bin/blood test                  # native unit tests (85)
./.toolchain/bin/blood build --release -o bts
./.venv/bin/python tests/test_io.py          # loader differential tests (14; builds bts if stale)
./.venv/bin/python tests/test_ops_diff.py    # randomized op differential tests vs DuckDB/Polars
                                             #   (8 groups, 192 cases; --seeds N for more)
```

## CLI

```text
bts info FILE [--ts c1,c2] [CSV options]
bts head FILE [-n N] [--cols c1,c2] [--format table|csv] [-o OUT.csv] [--ts c1,c2] [CSV options]
bts asof LEFT RIGHT --on TS [--right-on TS] [--by KEY] [--left-cols ...] [--right-cols ...] [--sort]
bts bars FILE --ts TS --every DUR --price PX [--volume VOL] [--by KEY] [--sort]
bts rolling FILE --col X --window W --ops sum,mean,min,max [--by KEY] [--ts TS] [--sort]
             [--min-periods M] [--keep c1,c2]
bts groupby FILE --by KEY --col X --ops sum,count,mean,min,max

every command:  --format table|csv   -o OUT.csv   (CSV options) --delim C|tab   --no-header
time commands:  --ts-unit ns|us|ms|s (unit of CSV time columns)
```

`bts --help` and `bts COMMAND --help` (or `bts help COMMAND`) document every option.
`FILE` is Parquet when it starts with the `PAR1` magic, otherwise CSV (`.tsv` defaults to tabs).
Query commands load **only** the columns the query names: Parquet column chunks of other columns
are never decoded, and CSV records are tokenized but only the named columns are type-inferred and
parsed. CSV time columns named by
`--on`/`--right-on`/`--ts` are parsed as timestamps automatically (ISO-8601 text, or integer ticks
of `--ts-unit`). Table output prints every row; use `--format csv` or `-o` for large results.
Exit status is 0 on success, 1 on errors (bad files, unsupported features, unsorted input), 2 on
usage errors.

```text
$ bts asof trades.parquet quotes.parquet --on ts --by sym --right-cols bid,ask
$ bts bars trades.parquet --ts ts --every 5m --price px --volume qty --by sym -o bars.csv
$ bts rolling trades.parquet --col px --window 100 --ops mean,min,max --by sym --ts ts
$ bts groupby trades.parquet --by sym --col qty --ops sum,count,mean
```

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

All public items live in namespace `bts` (`src/`). Files are read with `std.sys.Fs` and decoded
from bytes (`bts.pq.looks_like_parquet` sniffs the format, then `decode_parquet` or `parse_csv`),
as the CLI does:

| Item | Purpose |
|---|---|
| `ColType` | `Int64`, `Float64`, `Timestamp { unit: TimeUnit }` (`Ns`/`Us`/`Ms`/`S`), `Utf8` |
| `NullBitmap` | Arrow-layout validity bits; a column's `validity` is `.None` when it has no nulls |
| `ValidityBuilder` | allocation-free until the first null |
| `StringCol` | flat `bytes: Vec<u8>` + `offsets: Vec<u64>` (n + 1) — no per-row allocation |
| `ColumnData` / `Column` | typed vectors (`Vec<i64>`, `Vec<f64>`, `StringCol`); null slots hold 0 / 0.0 / "" |
| `Table` | `num_rows`, `num_cols`, `names`, `col(name)`, `col_index`, `push_column`, `slice`, `head`, `select` |
| `BtsError` | every failure, with `message()` (`Unsorted` for out-of-order times) |
| `decode_parquet(bytes, label, ParquetOptions)` | column-pruned Parquet load (`columns`, `max_rows`) |
| `parquet_info(bytes, label)` | footer-only metadata summary |
| `parse_csv(bytes, CsvOptions)` | typed CSV load (`delimiter`, `has_header`, `columns`, `timestamp_cols`, `ts_unit`, `max_rows`) |
| `write_csv`, `write_csv_rows` | CSV output |
| `asof_join(left, right, AsofOptions)` | backward as-of join; kernels `asof_indices`, `asof_indices_by`, `asof_indices_grouped` |
| `bars(t, BarsOptions)` | OHLCV bars; `parse_every`, `bucket_start` |
| `rolling(t, RollingOptions)` | rolling windows; kernel `rolling_segments(values, segments, w, min_periods, op)` |
| `group_by(t, GroupByOptions)` | hash group-by (`AggOp`, `parse_agg_ops`) |
| `KeyIndex.build` / `probe` / `sorted_groups` / `key_column` | key interning into dense group ids |
| `first_unsorted`, `first_unsorted_in_groups`, `sort_permutation`, `Column.take`, `Column.take_or_null`, `Table.take`, `Table.sorted_by_time` | order checks, stable radix argsort, gathers |
| `render_table` | aligned terminal table |
| `parse_iso_timestamp`, `push_timestamp`, `push_f64` | value parsing/formatting |

## Time-series operations

All four take `Int64`/`Timestamp` times, `Int64` or `Utf8` keys (also `Timestamp` keys), and
`Float64` or `Int64` values. Keys are interned by one open-addressing hash table
(`src/keys.blood`) that hashes and compares string keys as slices of `StringCol.bytes`, with no
per-row allocation. Ordered outputs sort keys as integers ascending or strings bytewise, with the
null key last.

### Sorted input: detect, reject, or `--sort`

`asof`, `bars`, and `rolling --ts` need non-null times to be non-decreasing: globally, or within
each key when `--by` is given (keys may be interleaved or grouped). This is always verified in one
O(N) pass. Out-of-order input fails with exit 1 and a message naming the side, column, key, and
both rows, for example:

```text
bts: error: right input is not sorted by 'ts' within key AAPL: row 17 (2024-01-02T09:30:00.000001) comes after row 12 (2024-01-02T09:30:00.000300) (rows are 0-based); pass --sort to sort it first
```

With `--sort`, an out-of-order input is stably sorted by time (O(N) LSD radix argsort, null times
last) before the operation; input that is already in order (per key with `--by`) is left as is.
Results are never computed on unsorted data. For `asof --by`, left rows whose key has no match on
the right cannot affect any result and are not order-checked.

### `asof`: backward as-of join

For each left row, the last right row with `right.ts <= left.ts` (and the same key). On duplicate
right times the **last** row wins (`searchsorted(side='right') - 1`, the Polars `join_asof` rule;
DuckDB's `ASOF JOIN` may pick another tied row). Null times, null keys, and keys absent on the
right yield null right columns. Output: the left columns (`--left-cols`, default all) in left
order, then the right columns (`--right-cols`, default all except the key); a clashing name gets
`_right` appended. Kernels, all O(N + M):

- no key: two-pointer merge (right null times compacted out first);
- `--by`, both sides globally time-sorted: one merge in time order, keeping the last right row per
  key in a dense array indexed by group id;
- `--by`, sorted only within each key: right rows bucketed per key (stable counting sort) and one
  cursor per key.

### `bars`: time buckets and OHLCV

`--every` takes `100ms`, `1s`, `1m`, `5m`, `1h`, `1d` (units `ns us ms s m h d`) or a bare integer
in the column's own ticks (the only form for plain `i64` times). The width must be a whole number
of the column's ticks. A time `t` lands in bucket `t - mod(t, w)` (floor, correct before 1970).
Per bucket (and key): `open`/`close` = first/last non-null, non-NaN price in time order,
`high`/`low` = their max/min, `volume` = sum of non-null, non-NaN volumes (null when there are
none; an `i64` volume stays `i64`, with overflow detection), `count` = all rows in the bucket. Rows
with a null time are dropped. Output is ordered by bucket, then key. Single pass with per-key
running state.

### `rolling`: rolling windows

The window is the current row and the `W - 1` rows before it (within the key; rows keep input
order with `--by`). Nulls and NaNs are ignored; a window with fewer than `--min-periods` (default
1) valid values gives null. Outputs are `f64` columns `<col>_rolling_<op>`.

- `min`/`max`: van Herk–Gil–Werman. Blocks of `W` rows; a backward pass stores suffix minima, a
  forward pass keeps the prefix minimum, and each window is `min(suffix[i-W+1], prefix[i])`. That
  is O(N) for any `W`, 3 comparisons per element, no deque.
- `sum`/`mean`: the same block decomposition with addition (`suffix + prefix`), so nothing is ever
  subtracted: no floating-point drift over long series, and an `inf` leaving the window cannot
  leave a `NaN` behind.
- Fast path: with no nulls/NaNs and `min_periods == 1` the kernels run directly on the column. The
  general path substitutes the op's identity (`0`, `+inf`, `-inf`) for missing values and keeps an
  exact integer count per window.
- Per key: one stable counting sort gathers each key's rows contiguously, the kernels run per
  segment, and results scatter back to input order.

### `groupby`: hash group-by

`sum`, `count` (non-null, non-NaN values: SQL `COUNT(col)`), `mean`, `min`, `max`. Null keys form
their own group (listed last). A group without valid values has null `sum`/`mean`/`min`/`max` and
`count` 0. `i64` sums stay exact `i64` and fail loudly on overflow; `mean` is `f64`. Integer group
keys are ordered with the radix argsort, string keys with a stable comparison sort.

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

Unsupported inputs fail loudly. Unsorted time-series input is always detected and either rejected
with a clear error or, with `--sort`, stably sorted first (see above); `bts info` also reports
sortedness for CSV columns. A header-only CSV loads its columns as `str`; the numeric commands treat
such empty columns as empty numbers and return an empty result.

## Performance (Stage 1, single-threaded)

10M rows (`ts` timestamp[us], `id` int64, `px` float64, `sym` string; 222 MB Snappy Parquet,
381 MB CSV) on a shared, heavily loaded machine (numbers are indicative):

| Load | bts | pyarrow (1 thread) | Polars (multi-thread) |
|---|---|---|---|
| Parquet, all columns | ~0.95 s | 0.80 s | 0.43 s |
| CSV, all columns (3 cols, no ts) | ~3.6 s (two passes, whole-file inference) | 2.97 s | 0.44 s |

### Stage 2 operations (file to answer, same 10M-row Parquet file)

Wall time of the `bts` CLI, including the Parquet decode of the needed columns and writing the
result as CSV to a file (which dominates for the 10M-row outputs):

| Command | Output rows | Time |
|---|---|---|
| `groupby --by sym --ops sum,count,mean,min,max` (500 keys) | 500 | 0.56 s |
| `groupby --by id --ops sum,count` (~10M distinct keys) | 10M | 4.3 s |
| `bars --every 1m --by sym` | 42k | 0.81 s |
| `bars --every 1s --volume id` | 5k | 0.65 s |
| `rolling --window 1000 --ops sum,mean,min,max` | 10M | 3.2 s |
| `rolling --window 100 --ops min,max --by sym --ts ts` | 10M | 4.6 s |
| `asof` (self-join, no key) | 10M | 2.3 s |
| `asof --by sym` (self-join) | 10M | 3.4 s |

## Testing

- `blood test`: 85 native tests. That is the 45 Stage 1 loader tests plus tests of as-of kernels
  (last-duplicate rule, null times on both sides, negative times, global vs grouped by-key
  kernels), joins (string and int keys, unmatched and null keys, empty and one-row sides, unit
  mismatch), bars (duration units, floor of negative times, NaN/null prices and volumes, null keys,
  empty/one row), rolling (brute-force comparison over many windows with NaNs and `min_periods`,
  infinities, per-key order, window > N, window 0, empty/one row), group-by (null-key group, NaN
  skipping, int overflow, empty), key interning, radix argsort, order checks, and unsorted
  rejection + `--sort` for every time operation.
- `tests/test_ops_diff.py`: randomized datasets written as Parquet (random codecs and row-group
  sizes) and CSV (ISO or integer times) go through the CLI, and every cell is compared with DuckDB
  and Polars (which are first cross-checked against each other or a bisect reference): as-of with
  and without keys (interleaved and grouped layouts), bars with and without keys (pre-epoch times,
  int/float prices and volumes), rolling sum/mean/min/max with and without keys (`min_periods`,
  windows up to N + 10), group-by on int and string keys, unsorted rejection and `--sort`, plus
  CLI help/usage/exit-code checks. `--seeds 30` runs 720 cases.

## Layout

```
package.blood          package `bts`, entry `bts.main`
src/main.blood         CLI (info, head, asof, bars, rolling, groupby)
src/keys.blood         KeyIndex: hash interning of i64/str keys into dense group ids
src/reorder.blood      order checks, stable radix argsort, Column/Table gathers
src/asof.blood         backward as-of join
src/bars.blood         time buckets and OHLCV bars
src/rolling.blood      rolling windows (van Herk-Gil-Werman)
src/groupby.blood      hash group-by
src/error.blood        BtsError
src/column.blood       TimeUnit, ColType, NullBitmap, ValidityBuilder, StringCol, ColumnData, Column
src/table.blood        Table
src/format.blood       civil dates, ISO-8601 timestamps, float formatting
src/csv_io.blood       CSV reader/writer, table printer
src/parquet_io.blood   Parquet type mapping, loader, metadata summary
src/pq/                Parquet internals (namespace bts.pq), adapted from Blood pkg/parquet (MIT)
src/*_tests.blood      native unit tests
tests/test_io.py       loader end-to-end differential tests (pyarrow, Polars, DuckDB)
tests/test_ops_diff.py randomized differential tests of asof/bars/rolling/groupby (DuckDB, Polars)
tests/make_fixtures.py regenerates tests/fixtures/*.parquet used by the native tests
```

## Third-party code

`src/pq/` adapts code from Blood's `pkg/parquet` (Copyright (c) 2026 Anomaly, MIT License). See
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) for the file-by-file list, changes, and the full
license text.
