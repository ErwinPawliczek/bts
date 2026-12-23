# bts — Blood Time-Series analytics

`bts` is a columnar time-series analytics library and CLI written in
[Blood](https://github.com/anomalyco/blood) 0.0.19. Stage 1 provides the data model, a pure-Blood
Parquet column loader, a fast CSV reader/writer, and an aligned terminal table printer. Stage 2 adds
the time-series operations: backward as-of join, OHLCV time bars, rolling windows, and hash group-by.
Stage 3 adds a labelled synthetic data generator and a reproducible benchmark suite against DuckDB,
Polars, and a C++ reference (see [Benchmarks](#benchmarks)).

## Build

Requirements: Blood 0.0.19 and Clang 16+ (Blood links native binaries with Clang). The tests and
benchmarks also need Python 3 with `duckdb`, `polars`, `pyarrow`, and `numpy`.

```sh
blood check                                  # type/ownership check (workspace: bts + bench/inmem/blood)
blood lint                                   # 0 findings (also clean under `blood lint --dead`)
blood test                                   # native unit tests (85)
blood build bts.main --release -o bts        # the CLI binary ./bts
python tests/test_io.py                      # loader differential tests (14; builds bts if stale)
python tests/test_ops_diff.py                # randomized op differential tests vs DuckDB/Polars
                                             #   (8 groups, 192 cases; --seeds N for more)
```

Which `blood` gets used: the Python scripts (`tests/*.py`, `bench/run_bench.py`) take `$BLOOD`
when it is set (`BLOOD=/path/to/blood python tests/test_io.py`), else `./.toolchain/bin/blood`
when that file exists, else `blood` from `PATH`. In the development checkout the compiler is pinned
in `./.toolchain/bin/blood` (Blood 0.0.19 #5e13f0cd) and the Python packages are in `./.venv`, so
the commands there are `./.toolchain/bin/blood ...` and `./.venv/bin/python ...`. Neither
directory is committed, so a fresh clone uses `blood` on `PATH` or `$BLOOD`.

`workspace.blood` groups the root package `bts` with `bench/inmem/blood` (the in-memory benchmark,
which depends on `bts` by path). Name the entry point (`bts.main`) when building from the root.

## Sample data

`scripts/gen_sample.py` writes deterministic **synthetic** market-like data (not real market data;
the Parquet files carry `bts.synthetic=true` metadata and a `SYNTHETIC_DATA.txt` is written next to
them):

```sh
python scripts/gen_sample.py                           # 1000 rows -> data/sample/ (gitignored)
python scripts/gen_sample.py --rows 20000000 --out bench/data/20m --bin   # ~20 s
```

| Table | Columns |
|---|---|
| `trades` | `ts` timestamp[us] (strictly increasing), `sym` str (`SYM000`..`SYM499`), `sym_id` i64 (0..499), `px` f64, `qty` i64 |
| `quotes` | `ts` timestamp[us] (strictly increasing, so every as-of match is unambiguous), `sym`, `sym_id`, `bid` f64, `ask` f64 |

Both are written as `trades.parquet`/`quotes.parquet` (Snappy) and `trades.csv`/`quotes.csv`;
`--bin` adds raw little-endian arrays for the in-memory benchmark. `--seed` (default 42) changes
the data; symbol popularity is Zipf-like, prices are a random walk around per-symbol levels, and
there are about 1000 trades and 1000 quotes per second.

Real output on the default 1000-row sample:

```text
$ bts info data/sample/trades.parquet
file: data/sample/trades.parquet
format: parquet
rows: 1000
columns: 5
row_groups: 1
created_by: parquet-cpp-arrow version 27.0.0

column  type           nulls  physical             logical        compression  encodings
------  -------------  -----  -------------------  -------------  -----------  --------------------
ts      timestamp[us]  0      INT64 optional       TIMESTAMP(us)  SNAPPY       PLAIN,RLE_DICTIONARY
sym     str            0      BYTE_ARRAY optional  STRING         SNAPPY       PLAIN,RLE_DICTIONARY
sym_id  i64            0      INT64 optional       -              SNAPPY       PLAIN,RLE_DICTIONARY
px      f64            0      DOUBLE optional      -              SNAPPY       PLAIN,RLE_DICTIONARY
qty     i64            0      INT64 optional       -              SNAPPY       PLAIN,RLE_DICTIONARY

$ bts head data/sample/quotes.csv -n 5 --ts ts
ts                          sym     sym_id  bid     ask
timestamp[us]               str     i64     f64     f64
--------------------------  ------  ------  ------  ------
2024-01-02T09:29:59.950000  SYM000       0  388.06  388.16
2024-01-02T09:29:59.951473  SYM264     264  460.85  460.95
2024-01-02T09:29:59.952590  SYM002       2  429.61  429.85
2024-01-02T09:29:59.954362  SYM369     369  449.36   449.5
2024-01-02T09:29:59.954619  SYM100     100  454.53  454.87
[5 rows x 5 columns]

$ bts asof data/sample/trades.parquet data/sample/quotes.parquet --on ts --by sym --left-cols ts,sym,px,qty --right-cols bid,ask -o asof.csv
$ bts head asof.csv -n 5 --ts ts
ts                          sym     px      qty   bid     ask
timestamp[us]               str     f64     i64   f64     f64
--------------------------  ------  ------  ----  ------  ------
2024-01-02T09:30:00.000000  SYM155  337.87   290  337.49  337.69
2024-01-02T09:30:00.001349  SYM181   446.8  3400    null    null
2024-01-02T09:30:00.002890  SYM074   33.83   340    null    null
2024-01-02T09:30:00.004169  SYM121  326.76  1500    null    null
2024-01-02T09:30:00.004803  SYM257    57.1    32    null    null
[5 rows x 6 columns]

$ bts bars data/sample/trades.parquet --ts ts --every 100ms --price px --volume qty
bucket                      open    high    low    close   volume  count
timestamp[us]               f64     f64     f64    f64     i64     i64
--------------------------  ------  ------  -----  ------  ------  -----
2024-01-02T09:30:00.000000  337.87  488.31  20.24  488.31   56911    103
2024-01-02T09:30:00.100000   351.7  489.78  22.83   144.2   46272     91
2024-01-02T09:30:00.200000  437.68  493.09   8.64  131.68   36205    108
2024-01-02T09:30:00.300000   49.74  487.57   7.68   373.2   36199    102
2024-01-02T09:30:00.400000   23.51  498.54  11.89  379.82   51316    105
2024-01-02T09:30:00.500000  388.05  489.68  22.89  326.73   29992     97
2024-01-02T09:30:00.600000   68.34  499.23  15.69  484.69   16998    104
2024-01-02T09:30:00.700000  401.91  495.74   8.64  156.51   34085     94
2024-01-02T09:30:00.800000   319.0  487.74  11.09   23.51   34622    101
2024-01-02T09:30:00.900000  278.97   484.1  36.56  190.13   31822     95
[10 rows x 7 columns]

$ bts rolling data/sample/trades.csv --col px --window 100 --ops mean,min,max --ts ts -o rolling.csv
$ bts head rolling.csv -n 5 --ts ts
ts                          px      px_rolling_mean     px_rolling_min  px_rolling_max
timestamp[us]               f64     f64                 f64             f64
--------------------------  ------  ------------------  --------------  --------------
2024-01-02T09:30:00.000000  337.87              337.87          337.87          337.87
2024-01-02T09:30:00.001349   446.8  392.33500000000004          337.87           446.8
2024-01-02T09:30:00.002890   33.83  272.83333333333337           33.83           446.8
2024-01-02T09:30:00.004169  326.76  286.31500000000005           33.83           446.8
2024-01-02T09:30:00.004803    57.1  240.47200000000004           33.83           446.8
[5 rows x 5 columns]

$ bts groupby data/sample/trades.parquet --by sym --col qty --ops sum,count,mean,min,max -o by_sym.csv
$ bts head by_sym.csv -n 5
sym     qty_sum  qty_count  qty_mean            qty_min  qty_max
str     i64      i64        f64                 i64      i64
------  -------  ---------  ------------------  -------  -------
SYM000    13239         40             330.975        5     4900
SYM001    12614         25              504.56        3     4300
SYM002     2273         18  126.27777777777777        1      470
SYM003    23511         17              1383.0        3     4600
SYM004     1712         11  155.63636363636363        3      800
[5 rows x 6 columns]
```

The early quotes in the as-of example are `null` because, in the first few milliseconds of the
sample, those symbols have no earlier quote.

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

Real output of each command on the synthetic sample is shown under [Sample data](#sample-data).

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

## Types, limits, and tie-breaking

| `bts` type | From Parquet | From CSV | Used as |
|---|---|---|---|
| `i64` | INT32/INT64 (UINT8/16/32) | all-integer columns | times (raw ticks), keys, values |
| `f64` | FLOAT/DOUBLE | numeric columns with any float, `NaN`, `inf` | values (not keys) |
| `timestamp[ns/us/ms/s]` | TIMESTAMP, DATE (as `s`) | columns named by `--ts`/`--on`/`--right-on` (ISO-8601 or integer ticks of `--ts-unit`) | times, keys |
| `str` (UTF-8) | BYTE_ARRAY / STRING / ENUM / JSON | everything else | keys |

Limits:

- Single-threaded, and the needed columns of each input are loaded fully into memory (peak RSS is
  roughly the decoded columns plus the result; see the benchmark tables).
- Parquet is read-only. Results are written as CSV (`-o`/`--format csv`) or as a terminal table.
- At most 2^32 - 1 distinct keys (group ids are `u32`). Keys must be `i64`, timestamp, or `str`.
- `asof`/`bars`/`rolling --ts` compare times only within one type: both sides must be the same
  timestamp unit, or both plain `i64`.
- `i64` sums (`bars --volume`, `groupby sum`) fail on overflow instead of wrapping.
- CSV type inference reads the whole file once before parsing (no sampling), so a single odd cell
  anywhere decides a column's type.

Ordering and ties (all deterministic):

- Time order is required (globally, or within each key with `--by`) and always checked in O(N).
  Unsorted input fails with exit 1 naming the rows, unless `--sort` is given, which applies a
  stable sort by time (equal times keep input order, null times last).
- `asof`: on equal right times the **last** right row (in input order) wins; a right row with the
  same time as the left row matches (`right.ts <= left.ts`). Output keeps left input order.
- `bars`: `open`/`close` are the first/last valid prices in input order within the bucket (so among
  equal times, input order decides). Output is ordered by bucket, then key.
- `rolling`: windows are by row position in input order (within the key); ties in time do not
  matter.
- `groupby`, `bars --by`: keys are ordered as integers ascending or strings bytewise, the null key
  last.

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

## Benchmarks

Reproduce everything (data generation, builds, verification, timing, result files) with:

```sh
python bench/run_bench.py                     # ~40 min; --sizes 1m --ops asof,bars --skip-inmem for a subset
```

It writes `bench/results/raw_file_to_answer.csv` (every run), `raw_inmem.csv`, `summary.csv`,
`summary.md` (full tables with min–max and peak RSS), `environment.json` (lscpu, NUMA layout,
per-CPU load at start), and `run_log.txt`. The numbers below are from the committed run.

**Setup.** Intel Xeon Gold 6244 (2 sockets × 8 cores, HT, 2 NUMA nodes), 246 GB RAM, Linux 7.0.
Blood 0.0.19 (#5e13f0cd), bts 0.2.0, DuckDB 2.0.1, Polars 2.2.0, PyArrow 27.0.0, Python 3.12.15,
clang 21.1.8. The machine is shared: load average was 7.1 / 6.7 / 7.7 (1/5/15 min) before and
3.6 / 3.6 / 4.1 after. The script samples per-CPU busy time and pins with `numactl`, memory bound
to the same node: 1-thread runs on CPU 16 (its physical core was 1.3% busy) and 8-thread runs on
one hardware thread of each of node 0's 8 physical cores (CPUs 0,16,17,19,20,21,22,23). Unrelated
processes kept the sibling hardware threads of two of those cores (cores 0 and 5) fully busy, and
node 1 had a similar load. So **the 8-thread DuckDB/Polars numbers share two cores with other
work, and are probably somewhat pessimistic**. Each cell runs one untimed warmup (the OS page cache
is warm), then 5 timed runs at 1M rows or 3 at 20M. Tables show the median wall time of the whole
process.

**Workload.** The synthetic `trades`/`quotes` tables from `scripts/gen_sample.py` (1M and 20M rows
each; 500 symbols). Every engine reads the files and writes the same columns to a CSV file:

| op | Query |
|---|---|
| `asof` | trades as-of quotes on `ts` → `ts,px,bid` (one row per trade) |
| `asof_by` | same, by `sym` → `ts,sym,px,bid` |
| `bars` | 1-minute OHLCV bars of trades by `sym`, `--volume qty` → `bucket,sym,open,high,low,close,volume,count` |
| `rolling` | W=100 rolling `sum,mean,min,max` of `px` → `ts,px,` 4 columns (one row per trade) |
| `groupby` | group by `sym`: `sum,count,mean,min,max` of `px` (500 rows) |

DuckDB uses `COPY (SELECT ...) TO 'out.csv' (HEADER, DELIMITER ',')` with `ASOF LEFT JOIN`,
window functions, `arg_min`/`arg_max`, and an explicit `ORDER BY`. Polars uses a lazy
`scan_parquet`/`scan_csv` with `join_asof`, `group_by_dynamic`, `rolling_*`, `group_by` and
`sink_csv`. Both run as `python` child processes, so their times include interpreter start-up and
`import`: a median of 0.13 s (DuckDB) and 0.16 s (Polars), which matters only at 1M rows. Before
any timing, **every cell's output was checked against bts's output**: same header, exact row count,
exact timestamps, integers and strings, and floats within rtol = atol = 1e-7. All 100 cells passed.
Floats were bit-identical except for the rolling sums/means (largest relative difference 1.5e-15)
and some group sums/means (5e-14). The queries are in `bench/run_bench.py`.

### File to answer: median seconds (× = engine time / bts time; above 1 means bts is faster)

| 1M rows, Parquet | bts 1T | DuckDB 1T | DuckDB 8T | Polars 1T | Polars 8T |
|---|---|---|---|---|---|
| asof | **0.291** | 0.751 (2.58×) | 0.406 (1.39×) | 0.402 (1.38×) | 0.247 (0.85×) |
| asof_by | **0.364** | 1.249 (3.43×) | 0.506 (1.39×) | 0.541 (1.49×) | 0.300 (0.82×) |
| bars | **0.094** | 0.230 (2.44×) | 0.252 (2.68×) | 0.488 (5.19×) | 0.309 (3.29×) |
| rolling | **0.412** | 1.525 (3.70×) | 0.547 (1.33×) | 0.504 (1.22×) | 0.284 (0.69×) |
| groupby | **0.052** | 0.165 (3.20×) | 0.177 (3.43×) | 0.192 (3.71×) | 0.193 (3.74×) |

| 1M rows, CSV | bts 1T | DuckDB 1T | DuckDB 8T | Polars 1T | Polars 8T |
|---|---|---|---|---|---|
| asof | **0.644** | 1.287 (2.00×) | 0.571 (0.89×) | 2.066 (3.21×) | 0.571 (0.89×) |
| asof_by | **0.760** | 1.827 (2.40×) | 0.637 (0.84×) | 2.252 (2.96×) | 0.615 (0.81×) |
| bars | **0.315** | 0.512 (1.63×) | 0.330 (1.05×) | 1.350 (4.29×) | 0.579 (1.84×) |
| rolling | **0.588** | 1.802 (3.07×) | 0.635 (1.08×) | 1.336 (2.27×) | 0.548 (0.93×) |
| groupby | **0.205** | 0.365 (1.78×) | 0.271 (1.32×) | 0.277 (1.35×) | 0.233 (1.13×) |

| 20M rows, Parquet | bts 1T | DuckDB 1T | DuckDB 8T | Polars 1T | Polars 8T |
|---|---|---|---|---|---|
| asof | 5.18 | 12.20 (2.35×) | 2.53 (0.49×) | 4.80 (0.93×) | 1.36 (0.26×) |
| asof_by | 7.18 | 22.05 (3.07×) | 4.36 (0.61×) | 9.26 (1.29×) | 2.01 (0.28×) |
| bars | 1.83 | 1.80 (0.99×) | 0.51 (0.28×) | 17.29 (9.45×) | 3.46 (1.89×) |
| rolling | 8.03 | 27.71 (3.45×) | 5.33 (0.66×) | 11.26 (1.40×) | 6.56 (0.82×) |
| groupby | 0.955 | 0.416 (0.44×) | 0.232 (0.24×) | 0.547 (0.57×) | 0.260 (0.27×) |

| 20M rows, CSV | bts 1T | DuckDB 1T | DuckDB 8T | Polars 1T | Polars 8T |
|---|---|---|---|---|---|
| asof | 11.86 | 21.26 (1.79×) | 3.67 (0.31×) | 38.04 (3.21×) | 5.70 (0.48×) |
| asof_by | 14.76 | 31.99 (2.17×) | 5.15 (0.35×) | 41.61 (2.82×) | 6.84 (0.46×) |
| bars | 5.87 | 6.80 (1.16×) | 1.21 (0.21×) | 34.41 (5.86×) | 6.50 (1.11×) |
| rolling | 15.15 | 32.36 (2.14×) | 5.01 (0.33×) | 24.22 (1.60×) | 8.59 (0.57×) |
| groupby | 3.66 | 3.69 (1.01×) | 0.75 (0.20×) | 2.01 (0.55×) | 0.56 (0.15×) |

Peak RSS in MB (max over timed runs; Parquet / CSV input):

| op, 20M rows | bts 1T | DuckDB 1T | DuckDB 8T | Polars 1T | Polars 8T |
|---|---|---|---|---|---|
| asof | 1267 / 1646 | 3170 / 3767 | 3363 / 4313 | 287 / 498 | 745 / 1645 |
| asof_by | 1689 / 2180 | 4218 / 4945 | 4628 / 5368 | 2861 / 2819 | 3305 / 3352 |
| bars | 1140 / 1696 | 270 / 974 | 374 / 983 | 2715 / 2589 | 3060 / 3048 |
| rolling | 2429 / 2426 | 2140 / 2798 | 3121 / 3566 | 281 / 460 | 937 / 1015 |
| groupby | 656 / 1391 | 154 / 820 | 167 / 986 | 129 / 288 | 320 / 908 |

At 1M rows bts peaks at 35–166 MB, the lowest of all engines in 9 of 10 cells (Polars 1T is lower on Parquet rolling, 138 vs 166 MB; see `summary.md`).

What the tables show, wins and losses:

- **Single-threaded, bts wins 34 of 40 cells, ties 2 (within 1%), and loses 4.** It is fastest on every op at
  1M rows (Parquet and CSV), by 1.2–5.2×. At 20M rows it beats DuckDB 1T on asof, asof_by and
  rolling (1.8–3.5×), ties it on Parquet bars (0.99×) and CSV groupby (1.01×), and beats Polars 1T
  on everything except Parquet asof (Polars 1T is 7% faster) and groupby (both formats).
- **groupby at 20M rows is bts's clear weak spot.** It takes 0.96 s from Parquet versus 0.42 s for
  DuckDB 1T and 0.55 s for Polars 1T, and loses to Polars 1T from CSV too (3.66 s vs 2.01 s). bts
  decodes the whole `sym` string column into memory (656 MB peak versus 130–170 MB) and interns
  20M strings. The other engines aggregate as they stream, and from Parquet they can work
  directly on the dictionary encoding.
- **Against 8 threads, bts mostly loses at 20M rows.** DuckDB 8T is 1.5–5× faster than bts on every
  20M cell, and Polars 8T is faster on every 20M cell except bars (1.9× slower from Parquet, 1.1×
  from CSV). At 1M rows bts still beats both 8-thread engines on bars and groupby, and beats
  DuckDB 8T on Parquet. Polars 8T beats bts on Parquet asof, asof_by and rolling (by 15–31%). From
  CSV, both 8-thread engines win the as-of joins, and Polars 8T also wins rolling.
- **CSV input costs bts the most.** CSV takes bts 2–4× as long as Parquet. Its reader infers types over
  the whole file and then parses: two passes on one thread. Multi-threaded CSV readers pull ahead
  here.
- **Memory:** bts holds whole columns in memory. That is less than DuckDB on joins (about 2.5×
  less), but Polars' streaming engine uses 3–9× less than bts on 20M-row asof and rolling. Writing
  20M-row CSV results is a large part of every engine's time for asof/asof_by/rolling.

### In-memory kernels: bts (Blood) vs C++

`bench/inmem/blood` calls bts's real library functions through the workspace dependency:
`asof_indices`, `KeyIndex.build`/`probe` + `asof_indices_by`, `bars`, `rolling_segments`
(`.Sum`, `.Min`), and `group_by`. `bench/inmem/cpp_inmem.cpp` implements the same algorithms in
C++ (`clang++ -O3 -march=native`): the same hash, probing and growth of the key table, two-pointer
as-of merges, the same one-pass bar state and (bucket, key) output order, the same
block-decomposition rolling sum, van Herk–Gil–Werman rolling min with W = 100, and sum/count/mean/
min/max with 500 `i64` keys. The inputs are the raw arrays from `gen_sample.py --bin`. Both
programs print an FNV-1a hash of every bit of the result, and **all 12 pairs matched exactly**
before timing. Both run single-threaded on CPU 16: 1 warmup + 5 runs (1M) / 3 runs (20M).
The C++ side keeps freed memory in its heap (`mallopt`), so neither side pays fresh page faults on
every run.

| kernel | 1M bts ms | 1M C++ ms | C++/bts | 20M bts ms | 20M C++ ms | C++/bts |
|---|---|---|---|---|---|---|
| asof | 5.96 | 6.52 | 1.09 | 182.5 | 150.6 | 0.83 |
| asof_by | 17.80 | 14.62 | 0.82 | 495.3 | 314.3 | 0.63 |
| bars | 25.45 | 9.50 | 0.37 | 708.1 | 198.2 | 0.28 |
| rolling_sum | 3.71 | 2.69 | 0.72 | 190.2 | 83.2 | 0.44 |
| rolling_min | 3.72 | 2.65 | 0.71 | 190.9 | 83.9 | 0.44 |
| groupby | 7.24 | 5.34 | 0.74 | 173.6 | 107.8 | 0.62 |

C++ is faster on 11 of 12 kernels. bts wins only the 1M two-pointer as-of (by 9%).
The gap is 1.2–1.6× on the hash-based kernels and 1.4× (1M) to 2.3× (20M) on the rolling
kernels. The biggest gap, 2.7–3.6×, is in `bars`, because bts's `bars` is the table-level library
function: it also copies the price and volume columns, re-reads the time column for the sort check,
and builds the result as a sorted `Table`. The C++ version runs the bare loop. Blood release
builds also keep overflow and bounds checks, and the C++ has neither. The rolling gap grows with
size (20M rows need 320 MB of output and scratch per call), which points at allocation and
memory traffic rather than the loop itself. That has not been profiled further.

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
workspace.blood        workspace: the root package `bts` + bench/inmem/blood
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
scripts/gen_sample.py  labelled synthetic trades/quotes generator (Parquet, CSV, raw arrays)
bench/run_bench.py     benchmark suite (file to answer vs DuckDB/Polars, in-memory vs C++)
bench/inmem/blood/     package `bts_inmem`: in-memory benchmark calling bts's library functions
bench/inmem/cpp_inmem.cpp  C++ reference implementations of the same kernels
bench/results/         committed results of the last run (raw CSVs, summary.csv/.md, environment)
bench/data/, bench/bin/, bench/tmp/, data/   generated data, binaries, scratch (gitignored)
```

## Third-party code

`src/pq/` adapts code from Blood's `pkg/parquet` (Copyright (c) 2026 Anomaly, MIT License). See
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) for the file-by-file list, changes, and the full
license text.
