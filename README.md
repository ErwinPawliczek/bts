# bts — Blood Time-Series analytics

`bts` is a columnar time-series analytics library and CLI written in
[Blood](https://github.com/anomalyco/blood) 0.0.19. Stage 1 provides the data model, a pure-Blood
Parquet column loader, a fast CSV reader/writer, and an aligned terminal table printer. Stage 2 adds
the time-series operations: backward as-of join, OHLCV time bars, rolling windows, and hash group-by.
Stage 3 adds a labelled synthetic data generator and a reproducible benchmark suite against DuckDB,
Polars, and a C++ reference (see [Benchmarks](#benchmarks)). Phase 1A (0.3.0) adds `bool` columns,
checked Parquet `UINT64`, as-of joins across mixed timestamp units, CSV from stdin (`-`) with
`--delimiter`, `-o` to devices/FIFOs/stdout, and a pure-Blood Parquet writer.

## Build

Requirements: Blood 0.0.19 and Clang 16+ (Blood links native binaries with Clang). The tests and
benchmarks also need Python 3 with `duckdb`, `polars`, `pyarrow`, and `numpy`.

```sh
blood check                                  # type/ownership check (workspace: bts + bench/inmem/blood)
blood lint                                   # 0 findings (also clean under `blood lint --dead`)
blood test                                   # native unit tests (103)
blood build bts.main --release -o bts        # the CLI binary ./bts
python tests/test_io.py                      # I/O differential tests (23; builds bts if stale)
python tests/test_ops_diff.py                # randomized op differential tests vs DuckDB/Polars
                                             #   (10 groups, 352 cases; --seeds N for more)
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

$ bts bucket data/sample/trades.parquet --ts ts --every 250ms --agg first:px,last:px,max:px,sum:qty,count:qty,last:sym
bucket                      px_first  px_last  px_max  qty_sum  qty_count  sym_last
timestamp[us]               f64       f64      f64     i64      i64        str
--------------------------  --------  -------  ------  -------  ---------  --------
2024-01-02T09:30:00.000000    337.87   401.54  489.78   125185        251  SYM425
2024-01-02T09:30:00.250000    323.54   379.82  498.54   101718        258  SYM020
2024-01-02T09:30:00.500000    388.05   180.45  499.23    58481        246  SYM021
2024-01-02T09:30:00.750000     286.4   190.13  487.74    89038        245  SYM248
[4 rows x 7 columns]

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
bts head FILE [-n N] [--cols c1,c2] [--format table|csv|parquet] [-o OUT] [--ts c1,c2] [CSV options]
bts asof LEFT RIGHT --on TS [--right-on TS] [--by KEYS] [--left-cols ...] [--right-cols ...] [--sort]
             [--direction backward|forward|nearest] [--tolerance DUR|TICKS]
bts bars FILE --ts TS --every DUR --price PX [--volume VOL] [--by KEYS] [--sort]
bts bucket FILE --ts TS --every DUR --agg OP:COL[,OP:COL...] [--agg ...] [--by KEYS] [--sort]
bts rolling FILE --col X --window W|DUR --ops sum,mean,min,max,count [--by KEYS] [--ts TS] [--sort]
             [--min-periods M] [--keep c1,c2]
bts groupby FILE --by KEYS (--col X --ops sum,count,mean,min,max,first,last | --agg OP:COL,...)

every command:  --format table|csv|parquet   -o OUT   --compression snappy|none
                (CSV options) --delimiter C|tab (alias --delim)   --no-header
time commands:  --ts-unit ns|us|ms|s (unit of CSV time columns)
FILE = -        read CSV from stdin (asof: at most one side)
KEYS           one key column (--by sym) or a comma-separated composite key (--by sym,venue)
```

`bts --help` and `bts COMMAND --help` (or `bts help COMMAND`) document every option.
`FILE` is Parquet when it starts with the `PAR1` magic, otherwise CSV (`.tsv` defaults to tabs).
Query commands load **only** the columns the query names: Parquet column chunks of other columns
are never decoded, and CSV records are tokenized but only the named columns are type-inferred and
parsed. CSV time columns named by
`--on`/`--right-on`/`--ts` are parsed as timestamps automatically (ISO-8601 text, or integer ticks
of `--ts-unit`). Table output prints every row; use `--format csv` or `-o` for large results.

Input and output:

- `FILE` may be `-` to read CSV from stdin (Parquet needs a seekable footer, so stdin is CSV
  only). `asof` accepts `-` for one side; both sides `-` is a usage error.
- `--delimiter C` (alias `--delim`; giving both is an error) takes one ASCII character such as `,`
  `|` `;`, or `tab` / `\t`. Without it, `.tsv` inputs use tabs and everything else commas.
- `-o OUT` writes Parquet when `OUT` ends in `.parquet`/`.pq` (or with `--format parquet`), else
  CSV (tab-separated for `.tsv`). An explicit `--format` wins over the extension; `-o` with
  `--format table` is an error. Regular files are replaced atomically; `/dev/null`, `/dev/stdout`,
  FIFOs and other non-regular targets are opened and written in place; `-o -` writes to stdout.
- `--compression snappy|none` (default `snappy`) applies to Parquet output only.
Exit status is 0 on success, 1 on errors (bad files, unsupported features, unsorted input), 2 on
usage errors.

```text
$ bts asof trades.parquet quotes.parquet --on ts --by sym --right-cols bid,ask
$ bts asof trades.parquet quotes.parquet --on ts --by sym,venue --direction nearest --tolerance 2ms
$ bts bars trades.parquet --ts ts --every 5m --price px --volume qty --by sym -o bars.csv
$ bts rolling trades.parquet --col px --window 100 --ops mean,min,max --by sym --ts ts
$ bts rolling trades.parquet --col px --window 5m --ops mean,max,count --by sym --ts ts
$ bts groupby trades.parquet --by sym --col qty --ops sum,count,mean
$ bts bars trades.parquet --ts ts --every 1m --price px --by sym,venue
$ bts bucket trades.parquet --ts ts --every 5m --by sym --agg first:px,last:px,sum:qty --agg count:qty
$ bts groupby trades.parquet --by sym,venue --agg sum:qty,mean:px,last:ts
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
| `ColType` | `Int64`, `Float64`, `Timestamp { unit: TimeUnit }` (`Ns`/`Us`/`Ms`/`S`), `Utf8`, `Bool` |
| `NullBitmap` | Arrow-layout validity bits; a column's `validity` is `.None` when it has no nulls |
| `ValidityBuilder` | allocation-free until the first null |
| `StringCol` | flat `bytes: Vec<u8>` + `offsets: Vec<u64>` (n + 1) — no per-row allocation |
| `ColumnData` / `Column` | typed vectors (`Vec<i64>`, `Vec<f64>`, `StringCol`, `Vec<bool>`); null slots hold 0 / 0.0 / "" / false |
| `Table` | `num_rows`, `num_cols`, `names`, `col(name)`, `col_index`, `push_column`, `slice`, `head`, `select` |
| `BtsError` | every failure, with `message()` (`Unsorted` for out-of-order times) |
| `decode_parquet(bytes, label, ParquetOptions)` | column-pruned Parquet load (`columns`, `max_rows`) |
| `parquet_info(bytes, label)` | footer-only metadata summary |
| `parse_csv(bytes, CsvOptions)` | typed CSV load (`delimiter`, `has_header`, `columns`, `timestamp_cols`, `ts_unit`, `max_rows`) |
| `write_csv`, `write_csv_rows` | CSV output |
| `write_parquet(t, ParquetWriteOptions)` | Parquet output (`compression`, `row_group_rows`, `created_by`); `parse_parquet_compression` |
| `Column.to_time_unit`, `unify_time_units`, `finer_unit` | checked timestamp unit conversion |
| `asof_join(left, right, AsofOptions)` | as-of join (`direction: AsofDirection` `.Backward`/`.Forward`/`.Nearest`, `tolerance`); kernels `asof_indices`, `asof_indices_by`, `asof_indices_grouped`, `asof_indices_directed`, `apply_tolerance`; `parse_asof_direction` |
| `bars(t, BarsOptions)` | OHLCV bars; `parse_every`, `bucket_start` |
| `rolling(t, RollingOptions)` | rolling windows by rows (`window`) or time (`period`); kernels `rolling_segments(values, segments, w, min_periods, op)` and `rolling_time_segments(times, values, segments, w, min_periods, op)` |
| `group_by(t, GroupByOptions)` | hash group-by: `ops` of `col` and/or `aggs: Vec<AggSpec>` (`AggOp`, `parse_agg_ops`, `parse_agg_specs`) |
| `bucket(t, BucketOptions)` | time buckets with any aggregates (`ts`, `every`, `aggs`, `by`, `sort`) |
| `aggregate(t, specs, gids, groups, order)` | the shared per-group aggregation engine (`sum`/`count`/`mean`/`min`/`max`/`first`/`last`) |
| `KeyIndex.build` / `probe` / `sorted_groups` / `key_column` | one key column interned into dense group ids |
| `MultiKeyIndex.build` / `probe` / `sorted_groups` / `key_columns` / `describe`, `key_names` | composite (multi-column) keys; every `by` option takes `"sym,venue"` |
| `first_unsorted`, `first_unsorted_in_groups`, `sort_permutation`, `Column.take`, `Column.take_or_null`, `Table.take`, `Table.sorted_by_time` | order checks, stable radix argsort, gathers |
| `render_table` | aligned terminal table |
| `parse_iso_timestamp`, `push_timestamp`, `push_f64` | value parsing/formatting |

## Types, limits, and tie-breaking

| `bts` type | From Parquet | From CSV | Used as |
|---|---|---|---|
| `i64` | INT32/INT64 (UINT8/16/32; UINT64 when every value ≤ i64::MAX) | all-integer columns | times (raw ticks), keys, values |
| `f64` | FLOAT/DOUBLE | numeric columns with any float, `NaN`, `inf` | values (not keys) |
| `timestamp[ns/us/ms/s]` | TIMESTAMP, DATE (as `s`) | columns named by `--ts`/`--on`/`--right-on` (ISO-8601 or integer ticks of `--ts-unit`) | times, keys |
| `str` (UTF-8) | BYTE_ARRAY / STRING / ENUM / JSON | everything else | keys |
| `bool` | BOOLEAN (PLAIN, RLE, dictionary) | columns whose every non-null cell is `true`/`false` (any case) | keys (ordered false < true) |

Limits:

- Single-threaded, and the needed columns of each input are loaded fully into memory (peak RSS is
  roughly the decoded columns plus the result; see the benchmark tables).
- Results are written as a terminal table, CSV, or Parquet (see [Parquet writing](#parquet-writing)).
- At most 2^32 - 1 distinct keys (group ids are `u32`). Keys must be `i64`, timestamp, `str`, or
  `bool`; a composite key (`--by a,b,c`) may mix them. Key column names cannot contain a comma.
- `asof` times (and timestamp `--by` keys) of different units are upcast to the finer unit with
  checked multiplication; a value that overflows `i64` fails with the side, column, row and value.
  Timestamps never mix with plain `i64` times.
- `i64` sums (`bars --volume`, `groupby`/`bucket` `sum`) fail on overflow instead of wrapping.
- CSV type inference reads the whole file once before parsing (no sampling), so a single odd cell
  anywhere decides a column's type.

Ordering and ties (all deterministic):

- Time order is required (globally, or within each key with `--by`) and always checked in O(N).
  Unsorted input fails with exit 1 naming the rows, unless `--sort` is given, which applies a
  stable sort by time (equal times keep input order, null times last).
- `asof`: a right row with the same time as the left row always matches. Among equal right times,
  `backward` and `nearest` take the **last** right row (in input order), `forward` the **first**.
  `nearest` breaks an equal distance toward the **later** (forward) time. `--tolerance` is
  inclusive. Output keeps left input order.
- `bars`, `bucket`: `open`/`close` and `first`/`last` are the first/last valid values in input
  order within the bucket (so among equal times, input order decides). Output is ordered by
  bucket, then key.
- `rolling`: row windows (`--window 100`) are by row position in input order (within the key);
  ties in time do not matter. Time windows (`--window 5m`) are `[t - W, t]` with **both ends
  inclusive**, and rows with equal times share one window (it includes tied rows after the current
  one).
- `groupby`, `bars --by`, `bucket --by`: keys are ordered as integers ascending, `false < true`, or strings
  bytewise, the null key last. Composite keys are ordered lexicographically, column by column, a
  null value last within its column.

## Time-series operations

All of them take `Int64`/`Timestamp` times, `Int64`, `Timestamp`, `Utf8` or `Bool` keys, and
`Float64` or `Int64` values (`bucket` and `groupby --agg` also aggregate timestamp, `bool` and `str`
columns). Keys are interned by one open-addressing hash table
(`src/keys.blood`) that hashes and compares string keys as slices of `StringCol.bytes`, with no
per-row allocation. Ordered outputs sort keys as integers ascending, `false < true`, or strings
bytewise, with the null key last.

### Composite keys: `--by a,b,c`

Every `--by` (and the `by` field of each options struct) takes one key column or a
comma-separated list; the columns may mix `i64`, timestamp, `str` and `bool`. Output keeps one
column per key column, with its name and type. `MultiKeyIndex` interns each key column on its own
(the single-key path above), then folds the per-column group ids left to right: the id pair
`(a, b)` maps to a new dense id through a flat `groups(a) × groups(b)` table when that is at most
about one slot per row (only distinct pairs are hashed), otherwise through the integer hash path on
the packed `a << 32 | b`. Nothing is allocated per row; a single key column skips the fold, so
`--by sym` runs exactly as before. Null semantics per column: with grouping (`groupby`, `bars`,
`rolling`) a null is one more value of its column, so `(null, X)` and `(null, Y)` are different
keys; in `asof` a row with a null in any key column never matches. Composite groups are ordered
lexicographically (stable radix sorts of each column's key rank, last column first), and
unsorted-input errors name the key as `(AAPL, XNAS)`.

### Sorted input: detect, reject, or `--sort`

`asof`, `bars`, `bucket`, and `rolling --ts` need non-null times to be non-decreasing: globally, or within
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

### `asof`: as-of join (backward, forward, nearest)

For each left row, one right row with the same key, chosen by `--direction`:

| `--direction` | match | duplicate right times |
|---|---|---|
| `backward` (default) | the latest `right.ts <= left.ts` | **last** row (`searchsorted(side='right') - 1`) |
| `forward` | the earliest `right.ts >= left.ts` | **first** row (`searchsorted(side='left')`) |
| `nearest` | the smallest `abs(right.ts - left.ts)`; an equal distance picks the later time | **last** row |

These are the Polars `join_asof(strategy=...)` rules. DuckDB `ASOF JOIN` (`>=` / `<=`) finds the same
matched time, but its choice among duplicate right rows is not stable. `--tolerance` takes a duration (`500us`,
`2ms`, `1s`, `5m`; units `ns us ms s m h d`) or a bare integer of ticks (the only form for `i64`
times), must be ≥ 0 and a whole number of ticks of the compared unit, and turns a match with
`abs(right.ts - left.ts) > tolerance` into nulls (inclusive: a distance equal to the tolerance
matches; `0` keeps only exact matches). With mixed timestamp units the distance and tolerance are
in the finer unit. Without `--direction`/`--tolerance` the join is exactly the previous backward
join. Null times, null keys, and keys absent on the right yield null right columns. Output: the left columns (`--left-cols`, default all) in left
order, then the right columns (`--right-cols`, default all except the key); a clashing name gets
`_right` appended. Kernels, all O(N + M):

- no key: two-pointer merge (right null times compacted out first);
- `--by`, both sides globally time-sorted: one merge in time order, keeping the last right row per
  key in a dense array indexed by group id;
- `--by`, sorted only within each key: right rows bucketed per key (stable counting sort) and one
  cursor per key.
- `forward`/`nearest`: right rows bucketed per key (the same counting sort; a single bucket without
  `--by`) and per-key cursors for the first `>=` and first `>` row, so each left row sees its
  backward, forward and last-tied candidates in O(1); tolerance is a final O(N) filter.

### `bars`: time buckets and OHLCV

`--every` takes `100ms`, `1s`, `1m`, `5m`, `1h`, `1d` (units `ns us ms s m h d`) or a bare integer
in the column's own ticks (the only form for plain `i64` times). The width must be a whole number
of the column's ticks. A time `t` lands in bucket `t - mod(t, w)` (floor, correct before 1970).
Per bucket (and key): `open`/`close` = first/last non-null, non-NaN price in time order,
`high`/`low` = their max/min, `volume` = sum of non-null, non-NaN volumes (null when there are
none; an `i64` volume stays `i64`, with overflow detection), `count` = all rows in the bucket. Rows
with a null time are dropped. Output is ordered by bucket, then key. Single pass with per-key
running state.

### `bucket`: time buckets with any aggregates

`bts bucket FILE --ts TS --every DUR --agg OP:COL,... [--agg ...] [--by KEYS] [--sort]` is the
general form of `bars`: buckets are the same (`--every` as for `bars`, floor of the time, rows
with a null time dropped, input sorted by time within each key or `--sort`), and every `--agg`
`op:column` is computed per bucket (and key). `--agg` takes a comma-separated list and may be
repeated; output columns are `bucket` (typed like the time column), the key columns, then
`<col>_<op>` in `--agg` order. **Rows are ordered by bucket, then key** (column by column, null
last) — the same order as `bars` — and buckets without rows are not emitted.

| op | column types | result |
|---|---|---|
| `sum` | `i64`, `f64` | same type; an `i64` overflow is an error |
| `mean` | `i64`, `f64` | `f64` |
| `min`, `max` | `i64`, `f64`, timestamp, `bool` (`false < true`), `str` (bytewise) | same type |
| `first`, `last` | every type | same type: the first/last valid value in time order |
| `count` | every type | `i64`: the number of valid values |

Null values (and NaN in `f64` columns) are skipped by every op; a bucket without a valid value
gets null (`count` 0). Any other combination (`sum` of a `str` column, `mean` of a timestamp)
fails with exit 1. One streaming pass assigns each row to its key's open bucket (a new group
whenever the key's bucket changes), then the shared engine `aggregate` makes at most two passes
per value column: a numeric pass accumulating count/sum/min/max together (`i64` sums exact, with
overflow detection), and a row-pick pass remembering each group's first/last/min/max row for
`first`/`last` and non-numeric `min`/`max` (gathered once at the end). `bars` keeps its own
OHLCV kernel.

### `rolling`: rolling windows

`--window` takes a **row count** (`--window 100`: the current row and the 99 rows before it) or a
**time window** (`--window 100ms`, `5m`, `1h`, ...; units `ns us ms s m h d`; needs `--ts` naming a
timestamp column). Windows never cross keys (`--by`, single or composite), and rows keep input
order. Ops: `sum`, `mean`, `min`, `max`, `count` (valid values). Nulls and NaNs are ignored; a
window with fewer than `--min-periods` (default 1) valid values gives null — for `count` too, so a
window with no valid values is null rather than 0. Outputs are `<col>_rolling_<op>` (`f64`;
`count` is `i64`).

**Time-window boundary rule: `[t - W, t]`, inclusive at both ends.** Row `i` with time `t`
aggregates every row of its key whose time `t'` satisfies `t - W <= t' <= t`. This is exactly
DuckDB's SQL-standard `RANGE BETWEEN INTERVAL W PRECEDING AND CURRENT ROW` and Polars'
`rolling(index_column=..., period=W, closed="both")` (not Polars' default `closed="right"`, which
is `(t - W, t]`). As in SQL `RANGE` frames, rows with equal times are peers: they share one
window, which includes tied rows that come after the current row. Rows with a null time get null
results and belong to no window. Input must be sorted by time within each key (checked; `--sort`
sorts it). Both rules are verified cell by cell against DuckDB and Polars (`test_rolling_time`).

Row windows:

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

Time windows (`rolling_time_segments`): a two-stack sliding window, amortized O(1) per row for any
`W`. The window `[lo, hi)` is split at `mid`: `suffix[k]` holds the aggregate of rows `k..mid`
(front stack) and one running value the aggregate of `mid..hi` (back). A run of peers enters at
`hi`; rows older than `t - W` leave at `lo`; when the front empties it is rebuilt from `[lo, hi)`
right to left, so each row is rebuilt at most once. Every result is `suffix[lo] (op) back`: sums
never subtract (no drift; an `inf` leaving the window leaves no `NaN` behind) and `min`/`max` need
no deque. Counts are exact integers. The same per-key gather/scatter as row windows applies (rows
with a null time are left out of every segment).

### `groupby`: hash group-by

`sum`, `count` (non-null, non-NaN values: SQL `COUNT(col)`), `mean`, `min`, `max`, `first`, `last`
of `--col` via `--ops`, and/or any columns via `--agg op:col,...` (repeatable, same ops and type
rules as `bucket`; `first`/`last` follow input row order). Null keys form their own group (listed
last). A group without valid values has null `sum`/`mean`/`min`/`max` and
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
| Types | BOOLEAN → Bool, INT32 → Int64 (UINT8/16/32 via u32), INT64 → Int64, UINT64 → Int64 (checked), FLOAT/DOUBLE → Float64, BYTE_ARRAY (plain/STRING/ENUM/JSON) → Utf8, TIMESTAMP(ms/us/ns) and TIMESTAMP_MILLIS/MICROS → Timestamp, DATE → Timestamp[s] |

`UINT64` columns load when every loaded value is ≤ i64::MAX; otherwise the load fails naming the
column, row and value (`u64 > i64::MAX`) instead of wrapping.

Rejected with a descriptive error (never decoded wrongly): INT96, FIXED_LEN_BYTE_ARRAY, DECIMAL,
TIME, INTERVAL, BSON, nested/REPEATED schemas, LZ4/BROTLI/LZO, encrypted files.
Use `--cols` to load the supported columns of a file that also holds unsupported ones (nested
schemas are rejected for the whole file). Malformed files fail cleanly; the unit tests sweep
truncations and byte flips to check that nothing traps.

### Parquet writing

`-o out.parquet` (or `--format parquet`) and `write_parquet` produce a Parquet file in pure Blood
(original code in `src/pq/writer.blood`, `thrift_write.blood`, `snappy_compress.blood`):

- one flat schema of OPTIONAL columns; DataPage V1 pages with RLE/bit-packed definition levels and
  PLAIN values; Thrift Compact Protocol page headers and footer; `PAR1` header and trailer;
- codec SNAPPY (default) or UNCOMPRESSED (`--compression none`); row groups of up to 1,048,576 rows
  (`row_group_rows`); column-chunk statistics carry `null_count`;
- types: `i64` → INT64, `f64` → DOUBLE, `str` → BYTE_ARRAY/STRING, `bool` → BOOLEAN,
  `timestamp[ms/us/ns]` → TIMESTAMP(unit, isAdjustedToUTC=false); `timestamp[s]` has no Parquet
  unit and is written as milliseconds (checked; overflow is an error);
- 0-row, 0-column, 1-row and multi-row-group tables are supported. `tests/test_io.py` checks that
  pyarrow, Polars and DuckDB read every type back exactly (DuckDB widens ms timestamps to µs).

## CSV rules

- Types are inferred from **every** row (first pass), then cells are parsed straight into typed,
  pre-sized columns (second pass) with no per-cell allocation for numbers: all-integer columns are
  `Int64`, numeric columns with any float are `Float64`, columns of only `true`/`false` (ASCII
  case-insensitive, plus nulls) are `Bool`, anything else is `Utf8` (keeping the original text).
  All-null and header-only columns are `Utf8`. `--ts` columns are timestamps:
  integer cells count `--ts-unit` ticks; text cells are ISO-8601 (`YYYY-MM-DD[(T| )HH:MM[:SS[.f]]][Z|±HH[:MM]]`,
  offsets converted to UTC; fractions finer than the unit are an error, never truncated).
- Null: an unquoted empty cell or unquoted `null`, `NULL`, `NA`, `N/A`. A quoted cell is literal
  text in string columns (`""` is the empty string, `"NA"` is two letters); in numeric columns
  quoted numbers are numbers. `NaN`, `inf`, `-inf` are float values, not nulls.
- Accepts LF and CRLF, quoted fields with embedded delimiters/quotes/newlines, a UTF-8 BOM, and a
  missing final newline. Blank lines are skipped in multi-column files. Ragged rows, unterminated
  quotes, and text after a closing quote are errors with a line number.
- The writer prints nulls as empty cells, booleans as `true`/`false`, floats in shortest round-trip form, timestamps as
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
`summary.md` (full tables with min–max, peak RSS, and startup-adjusted 1M times), `environment.json`
(lscpu, NUMA layout, per-CPU load at start), and `run_log.txt`. The numbers below are from the
committed run.

**Setup.** Intel Xeon Gold 6244 (2 sockets × 8 cores, HT, 2 NUMA nodes), 246 GB RAM, Linux 7.0.
Blood 0.0.19 (#5e13f0cd), bts 0.2.0, DuckDB 2.0.1, Polars 2.2.0, PyArrow 27.0.0, Python 3.12.15,
clang 21.1.8. All runs are pinned with `numactl` to NUMA node 0 with memory bound to that node:
1-thread runs on one quiet physical core (0.0–1.3% busy before the run) and 8-thread runs on all 8
physical cores of node 0 (one hardware thread each; all 8 cores were 0.0–1.7% busy before the
8-thread rerun). Each cell runs one untimed warmup (warm OS page cache), then 5 timed runs at 1M
rows or 3 at 20M. Tables show the median wall time of the whole process.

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
window functions, `time_bucket` + `arg_min`/`arg_max`, and an explicit `ORDER BY`. Polars uses a
lazy `scan_parquet`/`scan_csv` with `join_asof`, `dt.truncate("1m")` + `group_by(["bucket", "sym"])`
(with `px.sort_by("ts").first()/last()` for order-safe OHLCV — over 10× faster than
`group_by_dynamic` at 20M rows), `rolling_*`, `group_by`, and `sink_csv`. Both run as `python` child
processes, so their wall times include interpreter start-up and `import`: a median of **0.129–0.131 s**
(DuckDB) and **0.147–0.153 s** (Polars). That start-up cost is substantial at 1M rows, so the 1M
tables below also show `net` = wall time minus start-up. Before any timing, **every cell's output
was checked against bts's output**: same header, exact row count, exact timestamps, integers and
strings, and floats within rtol = atol = 1e-7. All 100 file-to-answer cells passed.

### File to answer: median seconds (× = engine wall / bts wall; > 1 means bts is faster)

| 1M rows, Parquet | bts 1T | DuckDB 1T (net) | DuckDB 8T (net) | Polars 1T (net) | Polars 8T (net) |
|---|---|---|---|---|---|
| asof | **0.291** | 0.751 (0.622) · 2.58× | 0.352 (0.221) · 1.21× | 0.402 (0.255) · 1.38× | 0.231 (0.077) · 0.79× |
| asof_by | **0.364** | 1.249 (1.120) · 3.43× | 0.446 (0.315) · 1.23× | 0.541 (0.395) · 1.49× | 0.271 (0.118) · 0.75× |
| bars | **0.094** | 0.230 (0.101) · 2.44× | 0.241 (0.110) · 2.56× | 0.240 (0.094) · 2.56× | 0.212 (0.059) · 2.26× |
| rolling | **0.412** | 1.525 (1.395) · 3.70× | 0.441 (0.310) · 1.07× | 0.504 (0.357) · 1.22× | 0.251 (0.098) · 0.61× |
| groupby | **0.052** | 0.165 (0.036) · 3.20× | 0.167 (0.036) · 3.24× | 0.192 (0.045) · 3.71× | 0.190 (0.037) · 3.68× |

| 1M rows, CSV | bts 1T | DuckDB 1T (net) | DuckDB 8T (net) | Polars 1T (net) | Polars 8T (net) |
|---|---|---|---|---|---|
| asof | **0.644** | 1.287 (1.158) · 2.00× | 0.476 (0.345) · 0.74× | 2.066 (1.919) · 3.21× | 0.501 (0.348) · 0.78× |
| asof_by | **0.760** | 1.827 (1.698) · 2.40× | 0.544 (0.413) · 0.72× | 2.252 (2.106) · 2.96× | 0.545 (0.391) · 0.72× |
| bars | **0.315** | 0.512 (0.383) · 1.63× | 0.280 (0.149) · 0.89× | 1.093 (0.946) · 3.47× | 0.387 (0.233) · 1.23× |
| rolling | **0.588** | 1.802 (1.673) · 3.07× | 0.494 (0.363) · 0.84× | 1.336 (1.189) · 2.27× | 0.411 (0.258) · 0.70× |
| groupby | **0.205** | 0.365 (0.236) · 1.78× | 0.247 (0.116) · 1.20× | 0.277 (0.130) · 1.35× | 0.226 (0.073) · 1.10× |

| 20M rows, Parquet | bts 1T | DuckDB 1T | DuckDB 8T | Polars 1T | Polars 8T |
|---|---|---|---|---|---|
| asof | 5.18 | 12.20 (2.35×) | 2.04 (0.39×) | 4.80 (0.93×) | 1.24 (0.24×) |
| asof_by | 7.18 | 22.05 (3.07×) | 4.44 (0.62×) | 9.26 (1.29×) | 2.18 (0.30×) |
| bars | 1.83 | 1.80 (0.99×) | 0.50 (0.27×) | 1.47 (0.81×) | 0.46 (0.25×) |
| rolling | 8.03 | 27.71 (3.45×) | 9.24* (1.15×) | 11.26 (1.40×) | 2.92 (0.36×) |
| groupby | 0.955 | 0.416 (0.44×) | 0.200 (0.21×) | 0.547 (0.57×) | 0.258 (0.27×) |

| 20M rows, CSV | bts 1T | DuckDB 1T | DuckDB 8T | Polars 1T | Polars 8T |
|---|---|---|---|---|---|
| asof | 11.86 | 21.26 (1.79×) | 3.27 (0.28×) | 38.04 (3.21×) | 6.23 (0.53×) |
| asof_by | 14.76 | 31.99 (2.17×) | 5.41 (0.37×) | 41.61 (2.82×) | 7.90 (0.54×) |
| bars | 5.87 | 6.80 (1.16×) | 1.20 (0.20×) | 18.64 (3.18×) | 3.34 (0.57×) |
| rolling | 15.15 | 32.36 (2.14×) | 8.05* (0.53×) | 24.22 (1.60×) | 7.60 (0.50×) |
| groupby | 3.66 | 3.69 (1.01×) | 0.744 (0.20×) | 2.01 (0.55×) | 0.551 (0.15×) |

\* DuckDB 8T 20M `rolling` showed high run-to-run variance on the shared host (Parquet 5.58–10.16 s;
CSV 4.82–17.78 s; an earlier run recorded 5.33 s and 5.01 s). Treat those two cells as provisional.

**Load vs compute vs CSV write (20M Parquet).** Writing 20M-row CSV output dominates `asof`,
`asof_by`, and `rolling` for every engine:
- For `bts`, loading 2 columns from 20M-row `trades.parquet` takes ~0.16 s and the in-memory `asof`
  kernel takes 0.18 s (~0.50 s load + compute total), so **~90% of `asof` (4.68 / 5.18 s) and ~93%
  of `rolling` (7.49 / 8.03 s)** is formatting and writing 20M CSV rows.
- Running a small-output variant (20M Parquet → 1-row `count(*), sum(...)`, no 20M-row CSV write)
  drops DuckDB 1T `asof` from 12.20 s to 3.96 s (8T: 0.79 s) and Polars 1T `asof` from 4.80 s to
  0.79 s (8T: 0.29 s); for `rolling`, DuckDB 1T drops from 27.71 s to 8.41 s (8T: 1.37 s) and
  Polars 1T drops from 11.26 s to 0.82 s (8T: 0.27 s).

What the tables show, wins and losses:

- **Single-threaded, bts wins 33 of 40 whole-process cells, ties 2 (within 1%), and loses 5.**
  At 1M rows, much of the headline lead on `groupby` and Parquet `bars` is Python start-up
  (0.13–0.15 s): subtracting start-up (`net`), DuckDB 1T and Polars 1T beat bts on 1M Parquet
  `groupby` (0.036 s and 0.045 s vs 0.052 s) and tie it on 1M Parquet `bars` (0.094–0.101 s vs
  0.094 s). On `asof`, `asof_by`, and `rolling`, bts stays faster than DuckDB 1T even after
  subtracting start-up, and beats both DuckDB 1T and Polars 1T on every 1M CSV op except `groupby`.
- **At 20M rows (1T):** bts beats DuckDB 1T on `asof`, `asof_by`, and `rolling` (1.8–3.5×), ties it
  on Parquet `bars` (0.99×) and CSV `groupby` (1.01×), and beats Polars 1T on CSV `asof`, `asof_by`,
  `bars`, `rolling` and Parquet `asof_by`/`rolling`. **Losses at 20M 1T:** bts loses to both
  DuckDB 1T and Polars 1T on Parquet `groupby` (0.96 s vs 0.42 s / 0.55 s), loses to Polars 1T on
  Parquet `bars` (1.83 s vs 1.47 s), Parquet `asof` (5.18 s vs 4.80 s), and CSV `groupby`
  (3.66 s vs 2.01 s).
- **Against 8 threads, bts loses almost every 20M cell** (by 1.6–6.6×). That is expected: bts v0.2
  is single-threaded. At 1M rows, bts's zero-startup native binary still wins whole-process wall
  time on `bars` and `groupby` (Parquet) and beats DuckDB 8T on Parquet `asof`/`asof_by`/`rolling`,
  though net of Python start-up 8-thread DuckDB and Polars are faster on most 1M cells.
- **Memory:** bts materializes full columns in memory (656–2429 MB at 20M rows). That is ~2.5× less
  than DuckDB on joins, but Polars' streaming engine uses 3–9× less on 20M `asof`, `rolling`, and
  `groupby`.

### In-memory kernels: bts (Blood) vs C++ (separate from file-to-answer)

`bench/inmem/blood` calls bts's real library functions through the workspace dependency:
`asof_indices`, `KeyIndex.build`/`probe` + `asof_indices_by`, `bars`, `rolling_segments`
(`.Sum`, `.Min`), and `group_by`. `bench/inmem/cpp_inmem.cpp` implements the same algorithms in
C++ (`clang++ -O3 -march=native`). Inputs are raw arrays from `gen_sample.py --bin`. Both print an
FNV-1a hash of every bit of the result, and **all 12 pairs matched exactly** before timing (single
thread on one quiet core, 1 warmup + 5 reps at 1M / 3 reps at 20M).

| kernel | 1M bts ms | 1M C++ ms | C++/bts | 20M bts ms | 20M C++ ms | C++/bts |
|---|---|---|---|---|---|---|
| asof | 5.96 | 6.52 | 1.09 | 182.5 | 150.6 | 0.83 |
| asof_by | 17.80 | 14.62 | 0.82 | 495.3 | 314.3 | 0.63 |
| bars | 25.45 | 9.50 | 0.37 | 708.1 | 198.2 | 0.28 |
| rolling_sum | 3.71 | 2.69 | 0.72 | 190.2 | 83.2 | 0.44 |
| rolling_min | 3.72 | 2.65 | 0.71 | 190.9 | 83.9 | 0.44 |
| groupby | 7.24 | 5.34 | 0.74 | 173.6 | 107.8 | 0.62 |

C++ is faster on 11 of 12 kernels (bts wins only 1M `asof` by 9%). The gap is 1.2–1.6× on the
hash-based kernels, 1.4–2.3× on rolling (growing with working-set size), and 2.7–3.6× on `bars`
(where bts runs the full table-level API including column copies and sort check, while C++ runs the
bare loop). Blood release builds also retain bounds and overflow checks that the C++ reference omits.

## Testing

- `blood test`: 85 native tests. That is the 45 Stage 1 loader tests plus tests of as-of kernels
  (last-duplicate rule, null times on both sides, negative times, global vs grouped by-key
  kernels), joins (string and int keys, unmatched and null keys, empty and one-row sides, mixed
  units), bars (duration units, floor of negative times, NaN/null prices and volumes, null keys,
  empty/one row), rolling (brute-force comparison over many windows with NaNs and `min_periods`,
  infinities, per-key order, window > N, window 0, empty/one row), group-by (null-key group, NaN
  skipping, int overflow, empty), key interning, radix argsort, order checks, and unsorted
  rejection + `--sort` for every time operation. Phase 1A raised this to 103: bool CSV inference
  and Parquet BOOLEAN (PLAIN and RLE), checked UINT64, mixed-unit as-of upcasting and overflow,
  bool keys, `--delimiter` parsing, Snappy compressor and Thrift writer round trips, and
  `write_parquet` → `decode_parquet` round trips for every type, null pattern, codec, empty/one-row
  tables and multiple row groups.
- Phase 1B (`src/multikey_tests.blood`) adds composite-key tests: mixed str/i64/bool/timestamp
  keys with nulls, first-appearance ids, lexicographic order with nulls last, single-key parity
  with `KeyIndex`, probes of absent combinations, the hashed fold against brute force, and
  `groupby`/`bars`/`rolling`/`asof` with two key columns (including per-key order errors naming
  `(A, 1)` and a mixed-unit timestamp key). `src/rolling_time_tests.blood` compares time windows
  with brute force (ties, gaps, NaN, several widths and min periods, three segments), pins the
  DuckDB/Polars example (`[t - W, t]`, peers share a window), composite keys with null times,
  infinities entering and leaving, errors, and rolling `count`. `src/bucket_tests.blood` covers `--agg` parsing, every
  op on every type (null/NaN skipping, unsupported combinations, `i64` overflow), and `bucket`
  with and without (composite) keys, null times, pre-epoch buckets, `--sort`, and empty input.
- `tests/test_io.py` (23 tests) also covers `-o /dev/null`/FIFO/`-`, every Parquet integer/float/
  date/bool type from three writers, UINT64 overflow, stdin input for every command, delimiters and
  `.tsv`, and the Parquet writer read back exactly by pyarrow, Polars and DuckDB (including 0 rows,
  1 row, and 2.5M rows in 3 row groups).
- `tests/test_ops_diff.py`: randomized datasets written as Parquet (random codecs and row-group
  sizes) and CSV (ISO or integer times) go through the CLI, and every cell is compared with DuckDB
  and Polars (which are first cross-checked against each other or a bisect reference): as-of with
  and without keys (interleaved and grouped layouts), bars with and without keys (pre-epoch times,
  int/float prices and volumes), rolling sum/mean/min/max with and without keys (`min_periods`,
  windows up to N + 10), group-by on int and string keys, unsorted rejection and `--sort`, plus
  CLI help/usage/exit-code checks, as-of across all 12 mixed timestamp-unit pairs, and every op's
  Parquet output (`-o x.parquet`) read by Polars and DuckDB. `test_multikey` runs as-of, bars,
  rolling and group-by on 2-3 key columns mixing str/i64/bool (and timestamp in Parquet) with
  nulls, interleaved and grouped layouts, unsorted input with `--sort`, checked against DuckDB
  (`GROUP BY`/`PARTITION BY`/`ASOF JOIN` on every key column) and Polars (`by=[...]`/`.over([...])`).
  `test_rolling_time` runs `--window DUR --ts` (no, one, and composite keys; duplicate and null
  times; gaps from µs to minutes; null and NaN values; `--min-periods`; shuffled input with
  `--sort`) against DuckDB `RANGE BETWEEN INTERVAL ... PRECEDING AND CURRENT ROW` over `TIMESTAMP`,
  cross-checked with Polars `rolling(closed="both", group_by=...)`.
  `test_bucket` and `test_groupby_agg` draw random `--agg` specs over f64/i64/str/bool (and
  timestamp in Parquet) columns with nulls and NaNs, split over repeated `--agg` options, with no,
  one, or composite keys and shuffled input with `--sort`, checked against DuckDB (`FILTER`,
  `arg_min`/`arg_max` by row number for first/last) cross-checked with Polars.
  `test_asof_direction` runs every `--direction` with tolerances `0`, ticks, `2us`, `1ms`, `1s`
  (and none) on no, one, and composite keys, using tiny time steps so exact ties, duplicate right
  times and equal nearest distances are common, plus shuffled input with `--sort` and usage errors
  (negative, malformed, unit-less tolerance on timestamps, sub-tick tolerance, bad direction). The
  bisect reference is checked row for row against Polars `join_asof(strategy, tolerance, by)` (cases
  without null times/keys) and, on the matched right time, against DuckDB (backward and forward
  `ASOF JOIN`s combined in SQL for nearest and tolerance).
  `test_asof_direction_units` repeats this across mixed timestamp units.
- Phase 1B `src/asof_direction_tests.blood` compares the directed kernel (all three
  directions) with brute force on random grouped data with duplicates and nulls, pins the Polars
  docs example, and covers a duration tolerance with composite keys and tolerance errors.

## Layout

```
workspace.blood        workspace: the root package `bts` + bench/inmem/blood
package.blood          package `bts`, entry `bts.main`
src/main.blood         CLI (info, head, asof, bars, bucket, rolling, groupby)
src/keys.blood         KeyIndex / MultiKeyIndex: hash interning of single and composite keys
src/reorder.blood      order checks, stable radix argsort, Column/Table gathers
src/asof.blood         as-of join (backward, forward, nearest; tolerance)
src/bars.blood         time buckets and OHLCV bars
src/bucket.blood       time buckets with any aggregates
src/rolling.blood      rolling windows: rows (van Herk-Gil-Werman) and time (two-stack)
src/groupby.blood      hash group-by and the shared aggregation engine (AggOp, AggSpec, aggregate)
src/error.blood        BtsError
src/column.blood       TimeUnit, ColType, NullBitmap, ValidityBuilder, StringCol, ColumnData, Column
src/table.blood        Table
src/format.blood       civil dates, ISO-8601 timestamps, float formatting
src/csv_io.blood       CSV reader/writer, table printer
src/parquet_io.blood   Parquet type mapping, loader, metadata summary, write_parquet
src/pq/                Parquet internals (namespace bts.pq), adapted from Blood pkg/parquet (MIT)
src/pq/writer.blood, thrift_write.blood, snappy_compress.blood   Parquet writer (original bts code)
src/*_tests.blood      native unit tests
tests/test_io.py       reader/writer/CLI I/O end-to-end differential tests (pyarrow, Polars, DuckDB)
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
license text. The Parquet writer (`src/pq/writer.blood`, `thrift_write.blood`,
`snappy_compress.blood`) is original `bts` code; Blood's `pkg/snappy` is not used.
