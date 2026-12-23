# Third-Party Notices

`bts` incorporates code adapted from the following third-party work.

## Blood `pkg/parquet` — MIT License

The Parquet metadata decoder, Thrift compact-protocol reader, Snappy decompressor, RLE/bit-packed
and `DELTA_BINARY_PACKED` decoders, bitset helpers, and page preparation logic in `src/pq/` are
adapted from Blood's `pkg/parquet` package.

- Source: <https://github.com/anomalyco/blood> (`pkg/parquet/`), commit `b834134` (Blood v0.0.19)
- Copyright (c) 2026 Anomaly
- Licensed under the MIT License (full text below)

| `bts` file | Upstream file(s) | Local changes |
|---|---|---|
| `src/pq/thrift.blood` | `pkg/parquet/thrift.blood` | namespace `bts.pq`; removed the unused `I128` accumulator; added `Error.Unsupported` and `Error.message()` |
| `src/pq/meta.blood` | `pkg/parquet/meta.blood` | namespace; decodes `LogicalType`/`ConvertedType` details (timestamp unit, DATE, DECIMAL, TIME, INTEGER signedness) into `LogicalKind`; column names in schema errors; removed the unused `RepetitionType.label` and `find_column` |
| `src/pq/snappy.blood` | `pkg/parquet/snappy.blood` | namespace only |
| `src/pq/rle.blood` | `pkg/parquet/encoding/rle.blood` | namespace; removed the unused `read_rle_dict_chunk` |
| `src/pq/delta.blood` | `pkg/parquet/encoding/delta.blood` | namespace; appends instead of replacing and returns bytes consumed; accepts 33–64-bit INT32 miniblocks (as written by DuckDB) by decoding modulo 2^32 |
| `src/pq/bitset.blood` | `pkg/parquet/encoding.blood` (bitset helpers) | namespace; only the helpers used for definition levels (`bitset_clear` removed as unused) |
| `src/pq/reader.blood` | `pkg/parquet/reader.blood`, `pkg/parquet/reader/page.blood` | replaced the sum/stats/filter query engine with a column materializer (PLAIN, dictionary, DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY, BYTE_STREAM_SPLIT → typed `bts` vectors + validity bitmap) |

Each adapted file starts with a header naming its upstream file and this license.

The CSV reader/writer (`src/csv_io.blood`) is original code; nothing from Blood's `pkg/csv` was
copied or adapted.

The Parquet *writer* is original `bts` code, written for this project rather than adapted from
upstream (each file says so in its first line): `src/pq/writer.blood` (file/page layout),
`src/pq/thrift_write.blood` (Thrift compact encoder) and `src/pq/snappy_compress.blood` (Snappy
block compressor). It shares only the enums and helper functions of the adapted files above
(e.g. `PhysicalType`, `codec_code`, and the Thrift type tags in `src/pq/thrift.blood`). Blood's
`pkg/snappy` compressor was not used.

### MIT License

```
MIT License

Copyright (c) 2026 Anomaly

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```
