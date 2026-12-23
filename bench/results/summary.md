# bts v0.3.0 — 20M-Row Benchmark Summary

- **Date:** 2026-12-23 10:01:31 CST
- **Commit:** `4ec2af7`
- **Hardware:** Intel(R) Xeon(R) Gold 6244 CPU @ 3.60GHz (NUMA-0: 8 physical cores 0-7)
- **Pinning:** 1T `numactl --membind=0 taskset -c 7`, 8T `numactl --membind=0 taskset -c 0-7`
- **Methodology:** Warm OS page cache, median of 3 timed runs after 1 warmup run; real output files written to `/tmp/bts_bench_v030` (tmpfs, Snappy Parquet for all three engines; RFC-4180 CSV with header); whole-process wall time + `/usr/bin/time -v` peak RSS.
- **Engines:** `bts` (blood 0.0.19 (#5e13f0cd, store vintage #c0ae8ad1)), DuckDB 2.0.1, Polars 2.2.0, `Ubuntu clang version 21.1.8 (6ubuntu1)`.
- **Python startup baseline (included in DuckDB/Polars wall time):** DuckDB `0.128s` (80 MB), Polars `0.147s` (58 MB). `bts` is a standalone native binary (~2 ms startup).
- **Row-count verification:** Exact row-count parity across all three engines on every op. (Note: on 8T `asof`/`asof_by`, DuckDB's parallel as-of join can break exact duplicate-timestamp ties non-deterministically; row counts are identical.)

## 1. Parquet → Parquet (20M rows, Snappy)

### 8 Threads (`taskset -c 0-7`)
| Op | Rows | bts 8T | DuckDB 8T | Polars 8T | DuckDB/bts | Polars/bts | RSS (bts / Duck / Polars) |
|---|---:|---:|---:|---:|---:|---:|---|
| `groupby` | 500 | **0.187s** | 0.194s | 0.252s | 1.03× | 1.34× | 327 / 168 / 314 MB |
| `bars` | 167,000 | **0.301s** | 0.436s | 0.431s | 1.45× | 1.43× | 524 / 366 / 654 MB |
| `asof` | 20,000,000 | **1.545s** | 1.238s | 0.484s | 0.80× | 0.31× | 1300 / 3047 / 727 MB |
| `asof_by` | 20,000,000 | **2.052s** | 2.976s | 1.343s | 1.45× | 0.65× | 2142 / 4584 / 3304 MB |
| `rolling` | 20,000,000 | **1.827s** | 2.450s | 0.594s | 1.34× | 0.33× | 1932 / 2676 / 834 MB |

### 1 Thread (`taskset -c 7`)
| Op | Rows | bts 1T | DuckDB 1T | Polars 1T | DuckDB/bts | Polars/bts | RSS (bts / Duck / Polars) |
|---|---:|---:|---:|---:|---:|---:|---|
| `groupby` | 500 | **0.269s** | 0.412s | 0.539s | 1.53× | 2.01× | 237 / 155 / 129 MB |
| `bars` | 167,000 | **0.619s** | 1.734s | 1.418s | 2.80× | 2.29× | 258 / 281 / 255 MB |
| `asof` | 20,000,000 | **3.129s** | 6.627s | 2.022s | 2.12× | 0.65× | 954 / 3408 / 310 MB |
| `asof_by` | 20,000,000 | **4.499s** | 16.293s | 5.270s | 3.62× | 1.17× | 1799 / 4236 / 2859 MB |
| `rolling` | 20,000,000 | **4.197s** | 15.207s | 2.655s | 3.62× | 0.63× | 1388 / 2165 / 246 MB |

## 2. Parquet → CSV (20M rows)

### 8 Threads (`taskset -c 0-7`)
| Op | Rows | bts 8T | DuckDB 8T | Polars 8T | DuckDB/bts | Polars/bts | RSS (bts / Duck / Polars) |
|---|---:|---:|---:|---:|---:|---:|---|
| `groupby` | 500 | **0.184s** | 0.197s | 0.258s | 1.07× | 1.40× | 328 / 168 / 318 MB |
| `bars` | 167,000 | **0.298s** | 0.504s | 0.451s | 1.69× | 1.51× | 524 / 376 / 652 MB |
| `asof` | 20,000,000 | **1.664s** | 1.837s | 0.862s | 1.10× | 0.52× | 1596 / 3216 / 727 MB |
| `asof_by` | 20,000,000 | **2.177s** | 3.640s | 1.671s | 1.67× | 0.77× | 2150 / 4642 / 3308 MB |
| `rolling` | 20,000,000 | **2.172s** | 3.942s | 1.142s | 1.81× | 0.53× | 2873 / 3000 / 937 MB |

### 1 Thread (`taskset -c 7`)
| Op | Rows | bts 1T | DuckDB 1T | Polars 1T | DuckDB/bts | Polars/bts | RSS (bts / Duck / Polars) |
|---|---:|---:|---:|---:|---:|---:|---|
| `groupby` | 500 | **0.270s** | 0.414s | 0.548s | 1.53× | 2.03× | 237 / 152 / 128 MB |
| `bars` | 167,000 | **0.629s** | 1.823s | 1.450s | 2.90× | 2.31× | 259 / 276 / 253 MB |
| `asof` | 20,000,000 | **3.507s** | 12.131s | 4.590s | 3.46× | 1.31× | 1268 / 3247 / 285 MB |
| `asof_by` | 20,000,000 | **4.732s** | 21.525s | 7.642s | 4.55× | 1.61× | 1799 / 4255 / 2860 MB |
| `rolling` | 20,000,000 | **5.729s** | 27.421s | 6.412s | 4.79× | 1.12× | 2426 / 2139 / 237 MB |

## 3. In-Memory Kernels — Blood vs `clang++ -O3 -march=native` (20M rows, 1T `taskset -c 7`)

| Kernel | Blood (`bts`) | `clang++ -O3 -march=native` | Blood / C++ | Checksum |
|---|---:|---:|---:|---|
| `asof` | 185.19 ms (185.16–185.42) | 150.72 ms (150.71–150.80) | **1.23×** | match |
| `asof_by` | 477.28 ms (476.61–477.61) | 313.94 ms (313.90–313.98) | **1.52×** | match |
| `bars` | 309.96 ms (309.95–310.62) | 200.27 ms (200.14–200.50) | **1.55×** | match |
| `rolling_sum` | 121.71 ms (120.97–121.72) | 83.94 ms (83.71–84.22) | **1.45×** | match |
| `rolling_min` | 116.94 ms (116.33–117.17) | 84.24 ms (84.01–84.29) | **1.39×** | match |
| `groupby` | 140.33 ms (139.70–140.39) | 107.41 ms (107.31–107.64) | **1.31×** | match |
