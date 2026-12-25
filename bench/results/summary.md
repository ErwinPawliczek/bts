# bts v0.3.0 — 20M-Row Benchmark Summary

- **Date:** 2026-12-25 13:13:35 CST
- **Commit:** `1d96de5`
- **Hardware:** Intel(R) Xeon(R) Gold 6244 CPU @ 3.60GHz (NUMA-0: 8 physical cores 0-7)
- **Pinning:** 1T `numactl --membind=0 taskset -c 7`, 8T `numactl --membind=0 taskset -c 0-7`
- **Methodology:** Warm OS page cache, median of 3 timed runs after 1 warmup run; real output files written to `/tmp/bts_bench_v030` (tmpfs, Snappy Parquet for all three engines; RFC-4180 CSV with header); whole-process wall time + `/usr/bin/time -v` peak RSS.
- **Engines:** `bts` (blood 0.0.23 (#304e45c1, store vintage #ce5d0f30)), DuckDB 2.0.1, Polars 2.2.0, `Ubuntu clang version 21.1.8 (6ubuntu1)`.
- **Python startup baseline (included in DuckDB/Polars wall time):** DuckDB `0.133s` (68 MB), Polars `0.149s` (57 MB). `bts` is a standalone native binary (~2 ms startup).
- **Row-count verification:** Exact row-count parity across all three engines on every op. (Note: on 8T `asof`/`asof_by`, DuckDB's parallel as-of join can break exact duplicate-timestamp ties non-deterministically; row counts are identical.)

## 1. Parquet → Parquet (20M rows, Snappy)

### 8 Threads (`taskset -c 0-7`)
| Op | Rows | bts 8T | DuckDB 8T | Polars 8T | DuckDB/bts | Polars/bts | RSS (bts / Duck / Polars) |
|---|---:|---:|---:|---:|---:|---:|---|
| `groupby` | 500 | **0.180s** | 0.207s | 0.265s | 1.15× | 1.48× | 327 / 155 / 330 MB |
| `bars` | 167,000 | **0.319s** | 0.477s | 0.480s | 1.50× | 1.51× | 514 / 350 / 666 MB |
| `asof` | 20,000,000 | **1.671s** | 1.367s | 0.531s | 0.82× | 0.32× | 1315 / 3185 / 716 MB |
| `asof_by` | 20,000,000 | **2.262s** | 3.161s | 1.599s | 1.40× | 0.71× | 2159 / 4569 / 3307 MB |
| `rolling` | 20,000,000 | **1.985s** | 3.067s | 0.642s | 1.54× | 0.32× | 1951 / 2850 / 832 MB |

### 1 Thread (`taskset -c 7`)
| Op | Rows | bts 1T | DuckDB 1T | Polars 1T | DuckDB/bts | Polars/bts | RSS (bts / Duck / Polars) |
|---|---:|---:|---:|---:|---:|---:|---|
| `groupby` | 500 | **0.268s** | 0.413s | 0.545s | 1.54× | 2.04× | 237 / 141 / 129 MB |
| `bars` | 167,000 | **0.651s** | 1.742s | 1.451s | 2.68× | 2.23× | 259 / 271 / 250 MB |
| `asof` | 20,000,000 | **3.279s** | 6.616s | 2.019s | 2.02× | 0.62× | 954 / 3463 / 306 MB |
| `asof_by` | 20,000,000 | **4.667s** | 16.628s | 5.332s | 3.56× | 1.14× | 1800 / 4200 / 2860 MB |
| `rolling` | 20,000,000 | **4.502s** | 15.498s | 2.726s | 3.44× | 0.61× | 1388 / 2149 / 285 MB |

## 2. Parquet → CSV (20M rows)

### 8 Threads (`taskset -c 0-7`)
| Op | Rows | bts 8T | DuckDB 8T | Polars 8T | DuckDB/bts | Polars/bts | RSS (bts / Duck / Polars) |
|---|---:|---:|---:|---:|---:|---:|---|
| `groupby` | 500 | **0.196s** | 0.211s | 0.265s | 1.07× | 1.35× | 328 / 154 / 322 MB |
| `bars` | 167,000 | **0.339s** | 0.558s | 0.513s | 1.65× | 1.52× | 523 / 358 / 676 MB |
| `asof` | 20,000,000 | **1.662s** | 1.839s | 0.865s | 1.11× | 0.52× | 1604 / 3230 / 732 MB |
| `asof_by` | 20,000,000 | **2.222s** | 3.485s | 1.645s | 1.57× | 0.74× | 2157 / 4681 / 3310 MB |
| `rolling` | 20,000,000 | **2.342s** | 4.116s | 1.170s | 1.76× | 0.50× | 2853 / 3120 / 938 MB |

### 1 Thread (`taskset -c 7`)
| Op | Rows | bts 1T | DuckDB 1T | Polars 1T | DuckDB/bts | Polars/bts | RSS (bts / Duck / Polars) |
|---|---:|---:|---:|---:|---:|---:|---|
| `groupby` | 500 | **0.268s** | 0.413s | 0.547s | 1.54× | 2.04× | 237 / 140 / 126 MB |
| `bars` | 167,000 | **0.643s** | 1.806s | 1.432s | 2.81× | 2.23× | 259 / 257 / 257 MB |
| `asof` | 20,000,000 | **3.527s** | 12.177s | 4.645s | 3.45× | 1.32× | 1268 / 3377 / 288 MB |
| `asof_by` | 20,000,000 | **4.829s** | 21.740s | 7.695s | 4.50× | 1.59× | 1800 / 4207 / 2860 MB |
| `rolling` | 20,000,000 | **5.787s** | 27.510s | 6.436s | 4.75× | 1.11× | 2426 / 2128 / 242 MB |

## 3. In-Memory Kernels — Blood vs `clang++ -O3 -march=native` (20M rows, 1T `taskset -c 7`)

| Kernel | Blood (`bts`) | `clang++ -O3 -march=native` | Blood / C++ | Checksum |
|---|---:|---:|---:|---|
| `asof` | 186.96 ms (186.80–186.98) | 150.68 ms (150.59–150.79) | **1.24×** | match |
| `asof_by` | 462.11 ms (460.46–462.26) | 314.16 ms (314.10–314.66) | **1.47×** | match |
| `bars` | 291.93 ms (291.78–293.00) | 200.00 ms (199.80–200.13) | **1.46×** | match |
| `rolling_sum` | 120.42 ms (118.41–120.72) | 85.63 ms (85.34–85.96) | **1.41×** | match |
| `rolling_min` | 116.06 ms (114.16–116.28) | 85.46 ms (85.25–86.32) | **1.36×** | match |
| `groupby` | 162.59 ms (161.50–163.23) | 107.81 ms (107.77–107.98) | **1.51×** | match |
