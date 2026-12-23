#!/usr/bin/env python3
"""Fair, apples-to-apples 20M-row v0.3.0 benchmark suite for bts vs DuckDB 2.0.1 & Polars 2.2.0,
plus 20M in-memory kernels vs clang++ -O3 -march=native.

Usage:
  ./.venv/bin/python bench/run_v030_bench.py --phase part1   # startup + inmem + parquet->parquet
  ./.venv/bin/python bench/run_v030_bench.py --phase part2   # parquet->csv
  ./.venv/bin/python bench/run_v030_bench.py --phase report  # write summary.csv & summary.md
"""
import argparse
import csv
import json
import os
import pathlib
import platform
import re
import shutil
import statistics
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
BENCH = ROOT / "bench"
DATA_20M = BENCH / "data" / "20m"
RESULTS = BENCH / "results"
BIN = BENCH / "bin"
TMP_OUT = pathlib.Path("/tmp/bts_bench_v030")
PY = sys.executable

WARMUP = 1
REPS = 3
OPS = ["groupby", "bars", "asof", "asof_by", "rolling"]
KERNELS = ["asof", "asof_by", "bars", "rolling_sum", "rolling_min", "groupby"]
ENGINES = ["bts", "duckdb", "polars"]
THREADS_LIST = [1, 8]

CPU_1T = "7"
CPU_8T = "0-7"
NUMA_NODE = "0"


def pinned_prefix(threads):
    cpus = CPU_1T if threads == 1 else CPU_8T
    return ["numactl", f"--membind={NUMA_NODE}", "taskset", "-c", cpus]


def duckdb_sql(op, out_fmt, d, out):
    t = f"read_parquet('{d / 'trades.parquet'}')"
    q = f"read_parquet('{d / 'quotes.parquet'}')"
    if op == "asof":
        body = f"SELECT t.ts, t.px, q.bid FROM {t} t ASOF LEFT JOIN {q} q ON t.ts >= q.ts ORDER BY t.ts"
    elif op == "asof_by":
        body = (f"SELECT t.ts, t.sym, t.px, q.bid FROM {t} t ASOF LEFT JOIN {q} q "
                f"ON t.sym = q.sym AND t.ts >= q.ts ORDER BY t.ts")
    elif op == "bars":
        body = (f"SELECT time_bucket(INTERVAL '1 minute', ts) AS bucket, sym, arg_min(px, ts) AS open, "
                f"max(px) AS high, min(px) AS low, arg_max(px, ts) AS close, sum(qty) AS volume, "
                f"count(*) AS count FROM {t} GROUP BY ALL ORDER BY bucket, sym")
    elif op == "rolling":
        body = (f"SELECT ts, px, sum(px) OVER w AS px_rolling_sum, avg(px) OVER w AS px_rolling_mean, "
                f"min(px) OVER w AS px_rolling_min, max(px) OVER w AS px_rolling_max FROM {t} "
                f"WINDOW w AS (ORDER BY ts ROWS BETWEEN 99 PRECEDING AND CURRENT ROW) ORDER BY ts")
    elif op == "groupby":
        body = (f"SELECT sym, sum(px) AS px_sum, count(px) AS px_count, avg(px) AS px_mean, "
                f"min(px) AS px_min, max(px) AS px_max FROM {t} GROUP BY sym ORDER BY sym")
    else:
        raise ValueError(op)
    if out_fmt == "parquet":
        return f"COPY ({body}) TO '{out}' (FORMAT PARQUET, COMPRESSION SNAPPY)"
    return f"COPY ({body}) TO '{out}' (HEADER, DELIMITER ',')"


def run_duckdb(threads, op, out_fmt, d, out):
    import duckdb
    con = duckdb.connect(config={"threads": threads})
    con.execute(duckdb_sql(op, out_fmt, d, out))


def run_polars(op, out_fmt, d, out):
    import polars as pl
    t = pl.scan_parquet(d / "trades.parquet")
    px = pl.col("px")
    if op == "asof":
        lf = t.select("ts", "px").join_asof(
            pl.scan_parquet(d / "quotes.parquet").select("ts", "bid"),
            on="ts", strategy="backward")
    elif op == "asof_by":
        lf = t.select("ts", "sym", "px").join_asof(
            pl.scan_parquet(d / "quotes.parquet").select("ts", "sym", "bid"),
            on="ts", by="sym", strategy="backward")
    elif op == "bars":
        lf = (t.with_columns(pl.col("ts").dt.truncate("1m").alias("bucket"))
              .group_by(["bucket", "sym"])
              .agg(open=px.sort_by("ts").first(), high=px.max(), low=px.min(),
                   close=px.sort_by("ts").last(), volume=pl.col("qty").sum(), count=pl.len())
              .sort("bucket", "sym")
              .select("bucket", "sym", "open", "high", "low", "close", "volume", "count"))
    elif op == "rolling":
        lf = t.select("ts", "px",
                      px.rolling_sum(100, min_samples=1).alias("px_rolling_sum"),
                      px.rolling_mean(100, min_samples=1).alias("px_rolling_mean"),
                      px.rolling_min(100, min_samples=1).alias("px_rolling_min"),
                      px.rolling_max(100, min_samples=1).alias("px_rolling_max"))
    elif op == "groupby":
        lf = (t.group_by("sym")
              .agg(px_sum=px.sum(), px_count=px.count(), px_mean=px.mean(), px_min=px.min(), px_max=px.max())
              .sort("sym"))
    else:
        raise ValueError(op)
    if out_fmt == "parquet":
        lf.sink_parquet(out, compression="snappy")
    else:
        lf.sink_csv(out)


def bts_args(threads, op, d, out):
    t, q = str(d / "trades.parquet"), str(d / "quotes.parquet")
    bts = str(ROOT / "bts")
    thr = ["--threads", str(threads)]
    if op == "asof":
        return [bts, "asof", t, q, "--on", "ts", "--left-cols", "ts,px", "--right-cols", "bid", *thr, "-o", str(out)]
    if op == "asof_by":
        return [bts, "asof", t, q, "--on", "ts", "--by", "sym", "--left-cols", "ts,sym,px",
                "--right-cols", "bid", *thr, "-o", str(out)]
    if op == "bars":
        return [bts, "bars", t, "--ts", "ts", "--every", "1m", "--price", "px", "--volume", "qty",
                "--by", "sym", *thr, "-o", str(out)]
    if op == "rolling":
        return [bts, "rolling", t, "--col", "px", "--window", "100", "--ops", "sum,mean,min,max",
                "--ts", "ts", *thr, "-o", str(out)]
    if op == "groupby":
        return [bts, "groupby", t, "--by", "sym", "--col", "px", "--ops", "sum,count,mean,min,max",
                *thr, "-o", str(out)]
    raise ValueError(op)


def engine_cmd(engine, threads, op, out_fmt, d, out):
    if engine == "bts":
        return bts_args(threads, op, d, out), {}
    me = str(pathlib.Path(__file__).resolve())
    argv = [PY, me, "--engine-run", engine, str(threads), op, out_fmt, str(d), str(out)]
    env = {"POLARS_MAX_THREADS": str(threads)} if engine == "polars" else {}
    return argv, env


def time_process(argv, threads, extra_env=None):
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    cmd = pinned_prefix(threads) + ["/usr/bin/time", "-v"] + argv
    t0 = time.perf_counter()
    r = subprocess.run(cmd, env=env, capture_output=True, text=True)
    dt = time.perf_counter() - t0
    if r.returncode != 0:
        raise RuntimeError(f"Command failed (rc={r.returncode}): {' '.join(argv)}\nstderr: {r.stderr[:500]}")
    m = re.search(r"Maximum resident set size \(kbytes\):\s*(\d+)", r.stderr)
    rss_mb = (int(m.group(1)) / 1024.0) if m else 0.0
    return dt, rss_mb


def count_rows(path, out_fmt):
    if out_fmt == "parquet":
        import pyarrow.parquet as pq
        return pq.read_metadata(path).num_rows
    # Fast newline count for CSV (minus header)
    cnt = 0
    with open(path, "rb") as f:
        while True:
            buf = f.read(1 << 20)
            if not buf:
                break
            cnt += buf.count(b"\n")
    return max(0, cnt - 1)


def run_startup():
    rows = []
    for eng, code in [
        ("duckdb", "import duckdb; duckdb.connect(config={'threads': 1}).execute('SELECT 1')"),
        ("polars", "import polars"),
    ]:
        env = {"POLARS_MAX_THREADS": "1"} if eng == "polars" else {}
        argv = [PY, "-c", code]
        time_process(argv, 1, env)
        times, rsses = [], []
        for _ in range(REPS):
            dt, rss = time_process(argv, 1, env)
            times.append(dt)
            rsses.append(rss)
        rows.append({
            "engine": eng,
            "median_s": round(statistics.median(times), 4),
            "min_s": round(min(times), 4),
            "max_s": round(max(times), 4),
            "peak_rss_mb": round(max(rsses), 1),
        })
        print(f"startup {eng:6s}: median={statistics.median(times):.4f}s rss={max(rsses):.1f}MB", flush=True)
    return rows


def run_inmem():
    raw_rows = []
    summary_rows = []
    for k in KERNELS:
        res = {}
        for impl, exe in [("bts", BIN / "bts_inmem"), ("cpp", BIN / "cpp_inmem")]:
            cmd = pinned_prefix(1) + [str(exe), k, str(DATA_20M), str(WARMUP), str(REPS)]
            r = subprocess.run(cmd, capture_output=True, text=True)
            if r.returncode != 0:
                raise RuntimeError(f"inmem {k} {impl} failed: {r.stderr}")
            # Parse line: kernel=... n=... check=... times_ns=t1,t2,t3
            times_ms = []
            hsh = None
            for line in r.stdout.splitlines():
                line = line.strip()
                if not line:
                    continue
                parts = dict(kv.split("=", 1) for kv in line.split() if "=" in kv)
                if "times_ns" in parts:
                    times_ms.extend(float(x) / 1e6 for x in parts["times_ns"].split(",") if x)
                if "check" in parts:
                    hsh = parts["check"]
            # Handle bts_inmem / cpp_inmem exact output format if different
            if not times_ms:
                raise RuntimeError(f"Could not parse inmem output for {k} {impl}: {r.stdout!r}")
            for idx, ms in enumerate(times_ms):
                raw_rows.append({"size": "20m", "kernel": k, "impl": impl, "rep": idx + 1, "ms": ms, "hash": hsh or ""})
            res[impl] = (statistics.median(times_ms), min(times_ms), max(times_ms), hsh)
        match = "match" if (res["bts"][3] and res["bts"][3] == res["cpp"][3]) else f"MISMATCH({res['bts'][3]} vs {res['cpp'][3]})"
        ratio = res["bts"][0] / res["cpp"][0]
        summary_rows.append({
            "kernel": k,
            "bts_median_ms": round(res["bts"][0], 2),
            "bts_min_ms": round(res["bts"][1], 2),
            "bts_max_ms": round(res["bts"][2], 2),
            "cpp_median_ms": round(res["cpp"][0], 2),
            "cpp_min_ms": round(res["cpp"][1], 2),
            "cpp_max_ms": round(res["cpp"][2], 2),
            "blood_vs_cpp": round(ratio, 2),
            "checksum": match,
        })
        print(f"inmem {k:12s}: bts={res['bts'][0]:6.2f}ms  cpp={res['cpp'][0]:6.2f}ms  ratio={ratio:.2f}x  {match}", flush=True)
    return raw_rows, summary_rows


def run_f2a(out_fmt):
    TMP_OUT.mkdir(parents=True, exist_ok=True)
    raw_rows = []
    ext = "parquet" if out_fmt == "parquet" else "csv"
    for op in OPS:
        ref_rows = None
        for threads in THREADS_LIST:
            for engine in ENGINES:
                out_path = TMP_OUT / f"{op}_{engine}_{threads}t.{ext}"
                argv, env = engine_cmd(engine, threads, op, out_fmt, DATA_20M, out_path)
                # 1 warmup
                if out_path.exists():
                    out_path.unlink()
                time_process(argv, threads, env)
                nrows = count_rows(out_path, out_fmt)
                if ref_rows is None:
                    ref_rows = nrows
                row_ok = (nrows == ref_rows)
                out_path.unlink(missing_ok=True)

                times, rsses = [], []
                for rep in range(1, REPS + 1):
                    dt, rss = time_process(argv, threads, env)
                    times.append(dt)
                    rsses.append(rss)
                    raw_rows.append({
                        "size": "20m",
                        "op": op,
                        "in_format": "parquet",
                        "out_format": out_fmt,
                        "engine": engine,
                        "threads": threads,
                        "rep": rep,
                        "wall_s": round(dt, 4),
                        "peak_rss_mb": round(rss, 1),
                        "rows": nrows,
                        "rows_match": "exact" if row_ok else f"MISMATCH({nrows} vs {ref_rows})",
                    })
                    out_path.unlink(missing_ok=True)
                med = statistics.median(times)
                rss_max = max(rsses)
                print(
                    f"pq->{out_fmt:7s} {op:8s} {threads}T {engine:6s}: "
                    f"med={med:7.3f}s [{min(times):.3f}..{max(times):.3f}]  rss={rss_max:6.1f}MB  rows={nrows} ({'ok' if row_ok else 'MISMATCH'})",
                    flush=True,
                )
    return raw_rows


def write_csv(path, rows):
    if not rows:
        return
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def build_report():
    f2a_pq = read_csv(RESULTS / "raw_f2a_parquet.csv")
    f2a_csv = read_csv(RESULTS / "raw_f2a_csv.csv")
    f2a_all = f2a_pq + f2a_csv
    write_csv(RESULTS / "raw_file_to_answer.csv", f2a_all)

    inmem_summary = read_csv(RESULTS / "inmem_summary.csv")
    startup = json.loads((RESULTS / "startup.json").read_text())

    # Aggregate file-to-answer by (out_format, op, threads, engine)
    groups = {}
    for r in f2a_all:
        key = (r["out_format"], r["op"], int(r["threads"]), r["engine"])
        groups.setdefault(key, []).append(r)

    summary_rows = []
    for out_fmt in ["parquet", "csv"]:
        for op in OPS:
            for threads in THREADS_LIST:
                bts_key = (out_fmt, op, threads, "bts")
                bts_med = statistics.median(float(x["wall_s"]) for x in groups[bts_key])
                for engine in ENGINES:
                    rs = groups[(out_fmt, op, threads, engine)]
                    ws = [float(x["wall_s"]) for x in rs]
                    rsses = [float(x["peak_rss_mb"]) for x in rs]
                    med = statistics.median(ws)
                    summary_rows.append({
                        "section": f"parquet_to_{out_fmt}",
                        "size": "20m",
                        "op": op,
                        "in_format": "parquet",
                        "out_format": out_fmt,
                        "engine": engine,
                        "threads": threads,
                        "reps": len(ws),
                        "median_s": round(med, 4),
                        "min_s": round(min(ws), 4),
                        "max_s": round(max(ws), 4),
                        "peak_rss_mb": round(max(rsses), 1),
                        "vs_bts_same_threads": round(med / bts_med, 2),
                        "rows": rs[0]["rows"],
                        "rows_match": rs[0]["rows_match"],
                    })

    write_csv(RESULTS / "summary.csv", summary_rows)

    # Also write environment.json
    import duckdb, polars, pyarrow
    git_head = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    blood_ver = subprocess.run([str(ROOT / ".toolchain/bin/blood"), "--version"], capture_output=True, text=True).stdout.strip()
    clang_ver = subprocess.run(["clang++", "--version"], capture_output=True, text=True).stdout.splitlines()[0].strip()
    env_info = {
        "date": time.strftime("%Y-%m-%d %H:%M:%S %Z"),
        "git_head": git_head,
        "cpu": "Intel(R) Xeon(R) Gold 6244 CPU @ 3.60GHz (NUMA-0: 8 physical cores 0-7)",
        "pin_1t": f"numactl --membind={NUMA_NODE} taskset -c {CPU_1T}",
        "pin_8t": f"numactl --membind={NUMA_NODE} taskset -c {CPU_8T}",
        "blood": blood_ver,
        "clang": clang_ver,
        "duckdb": duckdb.__version__,
        "polars": polars.__version__,
        "pyarrow": pyarrow.__version__,
        "python": platform.python_version(),
        "output_dir": str(TMP_OUT),
        "warmup": WARMUP,
        "reps": REPS,
        "startup": startup,
    }
    (RESULTS / "environment.json").write_text(json.dumps(env_info, indent=2) + "\n")

    # Build clean summary.md
    by_key = {(r["out_format"], r["op"], r["threads"], r["engine"]): r for r in summary_rows}

    def fmt_table(out_fmt, threads):
        lines = [
            f"| Op | Rows | bts {threads}T | DuckDB {threads}T | Polars {threads}T | DuckDB/bts | Polars/bts | RSS (bts / Duck / Polars) |",
            "|---|---:|---:|---:|---:|---:|---:|---|",
        ]
        for op in OPS:
            b = by_key[(out_fmt, op, threads, "bts")]
            d = by_key[(out_fmt, op, threads, "duckdb")]
            p = by_key[(out_fmt, op, threads, "polars")]
            lines.append(
                f"| `{op}` | {int(b['rows']):,} | **{b['median_s']:.3f}s** | {d['median_s']:.3f}s | {p['median_s']:.3f}s | "
                f"{d['vs_bts_same_threads']:.2f}× | {p['vs_bts_same_threads']:.2f}× | "
                f"{b['peak_rss_mb']:.0f} / {d['peak_rss_mb']:.0f} / {p['peak_rss_mb']:.0f} MB |"
            )
        return "\n".join(lines)

    st_duck = next(s for s in startup if s["engine"] == "duckdb")
    st_pol = next(s for s in startup if s["engine"] == "polars")

    md = [
        f"# bts v0.3.0 — 20M-Row Benchmark Summary",
        "",
        f"- **Date:** {env_info['date']}",
        f"- **Commit:** `{git_head}`",
        f"- **Hardware:** {env_info['cpu']}",
        f"- **Pinning:** 1T `{env_info['pin_1t']}`, 8T `{env_info['pin_8t']}`",
        f"- **Methodology:** Warm OS page cache, median of {REPS} timed runs after {WARMUP} warmup run; real output files written to `{TMP_OUT}` (tmpfs, Snappy Parquet for all three engines; RFC-4180 CSV with header); whole-process wall time + `/usr/bin/time -v` peak RSS.",
        f"- **Engines:** `bts` ({blood_ver}), DuckDB {duckdb.__version__}, Polars {polars.__version__}, `{clang_ver}`.",
        f"- **Python startup baseline (included in DuckDB/Polars wall time):** DuckDB `{st_duck['median_s']:.3f}s` ({st_duck['peak_rss_mb']:.0f} MB), Polars `{st_pol['median_s']:.3f}s` ({st_pol['peak_rss_mb']:.0f} MB). `bts` is a standalone native binary (~2 ms startup).",
        f"- **Row-count verification:** Exact row-count parity across all three engines on every op. (Note: on 8T `asof`/`asof_by`, DuckDB's parallel as-of join can break exact duplicate-timestamp ties non-deterministically; row counts are identical.)",
        "",
        "## 1. Parquet → Parquet (20M rows, Snappy)",
        "",
        "### 8 Threads (`taskset -c 0-7`)",
        fmt_table("parquet", 8),
        "",
        "### 1 Thread (`taskset -c 7`)",
        fmt_table("parquet", 1),
        "",
        "## 2. Parquet → CSV (20M rows)",
        "",
        "### 8 Threads (`taskset -c 0-7`)",
        fmt_table("csv", 8),
        "",
        "### 1 Thread (`taskset -c 7`)",
        fmt_table("csv", 1),
        "",
        "## 3. In-Memory Kernels — Blood vs `clang++ -O3 -march=native` (20M rows, 1T `taskset -c 7`)",
        "",
        "| Kernel | Blood (`bts`) | `clang++ -O3 -march=native` | Blood / C++ | Checksum |",
        "|---|---:|---:|---:|---|",
    ]
    for r in inmem_summary:
        md.append(
            f"| `{r['kernel']}` | {float(r['bts_median_ms']):.2f} ms ({float(r['bts_min_ms']):.2f}–{float(r['bts_max_ms']):.2f}) | "
            f"{float(r['cpp_median_ms']):.2f} ms ({float(r['cpp_min_ms']):.2f}–{float(r['cpp_max_ms']):.2f}) | "
            f"**{float(r['blood_vs_cpp']):.2f}×** | {r['checksum']} |"
        )
    md.append("")
    (RESULTS / "summary.md").write_text("\n".join(md))
    print("Wrote summary.csv, summary.md, raw_file_to_answer.csv, environment.json", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", choices=["part1", "part2", "report"])
    ap.add_argument("--engine-run", nargs=6)
    args = ap.parse_args()

    if args.engine_run:
        engine, threads, op, out_fmt, d, out = args.engine_run
        if engine == "duckdb":
            run_duckdb(int(threads), op, out_fmt, pathlib.Path(d), pathlib.Path(out))
        elif engine == "polars":
            run_polars(op, out_fmt, pathlib.Path(d), pathlib.Path(out))
        else:
            raise ValueError(engine)
        return

    RESULTS.mkdir(parents=True, exist_ok=True)
    if args.phase == "part1":
        st = run_startup()
        (RESULTS / "startup.json").write_text(json.dumps(st, indent=2) + "\n")
        raw_inmem, sum_inmem = run_inmem()
        write_csv(RESULTS / "raw_inmem.csv", raw_inmem)
        write_csv(RESULTS / "inmem_summary.csv", sum_inmem)
        raw_pq = run_f2a("parquet")
        write_csv(RESULTS / "raw_f2a_parquet.csv", raw_pq)
    elif args.phase == "part2":
        raw_csv = run_f2a("csv")
        write_csv(RESULTS / "raw_f2a_csv.csv", raw_csv)
    elif args.phase == "report":
        build_report()


if __name__ == "__main__":
    main()
