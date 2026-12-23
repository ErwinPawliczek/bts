#!/usr/bin/env python3
"""Reproducible bts benchmark suite: whole-process file-to-answer runs vs DuckDB and Polars, plus
in-memory kernels vs a C++ reference.

    ./.venv/bin/python bench/run_bench.py            # everything (about an hour)
    ./.venv/bin/python bench/run_bench.py --sizes 1m --ops asof,bars --skip-inmem   # a subset

What it does:
  1. Records hardware, NUMA layout, load average, software versions, and picks the quietest
     cores right now (per-CPU busy time sampled from /proc/stat): one physical core for 1-thread
     runs, the 8 physical cores of the least busy NUMA node for 8-thread runs (memory bound to
     that node with numactl). Other processes are left alone.
  2. Generates labelled synthetic data (scripts/gen_sample.py) under bench/data/{1m,20m}/ if
     missing.
  3. Builds bts (release), the Blood in-memory bench (bench/inmem/blood, which calls bts's library
     functions through the workspace) and the C++ reference (clang++ -O3 -march=native).
  4. File-to-answer: for every (size, op, format, engine, threads) cell, one untimed warmup run
     (which also warms the OS page cache) whose output CSV is verified against bts's output
     (same header, exact row count, exact timestamp/int/string columns, floats within
     rtol=1e-7 and atol=1e-7), then timed reps (5 at 1M rows, 3 at 20M). Wall time is measured
     around the whole process; peak RSS comes from /usr/bin/time -v. Output CSVs are deleted as
     soon as a cell is done.
  5. In-memory kernels: bts (Blood) vs C++, 1 warmup + 5 reps (1M) / 3 reps (20M), pinned to the
     1-thread core; result hashes must match before any timing is reported.
  6. Writes bench/results/{raw_file_to_answer.csv, raw_inmem.csv, summary.csv, summary.md,
     environment.json}.

Engines: bts (single-threaded), DuckDB (threads=1 and 8; COPY ... TO CSV with ORDER BY), Polars
(POLARS_MAX_THREADS=1 and 8; lazy scan_parquet/scan_csv, sink_csv). DuckDB and Polars run as
`python -c` child processes, so their wall time includes interpreter start and import (measured
separately as the `startup` baseline).
"""

import argparse
import csv
import json
import os
import pathlib
import platform
import shutil
import statistics
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
BENCH = ROOT / "bench"
DATA = BENCH / "data"
RESULTS = BENCH / "results"
BIN = BENCH / "bin"
WORK = BENCH / "tmp" / "run"
PY = sys.executable

SIZES = {"1m": 1_000_000, "20m": 20_000_000}
REPS = {"1m": 5, "20m": 3}
WARMUP = 1
OPS = ["asof", "asof_by", "bars", "rolling", "groupby"]
FORMATS = ["parquet", "csv"]
ENGINES = [("bts", 1), ("duckdb", 1), ("duckdb", 8), ("polars", 1), ("polars", 8)]
KERNELS = ["asof", "asof_by", "bars", "rolling_sum", "rolling_min", "groupby"]
RTOL = 1e-7
ATOL = 1e-7

# Output column types, by name, for verification.
TS_COLS = {"ts", "bucket"}
STR_COLS = {"sym"}
INT_COLS = {"volume", "count", "px_count"}


# ------------------------------------------------------------------------------------------------
# Engine queries (run in child processes; each child imports only its own engine).

def duckdb_sql(op, fmt, d, out):
    def src(name):
        p = d / f"{name}.{fmt}"
        return f"read_parquet('{p}')" if fmt == "parquet" else f"read_csv('{p}', header = true)"
    t, q = src("trades"), src("quotes")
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
    return f"COPY ({body}) TO '{out}' (HEADER, DELIMITER ',')"


def run_duckdb(threads, op, fmt, d, out):
    import duckdb
    con = duckdb.connect(config={"threads": threads})
    con.execute(duckdb_sql(op, fmt, d, out))


def run_polars(op, fmt, d, out):
    import polars as pl

    def scan(name):
        p = d / f"{name}.{fmt}"
        return pl.scan_parquet(p) if fmt == "parquet" else pl.scan_csv(p, try_parse_dates=True)
    t = scan("trades")
    px = pl.col("px")
    if op == "asof":
        lf = t.select("ts", "px").join_asof(scan("quotes").select("ts", "bid"), on="ts", strategy="backward")
    elif op == "asof_by":
        lf = t.select("ts", "sym", "px").join_asof(
            scan("quotes").select("ts", "sym", "bid"), on="ts", by="sym", strategy="backward")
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
    lf.sink_csv(out)


def bts_args(op, fmt, d, out):
    t, q = str(d / f"trades.{fmt}"), str(d / f"quotes.{fmt}")
    bts = str(ROOT / "bts")
    if op == "asof":
        return [bts, "asof", t, q, "--on", "ts", "--left-cols", "ts,px", "--right-cols", "bid", "-o", out]
    if op == "asof_by":
        return [bts, "asof", t, q, "--on", "ts", "--by", "sym", "--left-cols", "ts,sym,px",
                "--right-cols", "bid", "-o", out]
    if op == "bars":
        return [bts, "bars", t, "--ts", "ts", "--every", "1m", "--price", "px", "--volume", "qty",
                "--by", "sym", "-o", out]
    if op == "rolling":
        return [bts, "rolling", t, "--col", "px", "--window", "100", "--ops", "sum,mean,min,max",
                "--ts", "ts", "-o", out]
    if op == "groupby":
        return [bts, "groupby", t, "--by", "sym", "--col", "px", "--ops", "sum,count,mean,min,max", "-o", out]
    raise ValueError(op)


def engine_command(engine, threads, op, fmt, d, out):
    """argv and extra environment for one whole-process run."""
    if engine == "bts":
        return bts_args(op, fmt, d, str(out)), {}
    me = str(pathlib.Path(__file__).resolve())
    argv = [PY, me, "--engine-run", engine, str(threads), op, fmt, str(d), str(out)]
    env = {"POLARS_MAX_THREADS": str(threads)} if engine == "polars" else {}
    return argv, env


def startup_command(engine, threads):
    if engine == "duckdb":
        code = f"import duckdb; duckdb.connect(config={{'threads': {threads}}}).execute('SELECT 1')"
        return [PY, "-c", code], {}
    return [PY, "-c", "import polars"], {"POLARS_MAX_THREADS": str(threads)}


# ------------------------------------------------------------------------------------------------
# Machine description and core selection.

def sh(cmd):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, check=False).stdout.strip()
    except OSError as e:
        return f"unavailable ({e})"


def topology():
    """{cpu: (node, core)} from lscpu."""
    topo = {}
    for line in sh(["lscpu", "-p=CPU,CORE,SOCKET,NODE"]).splitlines():
        if line.startswith("#"):
            continue
        cpu, core, _sock, node = (int(x) for x in line.split(","))
        topo[cpu] = (node, core)
    return topo


def cpu_busy(seconds):
    """Busy fraction of every logical CPU over `seconds` (from /proc/stat)."""
    def snap():
        out = {}
        for line in pathlib.Path("/proc/stat").read_text().splitlines():
            if line.startswith("cpu") and line[3].isdigit():
                f = line.split()
                vals = [int(x) for x in f[1:]]
                idle = vals[3] + vals[4]
                out[int(f[0][3:])] = (sum(vals[:8]), idle)
        return out
    a = snap()
    time.sleep(seconds)
    b = snap()
    busy = {}
    for cpu in a:
        dt = b[cpu][0] - a[cpu][0]
        di = b[cpu][1] - a[cpu][1]
        busy[cpu] = 0.0 if dt <= 0 else max(0.0, 1.0 - di / dt)
    return busy


def pick_cores(sample_s=3.0):
    """Quietest physical core for 1-thread runs; quietest NUMA node's 8 physical cores (one
    hardware thread each, the less busy sibling) for 8-thread runs."""
    topo = topology()
    busy = cpu_busy(sample_s)
    cores = {}
    for cpu, key in topo.items():
        cores.setdefault(key, []).append(cpu)
    core_busy = {k: sum(busy[c] for c in cpus) for k, cpus in cores.items()}
    one_core = min(cores, key=lambda k: (core_busy[k], k))
    one_cpu = min(cores[one_core], key=lambda c: (busy[c], c))
    nodes = sorted({k[0] for k in cores})
    best = None
    for node in nodes:
        ks = sorted((k for k in cores if k[0] == node), key=lambda k: (core_busy[k], k))[:8]
        if len(ks) < 8:
            continue
        load = sum(core_busy[k] for k in ks)
        if best is None or load < best[0]:
            best = (load, node, ks)
    if best is None:
        raise SystemExit("need a NUMA node with 8 physical cores for the 8-thread runs")
    _, node8, ks = best
    eight = sorted(min(cores[k], key=lambda c: (busy[c], c)) for k in ks)
    return {
        "sample_seconds": sample_s,
        "busy_percent_per_cpu": {str(c): round(100 * busy[c], 1) for c in sorted(busy)},
        "one": {"cpus": [one_cpu], "node": one_core[0],
                "core_busy_percent": round(100 * core_busy[one_core], 1)},
        "eight": {"cpus": eight, "node": node8,
                  "core_busy_percent": {str(min(cores[k])): round(100 * core_busy[k], 1) for k in ks}},
    }


def find_blood():
    env = os.environ.get("BLOOD")
    if env:
        return env
    local = ROOT / ".toolchain" / "bin" / "blood"
    if local.exists():
        return str(local)
    return shutil.which("blood")


def environment(blood):
    import duckdb
    import numpy
    import polars
    import pyarrow
    lscpu = sh(["lscpu"])
    model = next((l.split(":", 1)[1].strip() for l in lscpu.splitlines() if l.startswith("Model name")), "?")
    mem = next((l.split()[1] for l in pathlib.Path("/proc/meminfo").read_text().splitlines()
                if l.startswith("MemTotal")), "0")
    return {
        "date_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "host_os": platform.platform(),
        "cpu_model": model,
        "logical_cpus": os.cpu_count(),
        "mem_total_gb": round(int(mem) / 1024 / 1024, 1),
        "lscpu": lscpu,
        "numactl_hardware": sh(["numactl", "--hardware"]),
        "versions": {
            "blood": sh([blood, "--version"]) if blood else "not found",
            "bts": sh([str(ROOT / "bts"), "--version"]),
            "duckdb": duckdb.__version__,
            "polars": polars.__version__,
            "pyarrow": pyarrow.__version__,
            "numpy": numpy.__version__,
            "python": platform.python_version(),
            "clang++": sh(["clang++", "--version"]).splitlines()[0] if shutil.which("clang++") else "not found",
        },
        "cache_state": "warm OS page cache: every cell runs 1 untimed warmup first; inputs are not evicted",
    }


# ------------------------------------------------------------------------------------------------
# Running and measuring.

def pinned(argv, cpus, node):
    return ["numactl", f"--physcpubind={','.join(map(str, cpus))}", f"--membind={node}", *argv]


def measure(argv, extra_env, cpus, node):
    """Run once under /usr/bin/time -v, pinned. Returns (wall_s, peak_rss_mb, returncode, stderr)."""
    WORK.mkdir(parents=True, exist_ok=True)
    tfile = WORK / "time_v.txt"
    env = dict(os.environ, **extra_env)
    cmd = ["/usr/bin/time", "-v", "-o", str(tfile), *pinned(argv, cpus, node)]
    t0 = time.perf_counter()
    r = subprocess.run(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    wall = time.perf_counter() - t0
    rss = float("nan")
    if tfile.exists():
        for line in tfile.read_text().splitlines():
            if "Maximum resident set size" in line:
                rss = int(line.rsplit(":", 1)[1]) / 1024
    return wall, rss, r.returncode, r.stderr[-2000:]


def read_out(path):
    import pyarrow as pa
    import pyarrow.csv as pacsv
    with open(path, newline="") as f:
        header = next(csv.reader(f))
    types = {}
    for c in header:
        if c in TS_COLS:
            types[c] = pa.timestamp("us")
        elif c in STR_COLS:
            types[c] = pa.string()
        elif c in INT_COLS:
            types[c] = pa.int64()
        else:
            types[c] = pa.float64()
    t = pacsv.read_csv(path, convert_options=pacsv.ConvertOptions(
        column_types=types, strings_can_be_null=False, quoted_strings_can_be_null=False))
    return header, t


def verify(ref_path, got_path):
    """('exact' | 'ok(tol, max_rel=...)' | 'FAIL: ...') comparing an engine's CSV with bts's."""
    import numpy as np
    try:
        rh, rt = read_out(ref_path)
        gh, gt = read_out(got_path)
    except Exception as e:  # noqa: BLE001 - report any parse problem as a failed cell
        return f"FAIL: unreadable output ({type(e).__name__}: {str(e)[:200]})"
    if rh != gh:
        return f"FAIL: header {gh} != {rh}"
    if rt.num_rows != gt.num_rows:
        return f"FAIL: {gt.num_rows} rows != {rt.num_rows}"
    exact = True
    worst = 0.0
    for c in rh:
        a, b = rt[c].combine_chunks(), gt[c].combine_chunks()
        an = a.is_null().to_numpy(zero_copy_only=False)
        bn = b.is_null().to_numpy(zero_copy_only=False)
        if not np.array_equal(an, bn):
            i = int(np.argmax(an != bn))
            return f"FAIL: column {c} null mismatch at row {i}"
        if c in TS_COLS or c in INT_COLS:
            av = a.cast("int64").fill_null(0).to_numpy()
            bv = b.cast("int64").fill_null(0).to_numpy()
            if not np.array_equal(av, bv):
                i = int(np.argmax(av != bv))
                return f"FAIL: column {c} row {i}: {b[i]} != {a[i]}"
        elif c in STR_COLS:
            if not a.equals(b):
                av, bv = a.to_pylist(), b.to_pylist()
                i = next(k for k in range(len(av)) if av[k] != bv[k])
                return f"FAIL: column {c} row {i}: {bv[i]!r} != {av[i]!r}"
        else:
            av = a.fill_null(0.0).to_numpy()
            bv = b.fill_null(0.0).to_numpy()
            if np.array_equal(av, bv):
                continue
            exact = False
            ok = np.isclose(bv, av, rtol=RTOL, atol=ATOL)
            if not ok.all():
                i = int(np.argmax(~ok))
                return f"FAIL: column {c} row {i}: {bv[i]!r} != {av[i]!r}"
            with np.errstate(divide="ignore", invalid="ignore"):
                rel = np.abs(bv - av) / np.maximum(np.abs(av), 1e-300)
            worst = max(worst, float(np.nanmax(rel)))
    return "exact" if exact else f"ok(tol, max_rel={worst:.1e})"


# ------------------------------------------------------------------------------------------------

def ensure_data(sizes):
    for s in sizes:
        d = DATA / s
        need = ["trades.parquet", "trades.csv", "quotes.parquet", "quotes.csv",
                "trades_ts.i64", "trades_sym_id.i64", "trades_px.f64", "trades_qty.i64",
                "quotes_ts.i64", "quotes_sym_id.i64"]
        if all((d / f).exists() for f in need):
            continue
        print(f"generating {s} dataset ...", flush=True)
        subprocess.run([PY, str(ROOT / "scripts" / "gen_sample.py"), "--rows", str(SIZES[s]),
                        "--out", str(d), "--bin"], check=True)


def build_all(blood, need_inmem):
    if not blood:
        raise SystemExit("no Blood compiler: set BLOOD=/path/to/blood or put blood on PATH")
    BIN.mkdir(parents=True, exist_ok=True)
    print("building bts (release) ...", flush=True)
    subprocess.run([blood, "build", "bts.main", "--release", "-o", "bts"], cwd=ROOT, check=True)
    if need_inmem:
        print("building bench/inmem (Blood + C++) ...", flush=True)
        subprocess.run([blood, "build", "bts_inmem.main", "--release", "-o", str(BIN / "bts_inmem")],
                       cwd=BENCH / "inmem" / "blood", check=True)
        subprocess.run(["clang++", "-O3", "-march=native", "-std=c++20", "-o", str(BIN / "cpp_inmem"),
                        str(BENCH / "inmem" / "cpp_inmem.cpp")], check=True)


def stats(xs):
    return statistics.median(xs), min(xs), max(xs)


def file_to_answer(sizes, ops, formats, engines, pins, raw_rows, log):
    for size in sizes:
        d = DATA / size
        reps = REPS[size]
        for op in ops:
            for fmt in formats:
                ref = WORK / f"ref_{size}_{op}_{fmt}.csv"
                for engine, threads in engines:
                    pin = pins["one"] if threads == 1 else pins["eight"]
                    out = ref if engine == "bts" else WORK / f"out_{engine}{threads}.csv"
                    argv, env = engine_command(engine, threads, op, fmt, d, out)
                    cell = f"{size:>3} {op:<8} {fmt:<7} {engine:<6} {threads}T"
                    status = None
                    for rep in range(WARMUP + reps):
                        wall, rss, rc, err = measure(argv, env, pin["cpus"], pin["node"])
                        if rc != 0:
                            status = f"FAIL: exit {rc}: {err.strip().splitlines()[-1] if err.strip() else ''}"
                        elif rep == 0:
                            if engine == "bts":
                                status = "reference"
                            elif not ref.exists():
                                status = "FAIL: no bts reference output"
                            else:
                                status = verify(ref, out)
                            log(f"{cell}  verify: {status}")
                        if status.startswith("FAIL"):
                            raw_rows.append(dict(size=size, rows=SIZES[size], op=op, format=fmt, engine=engine,
                                                 threads=threads, cpus=" ".join(map(str, pin["cpus"])),
                                                 node=pin["node"], rep=rep, kind="warmup" if rep < WARMUP else "timed",
                                                 wall_s=round(wall, 4), peak_rss_mb=round(rss, 1), verified=status))
                            log(f"{cell}  {status}")
                            break
                        raw_rows.append(dict(size=size, rows=SIZES[size], op=op, format=fmt, engine=engine,
                                             threads=threads, cpus=" ".join(map(str, pin["cpus"])),
                                             node=pin["node"], rep=rep, kind="warmup" if rep < WARMUP else "timed",
                                             wall_s=round(wall, 4), peak_rss_mb=round(rss, 1), verified=status))
                    timed = [r["wall_s"] for r in raw_rows if r["size"] == size and r["op"] == op
                             and r["format"] == fmt and r["engine"] == engine and r["threads"] == threads
                             and r["kind"] == "timed"]
                    if timed and not status.startswith("FAIL"):
                        med, lo, hi = stats(timed)
                        log(f"{cell}  median {med:.3f}s  min {lo:.3f}  max {hi:.3f}")
                    if engine != "bts" and out.exists():
                        out.unlink()
                if ref.exists():
                    ref.unlink()


def startup_baseline(engines, pins, raw_rows, log):
    for engine, threads in engines:
        if engine == "bts":
            continue
        pin = pins["one"] if threads == 1 else pins["eight"]
        argv, env = startup_command(engine, threads)
        for rep in range(WARMUP + 5):
            wall, rss, rc, _ = measure(argv, env, pin["cpus"], pin["node"])
            raw_rows.append(dict(size="-", rows=0, op="startup", format="-", engine=engine, threads=threads,
                                 cpus=" ".join(map(str, pin["cpus"])), node=pin["node"], rep=rep,
                                 kind="warmup" if rep < WARMUP else "timed", wall_s=round(wall, 4),
                                 peak_rss_mb=round(rss, 1), verified="n/a" if rc == 0 else f"FAIL: exit {rc}"))
        med = statistics.median(r["wall_s"] for r in raw_rows
                                if r["op"] == "startup" and r["engine"] == engine
                                and r["threads"] == threads and r["kind"] == "timed")
        log(f"startup {engine} {threads}T: median {med:.3f}s (python + import, no query)")


def inmem(sizes, pins, rows, log):
    pin = pins["one"]
    for size in sizes:
        d = DATA / size
        reps = REPS[size]
        for k in KERNELS:
            res = {}
            for impl, exe in (("bts", BIN / "bts_inmem"), ("cpp", BIN / "cpp_inmem")):
                cmd = pinned([str(exe), k, str(d), str(WARMUP), str(reps)], pin["cpus"], pin["node"])
                r = subprocess.run(cmd, capture_output=True, text=True)
                if r.returncode != 0:
                    log(f"inmem {size} {k} {impl}: FAIL exit {r.returncode}: {r.stderr.strip()}")
                    res[impl] = None
                    continue
                f = dict(kv.split("=", 1) for kv in r.stdout.split())
                res[impl] = (f["check"], [int(x) for x in f["times_ns"].split(",")])
            match = (res.get("bts") is not None and res.get("cpp") is not None
                     and res["bts"][0] == res["cpp"][0])
            status = "match" if match else "MISMATCH"
            log(f"inmem {size} {k}: result hash {status}")
            for impl in ("bts", "cpp"):
                if res.get(impl) is None:
                    continue
                check, times = res[impl]
                for i, ns in enumerate(times):
                    rows.append(dict(size=size, rows=SIZES[size], kernel=k, impl=impl, rep=i + 1,
                                     ms=round(ns / 1e6, 4), check=check, verified=status,
                                     cpus=" ".join(map(str, pin["cpus"])), node=pin["node"]))
                if match:
                    med, lo, hi = stats([ns / 1e6 for ns in times])
                    log(f"inmem {size} {k:<12} {impl}: median {med:.2f} ms  min {lo:.2f}  max {hi:.2f}")


# ------------------------------------------------------------------------------------------------
# Output files.

def write_csv(path, rows):
    if not rows:
        return
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def summarize(fta, mem):
    out = []
    keys = []
    for r in fta:
        k = (r["size"], r["op"], r["format"], r["engine"], r["threads"])
        if k not in keys:
            keys.append(k)
    for k in keys:
        rs = [r for r in fta if (r["size"], r["op"], r["format"], r["engine"], r["threads"]) == k]
        timed = [r for r in rs if r["kind"] == "timed"]
        status = rs[0]["verified"] if rs else "?"
        if any(r["verified"].startswith("FAIL") for r in rs):
            status = next(r["verified"] for r in rs if r["verified"].startswith("FAIL"))
        row = dict(section="file_to_answer", size=k[0], op=k[1], format=k[2], engine=k[3], threads=k[4],
                   reps=len(timed), median_s="", min_s="", max_s="", peak_rss_mb="", vs_bts="", verified=status)
        if timed and not status.startswith("FAIL"):
            med, lo, hi = stats([r["wall_s"] for r in timed])
            row.update(median_s=round(med, 4), min_s=round(lo, 4), max_s=round(hi, 4),
                       peak_rss_mb=round(max(r["peak_rss_mb"] for r in timed), 1))
        out.append(row)
    # vs_bts: engine median / bts median of the same cell (> 1 means bts is faster).
    for row in out:
        if row["section"] != "file_to_answer" or row["median_s"] == "":
            continue
        b = next((x for x in out if x["section"] == "file_to_answer" and x["engine"] == "bts"
                  and (x["size"], x["op"], x["format"]) == (row["size"], row["op"], row["format"])
                  and x["median_s"] != ""), None)
        if b:
            row["vs_bts"] = round(row["median_s"] / b["median_s"], 2)
    mkeys = []
    for r in mem:
        k = (r["size"], r["kernel"], r["impl"])
        if k not in mkeys:
            mkeys.append(k)
    for k in mkeys:
        rs = [r for r in mem if (r["size"], r["kernel"], r["impl"]) == k]
        med, lo, hi = stats([r["ms"] for r in rs])
        out.append(dict(section="inmem", size=k[0], op=k[1], format="memory", engine=k[2], threads=1,
                        reps=len(rs), median_s=round(med / 1e3, 6), min_s=round(lo / 1e3, 6),
                        max_s=round(hi / 1e3, 6), peak_rss_mb="", vs_bts="", verified=rs[0]["verified"]))
    for row in out:
        if row["section"] == "inmem":
            b = next(x for x in out if x["section"] == "inmem" and x["engine"] == "bts"
                     and (x["size"], x["op"]) == (row["size"], row["op"]))
            row["vs_bts"] = round(row["median_s"] / b["median_s"], 2) if b["median_s"] else ""
    return out


def fmt_s(x):
    return "—" if x == "" else (f"{x:.3f}" if x < 10 else f"{x:.2f}")


def write_markdown(path, env, pins, load_before, load_after, summary, startup, started, finished):
    L = []
    L.append("# bts benchmark results\n")
    L.append(f"Generated by `bench/run_bench.py` from {started} to {finished} (UTC).\n")
    L.append("## Machine and setup\n")
    L.append(f"- CPU: {env['cpu_model']}, {env['logical_cpus']} logical CPUs, {env['mem_total_gb']} GB RAM")
    L.append(f"- OS: {env['host_os']}")
    v = env["versions"]
    L.append(f"- Versions: {v['blood']}; {v['bts']}; DuckDB {v['duckdb']}; Polars {v['polars']}; "
             f"PyArrow {v['pyarrow']}; NumPy {v['numpy']}; Python {v['python']}; {v['clang++']}")
    L.append(f"- Load average (1/5/15 min) before: {load_before}, after: {load_after}")
    L.append(f"- 1-thread runs pinned to CPU {pins['one']['cpus']} (NUMA node {pins['one']['node']}, "
             f"physical core busy {pins['one']['core_busy_percent']}% before the run), memory bound to that node")
    L.append(f"- 8-thread runs pinned to CPUs {pins['eight']['cpus']} (8 physical cores of NUMA node "
             f"{pins['eight']['node']}, one hardware thread each; core busy % before the run: "
             f"{pins['eight']['core_busy_percent']}), memory bound to that node")
    L.append(f"- {env['cache_state']}")
    L.append(f"- Repetitions: {WARMUP} warmup + {REPS['1m']} timed at 1M rows, {WARMUP} warmup + "
             f"{REPS['20m']} timed at 20M rows; median (min–max) wall seconds; peak RSS = max over timed reps")
    L.append("- Every engine's output was verified against bts's output before timing (same header, "
             "row count, exact timestamps/ints/strings, floats within rtol=atol=1e-7).\n")
    if startup:
        L.append("Child-process start-up baseline (Python + `import`, no query), median seconds: " +
                 ", ".join(f"{e} {t}T {m:.3f}" for (e, t), m in startup.items()) +
                 ". It is included in every DuckDB/Polars wall time below; bts is a native binary. "
                 "For 1M-row cells, `net` shows wall time minus that start-up baseline.\n")
    fta = [r for r in summary if r["section"] == "file_to_answer"]
    for size in [s for s in SIZES if any(r["size"] == s for r in fta)]:
        for fmt in FORMATS:
            rows = [r for r in fta if r["size"] == size and r["format"] == fmt]
            if not rows:
                continue
            L.append(f"## File to answer: {size.upper()} rows, {fmt} input → CSV file\n")
            L.append("Median wall seconds (min–max), peak RSS MB, and time relative to bts (×; > 1 = bts faster).\n")
            engines = []
            for r in rows:
                if (r["engine"], r["threads"]) not in engines:
                    engines.append((r["engine"], r["threads"]))
            L.append("| op | " + " | ".join(f"{e} {t}T" for e, t in engines) + " |")
            L.append("|---|" + "---|" * len(engines))
            for op in OPS:
                cells = []
                for e, t in engines:
                    r = next((x for x in rows if x["op"] == op and x["engine"] == e and x["threads"] == t), None)
                    if r is None:
                        cells.append("—")
                    elif r["median_s"] == "":
                        cells.append(f"**{r['verified'][:60]}**")
                    else:
                        rel = "" if e == "bts" else f" · {r['vs_bts']}×"
                        net = ""
                        if size == "1m" and e != "bts" and (e, t) in startup:
                            net_s = max(0.0, r["median_s"] - startup[(e, t)])
                            net = f" (net {fmt_s(net_s)})"
                        cells.append(f"{fmt_s(r['median_s'])}{net} ({fmt_s(r['min_s'])}–{fmt_s(r['max_s'])}) · "
                                     f"{r['peak_rss_mb']:.0f} MB{rel}")
                if any(c != "—" for c in cells):
                    L.append(f"| {op} | " + " | ".join(cells) + " |")
            L.append("")
    mem = [r for r in summary if r["section"] == "inmem"]
    if mem:
        L.append("## In-memory kernels: bts (Blood) vs C++ (single thread)\n")
        L.append("Median milliseconds (min–max); C++ time relative to bts (×; < 1 = C++ faster). "
                 "Result hashes compared before timing.\n")
        L.append("| size | kernel | bts ms | C++ ms | C++/bts | result |")
        L.append("|---|---|---|---|---|---|")
        for size in SIZES:
            for k in KERNELS:
                b = next((r for r in mem if r["size"] == size and r["op"] == k and r["engine"] == "bts"), None)
                c = next((r for r in mem if r["size"] == size and r["op"] == k and r["engine"] == "cpp"), None)
                if not b or not c:
                    continue
                L.append(f"| {size.upper()} | {k} | {b['median_s'] * 1e3:.2f} ({b['min_s'] * 1e3:.2f}–{b['max_s'] * 1e3:.2f}) | "
                         f"{c['median_s'] * 1e3:.2f} ({c['min_s'] * 1e3:.2f}–{c['max_s'] * 1e3:.2f}) | "
                         f"{c['vs_bts']} | {b['verified']} |")
        L.append("")
    path.write_text("\n".join(L) + "\n")


def main():
    ap = argparse.ArgumentParser(description="bts benchmark suite")
    ap.add_argument("--sizes", default="1m,20m")
    ap.add_argument("--ops", default=",".join(OPS))
    ap.add_argument("--formats", default=",".join(FORMATS))
    ap.add_argument("--engines", default="bts1,duckdb1,duckdb8,polars1,polars8")
    ap.add_argument("--skip-inmem", action="store_true")
    ap.add_argument("--skip-file", action="store_true")
    ap.add_argument("--no-build", action="store_true")
    ap.add_argument("--merge", action="store_true", help="Merge newly run cells into existing raw_file_to_answer.csv / raw_inmem.csv")
    ap.add_argument("--engine-run", nargs=6, metavar=("ENGINE", "THREADS", "OP", "FORMAT", "DIR", "OUT"),
                    help=argparse.SUPPRESS)
    args = ap.parse_args()

    if args.engine_run:
        engine, threads, op, fmt, d, out = args.engine_run
        if engine == "duckdb":
            run_duckdb(int(threads), op, fmt, pathlib.Path(d), out)
        else:
            run_polars(op, fmt, pathlib.Path(d), out)
        return

    sizes = [s for s in args.sizes.split(",") if s]
    ops = [o for o in args.ops.split(",") if o]
    formats = [f for f in args.formats.split(",") if f]
    engines = [(e.rstrip("0123456789"), int(e[len(e.rstrip("0123456789")):])) for e in args.engines.split(",")]
    if ("bts", 1) not in engines and not args.skip_file:
        engines.insert(0, ("bts", 1))  # bts output is the reference every cell is verified against
    engines.sort(key=lambda e: e != ("bts", 1))
    for s in sizes:
        if s not in SIZES:
            raise SystemExit(f"unknown size {s}; use {', '.join(SIZES)}")

    RESULTS.mkdir(parents=True, exist_ok=True)
    WORK.mkdir(parents=True, exist_ok=True)
    logf = open(RESULTS / "run_log.txt", "w")

    def log(msg):
        line = f"[{time.strftime('%H:%M:%S')}] {msg}"
        print(line, flush=True)
        logf.write(line + "\n")
        logf.flush()

    started = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
    blood = find_blood()
    if not args.no_build:
        build_all(blood, not args.skip_inmem)
    ensure_data(sizes)
    load_before = " / ".join(f"{x:.2f}" for x in os.getloadavg())
    log(f"load average before: {load_before}")
    pins = pick_cores()
    log(f"1-thread pin: cpu {pins['one']['cpus']} node {pins['one']['node']} "
        f"(core busy {pins['one']['core_busy_percent']}%)")
    log(f"8-thread pin: cpus {pins['eight']['cpus']} node {pins['eight']['node']} "
        f"(core busy % {pins['eight']['core_busy_percent']})")
    env = environment(blood)
    env["pinning"] = pins
    env["load_average_before"] = load_before

    fta_rows, mem_rows = [], []
    startup = {}
    if not args.skip_file:
        startup_baseline(engines, pins, fta_rows, log)
        for e, t in engines:
            ms = [r["wall_s"] for r in fta_rows if r["op"] == "startup" and r["engine"] == e
                  and r["threads"] == t and r["kind"] == "timed"]
            if ms:
                startup[(e, t)] = statistics.median(ms)
        file_to_answer(sizes, ops, formats, engines, pins, fta_rows, log)
    if not args.skip_inmem:
        inmem(sizes, pins, mem_rows, log)

    load_after = " / ".join(f"{x:.2f}" for x in os.getloadavg())
    log(f"load average after: {load_after}")
    env["load_average_after"] = load_after
    finished = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
    if args.merge:
        def load_csv_typed(path, float_cols, int_cols):
            if not path.exists():
                return []
            with open(path, newline="") as f:
                rows = list(csv.DictReader(f))
            for r in rows:
                for c in float_cols:
                    if r.get(c) not in ("", None):
                        r[c] = float(r[c])
                for c in int_cols:
                    if r.get(c) not in ("", None):
                        r[c] = int(r[c])
            return rows
        old_fta = load_csv_typed(RESULTS / "raw_file_to_answer.csv", ["wall_s", "peak_rss_mb"], ["threads", "rep"])
        old_mem = load_csv_typed(RESULTS / "raw_inmem.csv", ["ms"], ["rep"])
        req_engines = {(e.rstrip("0123456789"), int(e[len(e.rstrip("0123456789")):])) for e in args.engines.split(",")}
        if ("bts", 1) not in req_engines:
            fta_rows = [r for r in fta_rows if not (r["engine"] == "bts" and r["threads"] == 1)]
        new_fta_keys = {(r["size"], r["op"], r["format"], r["engine"], r["threads"]) for r in fta_rows}
        merged_fta = [r for r in old_fta if (r["size"], r["op"], r["format"], r["engine"], r["threads"]) not in new_fta_keys] + fta_rows
        size_ord = {s: i for i, s in enumerate(SIZES)}
        op_ord = {o: i for i, o in enumerate(["startup"] + OPS)}
        fmt_ord = {f: i for i, f in enumerate([""] + FORMATS)}
        eng_ord = {e: i for i, e in enumerate(ENGINES)}
        merged_fta.sort(key=lambda r: (
            0 if r["op"] == "startup" else 1,
            size_ord.get(r["size"], 99),
            op_ord.get(r["op"], 99),
            fmt_ord.get(r["format"], 99),
            eng_ord.get((r["engine"], r["threads"]), 99),
            0 if r["kind"] == "warmup" else 1,
            r["rep"],
        ))
        fta_rows = merged_fta
        startup = {}
        for e, t in ENGINES:
            ms = [r["wall_s"] for r in fta_rows if r["op"] == "startup" and r["engine"] == e
                  and r["threads"] == t and r["kind"] == "timed"]
            if ms:
                startup[(e, t)] = statistics.median(ms)
        if args.skip_inmem:
            mem_rows = old_mem
        else:
            new_mem_keys = {(r["size"], r["kernel"], r["impl"]) for r in mem_rows}
            mem_rows = [r for r in old_mem if (r["size"], r["kernel"], r["impl"]) not in new_mem_keys] + mem_rows
    fta_main = [r for r in fta_rows if r["op"] != "startup"]
    write_csv(RESULTS / "raw_file_to_answer.csv", fta_rows)
    write_csv(RESULTS / "raw_inmem.csv", mem_rows)
    summary = summarize(fta_main, mem_rows)
    write_csv(RESULTS / "summary.csv", summary)
    (RESULTS / "environment.json").write_text(json.dumps(env, indent=2) + "\n")
    write_markdown(RESULTS / "summary.md", env, pins, load_before, load_after, summary, startup, started, finished)
    shutil.rmtree(WORK, ignore_errors=True)
    failed = [r for r in summary if str(r["verified"]).startswith(("FAIL", "MISMATCH"))]
    log(f"done: {len(summary)} summary rows, {len(failed)} failed verification; see {RESULTS / 'summary.md'}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
