"""Randomized differential tests for the Stage 2 `bts` operations.

Generates randomized datasets (nulls in times, keys and values, NaNs, duplicate timestamps,
unmatched keys, interleaved and grouped key layouts, negative/pre-epoch timestamps, empty and
one-row inputs, windows larger than the data), writes each as Parquet (pyarrow, random row-group
sizes) and as CSV (ISO or integer timestamps), runs the `bts` CLI, and checks every output cell
against independent oracles:

- asof:    a bisect reference implementation of the backward rule, itself cross-checked against
           Polars `join_asof` (same last-duplicate tie rule) and, where right timestamps are unique
           per key, DuckDB `ASOF LEFT JOIN`.
- bars:    DuckDB SQL (`arg_min`/`arg_max`/`FILTER`), cross-checked against Polars.
- rolling: DuckDB window functions (`ROWS BETWEEN W-1 PRECEDING AND CURRENT ROW`), cross-checked
           against Polars `rolling_*(min_samples=M).over(key)`.
- groupby: DuckDB `GROUP BY`, cross-checked against Polars.

Also checks unsorted-input rejection (exit 1, message naming side and row) and `--sort`.

Run:  ./.venv/bin/python tests/test_ops_diff.py [-k SUBSTRING] [--seeds N] [--keep] [--no-build]
"""
import argparse
import bisect
import math
import pathlib
import random
import shutil
import subprocess
import sys
import tempfile
import traceback

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from test_io import BTS, ROOT, ensure_built, iso, parse_csv_exact, same_float  # noqa: E402

BASE_US = 1_704_067_200_000_000  # 2024-01-01T00:00:00Z
SIZES = [0, 1, 2, 7, 60, 400, 2500]
KINDS = {"ts": pa.timestamp("us"), "i64": pa.int64(), "f64": pa.float64(), "str": pa.string(), "bool": pa.bool_()}
STATS = {"cases": 0, "cells": 0}


# ------------------------------------------------------------------------------------------------
# Data generation and writing
# ------------------------------------------------------------------------------------------------

class Data:
    """Columns as Python lists with a kind each (`ts` = int microseconds)."""

    def __init__(self, cols):
        self.cols = cols  # {name: (kind, [values or None])}

    def __len__(self):
        return len(next(iter(self.cols.values()))[1]) if self.cols else 0

    def v(self, name):
        return self.cols[name][1]

    def take(self, perm):
        return Data({k: (kind, [vals[i] for i in perm]) for k, (kind, vals) in self.cols.items()})

    def sorted_by_ts(self, ts="ts"):
        vals = self.v(ts)
        perm = sorted(range(len(vals)), key=lambda i: (vals[i] is None, vals[i] if vals[i] is not None else 0))
        return self.take(perm)


def kl(by):
    """Key column names of a `by` argument: False/None -> [], True -> ["k"], a list as is."""
    if by is True:
        return ["k"]
    return list(by) if by else []


def key_tuples(data, by):
    """Per row: the tuple of key values (`(0,)` for every row without keys)."""
    ks = kl(by)
    if not ks:
        return [(0,)] * len(data)
    return list(zip(*[data.v(k) for k in ks]))


def out_of_order(data, by):
    """Whether non-null times decrease (within a key when `by`, null keys forming one key)."""
    last = {}
    keys = key_tuples(data, by)
    for t, k in zip(data.v("ts"), keys):
        if t is None:
            continue
        if k in last and t < last[k]:
            return True
        last[k] = t
    return False


def key_pool(rnd, kind, n):
    if kind == "str":
        return [f"K{rnd.randrange(1000):03d}" for _ in range(n)]
    return [rnd.randrange(-500, 500) for _ in range(n)]


def gen_series(rnd, n, *, key_kind=None, keys=None, p_null_ts=0.0, p_null_key=0.0, p_null_x=0.0,
               p_nan=0.0, p_dup=0.2, start=BASE_US, max_step=3_000_000, layout="interleaved",
               int_price=False, int_vol=True):
    """A time series sorted by time (globally, or per key for layout='grouped')."""
    if keys is None and key_kind:
        keys = sorted(set(key_pool(rnd, key_kind, rnd.randint(1, 8))), key=str)
    kcol = []
    if key_kind:
        kcol = [None if rnd.random() < p_null_key else rnd.choice(keys) for _ in range(n)]
    ts, t = [], start
    for _ in range(n):
        if rnd.random() >= p_dup:
            t += rnd.randint(1, max_step)
        ts.append(t)
    if layout == "grouped" and key_kind:
        # Sorted within each key but not globally: concatenate per-key runs.
        order = sorted(range(n), key=lambda i: (kcol[i] is None, str(kcol[i]), i))
        kcol = [kcol[i] for i in order]
        per = {}
        ts2 = []
        for k in kcol:
            per[k] = per.get(k, start - rnd.randint(0, 10_000_000)) + (0 if rnd.random() < p_dup else rnd.randint(1, max_step))
            ts2.append(per[k])
        ts = ts2
    ts = [None if rnd.random() < p_null_ts else x for x in ts]

    def px():
        if rnd.random() < p_null_x:
            return None
        if not int_price and rnd.random() < p_nan:
            return math.nan
        return rnd.randint(-8000, 8000) if int_price else rnd.randint(-80000, 80000) / 64

    def vol():
        if rnd.random() < p_null_x:
            return None
        if int_vol:
            return rnd.randint(0, 1000)
        return math.nan if rnd.random() < p_nan else rnd.randint(0, 4000) / 8

    cols = {"ts": ("ts", ts)}
    if key_kind:
        cols["k"] = (key_kind, kcol)
    cols["x"] = ("i64" if int_price else "f64", [px() for _ in range(n)])
    cols["vol"] = ("i64" if int_vol else "f64", [vol() for _ in range(n)])
    cols["tag"] = ("str", [f"r{i}" for i in range(n)])
    return Data(cols)


def mk_pool(rnd, kind):
    """A few distinct key values of `kind` (str, i64, ts, bool)."""
    m = rnd.randint(1, 4)
    if kind == "bool":
        return [False, True]
    if kind == "ts":
        return sorted({BASE_US + rnd.randrange(-3, 4) * 86_400_000_000 + rnd.randrange(3) for _ in range(m)})
    if kind == "str":
        return sorted({f"V{rnd.randrange(30)}" for _ in range(m)})
    return sorted({rnd.randrange(-20, 20) for _ in range(m)})


def mk_kinds(rnd, fmt):
    """Kinds of 2-3 key columns (CSV has no timestamp keys: only --ts/--on columns parse as times)."""
    allowed = ["str", "i64", "bool"] + (["ts"] if fmt == "parquet" else [])
    return [rnd.choice(allowed) for _ in range(rnd.choice([2, 2, 3]))]


def null_last(v):
    return (v is None, v if v is not None else 0)


def gen_multi(rnd, n, kinds, *, pools=None, p_null_key=0.05, layout="interleaved", start=BASE_US,
              max_step=3_000_000, p_dup=0.2, p_null_ts=0.0, **kw):
    """`gen_series` plus composite key columns k0, k1, ... of `kinds`; sorted by time globally,
    or (layout='grouped') only within each composite key. Returns (data, key names)."""
    data = gen_series(rnd, n, start=start, max_step=max_step, p_dup=p_dup, **kw)
    names = [f"k{i}" for i in range(len(kinds))]
    pools = pools or [mk_pool(rnd, k) for k in kinds]
    for name, kind, pool in zip(names, kinds, pools):
        data.cols[name] = (kind, [None if rnd.random() < p_null_key else rnd.choice(pool) for _ in range(n)])
    if layout == "grouped":
        keys = key_tuples(data, names)
        order = sorted(range(n), key=lambda i: (tuple(null_last(v) for v in keys[i]), i))
        data = data.take(order)
        per, ts = {}, []
        for key in key_tuples(data, names):
            per[key] = per.get(key, start - rnd.randint(0, 10_000_000)) + (0 if rnd.random() < p_dup else rnd.randint(1, max_step))
            ts.append(per[key])
        data.cols["ts"] = ("ts", ts)
    if p_null_ts:
        data.cols["ts"] = ("ts", [None if rnd.random() < p_null_ts else t for t in data.v("ts")])
    return data, names


def write_parquet(data, path, rnd):
    arrays = {name: pa.array(vals, type=KINDS[kind]) for name, (kind, vals) in data.cols.items()}
    tbl = pa.table(arrays)
    pq.write_table(tbl, path, row_group_size=max(1, rnd.choice([7, 100, 1000, 1 << 20])),
                   compression=rnd.choice(["snappy", "zstd", "none"]))


def write_csv(data, path, ts_mode):
    names = list(data.cols)
    lines = [",".join(names)]
    for i in range(len(data)):
        cells = []
        for name in names:
            kind, vals = data.cols[name]
            v = vals[i]
            if v is None:
                cells.append("")
            elif kind == "ts":
                cells.append(iso(v, "us") if ts_mode == "iso" else str(v))
            elif kind == "f64":
                cells.append("NaN" if math.isnan(v) else repr(float(v)))
            else:
                cells.append(str(v))
        lines.append(",".join(cells))
    pathlib.Path(path).write_text("\n".join(lines) + "\n")


def csv_safe(data):
    """CSV infers types from values: give every non-str column at least one value."""
    for name, (kind, vals) in data.cols.items():
        if vals and all(v is None for v in vals) and kind != "str":
            vals[0] = {"ts": BASE_US, "i64": 1, "f64": 1.5, "bool": True}[kind]
    return data


class Files:
    def __init__(self, tmp):
        self.tmp = tmp
        self.n = 0

    def write(self, data, fmt, rnd):
        """Write `data` in `fmt` ('parquet' or 'csv'); returns (path, extra CLI args)."""
        self.n += 1
        if fmt == "parquet":
            p = self.tmp / f"d{self.n}.parquet"
            write_parquet(data, p, rnd)
            return p, []
        p = self.tmp / f"d{self.n}.csv"
        write_csv(data, p, rnd.choice(["iso", "int"]))
        return p, []


# ------------------------------------------------------------------------------------------------
# Running bts and comparing
# ------------------------------------------------------------------------------------------------

def bts(*args, ok=True):
    p = subprocess.run([str(BTS), *map(str, args)], capture_output=True)
    if ok and p.returncode != 0:
        raise AssertionError(f"bts {' '.join(map(str, args))} -> {p.returncode}: {p.stderr.decode(errors='replace')}")
    return p


def bts_rows(*args):
    rows = parse_csv_exact(bts(*args, "--format", "csv").stdout.decode("utf-8"))
    return rows[0], rows[1:]


def close(a, b, scale=1.0):
    if math.isnan(a) or math.isnan(b):
        return math.isnan(a) and math.isnan(b)
    if math.isinf(a) or math.isinf(b):
        return a == b
    return abs(a - b) <= 1e-9 * max(1.0, abs(a), abs(b), scale)


def check_cell(got, want, kind, ctx, approx=False, scale=1.0):
    STATS["cells"] += 1
    if want is None:
        assert got is None, f"{ctx}: got {got!r}, want null"
        return
    assert got is not None, f"{ctx}: got null, want {want!r}"
    if kind == "ts":
        assert got == iso(want, "us"), f"{ctx}: got {got!r}, want {iso(want, 'us')!r}"
    elif kind == "i64":
        assert got == str(int(want)), f"{ctx}: got {got!r}, want {want!r}"
    elif kind == "bool":
        assert got == ("true" if want else "false"), f"{ctx}: got {got!r}, want {want!r}"
    elif kind == "f64":
        g = float(got)
        ok = close(g, float(want), scale) if approx else same_float(g, float(want))
        assert ok, f"{ctx}: got {got!r}, want {want!r}"
    else:
        assert got == str(want), f"{ctx}: got {got!r}, want {want!r}"


def check_table(header, body, expected, ctx, approx=(), scale=1.0):
    """`expected`: list of (name, kind, values)."""
    STATS["cases"] += 1
    names = [e[0] for e in expected]
    assert header == names, f"{ctx}: header {header} != {names}"
    n = len(expected[0][2]) if expected else 0
    assert len(body) == n, f"{ctx}: {len(body)} rows, want {n}"
    for j, (name, kind, vals) in enumerate(expected):
        for i in range(n):
            check_cell(body[i][j], vals[i], kind, f"{ctx} col {name} row {i}", approx=name in approx, scale=scale)


def nan_to_none(v):
    return None if v is None or (isinstance(v, float) and math.isnan(v)) else v


def equal_vals(a, b, approx=False):
    """Oracle cross-check equality (None/NaN aware)."""
    if len(a) != len(b):
        return False
    for x, y in zip(a, b):
        if x is None or y is None:
            if (x is None) != (y is None):
                return False
        elif isinstance(x, float) or isinstance(y, float):
            if not (close(float(x), float(y), 1e4) if approx else (x == y or (math.isnan(x) and math.isnan(y)))):
                return False
        elif x != y:
            return False
    return True


def arrow_of(data, nan_as_null=False):
    arrays = {}
    for name, (kind, vals) in data.cols.items():
        if kind == "ts":
            arrays[name] = pa.array(vals, pa.int64())
        else:
            vs = [nan_to_none(v) for v in vals] if nan_as_null else vals
            arrays[name] = pa.array(vs, type=KINDS[kind])
    arrays["rn"] = pa.array(list(range(len(data))), pa.int64())
    return pa.table(arrays)


def sql(query, **tables):
    con = duckdb.connect()
    for k, v in tables.items():
        con.register(k, v)
    return con.sql(query).fetchall()


# ------------------------------------------------------------------------------------------------
# asof
# ------------------------------------------------------------------------------------------------

def asof_ref(left, right, by, direction="backward", tol=None):
    """Per left row: the matching right row (input order) with the same key, or -1.
    backward: the last right row with ts <= left ts (last of duplicates); forward: the first with
    ts >= left ts (first of duplicates); nearest: the smallest |distance|, the later time on a
    tie, the last of duplicates. `tol`: drop matches with |distance| > tol."""
    buckets = {}
    rts, rk = right.v("ts"), key_tuples(right, by)
    for j, t in enumerate(rts):
        if t is None or None in rk[j]:
            continue
        b = buckets.setdefault(rk[j], ([], []))
        b[0].append(t)
        b[1].append(j)
    out = []
    lts, lk = left.v("ts"), key_tuples(left, by)
    for i, t in enumerate(lts):
        key = lk[i]
        if t is None or None in key or key not in buckets:
            out.append(-1)
            continue
        ts_list, rows = buckets[key]
        if direction == "forward":
            p = bisect.bisect_left(ts_list, t)
            j = p if p < len(ts_list) else -1
        else:
            p = bisect.bisect_right(ts_list, t)
            j = p - 1
            if direction == "nearest" and p < len(ts_list):
                if j < 0 or ts_list[p] - t <= t - ts_list[j]:
                    j = bisect.bisect_right(ts_list, ts_list[p]) - 1
        if j >= 0 and tol is not None and abs(ts_list[j] - t) > tol:
            j = -1
        out.append(rows[j] if j >= 0 else -1)
    return out


def asof_crosscheck(left, right, by, ref):
    """Cross-check the reference against Polars and (unique right times) DuckDB."""
    ks = kl(by)
    lts, rts = left.v("ts"), right.v("ts")
    if any(t is None for t in lts + rts) or any(None in k for k in key_tuples(left, by) + key_tuples(right, by)):
        return
    if len(left) == 0 or len(right) == 0:
        return
    lp = pl.DataFrame({"ts": lts, "lrn": list(range(len(left))), **{k: left.v(k) for k in ks}})
    rp = pl.DataFrame({"ts": rts, "rrn": list(range(len(right))), **{k: right.v(k) for k in ks}})
    if ks:
        lp = lp.sort(*ks, "ts", maintain_order=True)
        rp = rp.sort(*ks, "ts", maintain_order=True)
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        j = lp.join_asof(rp, on="ts", by=ks or None, strategy="backward")
    got = {r["lrn"]: (-1 if r["rrn"] is None else r["rrn"]) for r in j.iter_rows(named=True)}
    assert [got[i] for i in range(len(left))] == ref, "reference disagrees with polars join_asof"
    keys = key_tuples(right, by)
    if len(set(zip(keys, rts))) == len(rts):
        on = " AND ".join([f"l.{k} = r.{k}" for k in ks] + ["l.ts >= r.ts"])
        rows = sql(f"SELECT l.rn, r.rn FROM l ASOF LEFT JOIN r ON {on} ORDER BY l.rn",
                   l=arrow_of(left), r=arrow_of(right))
        assert [(-1 if r is None else r) for _, r in rows] == ref, "reference disagrees with duckdb ASOF"


def expect_asof(left, right, by, ref):
    exp = [(name, kind, vals) for name, (kind, vals) in left.cols.items()]
    used = set(left.cols)
    for name, (kind, vals) in right.cols.items():
        if name in kl(by):
            continue
        out = name
        while out in used:
            out += "_right"
        used.add(out)
        exp.append((out, kind, [None if j < 0 else vals[j] for j in ref]))
    return exp


def asof_pair(rnd, fmt, by, layout, nl, nr, *, p_dup_left=0.1, p_dup_right=0.4, **kw):
    """Left and right series for asof (key layouts as `gen_series`/`gen_multi`); `by` False, True
    or "multi". The left side has a key value the right side lacks. Returns (left, right, by)."""
    p = dict(p_null_ts=rnd.choice([0, 0.05]), p_null_key=rnd.choice([0, 0.05]), layout=layout)
    if by == "multi":
        kinds = mk_kinds(rnd, fmt)
        pools = [mk_pool(rnd, k) for k in kinds]
        rpools = [list(pl_) for pl_ in pools]
        j = rnd.randrange(len(kinds))
        if len(rpools[j]) > 1:
            rpools[j] = rpools[j][:-1]
        left, names = gen_multi(rnd, nl, kinds, pools=pools, p_dup=p_dup_left, **p, **kw)
        right, _ = gen_multi(rnd, nr, kinds, pools=rpools, p_dup=p_dup_right, start=BASE_US - 5_000_000, **p, **kw)
        return left, right, names
    kk = rnd.choice(["str", "i64"]) if by else None
    keys = sorted(set(key_pool(rnd, kk, rnd.randint(2, 6))), key=str) if by else None
    rkeys = keys[: max(1, len(keys) - 1)] if by else None  # left has a key the right lacks
    left = gen_series(rnd, nl, key_kind=kk, keys=keys, p_dup=p_dup_left, **p, **kw)
    right = gen_series(rnd, nr, key_kind=kk, keys=rkeys, p_dup=p_dup_right, start=BASE_US - 5_000_000, **p, **kw)
    return left, right, by


def asof_case(files, rnd, fmt, by, layout, ctx):
    nl, nr = rnd.choice(SIZES), rnd.choice(SIZES)
    left, right, by = asof_pair(rnd, fmt, by, layout, nl, nr)
    right.cols["v"] = ("f64", [rnd.randint(0, 9999) / 4 for _ in range(nr)])
    if fmt == "csv":
        csv_safe(left)
        csv_safe(right)
    lf, _ = files.write(left, fmt, rnd)
    rf, _ = files.write(right, fmt, rnd)
    ref = asof_ref(left, right, by)
    asof_crosscheck(left, right, by, ref)
    args = ["asof", lf, rf, "--on", "ts"] + (["--by", ",".join(kl(by))] if by else [])
    header, body = bts_rows(*args)
    check_table(header, body, expect_asof(left, right, by, ref), ctx)


def test_asof(files, seeds):
    for seed in range(seeds):
        for fmt in ["parquet", "csv"]:
            for by in [False, True]:
                for layout in (["interleaved", "grouped"] if by else ["interleaved"]):
                    rnd = random.Random(f"asof-{seed}-{fmt}-{by}-{layout}")
                    asof_case(files, rnd, fmt, by, layout, f"asof seed={seed} fmt={fmt} by={by} layout={layout}")


def test_asof_options_and_unsorted(files, seeds):
    for seed in range(seeds):
        rnd = random.Random(f"asof-unsorted-{seed}")
        keys = ["AAPL", "MSFT", "NVDA", "ZZ"]
        left = gen_series(rnd, 300, key_kind="str", keys=keys, p_null_ts=0.05)
        right = gen_series(rnd, 200, key_kind="str", keys=keys[:3], p_dup=0.5)
        right.cols["when"] = right.cols.pop("ts")
        right.cols["v"] = ("i64", [rnd.randint(-99, 99) for _ in range(len(right))])
        # Unsorted right side: rejected naming side and row, accepted with --sort.
        perm = list(range(len(right)))
        rnd.shuffle(perm)
        shuffled = right.take(perm)
        lf, _ = files.write(left, "parquet", rnd)
        rf, _ = files.write(shuffled, rnd.choice(["parquet", "csv"]), rnd)
        args = ["asof", lf, rf, "--on", "ts", "--right-on", "when", "--right-cols", "v,when"]
        p = bts(*args, "--format", "csv", ok=False)
        err = p.stderr.decode()
        assert p.returncode == 1 and "right input is not sorted by 'when'" in err and "row " in err and "--sort" in err, err
        header, body = bts_rows(*args, "--sort")
        srt = shuffled.sorted_by_ts("when")
        ref = asof_ref(left, Data({"ts": srt.cols["when"]}), False)
        exp = [(n, k, v) for n, (k, v) in left.cols.items()]
        exp += [("v", "i64", [None if j < 0 else srt.v("v")[j] for j in ref]),
                ("when", "ts", [None if j < 0 else srt.v("when")[j] for j in ref])]
        check_table(header, body, exp, f"asof --sort seed={seed}")
        # --by with rows out of order inside one key: rejected, then sorted.
        lsh = left.take(list(reversed(range(len(left)))))
        lf2, _ = files.write(lsh, "parquet", rnd)
        rf2, _ = files.write(right, "parquet", rnd)
        args = ["asof", lf2, rf2, "--on", "ts", "--right-on", "when", "--by", "k", "--left-cols", "ts,k,tag", "--right-cols", "v"]
        p = bts(*args, ok=False)
        err = p.stderr.decode()
        assert p.returncode == 1 and "left input is not sorted by 'ts' within key" in err, err
        header, body = bts_rows(*args, "--sort")
        ls = lsh.sorted_by_ts()
        ref = asof_ref(ls, Data({"ts": right.cols["when"], "k": right.cols["k"]}), True)
        exp = [("ts", "ts", ls.v("ts")), ("k", "str", ls.v("k")), ("tag", "str", ls.v("tag")),
               ("v", "i64", [None if j < 0 else right.v("v")[j] for j in ref])]
        check_table(header, body, exp, f"asof --by --sort seed={seed}")


def asof_dir_crosscheck(left, right, by, direction, tol, ref):
    """Cross-check the reference against Polars join_asof(strategy, tolerance) row for row (no null
    times or keys), and against DuckDB on the matched right *time* (backward and forward ASOF joins
    combined in SQL): DuckDB's choice among duplicate right times is not stable (forward usually,
    but not always, takes the first; backward often the first), so it pins match/no-match and the
    matched time, and Polars plus the bisect reference pin the row among duplicates."""
    import warnings
    ks = kl(by)
    lts, rts = left.v("ts"), right.v("ts")
    if len(left) == 0 or len(right) == 0:
        return
    if not (any(t is None for t in lts + rts) or any(None in k for k in key_tuples(left, by) + key_tuples(right, by))):
        lp = pl.DataFrame({"ts": lts, "lrn": list(range(len(left))), **{k: left.v(k) for k in ks}})
        rp = pl.DataFrame({"ts": rts, "rrn": list(range(len(right))), **{k: right.v(k) for k in ks}})
        if ks:
            lp = lp.sort(*ks, "ts", maintain_order=True)
            rp = rp.sort(*ks, "ts", maintain_order=True)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            j = lp.join_asof(rp, on="ts", by=ks or None, strategy=direction, tolerance=tol)
        got = {r["lrn"]: (-1 if r["rrn"] is None else r["rrn"]) for r in j.iter_rows(named=True)}
        assert [got[i] for i in range(len(left))] == ref, f"reference disagrees with polars join_asof {direction} tol={tol}"
    eq = "".join(f"l.{k} = {{a}}.{k} AND " for k in ks)
    keep = f" AND abs(l.ts - {{a}}.ts) <= {tol}" if tol is not None else ""
    bt = f"(b.rn IS NOT NULL{keep.format(a='b')})"
    ft = f"(f.rn IS NOT NULL{keep.format(a='f')})"
    if direction == "backward":
        pick = f"CASE WHEN {bt} THEN b.ts END"
    elif direction == "forward":
        pick = f"CASE WHEN {ft} THEN f.ts END"
    else:
        pick = (f"CASE WHEN f.rn IS NOT NULL AND (b.rn IS NULL OR f.ts - l.ts <= l.ts - b.ts) "
                f"THEN (CASE WHEN {ft} THEN f.ts END) ELSE (CASE WHEN {bt} THEN b.ts END) END")
    q = (f"SELECT l.rn, {pick} FROM l ASOF LEFT JOIN r b ON {eq.format(a='b')}l.ts >= b.ts "
         f"ASOF LEFT JOIN r f ON {eq.format(a='f')}l.ts <= f.ts ORDER BY l.rn")
    rows = sql(q, l=arrow_of(left), r=arrow_of(right))
    want = [None if j < 0 else rts[j] for j in ref]
    assert [t for _, t in rows] == want, f"reference disagrees with duckdb on matched times ({direction}, tol={tol})"


TOLERANCES = {None: None, "0": 0, "3": 3, "2us": 2, "1ms": 1_000, "1s": 1_000_000}


def asof_dir_case(files, rnd, fmt, by, direction, ctx, *, shuffle=False):
    nl, nr = rnd.choice(SIZES), rnd.choice(SIZES)
    # Small steps make exact ties (equal times) and equal distances (t - prev == next - t) common.
    left, right, by = asof_pair(rnd, fmt, by, rnd.choice(["interleaved", "grouped"]), nl, nr, p_dup_left=0.2,
                                p_dup_right=rnd.choice([0.0, 0.4]), max_step=rnd.choice([2, 4, 3_000_000]))
    right.cols["v"] = ("i64", list(range(nr)))
    if fmt == "csv":
        csv_safe(left)
        csv_safe(right)
    tol_text = rnd.choice(list(TOLERANCES))
    tol = TOLERANCES[tol_text]
    src = right
    if shuffle:
        perm = list(range(nr))
        rnd.shuffle(perm)
        src = right.take(perm)
        right = src.sorted_by_ts() if out_of_order(src, by) else src
        right.cols["v"] = src.cols["v"] if right is src else right.cols["v"]
    ref = asof_ref(left, right, by, direction, tol)
    asof_dir_crosscheck(left, right, by, direction, tol, ref)
    lf, _ = files.write(left, fmt, rnd)
    rf, _ = files.write(src, fmt, rnd)
    args = ["asof", lf, rf, "--on", "ts", "--right-cols", "v,ts"] + (["--by", ",".join(kl(by))] if by else [])
    if direction != "backward" or rnd.random() < 0.5:
        args += ["--direction", direction]
    if tol_text is not None:
        args += ["--tolerance", tol_text]
    if shuffle:
        args.append("--sort")
    header, body = bts_rows(*args)
    exp = [(name, kind, vals) for name, (kind, vals) in left.cols.items()]
    exp += [("v", "i64", [None if j < 0 else right.v("v")[j] for j in ref]),
            ("ts_right", "ts", [None if j < 0 else right.v("ts")[j] for j in ref])]
    check_table(header, body, exp, f"{ctx} tol={tol_text}")


def test_asof_direction(files, seeds):
    """asof --direction backward|forward|nearest and --tolerance: exact ties and equal distances,
    duplicate right times, out-of-tolerance nulls, null times/keys, no/one/composite keys."""
    for seed in range(seeds):
        for fmt in ["parquet", "csv"]:
            for by in [False, True, "multi"]:
                for direction in ["backward", "forward", "nearest"]:
                    rnd = random.Random(f"asof-dir-{seed}-{fmt}-{by}-{direction}")
                    asof_dir_case(files, rnd, fmt, by, direction, f"asof {direction} seed={seed} fmt={fmt} by={by}")
        rnd = random.Random(f"asof-dir-sort-{seed}")
        for direction in ["forward", "nearest"]:
            asof_dir_case(files, rnd, "parquet", rnd.choice([False, True]), direction, f"asof {direction} --sort seed={seed}", shuffle=True)
    # Usage errors.
    rnd = random.Random("asof-dir-errors")
    data = gen_series(rnd, 30)
    data.cols["ti"] = ("i64", list(range(30)))
    f, _ = files.write(data, "parquet", rnd)
    for bad in [["--on", "ts", "--direction", "sideways"], ["--on", "ts", "--tolerance", "-5s"], ["--on", "ts", "--tolerance", "5x"],
                ["--on", "ti", "--tolerance", "5s"], ["--on", "ts", "--tolerance", "1ns"]]:
        p = bts("asof", f, f, *bad, ok=False)
        assert p.returncode == 2, (bad, p.returncode, p.stderr)
        assert p.stderr.startswith(b"bts: "), p.stderr


def test_asof_direction_units(files, seeds):
    """--direction/--tolerance between timestamp columns of different units (compared and
    tolerated in the finer unit)."""
    units = list(UNIT_PER_SEC)
    tols = {"0": 0, "2s": 2, "1m": 60, "7": None}
    for seed in range(seeds):
        for direction in ["backward", "forward", "nearest"]:
            rnd = random.Random(f"asof-dir-units-{seed}-{direction}")
            lu, ru = rnd.sample(units, 2)
            fine = lu if UNIT_PER_SEC[lu] >= UNIT_PER_SEC[ru] else ru
            by = rnd.random() < 0.5
            left = unit_series(rnd, rnd.choice(SIZES[1:]), lu, by, 0.1)
            right = unit_series(rnd, rnd.choice(SIZES[1:]), ru, by, 0.3)
            right.cols["v"] = ("i64", list(range(len(right))))
            tol_text = rnd.choice(list(tols))
            tol = 7 if tols[tol_text] is None else tols[tol_text] * UNIT_PER_SEC[fine]

            def scaled(d, unit):
                f = UNIT_PER_SEC[fine] // UNIT_PER_SEC[unit]
                cols = dict(d.cols)
                cols["ts"] = ("ts", [None if t is None else t * f for t in d.v("ts")])
                return Data(cols)
            ls, rs = scaled(left, lu), scaled(right, ru)
            ref = asof_ref(ls, rs, by, direction, tol)
            asof_dir_crosscheck(ls, rs, by, direction, tol, ref)
            paths = []
            for d, unit in ((left, lu), (right, ru)):
                files.n += 1
                path = files.tmp / f"du{files.n}.parquet"
                arrays = {"ts": pa.array(d.v("ts"), pa.timestamp(unit))}
                if by:
                    arrays["k"] = pa.array(d.v("k"), pa.string())
                if "v" in d.cols:
                    arrays["v"] = pa.array(d.v("v"), pa.int64())
                pq.write_table(pa.table(arrays), path)
                paths.append(path)
            header, body = bts_rows("asof", *paths, "--on", "ts", "--direction", direction, "--tolerance", tol_text,
                                    "--right-cols", "v", *(["--by", "k"] if by else []))
            ctx = f"asof units {direction} seed={seed} {lu}->{ru} by={by} tol={tol_text}"
            STATS["cases"] += 1
            want_v = [None if j < 0 else rs.v("v")[j] for j in ref]
            assert [r[-1] for r in body] == [None if v is None else str(v) for v in want_v], ctx
            STATS["cells"] += len(body)


UNIT_PER_SEC = {"s": 1, "ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}


def unit_series(rnd, n, unit, by, p_dup):
    """Sorted times (ints in `unit`, ~1000 s span; nulls, duplicates), keys, and ids."""
    base_ns = 1_704_067_200 * 10**9
    t_ns = sorted(base_ns + rnd.randint(0, 1000 * 10**9) for _ in range(n))
    div = 10**9 // UNIT_PER_SEC[unit]
    ts = []
    for i, v in enumerate(t_ns):
        if i > 0 and rnd.random() < p_dup and ts[-1] is not None:
            ts.append(ts[-1])
        else:
            ts.append(None if rnd.random() < 0.05 else v // div)
    # Nulls between values keep the non-null values sorted.
    cols = {"ts": ("ts", ts)}
    if by:
        cols["k"] = ("str", [None if rnd.random() < 0.03 else rnd.choice(["a", "b", "c"]) for _ in range(n)])
    return Data(cols)


def test_asof_mixed_units(files, seeds):
    """asof between timestamp columns of different units compares (and outputs) the finer unit."""
    units = list(UNIT_PER_SEC)
    for seed in range(seeds):
        for lu in units:
            for ru in units:
                if lu == ru:
                    continue
                rnd = random.Random(f"asof-units-{seed}-{lu}-{ru}")
                by = rnd.random() < 0.5
                fine = lu if UNIT_PER_SEC[lu] >= UNIT_PER_SEC[ru] else ru
                left = unit_series(rnd, rnd.choice(SIZES[1:]), lu, by, 0.1)
                right = unit_series(rnd, rnd.choice(SIZES[1:]), ru, by, 0.3)
                left.cols["id"] = ("i64", list(range(len(left))))
                right.cols["v"] = ("i64", [rnd.randint(-999, 999) for _ in range(len(right))])
                # The reference works on both sides rescaled to the finer unit.
                def scaled(d, unit):
                    f = UNIT_PER_SEC[fine] // UNIT_PER_SEC[unit]
                    cols = dict(d.cols)
                    cols["ts"] = ("ts", [None if t is None else t * f for t in d.v("ts")])
                    return Data(cols)
                ls, rs = scaled(left, lu), scaled(right, ru)
                ref = asof_ref(ls, rs, by)
                asof_crosscheck(ls, rs, by, ref)
                paths = []
                for d, unit in ((left, lu), (right, ru)):
                    files.n += 1
                    path = files.tmp / f"u{files.n}.parquet"
                    arrays = {"ts": pa.array(d.v("ts"), pa.timestamp(unit))}
                    if by:
                        arrays["k"] = pa.array(d.v("k"), pa.string())
                    extra = "id" if "id" in d.cols else "v"
                    arrays[extra] = pa.array(d.v(extra), pa.int64())
                    pq.write_table(pa.table(arrays), path)
                    paths.append(path)
                header, body = bts_rows("asof", *paths, "--on", "ts", *(["--by", "k"] if by else []))
                exp = [("ts", "ts", ls.v("ts"))] + ([("k", "str", ls.v("k"))] if by else []) + [("id", "i64", ls.v("id"))]
                exp += [("ts_right", "ts", [None if j < 0 else rs.v("ts")[j] for j in ref]),
                        ("v", "i64", [None if j < 0 else rs.v("v")[j] for j in ref])]
                ctx = f"asof units seed={seed} {lu}->{ru} by={by}"
                STATS["cases"] += 1
                assert header == [e[0] for e in exp], f"{ctx}: header {header}"
                assert len(body) == len(left), ctx
                for j, (name, kind, vals) in enumerate(exp):
                    for i, want in enumerate(vals):
                        STATS["cells"] += 1
                        got = body[i][j]
                        if want is None:
                            assert got is None, f"{ctx} {name} row {i}: {got!r}"
                        elif kind == "ts":
                            assert got == iso(want, fine), f"{ctx} {name} row {i}: {got!r} != {iso(want, fine)!r}"
                        else:
                            assert got == str(want), f"{ctx} {name} row {i}: {got!r} != {want!r}"
        # Parquet left (ns) against CSV right (ISO text read as the default us).
        rnd = random.Random(f"asof-units-csv-{seed}")
        left = unit_series(rnd, 300, "ns", False, 0.1)
        right = unit_series(rnd, 200, "us", False, 0.3)
        right.cols["v"] = ("i64", [rnd.randint(-999, 999) for _ in range(len(right))])
        files.n += 1
        lp = files.tmp / f"u{files.n}.parquet"
        pq.write_table(pa.table({"ts": pa.array(left.v("ts"), pa.timestamp("ns"))}), lp)
        rp = files.tmp / f"u{files.n}.csv"
        csv_safe(right)
        write_csv(right, rp, "iso")
        rs = Data({"ts": ("ts", [None if t is None else t * 1000 for t in right.v("ts")]), "v": right.cols["v"]})
        ref = asof_ref(left, rs, False)
        header, body = bts_rows("asof", lp, rp, "--on", "ts")
        assert header == ["ts", "ts_right", "v"], header
        for i, j in enumerate(ref):
            t = left.v("ts")[i]
            assert body[i][0] == (None if t is None else iso(t, "ns")), (i, body[i])
            assert body[i][1] == (None if j < 0 else iso(rs.v("ts")[j], "ns")), (i, body[i], j)
            assert body[i][2] == (None if j < 0 else str(rs.v("v")[j])), (i, body[i], j)
    # Scaling that overflows i64 is an error, not a wrapped value.
    d = files.tmp / "overflow"
    d.mkdir(exist_ok=True)
    pq.write_table(pa.table({"ts": pa.array([1, 9_300_000_000], pa.timestamp("s"))}), d / "l.parquet")
    pq.write_table(pa.table({"ts": pa.array([5], pa.timestamp("ns"))}), d / "r.parquet")
    p = bts("asof", d / "l.parquet", d / "r.parquet", "--on", "ts", ok=False)
    err = p.stderr.decode()
    assert p.returncode == 1 and "overflows i64" in err and "left" in err and "9300000000" in err, err


# ------------------------------------------------------------------------------------------------
# bars
# ------------------------------------------------------------------------------------------------

EVERY = {"1s": 1_000_000, "250ms": 250_000, "1m": 60_000_000, "7777": 7777, "1h": 3_600_000_000}


def bars_oracles(data, by, w, has_vol, int_price, int_vol):
    ks = kl(by)
    t = arrow_of(data)
    px = "CAST(x AS DOUBLE)"
    valid = f"x IS NOT NULL AND NOT isnan({px})"
    vvalid = "vol IS NOT NULL" + ("" if int_vol else " AND NOT isnan(vol)")
    kcol = "".join(f", {k}" for k in ks)
    korder = "".join(f", {k} NULLS LAST" for k in ks)
    vol = f", sum(vol) FILTER (WHERE {vvalid})" if has_vol else ""
    q = f"""
        SELECT b{kcol}, arg_min({px}, rn) FILTER (WHERE {valid}), max({px}) FILTER (WHERE {valid}),
               min({px}) FILTER (WHERE {valid}), arg_max({px}, rn) FILTER (WHERE {valid}){vol}, count(*)
        FROM (SELECT *, ts - (((ts % {w}) + {w}) % {w}) AS b FROM t WHERE ts IS NOT NULL)
        GROUP BY b{kcol} ORDER BY b{korder}"""
    duck = sql(q, t=t)
    # Polars cross-check.
    df = pl.from_arrow(t).filter(pl.col("ts").is_not_null())
    df = df.with_columns(b=pl.col("ts") - ((pl.col("ts") % w) + w) % w, xf=pl.col("x").cast(pl.Float64))
    ok = pl.col("xf").is_not_null() & pl.col("xf").is_not_nan()
    vok = pl.col("vol").is_not_null() if int_vol else (pl.col("vol").is_not_null() & pl.col("vol").is_not_nan())
    keys = ["b"] + ks
    aggs = [pl.col("xf").filter(ok).first().alias("o"), pl.col("xf").filter(ok).max().alias("h"),
            pl.col("xf").filter(ok).min().alias("l"), pl.col("xf").filter(ok).last().alias("c"),
            pl.col("vol").filter(vok).sum().alias("v"), pl.col("vol").filter(vok).count().alias("vn"),
            pl.len().alias("n")]
    g = df.group_by(keys, maintain_order=True).agg(aggs).sort(keys, nulls_last=True)
    polars_rows = []
    for r in g.iter_rows(named=True):
        row = [r["b"]] + [r[k] for k in ks] + [r["o"], r["h"], r["l"], r["c"]]
        if has_vol:
            row.append(r["v"] if r["vn"] > 0 else None)
        row.append(r["n"])
        polars_rows.append(tuple(row))
    assert len(duck) == len(polars_rows), "duckdb and polars disagree on bar count"
    for a, b in zip(duck, polars_rows):
        assert equal_vals(list(a), list(b), approx=True), f"duckdb {a} != polars {b}"
    return duck


def keyed_series(rnd, fmt, by, n, **kw):
    """`gen_series` with one key column `k` (by True), none (False), or 2-3 mixed-type key
    columns (by "multi"). Returns (data, by) with `by` a bool or the key names."""
    if by == "multi":
        return gen_multi(rnd, n, mk_kinds(rnd, fmt), **kw)
    kk = rnd.choice(["str", "i64"]) if by else None
    return gen_series(rnd, n, key_kind=kk, **kw), by


def bars_case(files, rnd, fmt, by, ctx, *, sort_shuffle=False):
    int_price = rnd.random() < 0.25
    int_vol = rnd.random() < 0.5
    start = rnd.choice([BASE_US, -86_400_000_000 * 3 - 123_457])  # include pre-epoch times
    data, by = keyed_series(rnd, fmt, by, rnd.choice(SIZES), p_null_ts=rnd.choice([0, 0.05]),
                            p_null_key=0.05, p_null_x=0.1, p_nan=0.1, start=start,
                            layout=rnd.choice(["interleaved", "grouped"]), int_price=int_price, int_vol=int_vol,
                            max_step=rnd.choice([20_000, 3_000_000]))
    ks = kl(by)
    if fmt == "csv":
        csv_safe(data)
    every = rnd.choice(list(EVERY))
    w = EVERY[every]
    has_vol = rnd.random() < 0.7
    src = data
    if sort_shuffle:
        perm = list(range(len(data)))
        rnd.shuffle(perm)
        src = data.take(perm)
        data = src.sorted_by_ts()
    f, _ = files.write(src, fmt, rnd)
    args = ["bars", f, "--ts", "ts", "--every", every, "--price", "x"]
    args += ["--volume", "vol"] if has_vol else []
    args += ["--by", ",".join(ks)] if ks else []
    if sort_shuffle and out_of_order(src, by):
        p = bts(*args, ok=False)
        assert p.returncode == 1 and "input is not sorted by 'ts'" in p.stderr.decode(), p.stderr.decode()
    if sort_shuffle:
        args.append("--sort")
    header, body = bts_rows(*args)
    duck = bars_oracles(data, by, w, has_vol, int_price, int_vol)
    cols = list(zip(*duck)) if duck else [[] for _ in range(7 + len(ks) + has_vol)]
    exp = [("bucket", "ts", list(cols[0]))]
    c = 1
    for k in ks:
        exp.append((k, data.cols[k][0], list(cols[c])))
        c += 1
    for name in ["open", "high", "low", "close"]:
        exp.append((name, "f64", list(cols[c])))
        c += 1
    if has_vol:
        exp.append(("volume", "i64" if int_vol else "f64", list(cols[c])))
        c += 1
    exp.append(("count", "i64", list(cols[c])))
    check_table(header, body, exp, ctx, approx=("volume",), scale=1e5)


def test_bars(files, seeds):
    for seed in range(seeds):
        for fmt in ["parquet", "csv"]:
            for by in [False, True]:
                rnd = random.Random(f"bars-{seed}-{fmt}-{by}")
                bars_case(files, rnd, fmt, by, f"bars seed={seed} fmt={fmt} by={by}")


def test_bars_unsorted(files, seeds):
    for seed in range(seeds):
        for by in [False, True]:
            rnd = random.Random(f"bars-unsorted-{seed}-{by}")
            bars_case(files, rnd, rnd.choice(["parquet", "csv"]), by, f"bars --sort seed={seed} by={by}", sort_shuffle=True)


# ------------------------------------------------------------------------------------------------
# rolling
# ------------------------------------------------------------------------------------------------

def rolling_oracles(data, by, w, mp, int_x):
    ks = kl(by)
    t = arrow_of(data, nan_as_null=True)
    part = f"PARTITION BY {', '.join(ks)} " if ks else ""
    xv = "CAST(x AS DOUBLE)"
    q = f"""
        SELECT CASE WHEN count(xv) OVER win >= {mp} THEN sum(xv) OVER win END,
               CASE WHEN count(xv) OVER win >= {mp} THEN avg(xv) OVER win END,
               CASE WHEN count(xv) OVER win >= {mp} THEN min(xv) OVER win END,
               CASE WHEN count(xv) OVER win >= {mp} THEN max(xv) OVER win END
        FROM (SELECT *, {xv} AS xv FROM t)
        WINDOW win AS ({part}ORDER BY rn ROWS BETWEEN {w - 1} PRECEDING AND CURRENT ROW)
        ORDER BY rn"""
    duck = sql(q, t=t)
    df = pl.from_arrow(t).with_columns(xf=pl.col("x").cast(pl.Float64))

    def roll(e):
        return e.over(ks) if ks else e

    p = df.select(
        roll(pl.col("xf").rolling_sum(window_size=w, min_samples=mp)).alias("s"),
        roll(pl.col("xf").rolling_mean(window_size=w, min_samples=mp)).alias("m"),
        roll(pl.col("xf").rolling_min(window_size=w, min_samples=mp)).alias("lo"),
        roll(pl.col("xf").rolling_max(window_size=w, min_samples=mp)).alias("hi"),
    )
    pr = list(p.iter_rows())
    assert len(pr) == len(duck)
    for a, b in zip(duck, pr):
        assert equal_vals(list(a), list(b), approx=True), f"duckdb {a} != polars {b}"
    return duck


def rolling_case(files, rnd, fmt, by, ctx, *, shuffle=False):
    n = rnd.choice(SIZES)
    int_x = rnd.random() < 0.2
    data, by = keyed_series(rnd, fmt, by, n, p_null_key=0.05, p_null_x=rnd.choice([0, 0.1]),
                            p_nan=rnd.choice([0, 0.1]), int_price=int_x, layout=rnd.choice(["interleaved", "grouped"]))
    if fmt == "csv":
        csv_safe(data)
    w = rnd.choice([1, 2, 3, 10, 64, n + 10])
    mp = rnd.choice([1, 1, 2, 5]) if w >= 5 else 1
    ops = ["sum", "mean", "min", "max"]
    rnd.shuffle(ops)
    src = data
    use_ts = shuffle or rnd.random() < 0.5
    if shuffle:
        perm = list(range(n))
        rnd.shuffle(perm)
        src = data.take(perm)
        # --sort reorders only input that is out of order (per key with --by).
        data = src.sorted_by_ts() if out_of_order(src, by) else src
    f, _ = files.write(src, fmt, rnd)
    args = ["rolling", f, "--col", "x", "--window", w, "--ops", ",".join(ops), "--keep", "tag,x"]
    args += ["--by", ",".join(kl(by))] if by else []
    args += ["--ts", "ts"] if use_ts else []
    args += ["--min-periods", mp] if mp != 1 or rnd.random() < 0.3 else []
    if shuffle:
        if out_of_order(src, by):
            p = bts(*args, ok=False)
            assert p.returncode == 1 and "input is not sorted by 'ts'" in p.stderr.decode(), p.stderr.decode()
        args.append("--sort")
    header, body = bts_rows(*args)
    duck = rolling_oracles(data, by, w, mp, int_x)
    cols = list(zip(*duck)) if duck else [[], [], [], []]
    res = {"sum": cols[0], "mean": cols[1], "min": cols[2], "max": cols[3]}
    exp = [("tag", "str", data.v("tag")), ("x", "i64" if int_x else "f64", data.v("x"))]
    exp += [(f"x_rolling_{op}", "f64", list(res[op])) for op in ops]
    check_table(header, body, exp, f"{ctx} w={w} mp={mp}", approx=("x_rolling_sum", "x_rolling_mean"), scale=1e4)


PERIODS = {"1s": 1_000_000, "250ms": 250_000, "1m": 60_000_000, "7777us": 7777, "3h": 10_800_000_000}
ROLL_OPS = ["sum", "mean", "min", "max", "count"]


def rolling_time_oracles(data, by, w, mp):
    """Per row (input order): sum, mean, min, max, count over [ts - w, ts] (peers included), null
    below `mp` valid values and for null times. DuckDB RANGE over TIMESTAMP with an INTERVAL,
    cross-checked against Polars rolling(closed="both", group_by=keys)."""
    ks = kl(by)
    t = arrow_of(data, nan_as_null=True)
    part = f"PARTITION BY {', '.join(ks)} " if ks else ""
    cnt = "count(xv) OVER win"
    q = f"""
        SELECT rn, CASE WHEN {cnt} >= {mp} THEN sum(xv) OVER win END, CASE WHEN {cnt} >= {mp} THEN avg(xv) OVER win END,
               CASE WHEN {cnt} >= {mp} THEN min(xv) OVER win END, CASE WHEN {cnt} >= {mp} THEN max(xv) OVER win END,
               CASE WHEN {cnt} >= {mp} THEN {cnt} END
        FROM (SELECT *, CAST(x AS DOUBLE) AS xv, make_timestamp(ts) AS tt FROM t WHERE ts IS NOT NULL)
        WINDOW win AS ({part}ORDER BY tt RANGE BETWEEN INTERVAL '{w} microseconds' PRECEDING AND CURRENT ROW)"""
    duck = {r[0]: r[1:] for r in sql(q, t=t)}
    df = (pl.from_arrow(t).filter(pl.col("ts").is_not_null())
          .with_columns(xf=pl.col("x").cast(pl.Float64), tt=pl.col("ts").cast(pl.Datetime("us"))))
    df = df.sort(*ks, "tt", maintain_order=True) if ks else df
    r = df.rolling(index_column="tt", period=f"{w}us", closed="both", group_by=ks or None).agg(
        pl.col("xf").sum().alias("s"), pl.col("xf").mean().alias("m"), pl.col("xf").min().alias("lo"),
        pl.col("xf").max().alias("hi"), pl.col("xf").count().alias("c"))
    assert len(r) == len(df)
    # Polars emits groups in its own order; peers (same key and time) share one window, so a
    # result is identified by (keys..., time).
    by_key = {}
    for row in r.iter_rows(named=True):
        by_key[tuple(row[k] for k in ks) + (row["tt"],)] = (row["s"], row["m"], row["lo"], row["hi"], row["c"])
    for d in df.iter_rows(named=True):
        rn = d["rn"]
        row = by_key[tuple(d[k] for k in ks) + (d["tt"],)]
        c = row[4]
        want = tuple(None for _ in row) if c < mp or c == 0 else row
        assert equal_vals(list(duck[rn]), list(want), approx=True), f"duckdb {duck[rn]} != polars {want} (rn {rn})"
    nulls = (None,) * 5
    return [duck.get(i, nulls) for i in range(len(data))]


def rolling_time_case(files, rnd, fmt, by, ctx, *, shuffle=False):
    n = rnd.choice(SIZES)
    int_x = rnd.random() < 0.2
    data, by = keyed_series(rnd, fmt, by, n, p_null_key=0.05, p_null_ts=rnd.choice([0, 0.05]),
                            p_null_x=rnd.choice([0, 0.1]), p_nan=rnd.choice([0, 0.1]), int_price=int_x,
                            p_dup=rnd.choice([0.0, 0.2, 0.5]), max_step=rnd.choice([20_000, 3_000_000, 600_000_000]),
                            layout=rnd.choice(["interleaved", "grouped"]))
    if fmt == "csv":
        csv_safe(data)
    period = rnd.choice(list(PERIODS))
    w = PERIODS[period]
    mp = rnd.choice([1, 1, 2, 4])
    ops = list(ROLL_OPS)
    rnd.shuffle(ops)
    ops = ops[: rnd.randint(1, 5)]
    src = data
    if shuffle:
        perm = list(range(n))
        rnd.shuffle(perm)
        src = data.take(perm)
        data = src.sorted_by_ts() if out_of_order(src, by) else src
    f, _ = files.write(src, fmt, rnd)
    args = ["rolling", f, "--col", "x", "--window", period, "--ts", "ts", "--ops", ",".join(ops), "--keep", "tag,x"]
    args += ["--by", ",".join(kl(by))] if by else []
    args += ["--min-periods", mp] if mp != 1 or rnd.random() < 0.3 else []
    if shuffle:
        if out_of_order(src, by):
            p = bts(*args, ok=False)
            assert p.returncode == 1 and "input is not sorted by 'ts'" in p.stderr.decode(), p.stderr.decode()
        args.append("--sort")
    header, body = bts_rows(*args)
    res = rolling_time_oracles(data, by, w, mp)
    cols = list(zip(*res)) if res else [[]] * 5
    byop = dict(zip(ROLL_OPS, cols))
    exp = [("tag", "str", data.v("tag")), ("x", "i64" if int_x else "f64", data.v("x"))]
    exp += [(f"x_rolling_{op}", "i64" if op == "count" else "f64", list(byop[op])) for op in ops]
    check_table(header, body, exp, f"{ctx} period={period} mp={mp}", approx=("x_rolling_sum", "x_rolling_mean"), scale=1e4)


def test_rolling_time(files, seeds):
    """Time windows [t - W, t] (--window DUR --ts): no/one/composite keys, duplicate and null
    times, gaps, null and NaN values, min periods, unsorted input with --sort."""
    for seed in range(seeds):
        for fmt in ["parquet", "csv"]:
            for by in [False, True, "multi"]:
                rnd = random.Random(f"rolling-time-{seed}-{fmt}-{by}")
                rolling_time_case(files, rnd, fmt, by, f"rolling time seed={seed} fmt={fmt} by={by}")
        for by in [False, True, "multi"]:
            rnd = random.Random(f"rolling-time-unsorted-{seed}-{by}")
            rolling_time_case(files, rnd, rnd.choice(["parquet", "csv"]), by, f"rolling time --sort seed={seed} by={by}", shuffle=True)
    # A time window needs a timestamp column; row-window min periods stay bounded.
    rnd = random.Random("rolling-time-errors")
    data = gen_series(rnd, 20)
    data.cols["ti"] = ("i64", list(range(20)))
    f, _ = files.write(data, "parquet", rnd)
    for bad in [["--window", "5m"], ["--window", "5m", "--ts", "ti"], ["--window", "-5m", "--ts", "ts"], ["--window", "5q", "--ts", "ts"],
                ["--window", "0s", "--ts", "ts"], ["--window", "1s", "--ts", "ts", "--min-periods", "0"]]:
        p = bts("rolling", f, "--col", "x", "--ops", "sum", *bad, ok=False)
        assert p.returncode == 2, (bad, p.returncode, p.stderr)
    header, body = bts_rows("rolling", f, "--col", "x", "--ops", "count", "--window", "1h", "--ts", "ts", "--min-periods", "50")
    assert all(r[-1] is None for r in body), body


def test_rolling(files, seeds):
    for seed in range(seeds):
        for fmt in ["parquet", "csv"]:
            for by in [False, True]:
                rnd = random.Random(f"rolling-{seed}-{fmt}-{by}")
                rolling_case(files, rnd, fmt, by, f"rolling seed={seed} fmt={fmt} by={by}")


def test_rolling_unsorted_and_errors(files, seeds):
    for seed in range(seeds):
        for by in [False, True]:
            rnd = random.Random(f"rolling-unsorted-{seed}-{by}")
            rolling_case(files, rnd, rnd.choice(["parquet", "csv"]), by, f"rolling --sort seed={seed} by={by}", shuffle=True)
    rnd = random.Random("rolling-errors")
    f, _ = files.write(gen_series(rnd, 5), "parquet", rnd)
    for bad in [["--window", "0"], ["--window", "3", "--min-periods", "4"], ["--window", "3", "--min-periods", "0"]]:
        p = bts("rolling", f, "--col", "x", "--ops", "sum", *bad, ok=False)
        assert p.returncode == 2, (bad, p.returncode, p.stderr)


# ------------------------------------------------------------------------------------------------
# groupby
# ------------------------------------------------------------------------------------------------

def groupby_oracles(data, int_x, ks=("k",)):
    """Rows (keys..., sum, count, mean, min, max) per group in key order, nulls last."""
    ks = list(ks)
    nk = len(ks)
    t = arrow_of(data, nan_as_null=True)
    kc = ", ".join(ks)
    order = ", ".join(f"{k} NULLS LAST" for k in ks)
    duck = sql(f"SELECT {kc}, sum(x), count(x), avg(x), min(x), max(x) FROM t GROUP BY {kc} ORDER BY {order}", t=t)
    g = (pl.from_arrow(t).group_by(ks)
         .agg(pl.col("x").sum().alias("s"), pl.col("x").count().alias("c"), pl.col("x").mean().alias("m"),
              pl.col("x").min().alias("lo"), pl.col("x").max().alias("hi"))
         .sort(ks, nulls_last=True))
    pr = [(*r[:nk], r[nk] if r[nk + 1] > 0 else None, *r[nk + 1:]) for r in g.iter_rows()]
    assert len(pr) == len(duck), "duckdb and polars disagree on group count"
    for a, b in zip(duck, pr):
        assert equal_vals(list(a), list(b), approx=True), f"duckdb {a} != polars {b}"
    return duck


def test_groupby(files, seeds):
    for seed in range(seeds):
        for fmt in ["parquet", "csv"]:
            for kk in ["i64", "str"]:
                rnd = random.Random(f"groupby-{seed}-{fmt}-{kk}")
                int_x = rnd.random() < 0.4
                n = rnd.choice(SIZES + [20000])
                keys = sorted(set(key_pool(rnd, kk, rnd.choice([1, 5, 50, 3000]))), key=str)
                data = gen_series(rnd, n, key_kind=kk, keys=keys, p_null_key=rnd.choice([0, 0.05]),
                                  p_null_x=rnd.choice([0, 0.1, 0.9]), p_nan=0.1, int_price=int_x)
                if fmt == "csv":
                    csv_safe(data)
                f, _ = files.write(data, fmt, rnd)
                ops = ["sum", "count", "mean", "min", "max"]
                rnd.shuffle(ops)
                ops = ops[: rnd.randint(1, 5)]
                header, body = bts_rows("groupby", f, "--by", "k", "--col", "x", "--ops", ",".join(ops))
                duck = groupby_oracles(data, int_x)
                cols = list(zip(*duck)) if duck else [[]] * 6
                res = {"sum": cols[1], "count": cols[2], "mean": cols[3], "min": cols[4], "max": cols[5]}
                vk = "i64" if int_x else "f64"
                kinds = {"sum": vk, "count": "i64", "mean": "f64", "min": vk, "max": vk}
                exp = [("k", kk, list(cols[0]))] + [(f"x_{op}", kinds[op], list(res[op])) for op in ops]
                check_table(header, body, exp, f"groupby seed={seed} fmt={fmt} key={kk} n={n}",
                            approx=("x_sum", "x_mean"), scale=1e6)


# ------------------------------------------------------------------------------------------------
# bucket (general time-bucket aggregates)
# ------------------------------------------------------------------------------------------------

ALL_AGGS = ["sum", "count", "mean", "min", "max", "first", "last"]
AGGS_BY_KIND = {"f64": ALL_AGGS, "i64": ALL_AGGS, "str": ["count", "min", "max", "first", "last"],
                "bool": ["count", "min", "max", "first", "last"], "ts": ["count", "min", "max", "first", "last"]}


def agg_out_kind(op, kind):
    return "i64" if op == "count" else "f64" if op == "mean" else kind


def agg_oracles(data, group_keys, specs, *, where="", derived=""):
    """Per group (ordered by `group_keys`, nulls last): one value per (op, col) spec, null/NaN
    values skipped, first/last by row number. DuckDB, cross-checked against Polars. `derived` adds
    SQL columns (and the same names must be computable in Polars by the caller via `pl_derived`)."""
    t = arrow_of(data)
    sel = []
    for op, col in specs:
        kind = data.cols[col][0]
        valid = f"{col} IS NOT NULL" + (f" AND NOT isnan({col})" if kind == "f64" else "")
        expr = {"sum": f"sum({col})", "count": f"count({col})", "mean": f"avg({col})", "min": f"min({col})",
                "max": f"max({col})", "first": f"arg_min({col}, rn)", "last": f"arg_max({col}, rn)"}[op]
        sel.append(f"{expr} FILTER (WHERE {valid})")
    gk = ", ".join(group_keys)
    order = ", ".join(f"{k} NULLS LAST" for k in group_keys)
    duck = sql(f"SELECT {gk}, {', '.join(sel)} FROM (SELECT *{derived} FROM t {where}) GROUP BY {gk} ORDER BY {order}", t=t)
    return t, duck


def bucket_polars(t, w, ks, specs, kinds):
    df = pl.from_arrow(t).filter(pl.col("ts").is_not_null())
    df = df.with_columns(b=pl.col("ts") - ((pl.col("ts") % w) + w) % w)
    keys = ["b"] + ks
    aggs = []
    for j, (op, col) in enumerate(specs):
        ok = pl.col(col).is_not_null()
        if kinds[col] == "f64":
            ok = ok & pl.col(col).is_not_nan()
        e = pl.col(col).filter(ok)
        aggs.append({"sum": e.sum(), "count": e.count(), "mean": e.mean(), "min": e.min(), "max": e.max(),
                     "first": e.first(), "last": e.last()}[op].alias(f"a{j}"))
        aggs.append(e.count().alias(f"n{j}"))
    g = df.group_by(keys, maintain_order=True).agg(aggs).sort(keys, nulls_last=True)
    rows = []
    for r in g.iter_rows(named=True):
        row = [r[k] for k in keys]
        for j, (op, _) in enumerate(specs):
            row.append(None if op == "sum" and r[f"n{j}"] == 0 else r[f"a{j}"])
        rows.append(tuple(row))
    return rows


def bucket_case(files, rnd, fmt, by, ctx, *, sort_shuffle=False):
    int_x = rnd.random() < 0.3
    start = rnd.choice([BASE_US, -86_400_000_000 * 2 - 777])
    data, by = keyed_series(rnd, fmt, by, rnd.choice(SIZES), p_null_ts=rnd.choice([0, 0.05]), p_null_key=0.05,
                            p_null_x=0.1, p_nan=0.1, start=start, layout=rnd.choice(["interleaved", "grouped"]),
                            int_price=int_x, int_vol=rnd.random() < 0.5, max_step=rnd.choice([20_000, 3_000_000]))
    n = len(data)
    ks = kl(by)
    spool = ["a", "B", "zz", "a b"] + ([""] if fmt == "parquet" else [])
    data.cols["s"] = ("str", [None if rnd.random() < 0.1 else rnd.choice(spool) for _ in range(n)])
    data.cols["flag"] = ("bool", [None if rnd.random() < 0.1 else rnd.random() < 0.5 for _ in range(n)])
    if fmt == "parquet":
        data.cols["seen"] = ("ts", [None if rnd.random() < 0.1 else BASE_US + rnd.randrange(-10**9, 10**9) for _ in range(n)])
    if fmt == "csv":
        csv_safe(data)
    kinds = {name: kind for name, (kind, _) in data.cols.items()}
    cands = [(op, col) for col in ["x", "vol", "s", "flag", "seen", "tag"] if col in kinds for op in AGGS_BY_KIND[kinds[col]]]
    rnd.shuffle(cands)
    specs = cands[: rnd.randint(1, len(cands))]
    every = rnd.choice(list(EVERY))
    w = EVERY[every]
    src = data
    if sort_shuffle:
        perm = list(range(n))
        rnd.shuffle(perm)
        src = data.take(perm)
        data = src.sorted_by_ts()
    f, _ = files.write(src, fmt, rnd)
    args = ["bucket", f, "--ts", "ts", "--every", every]
    # Specs split over 1-3 repeated --agg options.
    cuts = sorted(rnd.sample(range(1, len(specs)), min(len(specs) - 1, rnd.randint(0, 2)))) if len(specs) > 1 else []
    for a, b in zip([0] + cuts, cuts + [len(specs)]):
        args += ["--agg", ",".join(f"{op}:{col}" for op, col in specs[a:b])]
    args += ["--by", ",".join(ks)] if ks else []
    if sort_shuffle and out_of_order(src, by):
        p = bts(*args, ok=False)
        assert p.returncode == 1 and "input is not sorted by 'ts'" in p.stderr.decode(), p.stderr.decode()
    if sort_shuffle:
        args.append("--sort")
    header, body = bts_rows(*args)
    t, duck = agg_oracles(data, ["b"] + ks, specs, where="WHERE ts IS NOT NULL",
                          derived=f", ts - (((ts % {w}) + {w}) % {w}) AS b")
    pol = bucket_polars(t, w, ks, specs, kinds)
    assert len(duck) == len(pol), f"{ctx}: duckdb and polars disagree on bucket count"
    for a, b in zip(duck, pol):
        assert equal_vals(list(a), list(b), approx=True), f"{ctx}: duckdb {a} != polars {b}"
    cols = list(zip(*duck)) if duck else [[] for _ in range(1 + len(ks) + len(specs))]
    exp = [("bucket", "ts", list(cols[0]))] + [(k, kinds[k], list(cols[1 + j])) for j, k in enumerate(ks)]
    approx = []
    for j, (op, col) in enumerate(specs):
        name = f"{col}_{op}"
        exp.append((name, agg_out_kind(op, kinds[col]), list(cols[1 + len(ks) + j])))
        if op == "mean" or (op == "sum" and kinds[col] == "f64"):
            approx.append(name)
    check_table(header, body, exp, f"{ctx} specs={specs}", approx=tuple(approx), scale=1e5)


def test_bucket(files, seeds):
    for seed in range(seeds):
        for fmt in ["parquet", "csv"]:
            for by in [False, True, "multi"]:
                rnd = random.Random(f"bucket-{seed}-{fmt}-{by}")
                bucket_case(files, rnd, fmt, by, f"bucket seed={seed} fmt={fmt} by={by}")
        for by in [False, True, "multi"]:
            rnd = random.Random(f"bucket-unsorted-{seed}-{by}")
            bucket_case(files, rnd, rnd.choice(["parquet", "csv"]), by, f"bucket --sort seed={seed} by={by}", sort_shuffle=True)


def test_groupby_agg(files, seeds):
    """groupby --agg: every op on every column type, single and composite keys."""
    for seed in range(seeds):
        for fmt in ["parquet", "csv"]:
            rnd = random.Random(f"groupby-agg-{seed}-{fmt}")
            n = rnd.choice(SIZES + [3000])
            data, by = keyed_series(rnd, fmt, rnd.choice([True, "multi"]), n, p_null_key=0.05, p_null_x=0.1, p_nan=0.1,
                                    int_price=rnd.random() < 0.4)
            ks = kl(by)
            data.cols["s"] = ("str", [None if rnd.random() < 0.1 else rnd.choice(["a", "B", "zz"]) for _ in range(n)])
            data.cols["flag"] = ("bool", [None if rnd.random() < 0.1 else rnd.random() < 0.5 for _ in range(n)])
            if fmt == "csv":
                csv_safe(data)
            kinds = {name: kind for name, (kind, _) in data.cols.items()}
            cands = [(op, col) for col in ["x", "vol", "s", "flag", "ts"] for op in AGGS_BY_KIND[kinds[col]]
                     if not (col == "ts" and fmt == "csv")]
            rnd.shuffle(cands)
            specs = cands[: rnd.randint(1, 12)]
            f, _ = files.write(data, fmt, rnd)
            header, body = bts_rows("groupby", f, "--by", ",".join(ks), "--agg", ",".join(f"{op}:{col}" for op, col in specs))
            _, duck = agg_oracles(data, ks, specs)
            cols = list(zip(*duck)) if duck else [[] for _ in range(len(ks) + len(specs))]
            exp = [(k, kinds[k], list(cols[j])) for j, k in enumerate(ks)]
            approx = []
            for j, (op, col) in enumerate(specs):
                name = f"{col}_{op}"
                exp.append((name, agg_out_kind(op, kinds[col]), list(cols[len(ks) + j])))
                if op == "mean" or (op == "sum" and kinds[col] == "f64"):
                    approx.append(name)
            check_table(header, body, exp, f"groupby --agg seed={seed} fmt={fmt} specs={specs}", approx=tuple(approx), scale=1e6)


def groupby_multi_case(files, rnd, fmt, ctx):
    int_x = rnd.random() < 0.4
    n = rnd.choice(SIZES + [5000])
    data, ks = gen_multi(rnd, n, mk_kinds(rnd, fmt), p_null_key=rnd.choice([0, 0.05, 0.3]),
                         p_null_x=rnd.choice([0, 0.1, 0.9]), p_nan=0.1, int_price=int_x)
    if fmt == "csv":
        csv_safe(data)
    f, _ = files.write(data, fmt, rnd)
    ops = ["sum", "count", "mean", "min", "max"]
    rnd.shuffle(ops)
    ops = ops[: rnd.randint(1, 5)]
    header, body = bts_rows("groupby", f, "--by", ",".join(ks), "--col", "x", "--ops", ",".join(ops))
    duck = groupby_oracles(data, int_x, ks)
    nk = len(ks)
    cols = list(zip(*duck)) if duck else [[]] * (nk + 5)
    res = dict(zip(["sum", "count", "mean", "min", "max"], cols[nk:]))
    vk = "i64" if int_x else "f64"
    kinds = {"sum": vk, "count": "i64", "mean": "f64", "min": vk, "max": vk}
    exp = [(k, data.cols[k][0], list(cols[j])) for j, k in enumerate(ks)]
    exp += [(f"x_{op}", kinds[op], list(res[op])) for op in ops]
    check_table(header, body, exp, f"{ctx} keys={[data.cols[k][0] for k in ks]} n={n}", approx=("x_sum", "x_mean"), scale=1e6)


def test_multikey(files, seeds):
    """Composite --by keys: 2-3 key columns mixing str/i64/timestamp/bool with nulls, in asof,
    bars, rolling and groupby (sorted and unsorted inputs)."""
    for seed in range(seeds):
        for fmt in ["parquet", "csv"]:
            rnd = random.Random(f"multikey-{seed}-{fmt}")
            for layout in ["interleaved", "grouped"]:
                asof_case(files, rnd, fmt, "multi", layout, f"asof multikey seed={seed} fmt={fmt} layout={layout}")
            bars_case(files, rnd, fmt, "multi", f"bars multikey seed={seed} fmt={fmt}")
            rolling_case(files, rnd, fmt, "multi", f"rolling multikey seed={seed} fmt={fmt}")
            groupby_multi_case(files, rnd, fmt, f"groupby multikey seed={seed} fmt={fmt}")
        rnd = random.Random(f"multikey-unsorted-{seed}")
        bars_case(files, rnd, "parquet", "multi", f"bars multikey --sort seed={seed}", sort_shuffle=True)
        rolling_case(files, rnd, "parquet", "multi", f"rolling multikey --sort seed={seed}", shuffle=True)


# ------------------------------------------------------------------------------------------------

def test_cli_help_usage_and_output(files, seeds):
    p = bts("--help")
    assert b"asof LEFT RIGHT" in p.stdout and b"groupby FILE" in p.stdout and b"bucket FILE" in p.stdout
    for cmd in ["info", "head", "asof", "bars", "bucket", "rolling", "groupby"]:
        for form in ([cmd, "--help"], [cmd, "-h"], ["help", cmd]):
            p = bts(*form)
            assert p.stdout.startswith(f"usage: bts {cmd}".encode()), (form, p.stdout[:80])
    rnd = random.Random("cli")
    data = gen_series(rnd, 50, key_kind="str")
    f, _ = files.write(data, "parquet", rnd)
    usage_errors = [
        ["bogus"], ["asof", f], ["asof", f, f], ["bars", f, "--ts", "ts", "--price", "x"],
        ["bars", f, "--ts", "ts", "--every", "5q", "--price", "x"], ["rolling", f, "--col", "x", "--ops", "sum"],
        ["rolling", f, "--col", "x", "--window", "3", "--ops", "median"], ["groupby", f, "--by", "k", "--col", "x"],
        ["groupby", f, "--by", "k", "--col", "x", "--ops", "sum", "--sort"], ["bars", f, "--format", "json"],
        ["rolling", f, "--col", "x", "--window", "2", "--ops", "sum", "--sort"],
        ["groupby", f, "--by", "k", "--col", "x", "--ops", "sum", "-o", "x.csv", "--format", "table"],
        ["bucket", f, "--ts", "ts", "--every", "1s"], ["bucket", f, "--ts", "ts", "--every", "1s", "--agg", "sum"],
        ["bucket", f, "--ts", "ts", "--every", "1s", "--agg", "median:x"],
        ["bucket", f, "--ts", "ts", "--every", "1s", "--agg", "sum:x", "--agg", "sum:x"],
        ["bucket", f, "--ts", "ts", "--agg", "sum:x"], ["groupby", f, "--by", "k", "--agg", "sum:"],
        ["groupby", f, "--by", "k", "--ops", "sum", "--agg", "sum:x"], ["groupby", f, "--by", "k,k", "--agg", "sum:x"],
    ]
    for args in usage_errors:
        p = bts(*args, ok=False)
        assert p.returncode == 2, (args, p.returncode, p.stderr)
        assert p.stderr.startswith(b"bts: "), p.stderr
    for args, needle in [(["groupby", f, "--by", "nope", "--col", "x", "--ops", "sum"], b"column 'nope' not found"),
                         (["groupby", f, "--by", "x", "--col", "k", "--ops", "sum"], b"key column 'x' is f64"),
                         (["bars", f, "--ts", "k", "--every", "1s", "--price", "x"], b"time column 'k' is str"),
                         (["bucket", f, "--ts", "ts", "--every", "1s", "--agg", "sum:tag"], b"sum needs a numeric column"),
                         (["groupby", f, "--by", "k", "--agg", "mean:ts"], b"mean needs a numeric column")]:
        p = bts(*args, ok=False)
        assert p.returncode == 1 and needle in p.stderr, (args, p.stderr)
    # -o writes the same CSV as stdout; table format renders with a footer.
    out = files.tmp / "g.csv"
    args = ["groupby", f, "--by", "k", "--col", "x", "--ops", "sum,count"]
    bts(*args, "-o", out)
    assert out.read_bytes() == bts(*args, "--format", "csv").stdout
    table = bts(*args).stdout.decode()
    assert "x_sum" in table and "rows x 3 columns]" in table, table


def arrow_cell_text(v, typ):
    """bts CSV text of an Arrow value of type `typ` (None for null)."""
    if v is None:
        return None
    if pa.types.is_timestamp(typ):
        return iso(v, typ.unit)
    if pa.types.is_boolean(typ):
        return "true" if v else "false"
    return str(v)


def test_parquet_output(files, seeds):
    """Every operation's `-o out.parquet` result, read by Polars and DuckDB, equals its CSV output."""
    for seed in range(seeds):
        rnd = random.Random(f"pq-out-{seed}")
        kk = rnd.choice(["str", "i64"])
        data = gen_series(rnd, rnd.choice(SIZES), key_kind=kk, p_null_ts=0.03, p_null_key=0.05, p_null_x=0.1, p_nan=0.05)
        f, _ = files.write(data, "parquet", rnd)
        queries = [
            ["asof", f, f, "--on", "ts", "--by", "k", "--right-cols", "x,vol,tag"],
            ["bars", f, "--ts", "ts", "--every", rnd.choice(["1s", "1m", "250ms"]), "--price", "x", "--volume", "vol", "--by", "k"],
            ["rolling", f, "--col", "x", "--window", str(rnd.randint(1, 9)), "--ops", "sum,mean,min,max", "--by", "k"],
            ["groupby", f, "--by", "k", "--col", rnd.choice(["x", "vol"]), "--ops", "sum,count,mean,min,max"],
            ["bucket", f, "--ts", "ts", "--every", rnd.choice(["1s", "1m"]), "--by", "k",
             "--agg", "sum:vol,mean:x,first:x,last:tag,min:ts,max:tag,count:x"],
            ["groupby", f, "--by", "k", "--agg", "first:ts,last:x,max:tag,sum:vol"],
        ]
        for q in queries:
            header, body = bts_rows(*q)
            out = files.tmp / f"pqout{seed}_{q[0]}.parquet"
            bts(*q, "-o", out, "--compression", rnd.choice(["snappy", "none"]))
            con = duckdb.connect()
            readers = {"polars": pl.read_parquet(out).to_arrow(),
                       "duckdb": con.sql(f"SELECT * FROM read_parquet('{out}')").arrow().read_all()}
            con.close()
            for reader, tbl in readers.items():
                ctx = f"parquet output seed={seed} {q[0]} via {reader}"
                STATS["cases"] += 1
                assert tbl.column_names == header, f"{ctx}: {tbl.column_names} != {header}"
                assert tbl.num_rows == len(body), f"{ctx}: {tbl.num_rows} rows != {len(body)}"
                for j, name in enumerate(header):
                    col = tbl.column(name)
                    typ = col.type
                    vals = col.cast(pa.int64()).to_pylist() if pa.types.is_timestamp(typ) else col.to_pylist()
                    for i, v in enumerate(vals):
                        STATS["cells"] += 1
                        got, want = arrow_cell_text(v, typ), body[i][j]
                        if pa.types.is_floating(typ) and got is not None and want is not None:
                            assert same_float(float(want), v), f"{ctx}: {name}[{i}] {v!r} != {want!r}"
                        else:
                            assert got == want, f"{ctx}: {name}[{i}] {got!r} != {want!r}"


TESTS = [test_asof, test_asof_options_and_unsorted, test_asof_mixed_units, test_asof_direction, test_asof_direction_units, test_parquet_output, test_bars, test_bars_unsorted, test_rolling,
         test_rolling_unsorted_and_errors, test_rolling_time, test_groupby, test_multikey, test_bucket, test_groupby_agg,
         test_cli_help_usage_and_output]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("-k", default="")
    ap.add_argument("--seeds", type=int, default=8)
    ap.add_argument("--keep", action="store_true", help="keep the temporary directory")
    ap.add_argument("--no-build", action="store_true")
    args = ap.parse_args()
    ensure_built(args.no_build)
    scratch = ROOT / "bench" / "tmp"
    scratch.mkdir(parents=True, exist_ok=True)
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="bts-ops-", dir=scratch))
    failed = 0
    selected = [fn for fn in TESTS if args.k in fn.__name__]
    try:
        files = Files(tmp)
        for fn in selected:
            before = STATS["cases"]
            try:
                fn(files, args.seeds)
                print(f"ok    {fn.__name__} ({STATS['cases'] - before} cases)")
            except Exception:
                failed += 1
                print(f"FAIL  {fn.__name__}")
                traceback.print_exc(limit=4)
    finally:
        if args.keep:
            print(f"kept {tmp}")
        else:
            shutil.rmtree(tmp, ignore_errors=True)
    print(f"{len(selected) - failed}/{len(selected)} passed ({STATS['cases']} differential cases, {STATS['cells']} cells checked)")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
