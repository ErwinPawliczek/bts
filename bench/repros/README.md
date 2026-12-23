# Compiler Codegen Repros

Minimal standalone benchmarks isolating the remaining single-threaded gap between Blood (`blood build --release`) and `clang++ -O3 -march=native` on Intel Xeon Gold 6244 (pinned to `taskset -c 7`, median of 3 runs after 1 warmup).

## 1. `repro1_vec_write` — Output `Vec<f64>` allocation & write (20M rows)

Compares Blood's two safe ways to produce a 20M-element `Vec<f64>` (`Vec.with_capacity(n)` + `push` vs `Vec.filled(n, 0.0)` + indexed write) against C++ `new double[n]` (uninitialized) + indexed write.

### Build & Run
```bash
cd bench/repros/repro1_vec_write
../../../.toolchain/bin/blood build --release -o /tmp/repro1_blood
clang++ -O3 -march=native repro1.cpp -o /tmp/repro1_cpp
taskset -c 7 /tmp/repro1_blood
taskset -c 7 /tmp/repro1_cpp
```

### Measured (Xeon Gold 6244, `taskset -c 7`, median of 3)
| Variant | Median | Range | Bit-exact check |
|---|---:|---:|---|
| Blood `with_capacity` + `push` | **78 ms** | 78–79 ms | `4730919786647650305` |
| Blood `Vec.filled(n, 0.0)` + `out[i] = ...` | **87 ms** | 86–89 ms | `4730919786647650305` |
| `clang++ -O3 -march=native` (`new double[n]`) | **79 ms** | 79–80 ms | `4730919786647650305` |

`Vec.with_capacity` + `push` matches C++ for sequential output, while `Vec.filled` + indexed write pays ~10% extra for the redundant zero-fill pass and per-iteration bounds check when a kernel needs indexed/out-of-order writes.

## 2. `repro2_vec_struct_mut` — Repeated indexed struct field mutation (20M rows × 1,000 groups)

Compares updating 5 fields of an `Acc` struct inside `Vec<Acc>` via `accs[g].field` per row against C++ binding `Acc& a = accs[gids[i]]`.

### Build & Run
```bash
cd bench/repros/repro2_vec_struct_mut
../../../.toolchain/bin/blood build --release -o /tmp/repro2_blood
clang++ -O3 -march=native repro2.cpp -o /tmp/repro2_cpp
taskset -c 7 /tmp/repro2_blood
taskset -c 7 /tmp/repro2_cpp
```

### Measured (Xeon Gold 6244, `taskset -c 7`, median of 3)
| Variant | Median | Range | Ratio vs C++ |
|---|---:|---:|---:|
| Blood (`accs[g].field`) | **45 ms** | 43–46 ms | **1.50×** |
| `clang++ -O3 -march=native` (`Acc& a = accs[g]`) | **30 ms** | 30–31 ms | 1.00× |

Without a mutable element reference or CSE across repeated `accs[g]` indexing, LLVM sees repeated bounds checks and `Vec` data-pointer reloads on each field access, costing **1.50×** on hot group-by / bar accumulation loops.
