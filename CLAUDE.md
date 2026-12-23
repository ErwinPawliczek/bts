# Blood Time-Series Analytics (bts)

## Environment & Toolchain
- Blood compiler (pinned): ./.toolchain/bin/blood (Blood 0.0.19 #5e13f0cd). NEVER rely on system PATH for blood.
- Blood reference source & docs (exact v0.0.19 commit b834134): ./.ref/blood/
  - Read ./.ref/blood/AGENTS.md and run ./.toolchain/bin/blood guide and ./.toolchain/bin/blood guide std before writing Blood code.
  - Reference packages: ./.ref/blood/pkg/parquet/, ./.ref/blood/pkg/csv/, ./.ref/blood/pkg/arrow/.
  - Previous benchmark kernels: ./.ref/bench/blood_ts/main.blood and ./.ref/bench/cpp/tsbench.cpp.
- Python venv for differential tests & benchmarks: ./.venv/bin/python (duckdb 2.0.1, polars 2.2.0, pyarrow 27.0.0, numpy 2.5.5).

## Hard Rules
- Stay strictly inside this project directory (~/projects/blood-analytics). Do not touch other projects, system files, or run sudo.
- No git remotes, no pushing, no network publishing.
- If you vendor or adapt any code from ./.ref/blood/pkg/parquet or ./.ref/blood/pkg/csv, preserve the upstream MIT license notice and document it in THIRD_PARTY_NOTICES.md and README.md.
- Correctness first: unsorted input must be detected and either sorted (with --sort) or rejected with a clear error — never silently wrong.
- Verify every change with ./.toolchain/bin/blood check and ./.toolchain/bin/blood test.
