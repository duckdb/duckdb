# PR benchmark gates

The regular runtime checks run as two parallel jobs:

| Job | Manifest | Threads |
| --- | --- | --- |
| Execution | `pr_tpch.csv` | 4 |
| Execution | `pr_execution.csv` | 2 |
| Parser | `pr_parser.csv` | 2 |
| Parser | `pr_local_io.csv` | 2 |

Each manifest has its own regression decision. Both manifests in a job run even
when the first fails. Sampling and thresholds come from the existing regression
runner.

The runner alternates the base and PR binaries in batches of five timed runs.
`pr_parser.csv` uses `--batch-size 1`: runner speed on CI drifts by 2–3x over
a few seconds, and parser benchmarks start fast enough for one timed run per invocation.

Select workloads with baseline medians around 50–300 ms on the CI runner,
preferably 100–200 ms. The current selection contains 17 benchmarks, based on CI
run 46877846703. Revalidate timing and variance when changing runner hardware.
The range guides selection; it never filters a PR's measurements.

The full SQL suites are migrated to `duckdblabs/duckdb-benchmark`, where they run
through the CLI and record historical results. Full Micro and Parser history is
deferred. Their selected cases still run here.

Keep the full manifests and benchmark definitions for local use, the existing
Fivetran job, and the compiler, LTO, memory-safety, and all-benchmark workflows.
Binary size, storage size, and plan-cost checks remain in Regression Tests.
