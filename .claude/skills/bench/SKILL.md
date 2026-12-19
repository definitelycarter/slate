---
name: bench
description: Use when running, adding, or interpreting benchmarks in this repo. Also use when opening a PR, to decide whether it needs the needs-bench label. Covers the label workflow, the affected-bench map, manual before/after runs, noise thresholds, and the full-sweep release check.
---

# Benchmarks in slate

Benchmarks are **requested by label**, not run on every change. When opening a PR, look up its files in the map and add `needs-bench` only if that selects at least one benchmark (§2). Run benchmarks by hand only for urgent cases (§3).

**Never benchmark while anything else is building or testing on the machine.** It ruins the numbers for both. Check first, and wait if this prints anything:

```bash
pgrep -ax 'cargo|rustc'
```

## 1. What benches exist

| Crate            | Harness      | Features needed   | What it measures                                     |
|------------------|--------------|-------------------|------------------------------------------------------|
| `slate-db`       | `find`       | `bench-internals` | Mongo-style finds: scans, indexes, sorts, projection |
| `slate-db`       | `query`      | `bench-internals` | SQL queries, compound indexes, UDFs                  |
| `slate-db`       | `distinct`   | `bench-internals` | Distinct, indexed and not                            |
| `slate-db`       | `vector`     | `bench-internals` | Vector kNN at each stored width                      |
| `slate-db`       | `write`      | `bench-internals` | Every write path, with and without hooks             |
| `slate-executor` | `nodes`      | `bench-internals` | Each plan node in isolation                          |
| `slate-eval`     | `apply`      | none              | UPDATE apply step                                    |
| `slate-sql`      | `sql`        | none              | Lex, parse and execute one query                     |
| `slate-rawbson`  | `scan`       | none              | Raw BSON field lookup                                |
| `slate-engine`   | `engine`     | none              | KV layer: records, index sync, scans                 |
| `slate-store`    | `memory`     | `memory` (default) | Memory backend                                      |
| `slate-store`    | `redb`       | `redb`            | redb backend                                         |
| `slate-store`    | `rocks`      | `rocksdb`         | RocksDB backend (slow to compile)                    |
| `slate-store`    | `durability` | `rocksdb,redb`    | Commit cost per durability level (slow to compile)   |

Run a single harness:

```bash
cargo bench -p <crate> --bench <name> [--features <features>]
```

Naming a harness without its features is an error, but a bare `cargo bench` **silently skips** every harness whose features are off. See §7 for the full command.

## 2. The map and the label

`tools/bench/map.toml` maps changed files to harnesses; its header explains the matching rules. In short:

- Docs-only changes run nothing. So do tests, examples, CI files, and the CLI and binding sources, which no benchmark compiles.
- Unrecognised code, `Cargo.lock`, any `Cargo.toml`, and toolchain changes run everything.
- RocksDB harnesses run only for RocksDB changes or a full run.

When opening a PR, look up its files:

```bash
git diff --no-renames --name-only origin/main...HEAD | tools/bench/run.py --select
```

Unless that prints `nothing`, add the label:

```bash
gh pr edit <number> --add-label needs-bench
```

If you expect an effect that the map misses, fix the map in the same PR. `bench-done` means the commit named in the results was benchmarked. If the map selects a benchmark for later commits, swap the label back to `needs-bench`.

### Run the labelled PRs on demand

`tools/bench/run.py` does this without Claude. It needs `gh` to be logged in.

```bash
tools/bench/run.py --dry-run   # measure and print, but post nothing
tools/bench/run.py             # benchmark every labelled PR and post results
tools/bench/run.py --pr 4      # only PR 4, which still needs the label
tools/bench/run.py --full      # main against the last release; posts nothing
```

It can take hours, so run it detached. It uses the map from the checkout it runs in, so update `main` first:

```bash
setsid nohup tools/bench/run.py > target/bench.md 2> target/bench.log &
```

- **Measuring:** each PR's merge base with main is compared with the PR's latest commit, in alternating order for three rounds, plus one more run of the old build. Noise is the widest gap between runs of the old build. A slowdown is flagged only if it is over 10% and over the noise. Each benchmark process is pinned to the last core (`taskset`) and, on Linux where `setarch` works, run with ASLR off (`setarch <arch> -R`, see §4); the report says which ("ASLR off" or "ASLR on"). Elsewhere it runs unchanged.
- **Busy machine:** it exits with code 75 if another run holds the lock, or if cargo or rustc is running. If a build starts later, it discards the run that was disturbed and waits up to an hour.
- **Results:** it saves each report in `target/bench-runner/reports/`, then comments on the PR and swaps `needs-bench` for `bench-done`. If the PR gained commits meanwhile, it keeps `needs-bench`.
- **Benchmark failures:** it keeps `needs-bench`, comments once per commit, and exits with code 1.
- **GitHub failures:** it retries for about 15 minutes, then exits with code 1 without commenting. The next run posts the saved report instead of measuring again, if the PR's commit and merge base are unchanged.
- **After a dry run,** a normal run posts the saved report too. Delete the report to measure again. Once a report is posted, adding `needs-bench` again always measures again.
- **Forks** are skipped, because their code would run on this machine.
- **Full runs** use the last release tag (`v1.2.3` or `1.2.3`). Until there is one, they use the commit in `tools/bench/baseline-commit`. They include RocksDB.
- **Leftovers:** it removes its own worktrees, even when stopped with `kill`. After a crash or `kill -9`, look for leftovers with `git worktree list`, under `target/bench-runner/`.

### Compare two commits, or run only some benchmarks

`--compare OLD NEW` benchmarks two local commits (branches, tags or hashes) with the same alternating schedule and report as a PR. It fetches nothing and calls no GitHub API: it prints the report and saves it in `target/bench-runner/reports/compare-*.md`. Without `--bench`, the map picks harnesses from the files changed between the two commits, as for a PR.

With `--compare` or `--full`, three options narrow the run. They are refused with `--pr` and with no mode, so a labelled PR is never marked `bench-done` from a partial run.

```bash
tools/bench/run.py --compare main my-branch                       # what the map selects
tools/bench/run.py --compare main my-branch --bench slate-db/find # only this harness; repeat for more
tools/bench/run.py --compare main HEAD --bench find --filter 'sort/' --quick
tools/bench/run.py --full --bench slate-db/write                  # main against the release, one harness
```

- `--bench HARNESS`: a harness id (`slate-db/find`), or a bare bench name (`find`) when only one crate has it. Names are checked against the current checkout; a harness missing from either commit is listed under "Not compared". To run what the map gives some files, pass each id `--select` prints.
- `--filter REGEX`: criterion's own filter, passed to every harness run. Only cases whose id matches are measured. A harness where nothing matches is skipped as soon as a run finds no matching case, and listed under "Not compared"; the other harnesses still run. Without a filter, a harness that produces no results is still an error.
- `--quick`: two alternating rounds (`old new new old`), 4 runs instead of 7. Noise is still measured, from two old runs instead of four, so it is less reliable.
- The report says what was narrowed. Comparing a commit with itself (`--compare HEAD HEAD --bench find`) is an A/A run: every change is noise.

The lock and the busy-machine checks apply as for PRs.

After changing the script or the map, run `python3 -m unittest discover tools/bench`.

## 3. Manual before/after, for urgent cases

Use this when a result can't wait for the label, such as a suspected regression in a fix that must merge now. Pick harnesses from the map. `tools/bench/run.py --compare` (§2) does the steps below for you, with alternating runs and a noise estimate; do them by hand only when you need criterion's own output.

Use criterion's `--save-baseline` to compare two commits. Share criterion's results folder between the two worktrees, but **never share a target directory**: cargo can't tell the two copies apart and may run the old binary for both.

```bash
export CRITERION_HOME=$PWD/target/criterion

# In a worktree at the merge base with main
cargo bench -p <crate> --bench <name> -- --save-baseline before

# In the worktree with your change
cargo bench -p <crate> --bench <name> -- --baseline before
```

Criterion prints a colored diff per benchmark group. The number that matters is the **change in mean time** with the confidence interval.

Capture the diff output (or screenshot it for `roadmap/`) so it's preserved beyond the terminal session — criterion overwrites baselines on the next run.

## 4. Reading the numbers

- **< 5% change**: noise. Re-run once before believing it. Criterion's own variance is 1-3%.
- **5-10%**: real, but only worth surfacing if the bench is on a documented hot path.
- **> 10%**: real and material. Mention in the commit body. If regressing, surface to the user before committing — do not commit a > 10% regression without explicit acknowledgement.
- **Confidence interval crosses zero**: not significant, regardless of mean.

When a number is material (regression *or* improvement > ~10% on a documented bench), include it in the commit body:

```
scan 20k rows: 142ms → 98ms (-31%)
```

Don't pad commit bodies with bench numbers when nothing meaningfully moved.

### Between-run noise: why an "A/A" can show big regressions

Criterion is extremely precise **within a single process** — its per-run confidence intervals are routinely ~0.1%. But the number it labels "regressed/improved" compares *this* run to a *previous* run — i.e. **across two process launches** — and that gap is far larger. In practice an **A/A test — the same binary run twice, with zero code change — routinely flags "regressed" on many benchmarks** (we've measured 6 of 9, up to +8%).

So before trusting any delta, measure your **noise floor**:

```bash
# True A/A: build once, run twice, NO recompile between → any delta is pure noise.
# On Linux, prefix both with `setarch -R` (ASLR off, see below) for a floor that
# is about the code, not the address layout one process happened to draw.
cargo bench -p <crate> --bench <name> -- --save-baseline aa1 <filter>
cargo bench -p <crate> --bench <name> -- --baseline   aa1 <filter>   # deltas = the floor
```

Only believe a code-change delta that **exceeds the A/A floor** for that bench. Criterion's default `noise_threshold` is **1%**, well below the real floor — which is why its "Performance has regressed" verdict over-fires. Read the change% and apply the §4 thresholds yourself; the label lies.

### What makes a bench noisy (three sources)

- **Layout / core-migration** — hits small, cheap, sub-50µs benches hardest (fixed per-process overhead and cache placement dominate a tiny measurement). Recompiling reshuffles code layout; the scheduler bounces the thread across cores. **Fix: pin one core** — on Linux, `taskset -c 3 cargo bench …` (no macOS equivalent). In testing this roughly halved the worst small-case A/A swing (`project_identity/100`: +8.2% → +3.7%).
- **Allocation / memory state** — hits benches dominated by per-iteration heap churn (e.g. cloning a big input *inside* `b.iter`). Swings ±10% and **pinning does NOT help** (it's allocator/page/THP state, not the CPU). **Fix: take the allocation out of the timed region** with `iter_batched(|| input.clone(), |inp| …, BatchSize::SmallInput)` so you time only the work, not the `clone`. Beware **subtraction baselines** (`marginal = transform − passthrough`): if the baseline is pure allocation, its ±10% contaminates *every* marginal measured against it.
- **Address-space layout (ASLR)** — every process gets random code, heap and stack addresses, so the same binary sometimes lands in a layout that is slower in **every** case at once. Hits millisecond scans as much as tiny cases, and neither pinning nor bench-code changes help: the timed work is already clean. Sign: one run slower across the whole harness. On the Pi 5, `slate-db/query`'s `query_sql/*` and `query_string_equals/full_scan/*` spread 3–16% over A/A runs with ASLR on (up to 1 run in 4 slow, pinned or not), and 0.3–1.3% over 12 runs with it off. **Fix on Linux: run with ASLR off.** `tools/bench/run.py` does this itself (§2); for a manual A/A or before/after, use `setarch -R cargo bench …`. It fixes one layout per build, so a code change can still move numbers by moving layout; only trust a delta well above the floor.

### Compare only same-build runs

The change% is "this run vs. whatever ran last under this exact benchmark ID" in `CRITERION_HOME` — even if that previous run was a different branch, **a different feature set**, or a different compile. Cross-build comparisons are meaningless: a `--features rocksdb,redb` build vs a `default` build shows double-digit "regressions" in the *unrelated* memory backend purely from codegen/layout. Always pair `--baseline` against a `--save-baseline` taken on the *same* build/branch/feature-set.

## 5. README numbers

`README.md` quotes specific bench results. If a change moves any of those numbers materially, update the README **in the same commit** (precedent: `52d64db`). Don't let README drift from reality across commits.

## 6. Adding a new benchmark

1. Add the bench file under the relevant crate's `benches/` directory.
2. Register it in that crate's `Cargo.toml`:

   ```toml
   [[bench]]
   name = "your_bench"
   harness = false
   ```

3. Add a row to the "What benches exist" table above, and add the harness to the matching rules in `tools/bench/map.toml`.
4. Run it once on `main` and save the baseline so future before/after runs have something to compare to.

A new bench should measure one specific operation. If you find yourself wanting to add five `bench_*` functions to one file, split it — easier to interpret diffs and easier to skip irrelevant ones.

## 7. Periodic full sweep

Run the full suite:

- Before tagging a release.
- After a large refactor that touched cross-cutting code (encoding, error types, trait signatures).
- Any time the map felt ambiguous and you want a sanity check.

```bash
cargo bench --workspace --bench '*' \
  --features slate-db/bench-internals,slate-executor/bench-internals,slate-store/redb,slate-store/rocksdb
```

This is very slow, and it compiles RocksDB. Don't put it in a pre-commit hook. To compare main with the last release instead, use `tools/bench/run.py --full` (§2).

## 8. Failure modes to avoid

- Benchmarking every commit by hand instead of labelling the PR.
- Benchmarking while another build or test is running.
- Assuming a bare `cargo bench` ran everything — it skips feature-gated harnesses without saying so.
- Trusting a single sub-5% delta — re-run before believing it.
- Updating README numbers in a separate commit from the change that moved them.
- Including bench numbers in commit bodies when they didn't materially move (noise).
