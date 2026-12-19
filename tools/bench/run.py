#!/usr/bin/env python3
"""Benchmark open PRs labelled `needs-bench`, or compare two commits locally.

    tools/bench/run.py               benchmark every labelled PR and post results
    tools/bench/run.py --pr 4        only PR 4 (it still needs the label)
    tools/bench/run.py --dry-run     measure and print, but post nothing
    tools/bench/run.py --full        main against the last release tag; posts nothing
    tools/bench/run.py --compare OLD NEW
                                     two local commits; posts nothing, fetches nothing
    tools/bench/run.py --select      read file paths on stdin, print what they need

With --compare or --full, narrow the run:

    --bench slate-db/find            only this harness (repeat for more; `find` works
                                     when the name is unique)
    --filter REGEX                   only cases whose name matches (criterion's filter)
    --quick                          two rounds instead of three and a half

Needs git, cargo and Python 3.13, and an authenticated `gh` for PRs. Map: map.toml.

Exit codes: 0 done or nothing to do, 1 something failed, 75 machine busy (try
again later).
"""

import argparse
import contextlib
import dataclasses
import fcntl
import functools
import json
import os
import platform
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
import tomllib
import uuid
from pathlib import Path, PurePosixPath

HERE = Path(__file__).resolve().parent
MAP_FILE = HERE / "map.toml"
BASELINE_FILE = HERE / "baseline-commit"

NEEDS, DONE = "needs-bench", "bench-done"
THRESHOLD = 0.10
# One trailing old run on top of three alternating rounds, so the old build is
# measured at the start, middle and end of the session.
SCHEDULE = ("old", "new", "new", "old", "old", "new", "old")
# For a quick look: two alternating rounds, so each side still runs twice and
# the noise is still measured.
QUICK_SCHEDULE = ("old", "new", "new", "old")
# Shorter than criterion's 3 s + 5 s: seven runs say more than one long one.
CRITERION_ARGS = ["--bench", "--noplot", "--warm-up-time", "1", "--measurement-time", "3"]
BUILD_TOOLS = {"cargo", "rustc"}
IDLE_WAIT_SECS = 3600
MAX_COMMENT = 60_000  # GitHub's limit is 65,536
RETRY_SECS = 900
ATTEMPT_SECS = 60  # one GitHub call
FETCH_SECS = 180  # one git fetch


class BenchError(Exception):
    """This comparison failed; the PR should hear about it."""


class GitHubError(BenchError):
    """GitHub couldn't be reached or refused. The benchmarks didn't fail."""


class NoMatch(BenchError):
    """A harness ran, but `--filter` matched none of its cases."""


class Busy(Exception):
    """Something else is using the machine; nobody's PR is at fault."""


def log(message):
    print(f"[{time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


def run(*args, cwd, env=None, stdin=None, timeout=None):
    """Run a command and return its stdout, or raise BenchError with its output."""
    name = " ".join(args[:3])
    pipe = subprocess.PIPE
    with subprocess.Popen(
        args,
        cwd=cwd,
        env=env,
        stdin=pipe if stdin is not None else subprocess.DEVNULL,
        stdout=pipe,
        stderr=pipe,
        text=True,
        start_new_session=True,
    ) as process:
        try:
            out, err = process.communicate(stdin, timeout)
        except BaseException as error:
            stop_group(process)
            if isinstance(error, subprocess.TimeoutExpired):
                raise BenchError(f"`{name}` took longer than {timeout} seconds") from None
            raise
    if process.returncode != 0:
        tail = (err.strip() or out.strip())[-3000:]
        raise BenchError(f"`{name}` exited with {process.returncode}:\n{tail}")
    return out


def stop_group(process):
    """Stop a command and its helpers, which would otherwise hold its pipes open.

    Ask first: git removes its lock files on SIGTERM, but can't on SIGKILL.
    """
    with contextlib.suppress(ProcessLookupError):
        os.killpg(process.pid, signal.SIGTERM)
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(timeout=5)
        os.killpg(process.pid, signal.SIGKILL)


def retry(attempt):
    """Call `attempt` until it works, for about RETRY_SECS."""
    deadline = time.monotonic() + RETRY_SECS
    delay = 5
    while True:
        try:
            return attempt()
        except BenchError as error:
            if time.monotonic() + delay > deadline:
                raise GitHubError(str(error)) from error
            log(f"retrying in {delay}s: {error}")
        time.sleep(delay)
        delay = min(delay * 2, 60)


# ── Selection ───────────────────────────────────────────────


@dataclasses.dataclass(frozen=True, order=True)
class Harness:
    crate: str
    name: str
    features: tuple = ()

    @property
    def id(self):
        return f"{self.crate}/{self.name}"


def load_rules(path=MAP_FILE):
    with open(path, "rb") as f:
        rules = tomllib.load(f)["rule"]
    for rule in rules:
        if rule["run"] != "all" and not isinstance(rule["run"], list):
            raise BenchError(f"map: `run` must be \"all\" or a list, not {rule['run']!r}")
    return rules


def harnesses(tree):
    """Every `[[bench]]` target in a source tree, by id."""
    out = run("cargo", "metadata", "--no-deps", "--format-version", "1", cwd=tree)
    return {
        h.id: h
        for package in json.loads(out)["packages"]
        for target in package["targets"]
        if "bench" in target["kind"]
        for h in [Harness(package["name"], target["name"], tuple(target.get("required-features", ())))]
    }


def check_map(rules, known):
    named = {h for rule in rules if rule["run"] != "all" for h in rule["run"]}
    if missing := sorted(named - set(known)):
        raise BenchError(f"map names benchmarks that don't exist: {', '.join(missing)}")


def select(rules, files):
    """Harness ids needed by `files`, or "all". First matching rule wins per file."""
    chosen = set()
    for file in files:
        path = PurePosixPath(file)
        needs = next(
            (r["run"] for r in rules if any(path.full_match(p) for p in r["paths"])),
            "all",
        )
        if needs == "all":
            return "all"
        chosen.update(needs)
    return chosen


def resolve(names, known):
    """Harness ids for `--bench` names: `crate/bench`, or a bench name if unique."""
    ids = set()
    for name in names:
        if name in known:
            ids.add(name)
            continue
        matches = sorted(h for h in known if h.split("/", 1)[1] == name)
        if len(matches) == 1:
            ids.update(matches)
        elif matches:
            raise BenchError(f"`{name}` is ambiguous: {', '.join(matches)}")
        else:
            raise BenchError(f"no benchmark `{name}`; known: {', '.join(sorted(known))}")
    return ids


@dataclasses.dataclass(frozen=True)
class Limits:
    """What `--bench`, `--filter` and `--quick` narrowed. The default narrows nothing."""

    benches: frozenset = frozenset()
    filter: str | None = None
    schedule: tuple = SCHEDULE

    def criterion_args(self):
        return [*CRITERION_ARGS, self.filter] if self.filter else CRITERION_ARGS

    def describe(self):
        parts = []
        if self.benches:
            parts.append(f"only {', '.join(sorted(self.benches))}")
        if self.filter:
            parts.append(f"only cases matching `{self.filter}`")
        if self.schedule != SCHEDULE:
            parts.append(f"a quick schedule of {len(self.schedule)} runs")
        return "; ".join(parts)


# ── The machine ─────────────────────────────────────────────


def build_running():
    for comm in Path("/proc").glob("[0-9]*/comm"):
        with contextlib.suppress(OSError):  # the process has just exited
            if comm.read_text().strip() in BUILD_TOOLS:
                return True
    return False


@contextlib.contextmanager
def locked(path):
    with open(path, "w") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Busy("another benchmark run holds the lock") from None
        yield


def launcher(system, machine, which, cpus, setarch_works):
    """The command prefix for a benchmark binary, and whether it turns ASLR off.

    Pins to the last core when `taskset` exists. On Linux with a working
    `setarch`, also turns address-space randomization off: otherwise each
    process draws its own code, heap and stack addresses, and some draws are
    slower in every case at once, which shows up as between-run noise.
    """
    prefix = []
    aslr_off = False
    if system == "Linux" and which("setarch") and setarch_works(machine):
        prefix = ["setarch", machine, "-R"]
        aslr_off = True
    if which("taskset"):
        prefix += ["taskset", "-c", str(cpus - 1)]
    return prefix, aslr_off


def setarch_works(machine):
    """`setarch` can be refused (by a container's seccomp, say): try it once."""
    try:
        run("setarch", machine, "-R", "true", cwd=".")
    except (BenchError, OSError):
        return False
    return True


@functools.cache
def this_machine():
    """`launcher` for this machine, worked out once per process."""
    return launcher(platform.system(), platform.machine(), shutil.which, os.cpu_count(), setarch_works)


def run_quietly(args, cwd, env, name=None):
    """Run a benchmark binary, or return False if a build started alongside it."""
    with tempfile.TemporaryFile("w+") as output:
        process = subprocess.Popen(args, cwd=cwd, env=env, stdout=output, stderr=output)
        try:
            while True:
                try:
                    code = process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    code = None
                if build_running():
                    return False
                if code is not None:
                    break
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
        if code != 0:
            output.seek(0)
            name = name or Path(args[0]).name
            raise BenchError(f"`{name}` exited with {code}:\n{output.read()[-3000:]}")
    return True


def measure(binary, cwd, results, env, criterion_args=CRITERION_ARGS):
    """One run of one harness: {case: median ns}. Waits out other builds."""
    prefix, _ = this_machine()
    deadline = time.monotonic() + IDLE_WAIT_SECS
    while True:
        while build_running():
            if time.monotonic() > deadline:
                raise Busy(f"other builds kept running for {IDLE_WAIT_SECS // 60} minutes")
            time.sleep(10)
        shutil.rmtree(results, ignore_errors=True)
        command = [*prefix, binary, *criterion_args]
        if run_quietly(command, cwd, env | {"CRITERION_HOME": str(results)}, Path(binary).name):
            break
        log("  another build started; discarding this run and waiting")
    cases = {}
    for file in results.rglob("new/benchmark.json"):
        case = json.loads(file.read_text())["full_id"]
        cases[case] = json.loads((file.parent / "estimates.json").read_text())["median"]["point_estimate"]
    if not cases:
        if criterion_args != CRITERION_ARGS:
            raise NoMatch(f"{Path(binary).name} has no case matching the filter")
        raise BenchError(f"{Path(binary).name} produced no results")
    return cases


# ── Comparison ──────────────────────────────────────────────


@dataclasses.dataclass(frozen=True)
class Result:
    harness: str
    case: str
    old: float
    new: float
    noise: float

    @property
    def change(self):
        return self.new / self.old - 1

    @property
    def slower(self):
        return self.change > THRESHOLD and self.change > self.noise


def compare(harness, runs):
    """`runs` is [(side, {case: ns})]. Noise is the widest gap between old runs."""
    by_side = {side: [cases for s, cases in runs if s == side] for side in ("old", "new")}
    shared = set.intersection(*(set(cases) for _, cases in runs))
    results = []
    for case in sorted(shared):
        old = [cases[case] for cases in by_side["old"]]
        new = [cases[case] for cases in by_side["new"]]
        noise = max(old) / min(old) - 1
        results.append(Result(harness, case, statistics.median(old), statistics.median(new), noise))
    unmatched = sorted(set.union(*(set(cases) for _, cases in runs)) - shared)
    return results, [f"{harness}: {case}" for case in unmatched]


def build(tree, chosen, target):
    """Build harnesses together and return {id: (binary, package dir)}."""
    features = sorted({f"{h.crate}/{f}" for h in chosen for f in h.features})
    command = ["cargo", "bench", "--no-run", "--locked", "--message-format=json"]
    for crate in sorted({h.crate for h in chosen}):
        command += ["-p", crate]
    for name in sorted({h.name for h in chosen}):
        command += ["--bench", name]
    if features:
        command += ["--features", ",".join(features)]
    out = run(*command, cwd=tree, env=os.environ | {"CARGO_TARGET_DIR": str(target)})
    built = {}
    for line in out.splitlines():
        message = json.loads(line) if line.startswith("{") else {}
        if message.get("reason") == "compiler-artifact" and "bench" in message["target"]["kind"]:
            package = Path(message["manifest_path"]).parent
            with open(package / "Cargo.toml", "rb") as f:
                crate = tomllib.load(f)["package"]["name"]
            built[f"{crate}/{message['target']['name']}"] = (message["executable"], package)
    return built


class Repo:
    def __init__(self, root):
        self.root = Path(root)
        common = run("git", "rev-parse", "--path-format=absolute", "--git-common-dir", cwd=root)
        self.lock = Path(common.strip()) / "slate-bench.lock"
        self.work = self.root / "target" / "bench-runner"
        self.reports = self.work / "reports"

    def git(self, *args):
        return run("git", *args, cwd=self.root).strip()

    def fetch(self, *args):
        command = ("git", "fetch", "--quiet", *args)
        retry(lambda: run(*command, cwd=self.root, timeout=FETCH_SECS))

    def save(self, name, body):
        """Write a report whole or not at all, so a partial one is never reused."""
        self.reports.mkdir(parents=True, exist_ok=True)
        path = self.reports / name
        partial = path.with_suffix(".partial")
        partial.write_text(body + "\n")
        partial.replace(path)
        log(f"saved to {path}")
        return path

    @contextlib.contextmanager
    def worktrees(self, **commits):
        """Temporary worktrees, one per commit. Removes only what it created."""
        self.work.mkdir(parents=True, exist_ok=True)
        scratch = Path(tempfile.mkdtemp(prefix="run-", dir=self.work))
        created = []
        try:
            for name, commit in commits.items():
                path = scratch / name
                created.append(path)
                self.git("worktree", "add", "--detach", str(path), commit)
            yield scratch
        finally:
            for path in created:
                if path.exists():
                    try:
                        self.git("worktree", "remove", "--force", str(path))
                    except BenchError as e:
                        log(f"could not remove worktree {path}: {e}")
            if not any(path.exists() for path in created):
                shutil.rmtree(scratch, ignore_errors=True)

    def benchmark(self, old, new, choose, limits=Limits()):
        """Compare two commits. `choose` picks ids from the new tree's harnesses."""
        started = time.monotonic()
        with self.worktrees(old=old, new=new) as scratch:
            known = {side: harnesses(scratch / side) for side in ("old", "new")}
            wanted = choose(known["new"])
            shared = sorted(wanted & set(known["old"]) & set(known["new"]))
            skipped = [f"{h} (not in both commits)" for h in sorted(wanted - set(shared))]
            binaries = {}
            if shared:
                for side in ("old", "new"):
                    log(f"building {side}: {', '.join(shared)}")
                    # Never share a target dir: cargo can't tell the two
                    # worktrees apart and would reuse the first one's binaries.
                    chosen = [known[side][h] for h in shared]
                    binaries[side] = build(scratch / side, chosen, scratch / f"target-{side}")
            # On disk, not in /tmp: that can be RAM, where fsync costs nothing.
            databases = scratch / "tmp"
            databases.mkdir()
            env = os.environ | {"TMPDIR": str(databases)}
            results = []
            for harness in shared:
                runs = []
                schedule = limits.schedule
                try:
                    for i, side in enumerate(schedule, 1):
                        log(f"{harness}: run {i}/{len(schedule)} ({side})")
                        binary, package = binaries[side][harness]
                        runs.append((side, measure(binary, package, scratch / "results", env, limits.criterion_args())))
                except NoMatch:
                    # A filter aimed at one harness shouldn't stop the others.
                    log(f"{harness}: no case matches the filter; skipping it")
                    skipped.append(f"{harness} (no case matches the filter)")
                    continue
                found, unmatched = compare(harness, runs)
                results += found
                skipped += unmatched
        return Outcome(old, new, results, skipped, time.monotonic() - started, limits, this_machine()[1])


# ── Reporting ───────────────────────────────────────────────


@dataclasses.dataclass(frozen=True)
class Outcome:
    old: str
    new: str
    results: list
    skipped: list
    seconds: float
    limits: Limits = Limits()
    aslr_off: bool = False


def duration(ns):
    for unit, size in (("s", 1e9), ("ms", 1e6), ("µs", 1e3)):
        if ns >= size:
            return f"{ns / size:.3g} {unit}"
    return f"{ns:.3g} ns"


def table(results):
    lines = ["| Benchmark | Old | New | Change | Noise |", "|---|--:|--:|--:|--:|"]
    for r in results:
        # A `|` in a case name would split the cell.
        case = f"{r.harness}: {r.case}".replace("|", "\\|")
        lines.append(f"| {case} | {duration(r.old)} | {duration(r.new)} | {r.change:+.1%} | {r.noise:.1%} |")
    return "\n".join(lines)


def report(outcome, old_name):
    slower = sorted((r for r in outcome.results if r.slower), key=lambda r: -r.change)
    schedule = outcome.limits.schedule
    if not outcome.results:
        head = "**No benchmarks to compare.**"
    elif slower:
        head = f"**{len(slower)} of {len(outcome.results)} benchmarks got slower.**"
    else:
        head = f"**No slowdowns** in {len(outcome.results)} benchmarks."
    parts = [
        "### Benchmark results",
        f"{head} Tested {outcome.new} against {old_name} {outcome.old} in {outcome.seconds / 60:.0f} minutes.",
    ]
    if outcome.results:
        parts.append("ASLR off (`setarch -R`)." if outcome.aslr_off else "ASLR on.")
    if narrowed := outcome.limits.describe():
        parts.append(f"Limited to {narrowed}.")
    if slower:
        parts.append(table(slower))
    if outcome.results:
        noisy = sum(r.noise > THRESHOLD for r in outcome.results)
        if noisy:
            parts.append(
                f"**Noise was over {THRESHOLD:.0%} in {noisy} of {len(outcome.results)} benchmarks.** "
                "A slowdown smaller than the noise could be hidden in those."
            )
        else:
            parts.append(f"No benchmark had noise over {THRESHOLD:.0%}.")
    if outcome.skipped:
        parts.append("Not compared: " + "; ".join(outcome.skipped))
    if outcome.results:
        parts.append(
            f"Times are the median of {schedule.count('old')} old and {schedule.count('new')} new runs. "
            f"Noise is the widest gap between runs of the old build. "
            f"A slowdown is flagged only above both {THRESHOLD:.0%} and its noise."
        )
        everything = f"<details><summary>All results</summary>\n\n{table(outcome.results)}\n\n</details>"
        if len("\n\n".join([*parts, everything])) > MAX_COMMENT:
            everything = "The full table is too long to post here."
        parts.append(everything)
    return "\n\n".join(parts)


def redact(text, root):
    """Error output goes on a public PR, so drop local paths."""
    return text.replace(str(root), "<repo>").replace(str(Path.home()), "~")


# ── Modes ───────────────────────────────────────────────────


class GitHub:
    def __init__(self, root, dry_run):
        self.root, self.dry_run = root, dry_run

    def once(self, *args, stdin=None):
        return run("gh", *args, cwd=self.root, stdin=stdin, timeout=ATTEMPT_SECS)

    def gh(self, *args):
        """For calls that are safe to repeat."""
        return retry(lambda: self.once(*args))

    def labelled(self):
        fields = "number,title,headRefOid,isCrossRepository"
        return json.loads(self.gh("pr", "list", "--state", "open", "--label", NEEDS, "--limit", "200", "--json", fields))

    def head(self, number):
        return json.loads(self.gh("pr", "view", str(number), "--json", "headRefOid"))["headRefOid"]

    def comment(self, number, marker, body):
        """Post a comment unless one with this marker is already there.

        Looking before every attempt catches a post that worked but looked
        failed, in this run or an earlier one.
        """
        if self.dry_run:
            log(f"dry run: not commenting on PR {number}")
            return

        def attempt():
            if marker in self.once("pr", "view", str(number), "--json", "comments", "--jq", ".comments[].body"):
                log(f"PR {number} already has this comment")
                return
            self.once("pr", "comment", str(number), "--body-file", "-", stdin=f"{marker}\n{body}")

        retry(attempt)

    def mark_done(self, number):
        if self.dry_run:
            log(f"dry run: not changing labels on PR {number}")
            return
        self.gh("pr", "edit", str(number), "--remove-label", NEEDS, "--add-label", DONE)


def eligible(prs, only=None):
    """Drop forks: their code must not run unreviewed on this machine."""
    for pr in prs:
        if pr["isCrossRepository"]:
            log(f"skipping PR {pr['number']}: it comes from a fork")
        elif only is None or pr["number"] == only:
            yield pr


def pr_report(repo, rules, number, commit):
    """The saved report for a PR, measuring first unless one is waiting to be posted.

    Its first line is a marker unique to the measurement, so a PR labelled again
    for a second opinion gets a second comment.
    """
    repo.fetch("origin", commit)
    base = repo.git("merge-base", "origin/main", commit)
    files = repo.git("-c", "core.quotePath=false", "diff", "--no-renames", "--name-only", base, commit).splitlines()
    needed = select(rules, files)
    path = repo.reports / f"pr-{number}-{commit}-{base}.md"
    if not needed:
        # A name of its own: if the map later selects something, measure it.
        path = path.with_stem(f"{path.stem}-nothing")
        outcome = Outcome(base, commit, [], ["the map selects no benchmarks for these files"], 0)
    elif path.exists():
        log(f"reusing {path}; delete it to measure again")
        return path
    else:
        outcome = repo.benchmark(base, commit, lambda known: set(known) if needed == "all" else needed)
    marker = f"<!-- slate-bench-result {uuid.uuid4().hex} -->"
    return repo.save(path.name, f"{marker}\n{report(outcome, 'merge base')}")


def bench_pr(repo, github, rules, pr):
    number, commit = pr["number"], pr["headRefOid"]
    log(f"PR {number} at {commit}: {pr['title']}")
    path = pr_report(repo, rules, number, commit)
    marker, body = path.read_text().rstrip().split("\n", 1)
    print(body, flush=True)
    # The results are safe now. If GitHub fails from here on, the next run
    # finds the report and only has to post it.
    moved = github.head(number) != commit
    if moved:
        body += f"\n\nThe PR has newer commits, so it keeps `{NEEDS}`."
    github.comment(number, marker, body)
    if not moved:
        github.mark_done(number)
    if not github.dry_run:
        path.replace(path.with_stem(f"{path.stem}-posted-{time.strftime('%Y%m%d-%H%M%S')}"))


def bench_prs(repo, github, rules, only):
    prs = list(eligible(github.labelled(), only))
    if not prs:
        log("no PRs to benchmark")
    failed = False
    for pr in prs:
        number, commit = pr["number"], pr["headRefOid"]
        try:
            bench_pr(repo, github, rules, pr)
        except GitHubError as error:
            failed = True
            log(f"PR {number}: GitHub failed, so it keeps {NEEDS}; any saved report is used next time: {error}")
        except BenchError as error:
            failed = True
            log(f"PR {number} failed: {error}")
            # A longer fence than any in the output, so it can't end the block.
            text = redact(str(error), repo.root)
            body = f"### Benchmarks failed\n\nCommit {commit} keeps `{NEEDS}`.\n\n``````\n{text}\n``````"
            try:
                # One per commit, however often it's retried.
                github.comment(number, f"<!-- slate-bench-error {commit} -->", body)
            except GitHubError as e:
                log(f"could not report the failure on PR {number}: {e}")
    return 1 if failed else 0


def full_baseline(repo, main):
    """The last release tag on main, or the commit saved in baseline-commit."""
    tags = repo.git("tag", "--merged", main, "--sort=-creatordate", "--list", "v[0-9]*", "[0-9]*").splitlines()
    if tags:
        return f"release {tags[0]}", repo.git("rev-parse", f"{tags[0]}^{{commit}}")
    saved = BASELINE_FILE.read_text().strip() if BASELINE_FILE.exists() else ""
    if not saved:
        raise BenchError(f"no release tag, and no commit saved in {BASELINE_FILE.name}")
    return "saved commit", repo.git("rev-parse", "--verify", f"{saved}^{{commit}}")


def bench_full(repo, limits=Limits()):
    main = repo.git("rev-parse", "origin/main")
    name, base = full_baseline(repo, main)
    if base == main:
        log(f"main is the {name}; nothing to compare")
        return 0
    log(f"full run: main {main} against {name} {base}")
    choose = (lambda _known: set(limits.benches)) if limits.benches else set
    body = report(repo.benchmark(base, main, choose, limits), name)
    repo.save(f"full-{time.strftime('%Y%m%d-%H%M%S')}.md", body)
    print(body, flush=True)
    return 0


def bench_compare(repo, rules, old, new, limits=Limits()):
    """Two local commits, in the same schedule as a PR. No fetch, no GitHub.

    Without `--bench`, the map picks harnesses from the files changed between
    them, as it would for a PR.
    """
    old_commit = repo.git("rev-parse", "--verify", f"{old}^{{commit}}")
    new_commit = repo.git("rev-parse", "--verify", f"{new}^{{commit}}")
    log(f"comparing {new} ({new_commit}) against {old} ({old_commit})")
    if limits.benches:
        wanted = set(limits.benches)
        outcome = repo.benchmark(old_commit, new_commit, lambda _known: wanted, limits)
    else:
        files = repo.git("-c", "core.quotePath=false", "diff", "--no-renames", "--name-only", old_commit, new_commit)
        needed = select(rules, files.splitlines())
        if needed:
            outcome = repo.benchmark(old_commit, new_commit, lambda known: set(known) if needed == "all" else needed, limits)
        else:
            nothing = "the map selects no benchmarks for these files; name them with --bench"
            outcome = Outcome(old_commit, new_commit, [], [nothing], 0, limits)
    body = report(outcome, f"`{old}`")
    repo.save(f"compare-{old_commit[:12]}-{new_commit[:12]}-{time.strftime('%Y%m%d-%H%M%S')}.md", body)
    print(body, flush=True)
    return 0


def print_selection(rules, known):
    needed = select(rules, [line.strip() for line in sys.stdin if line.strip()])
    ids = sorted(known if needed == "all" else needed)
    print("\n".join(ids) if ids else "nothing")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--full", action="store_true", help="compare main with the last release")
    mode.add_argument("--select", action="store_true", help="print the benchmarks for files on stdin")
    mode.add_argument("--pr", type=int, help="only this labelled PR")
    mode.add_argument("--compare", nargs=2, metavar=("OLD", "NEW"), help="compare two local commits; posts nothing")
    parser.add_argument("--dry-run", action="store_true", help="post nothing")
    narrow = parser.add_argument_group("narrowing", "only with --compare or --full")
    narrow.add_argument(
        "--bench",
        action="append",
        default=[],
        metavar="HARNESS",
        help="only this harness, as crate/bench or a unique bench name; repeat for more",
    )
    narrow.add_argument("--filter", metavar="REGEX", help="only cases matching this; passed to criterion")
    narrow.add_argument("--quick", action="store_true", help=f"{len(QUICK_SCHEDULE)} runs instead of {len(SCHEDULE)}")
    args = parser.parse_args(argv)
    # A narrowed PR report would still swap the label, as if fully measured.
    if (args.bench or args.filter or args.quick) and not (args.compare or args.full):
        parser.error("--bench, --filter and --quick need --compare or --full")

    root = HERE.parent.parent
    try:
        if args.select:
            rules, known = load_rules(), harnesses(root)
            check_map(rules, known)
            return print_selection(rules, known)
        repo = Repo(root)
        with locked(repo.lock):
            if build_running():
                raise Busy("cargo or rustc is already running")
            rules, known = load_rules(), harnesses(root)
            check_map(rules, known)
            limits = Limits(
                frozenset(resolve(args.bench, known)),
                args.filter,
                QUICK_SCHEDULE if args.quick else SCHEDULE,
            )
            if args.compare:
                return bench_compare(repo, rules, *args.compare, limits)
            repo.fetch("--tags", "origin", "+refs/heads/main:refs/remotes/origin/main")
            if args.full:
                return bench_full(repo, limits)
            return bench_prs(repo, GitHub(root, args.dry_run), rules, args.pr)
    except Busy as busy:
        log(f"stopped: {busy}")
        return 75
    except BenchError as error:
        log(f"failed: {error}")
        return 1


def stop(number, _frame):
    # Unwind normally, so worktrees are removed and children are killed.
    sys.exit(128 + number)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, stop)
    if signal.getsignal(signal.SIGHUP) != signal.SIG_IGN:  # leave nohup alone
        signal.signal(signal.SIGHUP, stop)
    sys.exit(main())
