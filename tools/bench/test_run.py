"""Run with: python3 -m unittest discover tools/bench"""

import contextlib
import io
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import run as bench

A, B = "a" * 40, "b" * 40


def pr(number=1, fork=False, head=A):
    return {"number": number, "title": "t", "headRefOid": head, "isCrossRepository": fork}


class Quiet(unittest.TestCase):
    def setUp(self):
        for redirect in (contextlib.redirect_stdout, contextlib.redirect_stderr):
            context = redirect(io.StringIO())
            context.__enter__()
            self.addCleanup(context.__exit__, None, None, None)


class Selection(unittest.TestCase):
    """Runs against the real map, so a bad edit to it fails here."""

    @classmethod
    def setUpClass(cls):
        cls.rules = bench.load_rules()

    def select(self, *files):
        return bench.select(self.rules, files)

    def test_docs_tests_and_tooling_run_nothing(self):
        files = [
            "README.md",
            "crates/slate-engine/improvements.md",
            "book/src/playground/dataset.js",
            ".github/workflows/ci.yml",
            "crates/slate-db/tests/isolation.rs",
            "tools/bench/map.toml",
        ]
        self.assertEqual(self.select(*files), set())
        self.assertEqual(self.select(), set())

    def test_unrecognised_code_and_build_files_run_everything(self):
        for file in (
            "crates/slate-new/src/lib.rs",
            "crates/slate-db/build.rs",
            "Cargo.lock",
            "Cargo.toml",
            "crates/slate-db/Cargo.toml",
            "rust-toolchain.toml",
            ".cargo/config.toml",
        ):
            self.assertEqual(self.select("README.md", file), "all", file)

    def test_first_matching_rule_wins(self):
        # The narrow apply rule, not the broad evaluator rule below it.
        self.assertEqual(
            self.select("crates/slate-eval/src/apply/mod.rs"),
            {"slate-eval/apply", "slate-db/write"},
        )

    def test_files_are_combined(self):
        both = self.select("crates/slate-eval/benches/apply.rs", "crates/slate-trigger/src/lib.rs")
        self.assertEqual(both, {"slate-eval/apply", "slate-db/write"})

    def test_rocksdb_only_for_rocksdb_changes(self):
        rocks = {"slate-store/rocks", "slate-store/durability"}
        self.assertEqual(self.select("crates/slate-store/src/rocks/store.rs"), rocks)
        for rule in self.rules:
            if rule["run"] != "all" and rocks & set(rule["run"]):
                self.assertTrue(all("rocks" in p or "durability" in p for p in rule["paths"]), rule)

    def test_engine_kv_layer_includes_vector(self):
        self.assertIn("slate-db/vector", self.select("crates/slate-engine/src/kv/transaction.rs"))


class MapCheck(unittest.TestCase):
    def test_real_map_names_only_real_benchmarks(self):
        bench.check_map(bench.load_rules(), bench.harnesses(bench.HERE.parent.parent))

    def test_unknown_benchmark_fails(self):
        with self.assertRaisesRegex(bench.BenchError, "db/gone"):
            bench.check_map([{"paths": ["x"], "run": ["db/find", "db/gone"]}], {"db/find": None})


class Comparison(unittest.TestCase):
    def result(self, old, new):
        runs = [("old", {"c": v}) for v in old] + [("new", {"c": v}) for v in new]
        return bench.compare("h", runs)[0][0]

    def test_flags_a_clear_slowdown(self):
        r = self.result([100, 101, 102, 100], [120, 121, 119])
        self.assertTrue(r.slower)

    def test_ignores_small_noisy_or_faster_changes(self):
        self.assertFalse(self.result([100, 100, 100, 100], [109, 109, 109]).slower)
        self.assertFalse(self.result([100, 130, 100, 100], [120, 120, 120]).slower)
        self.assertFalse(self.result([100, 100, 100, 100], [50, 50, 50]).slower)

    def test_cases_missing_from_one_side_are_listed(self):
        results, unmatched = bench.compare("h", [("old", {"a": 1}), ("new", {"a": 1, "b": 2})])
        self.assertEqual([r.case for r in results], ["a"])
        self.assertEqual(unmatched, ["h: b"])

    def test_schedule_is_three_rounds_plus_an_old_run(self):
        rounds = [set(bench.SCHEDULE[i : i + 2]) for i in (0, 2, 4)]
        self.assertEqual(rounds, [{"old", "new"}] * 3)
        self.assertEqual(bench.SCHEDULE[6:], ("old",))


class Clock:
    """Stands in for `time`, so retries take no real time."""

    def __init__(self, test):
        self.now = 0
        for name, fake in (("monotonic", lambda: self.now), ("sleep", self.sleep)):
            patch = mock.patch.object(bench.time, name, fake)
            patch.start()
            test.addCleanup(patch.stop)

    def sleep(self, seconds):
        self.now += seconds


class PullRequests(Quiet):
    def setUp(self):
        super().setUp()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.github = mock.Mock(spec=bench.GitHub, dry_run=False)
        self.github.head.return_value = A
        self.base = B
        self.files = "crates/slate-trigger/src/lib.rs"
        with mock.patch.object(bench, "run", return_value="/somewhere/slate/.git\n"):
            self.repo = bench.Repo("/somewhere/slate")
        self.repo.reports = Path(directory.name) / "reports"
        self.repo.git = lambda *a: {"merge-base": self.base, "-c": self.files}[a[0]]
        self.repo.fetch = mock.Mock()
        slow = bench.Result("slate-db/write", "case", 100, 150, 0.01)
        self.repo.benchmark = mock.Mock(return_value=bench.Outcome(B, A, [slow], [], 60))

    def bench(self, *prs):
        self.github.labelled.return_value = list(prs)
        return bench.bench_prs(self.repo, self.github, bench.load_rules(), None)

    def saved(self):
        return sorted(p.name for p in self.repo.reports.iterdir())

    def test_forks_are_skipped(self):
        self.assertEqual([p["number"] for p in bench.eligible([pr(1, fork=True), pr(2)])], [2])
        self.assertEqual([p["number"] for p in bench.eligible([pr(1), pr(2)], only=2)], [2])
        self.assertEqual(list(bench.eligible([pr(1, fork=True)], only=1)), [])

    def test_success_comments_with_the_commit_then_swaps_the_label(self):
        self.assertEqual(self.bench(pr()), 0)
        self.assertEqual([c[0] for c in self.github.method_calls[-2:]], ["comment", "mark_done"])
        body = self.github.comment.call_args.args[2]
        self.assertIn(A, body)
        self.assertIn("1 of 1 benchmarks got slower", body)

    def test_report_is_saved_and_printed_before_any_github_call(self):
        def head(_number):
            self.assertEqual(self.saved(), [f"pr-1-{A}-{B}.md"])
            printed.assert_called_once()
            return A

        self.github.head.side_effect = head
        with mock.patch("builtins.print") as printed, mock.patch.object(bench, "log"):
            self.assertEqual(self.bench(pr()), 0)
        self.github.head.assert_called_once()

    def test_github_failures_after_measuring_reuse_the_report(self):
        for call in ("head", "comment", "mark_done"):
            with self.subTest(call):
                self.repo.benchmark.reset_mock()
                self.github.reset_mock()
                getattr(self.github, call).side_effect = bench.GitHubError("down")
                self.assertEqual(self.bench(pr()), 1)
                for posted in self.github.comment.call_args_list:
                    self.assertNotIn("Benchmarks failed", posted.args[2])
                tried = self.github.comment.call_args

                getattr(self.github, call).side_effect = None
                self.assertEqual(self.bench(pr()), 0)
                self.repo.benchmark.assert_called_once()
                self.github.mark_done.assert_called_with(1)
                if tried:  # same marker, so a comment that got through isn't repeated
                    self.assertEqual(self.github.comment.call_args, tried)

    def test_a_changed_commit_or_merge_base_is_measured_again(self):
        self.github.comment.side_effect = bench.GitHubError("down")
        self.bench(pr())
        self.bench(pr(head="c" * 40))
        self.base = "d" * 40
        self.bench(pr())
        self.assertEqual(self.repo.benchmark.call_count, 3)

    def test_a_posted_report_is_kept_but_not_reused(self):
        self.bench(pr())
        self.assertRegex(self.saved()[0], "-posted-")
        self.bench(pr())
        self.assertEqual(self.repo.benchmark.call_count, 2)
        first, second = (c.args[1] for c in self.github.comment.call_args_list)
        self.assertNotEqual(first, second)

    def test_a_dry_run_leaves_its_report_for_the_real_run(self):
        self.github.dry_run = True
        self.bench(pr())
        self.github.dry_run = False
        self.bench(pr())
        self.repo.benchmark.assert_called_once()

    def test_new_commits_during_the_run_keep_the_label(self):
        self.github.head.return_value = B
        self.assertEqual(self.bench(pr()), 0)
        self.assertIn("newer commits", self.github.comment.call_args.args[2])
        self.github.mark_done.assert_not_called()

    def test_benchmark_failure_keeps_the_label_reports_and_moves_on(self):
        good = self.repo.benchmark.return_value
        self.repo.benchmark.side_effect = [bench.BenchError("broke in /somewhere/slate/x"), good]
        self.assertEqual(self.bench(pr(1), pr(2)), 1)
        number, _, body = self.github.comment.call_args_list[0].args
        self.assertEqual(number, 1)
        self.assertIn("Benchmarks failed", body)
        self.assertIn("broke in <repo>/x", body)
        self.github.mark_done.assert_called_once_with(2)

    def test_docs_only_pr_builds_nothing(self):
        self.files = "README.md"
        self.assertEqual(self.bench(pr()), 0)
        self.repo.benchmark.assert_not_called()
        self.github.mark_done.assert_called_once()

    def test_an_unposted_empty_report_is_not_reused_once_the_map_selects_something(self):
        self.files = "README.md"
        self.github.comment.side_effect = bench.GitHubError("down")
        self.bench(pr())
        self.files = "crates/slate-trigger/src/lib.rs"
        self.bench(pr())
        self.repo.benchmark.assert_called_once()


class Retries(Quiet):
    def setUp(self):
        super().setUp()
        self.clock = Clock(self)
        self.github = bench.GitHub(Path("."), dry_run=False)

    def fake(self, post):
        """A GitHub holding `self.comments`, where `post` decides how posting goes."""
        self.comments, self.posts = [], 0

        def command(*args, stdin=None, **_):
            if args[:3] == ("gh", "pr", "view"):
                return "\n".join(self.comments)
            self.posts += 1
            return post(stdin)

        return mock.patch.object(bench, "run", command)

    def test_gives_up_after_about_fifteen_minutes(self):
        with self.assertRaises(bench.GitHubError):
            bench.retry(mock.Mock(side_effect=bench.BenchError("down")))
        self.assertTrue(780 <= self.clock.now <= 900, self.clock.now)

    def test_recovers(self):
        attempt = mock.Mock(side_effect=[bench.BenchError("down"), bench.BenchError("down"), "ok"])
        self.assertEqual(bench.retry(attempt), "ok")

    def test_every_attempt_has_a_timeout(self):
        with mock.patch.object(bench, "run", return_value="[]") as command:
            self.github.labelled()
            self.github.mark_done(1)
            self.github.comment(1, "<!-- m -->", "x")
            bench.Repo.fetch(mock.Mock(root=Path(".")), "origin", A)
        self.assertEqual(command.call_count, 5)
        for call in command.call_args_list:
            self.assertGreater(call.kwargs["timeout"], 0, call)

    def test_a_post_that_only_looked_failed_is_not_repeated(self):
        def post(body):
            self.comments.append(body)
            raise bench.BenchError("timed out")

        with self.fake(post):
            self.github.comment(1, "<!-- m -->", "x")
        self.assertEqual((self.posts, self.comments), (1, ["<!-- m -->\nx"]))

    def test_a_post_that_really_failed_is_repeated(self):
        def post(body):
            if self.posts == 1:
                raise bench.BenchError("refused")
            self.comments.append(body)

        with self.fake(post):
            self.github.comment(1, "<!-- m -->", "x")
            self.github.comment(1, "<!-- m -->", "x")  # a later run
        self.assertEqual((self.posts, len(self.comments)), (2, 1))

    def test_dry_run_posts_nothing(self):
        github = bench.GitHub(Path("."), dry_run=True)
        with mock.patch.object(bench, "run") as command:
            github.comment(1, "<!-- m -->", "x")
            github.mark_done(1)
        command.assert_not_called()


class Report(unittest.TestCase):
    def report(self, *noises):
        results = [bench.Result("h", "c", 100, 100, noise) for noise in noises]
        return bench.report(bench.Outcome(B, A, results, [], 60), "merge base")

    def test_counts_noisy_benchmarks(self):
        text = self.report(0.02, 0.10, 0.11, 0.3)
        self.assertIn("Noise was over 10% in 2 of 4 benchmarks", text)
        self.assertIn("could be hidden", text)

    def test_says_when_none_are_noisy(self):
        text = self.report(0.02)
        self.assertIn("No benchmark had noise over 10%", text)
        self.assertNotIn("hidden", text)


class Machine(Quiet):
    def test_timeout_also_stops_helper_processes(self):
        started = time.monotonic()
        with self.assertRaisesRegex(bench.BenchError, "longer than"):
            # The background sleep holds the pipes open, as git's helpers can.
            bench.run("sh", "-c", "sleep 30 & sleep 30", cwd=".", timeout=0.2)
        self.assertLess(time.monotonic() - started, 5)

    def test_second_lock_is_refused(self):
        with tempfile.TemporaryDirectory() as d, bench.locked(Path(d) / "lock"):
            with self.assertRaises(bench.Busy), bench.locked(Path(d) / "lock"):
                pass

    def test_exits_when_a_build_is_running(self):
        with mock.patch.object(bench, "build_running", return_value=True):
            self.assertEqual(bench.main(["--dry-run"]), 75)

    def test_a_failed_run_is_named_after_its_binary(self):
        with self.assertRaisesRegex(bench.BenchError, "`find` exited with 1"):
            bench.run_quietly(["false", "--bench", "filter"], ".", None, "find")

    def test_a_run_disturbed_by_a_build_is_discarded(self):
        with mock.patch.object(bench, "build_running", return_value=True):
            self.assertFalse(bench.run_quietly(["true"], ".", None))


class Launch(unittest.TestCase):
    """The prefix every benchmark binary runs under."""

    def which(self, *found):
        return lambda tool: f"/usr/bin/{tool}" if tool in found else None

    def launcher(self, system, which, works=True):
        calls = []

        def setarch_works(machine):
            calls.append(machine)
            return works

        return bench.launcher(system, "aarch64", which, 4, setarch_works), calls

    def test_linux_with_setarch_turns_aslr_off_and_pins(self):
        (prefix, aslr_off), calls = self.launcher("Linux", self.which("setarch", "taskset"))
        self.assertEqual(prefix, ["setarch", "aarch64", "-R", "taskset", "-c", "3"])
        self.assertTrue(aslr_off)
        self.assertEqual(calls, ["aarch64"])

    def test_linux_without_setarch_only_pins(self):
        (prefix, aslr_off), calls = self.launcher("Linux", self.which("taskset"))
        self.assertEqual(prefix, ["taskset", "-c", "3"])
        self.assertFalse(aslr_off)
        self.assertEqual(calls, [])

    def test_a_refused_setarch_is_not_used(self):
        (prefix, aslr_off), _ = self.launcher("Linux", self.which("setarch", "taskset"), works=False)
        self.assertEqual(prefix, ["taskset", "-c", "3"])
        self.assertFalse(aslr_off)

    def test_elsewhere_runs_unchanged(self):
        (prefix, aslr_off), calls = self.launcher("Darwin", self.which("setarch"))
        self.assertEqual(prefix, [])
        self.assertFalse(aslr_off)
        self.assertEqual(calls, [])

    def test_measure_runs_the_binary_under_the_prefix_and_names_the_binary(self):
        launched = []

        def run_quietly(args, cwd, env, name=None):
            launched.append((args, name))
            results = Path(env["CRITERION_HOME"]) / "case" / "new"
            results.mkdir(parents=True)
            (results / "benchmark.json").write_text('{"full_id": "case"}')
            (results / "estimates.json").write_text('{"median": {"point_estimate": 5}}')
            return True

        prefix = ["setarch", "aarch64", "-R", "taskset", "-c", "3"]
        with (
            tempfile.TemporaryDirectory() as d,
            mock.patch.object(bench, "this_machine", return_value=(prefix, True)),
            mock.patch.object(bench, "run_quietly", run_quietly),
            mock.patch.object(bench, "build_running", return_value=False),
        ):
            cases = bench.measure("/t/release/deps/query-abc", ".", Path(d) / "r", {})
        self.assertEqual(cases, {"case": 5})
        self.assertEqual(launched, [([*prefix, "/t/release/deps/query-abc", *bench.CRITERION_ARGS], "query-abc")])

    def test_report_says_whether_aslr_was_off(self):
        result = bench.Result("h", "c", 100, 100, 0.01)
        off = bench.report(bench.Outcome(B, A, [result], [], 60, bench.Limits(), True), "merge base")
        on = bench.report(bench.Outcome(B, A, [result], [], 60), "merge base")
        empty = bench.report(bench.Outcome(B, A, [], [], 60, bench.Limits(), True), "merge base")
        self.assertIn("ASLR off (`setarch -R`).", off)
        self.assertIn("ASLR on.", on)
        self.assertNotIn("ASLR", empty)


KNOWN = {
    "slate-db/find": bench.Harness("slate-db", "find", ("bench-internals",)),
    "slate-db/write": bench.Harness("slate-db", "write", ("bench-internals",)),
    "slate-store/memory": bench.Harness("slate-store", "memory", ("memory",)),
    "slate-sql/sql": bench.Harness("slate-sql", "sql"),
    "other/sql": bench.Harness("other", "sql"),
}


class Arguments(Quiet):
    """Parsing only: main() is stopped before it touches git or cargo."""

    def main(self, *argv):
        with mock.patch.object(bench, "Repo", side_effect=AssertionError("got past parsing")):
            return bench.main(list(argv))

    def refused(self, *argv):
        with self.assertRaises(SystemExit) as exit:
            self.main(*argv)
        self.assertEqual(exit.exception.code, 2, argv)

    def test_narrowing_needs_compare_or_full(self):
        for argv in (["--bench", "find"], ["--filter", "x"], ["--quick"], ["--pr", "4", "--quick"], ["--select", "--bench", "find"]):
            with self.subTest(argv):
                self.refused(*argv)

    def test_compare_takes_two_commits_and_no_other_mode(self):
        self.refused("--compare", "main")
        self.refused("--compare", "a", "b", "--full")
        self.refused("--compare", "a", "b", "--pr", "4")


class Modes(Quiet):
    """main() picks the mode and limits, with git, cargo and GitHub mocked out."""

    def setUp(self):
        super().setUp()
        for name, value in (("build_running", False), ("harnesses", KNOWN)):
            patch = mock.patch.object(bench, name, return_value=value)
            patch.start()
            self.addCleanup(patch.stop)
        for name in ("locked", "check_map"):
            patch = mock.patch.object(bench, name, return_value=contextlib.nullcontext())
            patch.start()
            self.addCleanup(patch.stop)
        self.repo = mock.Mock()
        patch = mock.patch.object(bench, "Repo", return_value=self.repo)
        patch.start()
        self.addCleanup(patch.stop)

    def test_compare_fetches_nothing_and_never_calls_github(self):
        with (
            mock.patch.object(bench, "bench_compare", return_value=0) as compare,
            mock.patch.object(bench, "GitHub") as github,
            mock.patch.object(bench, "bench_prs") as prs,
        ):
            argv = ["--compare", "v1", "HEAD", "--bench", "find", "--bench", "slate-sql/sql", "--filter", "scan/", "--quick"]
            self.assertEqual(bench.main(argv), 0)
        _, _, old, new, limits = compare.call_args.args
        self.assertEqual((old, new), ("v1", "HEAD"))
        self.assertEqual(limits.benches, {"slate-db/find", "slate-sql/sql"})
        self.assertEqual(limits.filter, "scan/")
        self.assertEqual(limits.schedule, bench.QUICK_SCHEDULE)
        self.repo.fetch.assert_not_called()
        github.assert_not_called()
        prs.assert_not_called()

    def test_full_takes_the_limits_and_pr_mode_is_unchanged(self):
        with mock.patch.object(bench, "bench_full", return_value=0) as full:
            self.assertEqual(bench.main(["--full", "--bench", "slate-db/write"]), 0)
        self.assertEqual(full.call_args.args[1], bench.Limits(frozenset({"slate-db/write"})))
        with mock.patch.object(bench, "bench_prs", return_value=0) as prs:
            self.assertEqual(bench.main(["--pr", "4", "--dry-run"]), 0)
        self.assertEqual(prs.call_args.args[3], 4)
        self.assertEqual(self.repo.fetch.call_count, 2)

    def test_an_unknown_or_ambiguous_bench_fails_before_measuring(self):
        with mock.patch.object(bench, "bench_compare") as compare:
            self.assertEqual(bench.main(["--compare", "a", "b", "--bench", "gone"]), 1)
            self.assertEqual(bench.main(["--compare", "a", "b", "--bench", "sql"]), 1)
        compare.assert_not_called()


class Narrowing(unittest.TestCase):
    def test_resolves_ids_and_unique_bench_names(self):
        self.assertEqual(bench.resolve(["find", "slate-sql/sql", "slate-db/find"], KNOWN), {"slate-db/find", "slate-sql/sql"})
        self.assertEqual(bench.resolve([], KNOWN), set())
        with self.assertRaisesRegex(bench.BenchError, "ambiguous: other/sql, slate-sql/sql"):
            bench.resolve(["sql"], KNOWN)
        with self.assertRaisesRegex(bench.BenchError, "no benchmark `gone`"):
            bench.resolve(["gone"], KNOWN)

    def test_filter_goes_last_to_criterion(self):
        self.assertEqual(bench.Limits().criterion_args(), bench.CRITERION_ARGS)
        self.assertEqual(bench.Limits(filter="scan/").criterion_args(), [*bench.CRITERION_ARGS, "scan/"])

    def test_quick_schedule_alternates_and_measures_noise(self):
        rounds = [set(bench.QUICK_SCHEDULE[i : i + 2]) for i in (0, 2)]
        self.assertEqual(rounds, [{"old", "new"}] * 2)
        self.assertEqual(len(bench.QUICK_SCHEDULE), 4)

    def test_report_names_the_limits_and_the_schedule_used(self):
        result = bench.Result("h", "c", 100, 100, 0.01)
        limits = bench.Limits(frozenset({"slate-db/find"}), "scan/", bench.QUICK_SCHEDULE)
        text = bench.report(bench.Outcome(B, A, [result], [], 60, limits), "`main`")
        self.assertIn("Limited to only slate-db/find; only cases matching `scan/`; a quick schedule of 4 runs.", text)
        self.assertIn("median of 2 old and 2 new runs", text)
        full = bench.report(bench.Outcome(B, A, [result], [], 60), "merge base")
        self.assertNotIn("Limited to", full)
        self.assertIn("median of 4 old and 3 new runs", full)


class Benchmark(Quiet):
    """Repo.benchmark with worktrees, cargo and the binaries mocked out."""

    def setUp(self):
        super().setUp()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        scratch = Path(directory.name)
        with mock.patch.object(bench, "run", return_value=f"{scratch}/.git\n"):
            self.repo = bench.Repo(scratch)
        self.repo.worktrees = lambda **_: contextlib.nullcontext(scratch)
        self.built = []

        def build(tree, chosen, target):
            self.built.append((tree.name, sorted(h.id for h in chosen)))
            return {h.id: (f"{tree.name}/{h.name}", "pkg") for h in chosen}

        self.measured = []

        def measure(binary, cwd, results, env, criterion_args=bench.CRITERION_ARGS):
            self.measured.append((binary, criterion_args))
            return {"case": 100}

        for name, fake in (
            ("harnesses", lambda _tree: KNOWN),
            ("build", build),
            ("measure", measure),
            ("this_machine", lambda: ([], True)),
        ):
            patch = mock.patch.object(bench, name, fake)
            patch.start()
            self.addCleanup(patch.stop)

    def test_runs_only_the_chosen_harnesses_on_the_chosen_schedule_with_the_filter(self):
        limits = bench.Limits(frozenset({"slate-db/find"}), "scan/", bench.QUICK_SCHEDULE)
        outcome = self.repo.benchmark(B, A, lambda _known: {"slate-db/find"}, limits)
        self.assertEqual(self.built, [("old", ["slate-db/find"]), ("new", ["slate-db/find"])])
        self.assertEqual([b for b, _ in self.measured], ["old/find", "new/find", "new/find", "old/find"])
        for _, args in self.measured:
            self.assertEqual(args[-1], "scan/")
        self.assertEqual(outcome.limits, limits)
        self.assertEqual([r.case for r in outcome.results], ["case"])

    def test_a_harness_the_filter_misses_is_skipped_and_the_rest_still_run(self):
        def measure(binary, cwd, results, env, criterion_args=bench.CRITERION_ARGS):
            self.measured.append((binary, criterion_args))
            if binary.endswith("/sql"):
                raise bench.NoMatch("sql has no case matching the filter")
            return {"case": 100}

        limits = bench.Limits(frozenset({"slate-db/find", "slate-sql/sql"}), "scan/")
        with mock.patch.object(bench, "measure", measure):
            outcome = self.repo.benchmark(B, A, lambda _known: set(limits.benches), limits)
        # One run of sql, not its whole schedule; all of find's.
        self.assertEqual([b for b, _ in self.measured].count("old/sql"), 1)
        self.assertNotIn("new/sql", [b for b, _ in self.measured])
        self.assertEqual(len(self.measured), 1 + len(bench.SCHEDULE))
        self.assertEqual([r.harness for r in outcome.results], ["slate-db/find"])
        self.assertEqual(outcome.skipped, ["slate-sql/sql (no case matches the filter)"])
        text = bench.report(outcome, "`main`")
        self.assertIn("Not compared: slate-sql/sql (no case matches the filter)", text)
        self.assertIn("slate-db/find: case", text)

    def test_other_benchmark_errors_still_stop_the_run(self):
        with mock.patch.object(bench, "measure", side_effect=bench.BenchError("crashed")):
            with self.assertRaisesRegex(bench.BenchError, "crashed"):
                self.repo.benchmark(B, A, lambda _known: {"slate-db/find"}, bench.Limits(filter="x"))

    def test_default_is_the_full_schedule_without_a_filter(self):
        self.repo.benchmark(B, A, lambda _known: {"slate-db/find"})
        self.assertEqual(len(self.measured), len(bench.SCHEDULE))
        self.assertTrue(all(args == bench.CRITERION_ARGS for _, args in self.measured))

    def test_the_outcome_records_whether_aslr_was_off(self):
        outcome = self.repo.benchmark(B, A, lambda _known: {"slate-db/find"})
        self.assertTrue(outcome.aslr_off)


class EmptyRun(Quiet):
    """measure() when the binary ran but criterion wrote no results."""

    def measure(self, criterion_args):
        with (
            tempfile.TemporaryDirectory() as d,
            mock.patch.object(bench, "build_running", return_value=False),
            mock.patch.object(bench, "run_quietly", return_value=True),
        ):
            return bench.measure("/x/sql", ".", Path(d) / "results", {}, criterion_args)

    def test_with_a_filter_it_is_a_miss(self):
        with self.assertRaisesRegex(bench.NoMatch, "sql has no case matching the filter"):
            self.measure(bench.Limits(filter="nope").criterion_args())

    def test_without_a_filter_it_is_an_error(self):
        with self.assertRaisesRegex(bench.BenchError, "sql produced no results") as caught:
            self.measure(bench.CRITERION_ARGS)
        self.assertNotIsInstance(caught.exception, bench.NoMatch)


class Full(Quiet):
    def setUp(self):
        super().setUp()
        self.repo = mock.Mock()
        self.repo.git.return_value = A
        self.repo.benchmark.return_value = bench.Outcome(B, A, [], [], 0)
        patch = mock.patch.object(bench, "full_baseline", return_value=("release v1", B))
        patch.start()
        self.addCleanup(patch.stop)

    def chosen(self, limits):
        with mock.patch("builtins.print"):
            self.assertEqual(bench.bench_full(self.repo, limits), 0)
        old, new, choose, passed = self.repo.benchmark.call_args.args
        self.assertEqual((old, new, passed), (B, A, limits))
        return choose(KNOWN)

    def test_runs_everything_by_default(self):
        self.assertEqual(self.chosen(bench.Limits()), set(KNOWN))

    def test_bench_limits_the_harnesses(self):
        self.assertEqual(self.chosen(bench.Limits(frozenset({"slate-db/write"}))), {"slate-db/write"})


class Compare(Quiet):
    """bench_compare with git and the measuring mocked out."""

    def setUp(self):
        super().setUp()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repo = mock.Mock()
        self.repo.git = lambda *a: {"rev-parse": {"old^{commit}": B, "new^{commit}": A}.get(a[2]), "-c": self.files}[a[0]]
        self.repo.save.side_effect = lambda name, body: self.saved.append((name, body))
        self.saved = []
        self.files = "crates/slate-trigger/src/lib.rs"
        result = bench.Result("slate-db/write", "case", 100, 150, 0.01)
        self.repo.benchmark.return_value = bench.Outcome(B, A, [result], [], 60)
        patch = mock.patch.object(bench, "run", side_effect=AssertionError("no commands"))
        patch.start()
        self.addCleanup(patch.stop)

    def compare(self, limits=bench.Limits()):
        with mock.patch("builtins.print") as printed, mock.patch.object(bench, "log"):
            self.assertEqual(bench.bench_compare(self.repo, bench.load_rules(), "old", "new", limits), 0)
        self.repo.fetch.assert_not_called()
        return printed

    def chosen(self):
        old, new, choose, _ = self.repo.benchmark.call_args.args
        self.assertEqual((old, new), (B, A))
        return choose(KNOWN)

    def test_without_bench_the_map_picks_from_the_diff(self):
        printed = self.compare()
        self.assertEqual(self.chosen(), {"slate-db/write"})
        (name, body), = self.saved
        self.assertTrue(name.startswith(f"compare-{B[:12]}-{A[:12]}-"), name)
        self.assertIn("1 of 1 benchmarks got slower", body)
        self.assertIn(f"against `old` {B}", body)
        printed.assert_called_once_with(body, flush=True)

    def test_bench_overrides_the_map(self):
        self.files = "README.md"
        limits = bench.Limits(frozenset({"slate-db/find"}))
        self.compare(limits)
        self.assertEqual(self.chosen(), {"slate-db/find"})
        self.assertEqual(self.repo.benchmark.call_args.args[3], limits)

    def test_unrecognised_code_runs_everything(self):
        self.files = "Cargo.lock"
        self.compare()
        self.assertEqual(self.chosen(), set(KNOWN))

    def test_nothing_selected_measures_nothing(self):
        self.files = "README.md"
        self.compare()
        self.repo.benchmark.assert_not_called()
        self.assertIn("name them with --bench", self.saved[0][1])


class Git(Quiet):
    def setUp(self):
        super().setUp()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        for args in (
            ["init", "-q", "-b", "main"],
            ["config", "user.name", "t"],
            ["config", "user.email", "t@example.com"],
            ["commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", "one"],
            ["worktree", "add", "-q", "-b", "mine", "mine"],
        ):
            subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True)
        self.repo = bench.Repo(self.root)
        self.head = self.repo.git("rev-parse", "HEAD")

    def listed(self):
        return self.repo.git("worktree", "list").count("\n") + 1

    def test_removes_only_its_own_worktrees_even_on_failure(self):
        with self.assertRaises(KeyError), self.repo.worktrees(old=self.head, new=self.head) as scratch:
            self.assertEqual(self.listed(), 4)
            (scratch / "old" / "untracked").write_text("x")
            raise KeyError
        self.assertEqual(self.listed(), 2)
        self.assertTrue((self.root / "mine").exists())
        self.assertFalse(scratch.exists())

    def test_compare_resolves_local_refs_without_fetching(self):
        with mock.patch("builtins.print"):
            self.assertEqual(bench.bench_compare(self.repo, bench.load_rules(), "main", "mine"), 0)
        (report,) = self.repo.reports.iterdir()
        self.assertIn(f"compare-{self.head[:12]}-{self.head[:12]}-", report.name)
        self.assertIn("No benchmarks to compare", report.read_text())

    def test_compare_picks_from_the_diff_between_local_refs_without_fetching(self):
        mine = self.root / "mine"
        changed = mine / "crates" / "slate-trigger" / "src" / "lib.rs"
        changed.parent.mkdir(parents=True)
        changed.write_text("// changed\n")
        for args in (["add", "."], ["commit", "-q", "--no-gpg-sign", "-m", "two"]):
            subprocess.run(["git", *args], cwd=mine, check=True, capture_output=True)
        theirs = self.repo.git("rev-parse", "mine")
        self.repo.fetch = mock.Mock()
        self.repo.benchmark = mock.Mock(return_value=bench.Outcome(self.head, theirs, [], [], 0))
        with mock.patch("builtins.print"), mock.patch.object(bench, "GitHub", side_effect=AssertionError("GitHub")):
            self.assertEqual(bench.bench_compare(self.repo, bench.load_rules(), "main", "mine"), 0)
        old, new, choose, _ = self.repo.benchmark.call_args.args
        self.assertEqual((old, new), (self.head, theirs))
        self.assertEqual(choose(KNOWN), {"slate-db/write"})
        self.repo.fetch.assert_not_called()

    def test_full_mode_prefers_a_release_tag(self):
        saved = self.root / "baseline"
        saved.write_text(self.head + "\n")
        with mock.patch.object(bench, "BASELINE_FILE", saved):
            self.assertEqual(bench.full_baseline(self.repo, self.head), ("saved commit", self.head))
            self.repo.git("tag", "nightly")
            self.repo.git("tag", "v1.0.0")
            self.assertEqual(bench.full_baseline(self.repo, self.head), ("release v1.0.0", self.head))
            self.repo.git("tag", "-d", "v1.0.0")
            saved.unlink()
            with self.assertRaises(bench.BenchError):
                bench.full_baseline(self.repo, self.head)


if __name__ == "__main__":
    unittest.main()
