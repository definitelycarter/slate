"""Run with: python3 -m unittest discover tools/bench"""

import contextlib
import io
import subprocess
import tempfile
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
        self.assertEqual(self.select("crates/slate-eval/src/apply/mod.rs"), {"slate-eval/apply"})

    def test_files_are_combined(self):
        both = self.select("crates/slate-eval/src/apply/mod.rs", "crates/slate-trigger/src/lib.rs")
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


class PullRequests(Quiet):
    def setUp(self):
        super().setUp()
        self.github = mock.Mock(spec=bench.GitHub)
        self.github.head.return_value = A
        self.repo = mock.Mock(spec=bench.Repo, root=Path("/somewhere/slate"))
        self.files = "crates/slate-trigger/src/lib.rs"
        self.repo.git.side_effect = lambda *a: {"merge-base": B, "-c": self.files}.get(a[0], "")
        slow = bench.Result("slate-db/write", "case", 100, 150, 0.01)
        self.repo.benchmark.return_value = bench.Outcome(B, A, [slow], [], 60)

    def bench(self, *prs):
        self.github.labelled.return_value = list(prs)
        return bench.bench_prs(self.repo, self.github, bench.load_rules(), None)

    def test_forks_are_skipped(self):
        self.assertEqual([p["number"] for p in bench.eligible([pr(1, fork=True), pr(2)])], [2])
        self.assertEqual([p["number"] for p in bench.eligible([pr(1), pr(2)], only=2)], [2])
        self.assertEqual(list(bench.eligible([pr(1, fork=True)], only=1)), [])

    def test_success_comments_with_the_commit_then_swaps_the_label(self):
        self.assertEqual(self.bench(pr()), 0)
        self.assertEqual([c[0] for c in self.github.method_calls[-2:]], ["comment", "mark_done"])
        body = self.github.comment.call_args.args[1]
        self.assertIn(A, body)
        self.assertIn("1 of 1 benchmarks got slower", body)

    def test_new_commits_during_the_run_keep_the_label(self):
        self.github.head.return_value = B
        self.assertEqual(self.bench(pr()), 0)
        self.github.comment.assert_called_once()
        self.github.mark_done.assert_not_called()

    def test_failure_keeps_the_label_reports_and_moves_on(self):
        good = self.repo.benchmark.return_value
        self.repo.benchmark.side_effect = [bench.BenchError("broke in /somewhere/slate/x"), good]
        self.assertEqual(self.bench(pr(1), pr(2)), 1)
        body = self.github.comment_error.call_args.args[2]
        self.assertIn("broke in <repo>/x", body)
        self.github.mark_done.assert_called_once_with(2)

    def test_docs_only_pr_builds_nothing(self):
        self.files = "README.md"
        self.assertEqual(self.bench(pr()), 0)
        self.repo.benchmark.assert_not_called()
        self.github.mark_done.assert_called_once()

    def test_dry_run_posts_nothing(self):
        github = bench.GitHub(Path("."), dry_run=True)
        with mock.patch.object(bench, "run") as command:
            github.comment(1, "x")
            github.comment_error(1, A, "x")
            github.mark_done(1)
        command.assert_not_called()

    def test_an_error_is_posted_once_per_commit(self):
        github = bench.GitHub(Path("."), dry_run=False)
        with mock.patch.object(bench, "run", return_value=f"<!-- slate-bench-error {A} -->") as command:
            github.comment_error(1, A, "x")
            self.assertEqual(command.call_count, 1)
            github.comment_error(1, B, "x")
            self.assertEqual(command.call_args.args[:3], ("gh", "pr", "comment"))


class Machine(Quiet):
    def test_second_lock_is_refused(self):
        with tempfile.TemporaryDirectory() as d, bench.locked(Path(d) / "lock"):
            with self.assertRaises(bench.Busy), bench.locked(Path(d) / "lock"):
                pass

    def test_exits_when_a_build_is_running(self):
        with mock.patch.object(bench, "build_running", return_value=True):
            self.assertEqual(bench.main(["--dry-run"]), 75)

    def test_a_run_disturbed_by_a_build_is_discarded(self):
        with mock.patch.object(bench, "build_running", return_value=True):
            self.assertFalse(bench.run_quietly(["true"], ".", None))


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
