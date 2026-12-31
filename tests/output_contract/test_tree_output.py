from __future__ import annotations

import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

try:
    from .harness import (
        BINARIES,
        Fixture,
        osc8_links,
        output_lines,
        run_tool,
        tree_paths,
        strip_terminal_controls,
        tree_entry_names,
        visible_names,
    )
except ImportError:  # unittest discover -s tests/output_contract
    from harness import (  # type: ignore
        BINARIES,
        Fixture,
        osc8_links,
        output_lines,
        run_tool,
        strip_terminal_controls,
        tree_entry_names,
        tree_paths,
        visible_names,
    )


class TreeOutputContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.fixture = Fixture()
        self.fixture.populate()

    def tearDown(self) -> None:
        self.fixture.close()

    def test_default_and_hidden_listing_match_independent_scandir_oracle(self) -> None:
        result = run_tool("tree", ["--color", "never", "--hyperlink", "never", self.fixture.src])
        self.assertEqual(result.returncode, 0, result.plain)
        self.assertEqual(
            tree_entry_names(result) & visible_names(self.fixture.src),
            visible_names(self.fixture.src),
        )
        self.assertNotIn(".hidden", tree_entry_names(result))

        hidden = run_tool(
            "tree",
            ["-a", "--color", "never", "--hyperlink", "never", self.fixture.src],
        )
        self.assertEqual(hidden.returncode, 0, hidden.plain)
        self.assertTrue(
            visible_names(self.fixture.src, include_hidden=True).issubset(tree_entry_names(hidden)),
            hidden.plain,
        )
        self.assertIn(".hidden", tree_entry_names(hidden))

    def test_tree_ast_preserves_nested_hierarchy(self) -> None:
        result = run_tool(
            "tree",
            ["-a", "-F", "-L", "3", "--color", "never", "--hyperlink", "never", self.fixture.src],
        )
        self.assertEqual(result.returncode, 0, result.plain)
        self.assertEqual(
            set(tree_paths(result)),
            {
                ("empty",),
                ("sub",),
                ("sub", "deep"),
                ("sub", "a-hardlink.txt"),
                ("sub", "b.txt"),
                ("a.txt",),
                ("run.sh",),
                (".hidden",),
                ("space name.txt",),
                ("leading-dash",),
                ("link",),
                ("dir-link",),
                ("dangling",),
            },
            result.plain,
        )

    def test_classified_rendering_matches_reviewed_golden(self) -> None:
        result = run_tool(
            "tree",
            ["-a", "-F", "-L", "3", "--color", "never", "--hyperlink", "never", self.fixture.src],
        )
        self.assertEqual(result.returncode, 0, result.plain)
        golden = (Path(__file__).parent / "goldens" / "tree_classified.txt").read_text()
        self.assertEqual(result.plain.replace(str(self.fixture.root), "<ROOT>"), golden.strip())

    def test_classifiers_are_type_derived(self) -> None:
        result = run_tool(
            "tree",
            ["-a", "-F", "--color", "never", "--hyperlink", "never", self.fixture.src],
        )
        self.assertEqual(result.returncode, 0, result.plain)
        plain = strip_terminal_controls(result.combined)
        self.assertRegex(plain, r"empty/")
        self.assertRegex(plain, r"run\.sh\*")
        self.assertRegex(plain, r"link@")
        self.assertRegex(plain, r"dir-link@")

    def test_depth_and_dirs_only_never_leak_descendants(self) -> None:
        shallow = run_tool(
            "tree",
            ["-a", "-L", "1", "--color", "never", "--hyperlink", "never", self.fixture.src],
        )
        self.assertEqual(shallow.returncode, 0, shallow.plain)
        self.assertNotIn("deep", shallow.plain)
        self.assertNotIn("b.txt", shallow.plain)

        dirs = run_tool(
            "tree",
            ["-a", "-d", "--color", "never", "--hyperlink", "never", self.fixture.src],
        )
        self.assertEqual(dirs.returncode, 0, dirs.plain)
        names = tree_entry_names(dirs)
        self.assertIn("empty", names)
        self.assertIn("sub", names)
        self.assertNotIn("a.txt", names)
        self.assertNotIn("run.sh", names)

    def test_sort_is_deterministic_and_reverse_is_an_involution(self) -> None:
        first = run_tool(
            "tree",
            ["-a", "--sort", "name", "asc", "--color", "never", "--hyperlink", "never", self.fixture.src],
        )
        second = run_tool(
            "tree",
            ["-a", "--sort", "name", "asc", "--color", "never", "--hyperlink", "never", self.fixture.src],
        )
        self.assertEqual(first.returncode, 0, first.plain)
        self.assertEqual(first.plain, second.plain)

        reversed_result = run_tool(
            "tree",
            ["-a", "-r", "--sort", "name", "asc", "--color", "never", "--hyperlink", "never", self.fixture.src],
        )
        self.assertEqual(reversed_result.returncode, 0, reversed_result.plain)
        def row_name(line: str) -> str:
            value = re.split(r"├──|└──|┌──", line, maxsplit=1)[1].strip()
            return re.sub(r"[/@*=>|]+$", "", value)

        first_rows = [row_name(line) for line in output_lines(first) if "──" in line]
        reverse_rows = [row_name(line) for line in output_lines(reversed_result) if "──" in line]
        self.assertEqual(reverse_rows, list(reversed(first_rows)))

    def test_size_time_count_modes_expose_metadata_without_changing_paths(self) -> None:
        result = run_tool(
            "tree",
            ["-a", "-l", "--color", "never", "--hyperlink", "never", self.fixture.src],
        )
        self.assertEqual(result.returncode, 0, result.plain)
        self.assertIn("a.txt", result.plain)
        self.assertIn("run.sh", result.plain)
        self.assertNotIn("Traceback", result.plain)

    def test_recursive_size_keeps_partial_listing_when_subtree_is_unreadable(self) -> None:
        blocked = self.fixture.src / "blocked"
        blocked.mkdir()
        (blocked / "hidden.txt").write_text("hidden\n", encoding="utf-8")
        blocked.chmod(0)
        try:
            if os.access(blocked, os.R_OK):
                self.skipTest("filesystem permissions are not enforced for this test user")
            result = run_tool(
                "tree",
                ["-S", "-L", "1", "--color", "never", "--hyperlink", "never", self.fixture.src],
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("blocked", result.plain)
            self.assertIn("tree: recursive scan incomplete: 1 unreadable entry", result.plain)
        finally:
            blocked.chmod(0o700)

    def test_recursive_sizes_default_to_root_last_and_reverse_restores_root_first(self) -> None:
        root = self.fixture.mkdir("sizes")
        for folder, scale in (("a-small", 1), ("z-large", 4)):
            directory = self.fixture.mkdir(f"sizes/{folder}")
            (directory / "small").write_bytes(os.urandom(scale * 16384))
            (directory / "large").write_bytes(os.urandom(scale * 65536))

        args = ["-S", "-L", "2", "--color=always", "--hyperlink=always"]
        normal = run_tool("tree", args, cwd=root)
        flipped = run_tool("tree", [*args, "-r"], cwd=root)
        self.assertEqual(normal.returncode, 0, normal.plain)
        self.assertEqual(flipped.returncode, 0, flipped.plain)
        expected = ["small", "large", "a-small", "small", "large", "z-large", "."]
        self.assertEqual([row.split()[-1] for row in output_lines(normal)], expected)
        self.assertEqual([row.split()[-1] for row in output_lines(flipped)], expected[::-1])
        self.assertEqual(flipped.stdout.splitlines()[0], normal.stdout.splitlines()[-1])
        self.assertEqual(osc8_links(normal.stdout)[-1][1], ".")

    def test_implicit_flip_only_applies_to_size_sort(self) -> None:
        for flags in ([], ["-l"], ["-S", "-c"], ["-S", "--sort", "size", "desc"],
                      ["-S", "--sort", "size", "asc"], ["-S", "--sort", "name", "asc"]):
            for reverse in (False, True):
                with self.subTest(flags=flags, reverse=reverse):
                    args = [*flags, "-L", "1", "--color=never", "--hyperlink=never"]
                    if reverse:
                        args.append("-r")
                    result = run_tool("tree", args, cwd=self.fixture.src)
                    self.assertEqual(result.returncode, 0, result.plain)
                    root_row = output_lines(result)[-1 if reverse else 0]
                    self.assertEqual(root_row.split()[-1], ".", result.plain)

    def test_reverse_preserves_branch_names_and_publishes_in_order(self) -> None:
        root = self.fixture.mkdir("branches")
        names = ["a ├── b └── c", "z"]
        for n, name in enumerate(names, 1):
            (root / name).write_bytes(os.urandom(n * 65536))
        with tempfile.TemporaryDirectory(dir="/tmp", prefix="fzf-history-") as private:
            env = {"USER": Path(private).name.removeprefix("fzf-history-"), "FISH_PID": "123"}
            result = run_tool("tree", ["-aS", "--cache-raw", root], env=env)
            self.assertEqual(result.returncode, 0, result.plain)
            self.assertIn("┌── " + names[0], result.stdout)
            cache = Path(private) / "universal-last-files-123"
            self.assertEqual(cache.read_text().splitlines(), [str(root / n) for n in names])
            if Path("/dev/full").exists():
                with open("/dev/full", "wb") as full:
                    proc = subprocess.run(
                        [BINARIES["tree"](), "-aSr", "--cache-raw", root],
                        env={**os.environ, **env, "FSX_INDEX_DB": str(root / "missing.sqlite")},
                        stdout=full, stderr=subprocess.PIPE, timeout=5,
                    )
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn(b"failed to write", proc.stderr)
                self.assertEqual(cache.read_text().splitlines(), [str(root / n) for n in names])

    def test_omitted_links_count_once_unless_disabled(self) -> None:
        bucket = self.fixture.mkdir("links/bucket")
        first = bucket / "linked"
        first.write_bytes(os.urandom(65536))
        for n in range(3):
            os.link(first, bucket / str(n))
        (bucket / "big").write_bytes(os.urandom(262144))
        for flags, multiplier in [("-aS", 1), ("-aSH", 4)]:
            result = run_tool("tree", [flags, "-T1", "-L2", bucket.parent])
            self.assertEqual(result.returncode, 0, result.plain)
            row, = (r for r in output_lines(result) if "4 more files" in r)
            self.assertEqual(row.split()[0], f"{first.stat().st_blocks * multiplier / 2:.1f}K")

    def test_truncated_sizes_keep_largest_and_sum_only_omitted_entries(self) -> None:
        root = self.fixture.mkdir("sizes/bucket").parent
        bucket = root / "bucket"
        for i in range(12):
            (bucket / f"item-{i:02}").write_bytes(os.urandom(i * 16384))

        def listing(*flags: str) -> tuple[list[str], str]:
            result = run_tool("tree", ["-S", "-L", "2", *flags, root])
            self.assertEqual(result.returncode, 0, result.plain)
            rows = output_lines(result)
            names = [row.split()[-1] for row in rows if "item-" in row]
            return names, next(row.strip() for row in rows if "... and " in row)

        names, summary = listing()
        self.assertEqual(names, [f"item-{i:02}" for i in range(2, 12)])
        omitted_kib = (bucket / "item-01").stat().st_blocks / 2
        self.assertEqual(summary, f"{omitted_kib:.1f}K     ┌── ... and 2 more files")
        self.assertEqual(listing("-T", "2")[0], ["item-10", "item-11"])
        self.assertEqual(listing("-T", "2", "-r")[0], ["item-11", "item-10"])
        self.assertEqual(listing("-T", "2", "--sort", "size", "desc")[0], ["item-11", "item-10"])
        self.assertEqual(listing("-T", "2", "--sort", "size", "asc")[0], ["item-00", "item-01"])

    def test_truncated_directory_sizes_use_recursive_totals_and_break_ties_by_path(self) -> None:
        root = self.fixture.mkdir("sizes/bucket").parent
        for name in ("z-empty", "a-empty", "largest", "middle"):
            (root / "bucket" / name).mkdir()
        (root / "bucket/middle/data").write_bytes(os.urandom(65536))
        (root / "bucket/largest/data").write_bytes(os.urandom(131072))
        (root / "bucket/excluded").write_bytes(os.urandom(262144))
        result = run_tool("tree", ["-S", "-d", "-L", "2", "-T", "3", root])
        self.assertEqual(result.returncode, 0, result.plain)
        rows = output_lines(result)
        self.assertEqual([row.split()[-1] for row in rows[1:-2]], ["a-empty", "middle", "largest"])
        self.assertTrue(rows[0].endswith("... and 1 more dir"), result.plain)

    def test_omitted_summary_dims_fields_but_not_tree_guides(self) -> None:
        root = self.fixture.mkdir("summary")
        self.fixture.write("summary/bucket/one")
        self.fixture.write("summary/bucket/two")
        self.fixture.write("summary/last", "")
        for flags, connector in [(["-S"], "┌──"), (["-S", "-r"], "└──"), (["-l"], "└──"), ([], "└──")]:
            with self.subTest(flags=flags):
                args = [*flags, "-T", "1", "--no-git", "--hyperlink=never", root]
                result = run_tool("tree", ["--color=always", *args])
                plain = run_tool("tree", ["--color=never", *args])
                self.assertEqual(result.returncode, 0, result.plain)
                self.assertEqual(strip_terminal_controls(result.stdout), plain.stdout)
                line, = [row for row in result.stdout.splitlines() if "... and " in row]
                prefix, label = line.split(f"│   {connector} ")
                self.assertEqual(label, "\x1b[2m... and 1 more file\x1b[0m")
                if flags:
                    self.assertTrue(prefix.startswith("\x1b[2m\x1b[38;2;"), repr(line))
                    self.assertTrue(prefix.rstrip().endswith("\x1b[0m"), repr(line))
                else:
                    self.assertEqual(prefix, "")

    def test_always_color_and_hyperlink_emit_real_terminal_sequences(self) -> None:
        colored = run_tool(
            "tree",
            ["-F", "--color", "always", "--hyperlink", "never", self.fixture.src],
        )
        self.assertEqual(colored.returncode, 0, strip_terminal_controls(colored.combined))
        self.assertIn("\x1b[", colored.combined)

        linked = run_tool(
            "tree",
            ["--color", "never", "--hyperlink", "always", self.fixture.src],
        )
        self.assertEqual(linked.returncode, 0, linked.plain)
        links = osc8_links(linked.combined)
        self.assertTrue(links, repr(linked.combined))
        self.assertTrue(any("a.txt" in label for _uri, label in links))
        self.assertTrue(any(uri.startswith("file://") for uri, _label in links))

    def test_git_ignore_and_error_contracts_are_explicit(self) -> None:
        git_dir = self.fixture.src
        subprocess.run(["git", "-C", str(git_dir), "init", "-q"], check=True)
        (git_dir / ".gitignore").write_text("ignored.txt\n", encoding="utf-8")
        self.fixture.write("src/ignored.txt", "ignored\n")
        git = run_tool(
            "tree",
            ["-a", "--git", "--ignore", "--color", "never", "--hyperlink", "never", git_dir],
        )
        self.assertEqual(git.returncode, 0, git.plain)
        self.assertNotIn("ignored.txt", git.plain)

        missing = run_tool(
            "tree",
            ["--color", "never", "--hyperlink", "never", self.fixture.root / "missing"],
        )
        self.assertTrue(missing.stderr or missing.stdout)

    def test_follow_links_preserves_root_and_distinct_descendants(self) -> None:
        root = self.fixture.mkdir("ordinary")
        self.fixture.write("ordinary/level/nested/item", "test")
        self.fixture.write("ordinary/other", "other")
        for depth in (1, 2, 4):
            for flags in ("-a", "-aS", "-aSc", "-ac"):
                args = [flags, "-L", str(depth), "--color=never", "--hyperlink=never", root]
                with self.subTest(depth=depth, flags=flags):
                    expected = run_tool("tree", args)
                    actual = run_tool("tree", ["-f", *args])
                    self.assertEqual(expected.returncode, 0, expected.plain)
                    self.assertIn("other", expected.stdout)
                    self.assertEqual(actual.returncode, 0, actual.plain)
                    self.assertEqual(actual.stdout, expected.stdout)
        self.fixture.symlink("ordinary/level/nested/loop", "../..")
        loop = run_tool("tree", ["-afSc", "-L", "8", root])
        self.assertEqual(loop.returncode, 0, loop.plain)
        self.assertEqual(loop.stdout.count("item"), 1, loop.stdout)

    def test_boolean_option_matrix_is_exhaustive_for_scan_policy_flags(self) -> None:
        """Every valid combination of Tree's scan/display policy toggles runs."""

        flags = ("-a", "-d", "-f", "-S", "-H", "-c")
        for mask in range(1 << len(flags)):
            selected = [flag for bit, flag in enumerate(flags) if mask & (1 << bit)]
            with self.subTest(flags=selected):
                result = run_tool(
                    "tree",
                    [*selected, "-L", "3", "--color", "never", "--hyperlink", "never", self.fixture.src],
                )
                self.assertEqual(result.returncode, 0, result.plain)
                self.assertNotIn("panic", result.plain.lower())
                self.assertIn("empty", result.stdout)
                if "-f" in selected and "-d" not in selected:
                    self.assertIn("dangling", result.stdout)
                self.assertEqual("run.sh" in result.stdout, "-d" not in selected)


if __name__ == "__main__":
    unittest.main()
