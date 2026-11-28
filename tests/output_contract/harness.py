"""Deterministic fixtures, process runners, and output tokenizers.

The tests in this package deliberately do not import implementation modules from
the tools.  Their expected values are derived from the fixture itself so that a
traversal or renderer regression cannot make the oracle agree with the bug.
"""

from __future__ import annotations

import os
import re
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Sequence


REPO_ROOT = Path(__file__).resolve().parents[2]


def _binary(name: str) -> Path:
    assert name == "tree"
    override = os.environ.get("FSX_TREE_BIN")
    binary = Path(override).resolve() if override else REPO_ROOT / "target/release/tree"
    if not binary.is_file() or not os.access(binary, os.X_OK):
        raise FileNotFoundError(f"build the release binary or set FSX_TREE_BIN: {binary}")
    return binary


BINARIES = {"tree": lambda: _binary("tree")}


ANSI_RE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
OSC8_RE = re.compile(r"\x1b\]8;;.*?(?:\x1b\\|\x07)")
OSC_RE = re.compile(r"\x1b\].*?(?:\x1b\\|\x07)")


def strip_ansi(text: str) -> str:
    """Remove SGR/control CSI sequences, preserving ordinary text."""

    return ANSI_RE.sub("", text)


def strip_terminal_controls(text: str) -> str:
    """Remove ANSI and OSC sequences for semantic assertions."""

    return OSC_RE.sub("", ANSI_RE.sub("", text))


def osc8_links(text: str) -> list[tuple[str, str]]:
    """Return ``(uri, label)`` pairs from OSC 8 hyperlinks."""

    links: list[tuple[str, str]] = []
    pattern = re.compile(r"\x1b\]8;;([^\x07\x1b]*)(?:\x07|\x1b\\)(.*?)(?:\x1b\]8;;(?:\x07|\x1b\\))")
    for match in pattern.finditer(text):
        links.append((match.group(1), strip_terminal_controls(match.group(2))))
    return links


def normalize_root(text: str, root: Path) -> str:
    """Make temporary fixture paths stable in failure messages."""

    return text.replace(str(root), "<ROOT>")


@dataclass(frozen=True)
class CommandResult:
    returncode: int
    stdout: str
    stderr: str

    @property
    def combined(self) -> str:
        return f"{self.stdout}\n{self.stderr}".strip()

    @property
    def plain(self) -> str:
        return strip_terminal_controls(self.combined)


def run_tool(
    name: str,
    args: Sequence[str | bytes | os.PathLike[str]],
    *,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    input_text: str = "",
    timeout: float = 20,
) -> CommandResult:
    """Run a tool in an isolated, reproducible terminal environment."""

    merged = os.environ.copy()
    merged.update(
        {
            "LC_ALL": "C",
            "LANG": "C",
            "TZ": "UTC",
            "COLUMNS": "120",
            "LINES": "40",
            "TERM": "xterm-256color",
            "NO_COLOR": "",
        }
    )
    binary = BINARIES[name]()
    cache_dir = tempfile.TemporaryDirectory(prefix="fsx-output-contract-cache-")
    state_dir = tempfile.TemporaryDirectory(prefix="fsx-output-contract-state-")
    merged["HOME"] = state_dir.name
    merged["XDG_CONFIG_HOME"] = state_dir.name
    merged["XDG_CACHE_HOME"] = cache_dir.name
    merged["XDG_STATE_HOME"] = state_dir.name
    merged["FSX_INDEX_DB"] = str(Path(cache_dir.name) / "missing.sqlite")
    if env:
        merged.update(env)
    try:
        proc = subprocess.run(
            [
                str(binary),
                *(
                    arg if isinstance(arg, (str, bytes)) else os.fspath(arg)
                    for arg in args
                ),
            ],
            cwd=str(cwd) if cwd else state_dir.name,
            input=input_text,
            text=True,
            capture_output=True,
            env=merged,
            timeout=timeout,
        )
    finally:
        state_dir.cleanup()
        cache_dir.cleanup()
    return CommandResult(proc.returncode, proc.stdout, proc.stderr)


class Fixture:
    """A deterministic filesystem fixture for subprocess output tests."""

    def __init__(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="fsx-output-contract-")
        self.root = Path(self._tmp.name)
        self.src = self.root / "src"
        self.dst = self.root / "dst"

    def close(self) -> None:
        self._tmp.cleanup()

    def __enter__(self) -> "Fixture":
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def write(self, relative: str, content: str = "x\n", *, executable: bool = False) -> Path:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        if executable:
            path.chmod(0o755)
        return path

    def mkdir(self, relative: str) -> Path:
        path = self.root / relative
        path.mkdir(parents=True, exist_ok=True)
        return path

    def symlink(self, relative: str, target: str) -> Path:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.symlink_to(target)
        return path

    def hardlink(self, relative: str, target: str) -> Path:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        os.link(self.root / target, path)
        return path

    def mtime(self, relative: str, timestamp: int) -> None:
        path = self.root / relative
        os.utime(path, (timestamp, timestamp), follow_symlinks=False)

    def canonical(self) -> Path:
        return self.root.resolve()

    def populate(self) -> None:
        """Create the common fixture used by semantic output tests."""

        self.mkdir("src/empty")
        self.mkdir("src/sub/deep")
        self.write("src/a.txt", "alpha\n")
        self.write("src/sub/b.txt", "bravo\n")
        self.write("src/run.sh", "#!/bin/sh\n", executable=True)
        self.write("src/.hidden", "hidden\n")
        self.write("src/space name.txt", "space\n")
        self.write("src/leading-dash", "dash\n")
        self.symlink("src/link", "a.txt")
        self.symlink("src/dir-link", "sub")
        self.symlink("src/dangling", "missing-target")
        self.hardlink("src/sub/a-hardlink.txt", "src/a.txt")
        self.mtime("src/a.txt", 1_700_000_000)
        self.mtime("src/sub/b.txt", 1_700_000_100)
        self.mtime("src/run.sh", 1_700_000_200)
        self.mkdir("dst")


def visible_names(path: Path, *, include_hidden: bool = False) -> set[str]:
    """Independent directory listing oracle based on lstat/scandir."""

    names = set()
    for entry in os.scandir(path):
        if not include_hidden and entry.name.startswith("."):
            continue
        names.add(entry.name)
    return names


def output_lines(result: CommandResult) -> list[str]:
    return [line for line in result.plain.splitlines() if line.strip()]


@dataclass(frozen=True)
class RenderedTreeEntry:
    """One parsed tree row, retaining hierarchy and the rendered classifier."""

    depth: int
    name: str
    classifier: str = ""

    @property
    def path_parts(self) -> tuple[str, ...]:
        return tuple(self.name.split("/"))


def parse_tree_entries(result: CommandResult, *, stop_at_tables: bool = True) -> list[RenderedTreeEntry]:
    """Parse branch rows without collapsing them into a name set."""

    entries: list[RenderedTreeEntry] = []
    for raw in strip_terminal_controls(result.combined).splitlines():
        line = raw.rstrip("\n")
        if stop_at_tables and line.startswith("Type  |"):
            break
        match = re.match(r"^(?P<indent>(?:(?:│   |    ))*)(?:├──|└──|┌──)\s?(?P<value>.*)$", line)
        if not match:
            continue
        indent = match.group("indent")
        value = match.group("value").rstrip()
        classifier = value[-1] if value and value[-1] in "/@*=>|" else ""
        if classifier:
            value = value[:-1]
        if value and not value.startswith("..."):
            entries.append(RenderedTreeEntry(len(indent) // 4, value, classifier))
    return entries


def tree_paths(result: CommandResult) -> list[tuple[str, ...]]:
    """Return parsed hierarchical paths in display order."""

    paths: list[tuple[str, ...]] = []
    ancestors: list[str] = []
    for entry in parse_tree_entries(result):
        ancestors = ancestors[: entry.depth]
        ancestors.append(entry.name)
        paths.append(tuple(ancestors))
    return paths


def rendered_tree_paths(entries: Sequence[RenderedTreeEntry]) -> list[tuple[str, ...]]:
    """Build hierarchical paths from an already parsed tree entry stream."""

    paths: list[tuple[str, ...]] = []
    ancestors: list[str] = []
    for entry in entries:
        ancestors = ancestors[: entry.depth]
        ancestors.append(entry.name)
        paths.append(tuple(ancestors))
    return paths


def tree_entry_names(result: CommandResult) -> set[str]:
    """Extract leaf names from Tree-style ``├──``/``└──`` rows."""

    return {entry.name for entry in parse_tree_entries(result)}
