# tree

A modern, high-performance version of the `tree` utility written in Rust.

## Features

- **Traversal**: Uses fsx-core for filtered, physical and indexed directory listings.
- **Modern Terminal Support**: Includes **OSC 8 Hyperlinks** (clickable files and directories) and respects the `LS_COLORS` environment variable.
- **Smart Truncation**: Displays the requested depth and truncates subdirectories at depth 2+ based on the `-T <value>` parameter with an `... and x more` entry.
- **Type Classification**: Supports the `-F` flag to add suffixes (`/` for directories, `@` for symbolic links, and `*` for executables).
- **Raw Path Cache**: Supports `--cache-raw` to write the currently displayed paths into cache files for downstream shell tooling.
- **Optimized**: Uses `jemalloc` where available and retains only the visible levels for depth-limited listings.

## Installation

### Prerequisites

- [Rust](https://www.rust-lang.org/tools/install) (latest stable or 2024 edition support)

### Building from Source

```bash
cargo build --locked --release
```

Build in the standalone repository root. The optimized binary is `target/release/tree`.

Cargo fetches the [shared fsx library](https://github.com/Terrydaktal/fsx-core)
at the revision pinned in `Cargo.toml` and `Cargo.lock`. No sibling checkout is required.
The default `index` feature lets unfiltered recursive listings with hidden
entries at depths 1 to 4 reuse a clean watcher index. Tree falls back to a live
scan when coverage is missing or stale. For a SQLite-free build with jemalloc,
use `cargo build --locked --release --no-default-features --features jemalloc`.

Use a full Git clone (not a shallow clone or a source archive) and Python 3.11+
at build time. `APP-VERSION` stores the manual history generation. The build
freezes `0.GENERATION.COMMIT_COUNT-BUILD_COUNT` into `--version`, `-V`,
`--build-info` and the ELF `.program_metadata` section. The commit count is
from **this repository**; the per-commit build counter starts at zero and is
stored locally in the ignored `.app-version/` directory. Git and Python are
not needed to read the installed binary's version. The Cargo package version
is independent of this display version.

CI tests the default and minimal release binaries on Linux and cross-builds
the no-default-feature ARM64 Android binary. To run the CLI tests locally,
build the release binary and run `python3 -B -m unittest discover -s tests/output_contract -v`.

### System Integration (Linux/macOS)

```bash
ln -s "$PWD/target/release/tree" "$HOME/.local/bin/tree"
```

## Usage

```bash
tree [OPTIONS] [PATH]
```

### Options

- `-a`: Toggle hidden files visibility (repeat to toggle back; e.g. `-a -a` cancels).
- `-L <MAX_DEPTH>`: Max depth to display (default: 100). A lone numeric positional arg is accepted as shorthand (e.g. `tree 3` or `tree -L 2 3` uses depth `3`). Use `tree -- 3` to force path `3`.
- `-F`: Classify (add `/` for dirs, `@` for symlinks, `*` for executables).
- `-T, --trunc <TRUNC>`: Truncate depth 2+ entries to this value (default: 10).
- `-M, --hide-more-count`: Hide `... and N more` summary rows.
- `-d, --dirs-only`: Show directories only.
- `-G, --no-expand-git`: Toggle `.git/` expansion state (repeat to toggle back; e.g. `-G -G` cancels).
- `--ignore`: Hide files matched by `.gitignore` and do not descend into ignored directories.
- `--git`: Show Git status flags in a left-side column.
- `--no-git`: Suppress Git status output.
- `--deep`: Alias for `-L 20 -T 2`.
- `-f, --follow-links`: Follow symbolic links.
- `-S, --sizes`: Show recursive sizes with the largest entries nearest the bottom and the root on the last line.
- `-H, --no-dedupe-hardlinks`: Count every name for `--sizes`, even if several names refer to the same inode. By default each displayed subtree counts an inode once. A parent can therefore be smaller than the sum of its children. The omitted row marks non-additive totals.
  The inotify daemon checks known external hardlinks and watches for new ones within a budget. If an unguarded file gains a new link outside the watched tree, writes through it can be missed until reconciliation. For a live comparison, use `FSX_INDEX_DB=/dev/null/unused tree -aS -L 2`.
- `-t, --times`: Show file modification times using the shared `ls`-style recent/old date layout.
- `-c, --counts`: Show total recursive counts as `dirs` and `files` columns before the tree.
- `-l`: Alias for `-Stc` (show sizes, times, and counts).
- `-r, --reverse`: Flip the displayed tree vertically without rescanning. With `-S` this puts the root at the top and shows the largest entries first. With plain `tree` or an explicit `--sort` it puts the root at the bottom.
- `--cache-raw`: Write shown full paths to session-scoped files in `/tmp/fzf-history-$USER/`:
  - `universal-last-dirs-<pid>`
  - `universal-last-files-<pid>`
- `--sort <FIELD> <ORDER>`: Sort all levels by `name`, `size`, or `time` in `asc` or `desc` order.
- Default ordering (without `--sort`) is:
  - `-S` only: keep the largest `-T` entries (default 10) at depth 2 and deeper, then flip the tree so siblings appear smallest to largest. The summary covers only omitted entries. Use `--sort size asc` to select the smallest entries instead and keep the root at the top.
  - `-t` only: `time desc`
  - `-c` only: `(dirs + files) desc`
  - otherwise: type grouping (directories first), then alphabetical by name
- `-j, --threads <THREADS>`: Override scan workers. Storage-aware defaults use one worker on rotational disks, up to eight on SSDs and up to sixteen on NVMe for recursive size scans.
- `--color[=always|auto|never]`: Control ANSI color output (default: `never`; bare `--color` means `always`).
  - Sizes blend from green through yellow (1 GiB) to dark red (500 GiB). Sizes of 500 GiB or more are bold. A nonempty `NO_COLOR` disables automatic colour. Omitted rows are dimmed.
- `--hyperlink[=always|auto|never]`: Control OSC 8 hyperlinks (default: `auto`; bare `--hyperlink` means `always`).
- Hyperlinks use the shared Unearth-compatible `file://` format. Visible item
  names link directly to the item, so clicking a directory opens it and a
  terminal middle-click handler receives that directory path.
- `-h, --help`: Print help.
- `-V, --version`: Print version.

## Project Structure

- `src/main.rs`: CLI, request orchestration and error reporting.
- `src/physical.rs`, `src/scan.rs`: route physical, indexed and filtered requests to fsx.
- `src/build.rs`, `src/aggregation.rs`: construct visible rows and select the sorted prefix.
- `src/git.rs`, `src/render.rs`: Git integration, branch layout and terminal output.
- `Cargo.toml`: Dependency and optimization profile configuration.
- `.cargo/config.toml`: Portable CPU defaults for release builds.
- `tests/output_contract/`: Black-box tests with temporary filesystem fixtures and a reviewed rendering golden.

Tree delegates traversal, hardlink accounting, Git-ignore matching, status parsing,
path normalization, formatting and raw fzf path-cache output to `fsx`. Filtered and
link-following requests supply a skip/leaf/visit policy to the shared scanner.
Tree owns which items to show, sorting, truncation, reverse layout and branch rendering.

When a recursive size scan reaches protected subtrees, Tree renders the readable portion and then
reports the exact number of unreadable entries as
`tree: recursive scan incomplete: N unreadable entries`; it still exits non-zero so callers cannot
mistake a partial total for a complete one.

## License

MIT
