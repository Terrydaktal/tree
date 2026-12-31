mod aggregation;
#[path = "../build-support/app_version_runtime.rs"]
mod app_version_runtime;
mod build;
mod git;
mod physical;
mod render;
mod scan;
#[cfg(test)]
mod tests;
use build::{BuildContext, build_tree_from_cache, tree_sort};
use git::{build_gitignore_matcher, load_git_statuses, write_git_status};
use render::{TreeStyle, print_node};
use scan::perform_unified_scan;

use chrono::{DateTime, Datelike, Local};
use clap::{Parser, ValueEnum};
use is_terminal::IsTerminal;
use lscolors::LsColors;
use rustc_hash::FxBuildHasher;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::ffi::OsString;
use std::fs::Metadata;
use std::io::{self, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

#[cfg(all(not(target_env = "msvc"), feature = "jemalloc"))]
#[global_allocator]
static GLOBAL: jemallocator::Jemalloc = jemallocator::Jemalloc;

#[derive(Parser, Debug)]
#[command(
    author,
    version,
    about = "Display a directory tree with optional recursive sizes and counts"
)]
struct Args {
    /// Print machine-readable build identity and exit
    #[arg(long)]
    build_info: bool,

    /// Directory to list
    #[arg(value_name = "PATH")]
    path: Option<PathBuf>,

    /// Toggle showing hidden files (double application cancels: -aa)
    #[arg(short = 'a', action = clap::ArgAction::Count)]
    all_toggles: u8,

    /// Max depth to display
    #[arg(short = 'L', default_value = "100", overrides_with = "max_depth")]
    max_depth: usize,

    /// Classify (add / for dirs, * for executables)
    #[arg(short = 'F', overrides_with = "classify")]
    classify: bool,

    /// Truncate depth 2+ entries to this value
    #[arg(short = 'T', long, default_value = "10", overrides_with = "trunc")]
    trunc: usize,

    /// Hide the "... and N more" summary rows
    #[arg(
        short = 'M',
        long = "hide-more-count",
        overrides_with = "hide_more_count"
    )]
    hide_more_count: bool,

    /// Alias for -L 20 -T 2
    #[arg(long = "deep", overrides_with = "deep")]
    deep: bool,

    /// Show directories only
    #[arg(short = 'd', long = "dirs-only", overrides_with = "dirs_only")]
    dirs_only: bool,

    /// Toggle .git expansion behavior (double application cancels: -GG)
    #[arg(short = 'G', long = "no-expand-git", action = clap::ArgAction::Count)]
    no_expand_git_toggles: u8,

    /// Hide files ignored by .gitignore and do not descend into ignored directories
    #[arg(long, overrides_with = "ignore")]
    ignore: bool,

    /// Show git status flags in a left-side column
    #[arg(long, overrides_with = "git")]
    git: bool,

    /// Suppress git status output
    #[arg(long, overrides_with = "no_git")]
    no_git: bool,

    /// Control color output [always, auto, never]
    #[arg(long, value_enum, default_value_t = OutputMode::Never, num_args = 0..=1, default_missing_value = "always", overrides_with = "color")]
    color: OutputMode,

    /// Control OSC 8 hyperlink output [always, auto, never]
    #[arg(long, value_enum, default_value_t = OutputMode::Auto, num_args = 0..=1, default_missing_value = "always", overrides_with = "hyperlink")]
    hyperlink: OutputMode,

    /// Follow symbolic links
    #[arg(short = 'f', long, overrides_with = "follow_links")]
    follow_links: bool,

    /// Show recursive sizes; by default keep the largest entries with the root at the bottom
    #[arg(short = 'S', long, overrides_with = "sizes")]
    sizes: bool,

    /// Disable hardlink inode dedup for --sizes (faster, may double-count hardlinks)
    #[arg(
        short = 'H',
        long = "no-dedupe-hardlinks",
        overrides_with = "no_dedupe_hardlinks"
    )]
    no_dedupe_hardlinks: bool,

    /// Show file modification times
    #[arg(short = 't', long, overrides_with = "times")]
    times: bool,

    /// Show total recursive directory and file counts
    #[arg(short = 'c', long, overrides_with = "counts")]
    counts: bool,

    /// Alias for -Stc (show sizes, times, and counts)
    #[arg(short = 'l', overrides_with = "long_listing")]
    long_listing: bool,

    /// Flip the displayed tree vertically (with -S, put the root back at the top)
    #[arg(short = 'r', long, overrides_with = "reverse")]
    reverse: bool,

    /// Cache shown output paths to /tmp/fzf-history-$USER/universal-last-{dirs,files}-<pid>
    #[arg(long, overrides_with = "cache_raw")]
    cache_raw: bool,

    /// Sort all levels by field and order (e.g. --sort size desc)
    #[arg(long, num_args = 2, value_names = ["FIELD", "ORDER"], overrides_with = "sort")]
    sort: Option<Vec<String>>,

    /// Scan workers (default: 1 on rotational disks, up to 8 on SSD, 16 on NVMe)
    #[arg(short = 'j', long, overrides_with = "threads")]
    threads: Option<usize>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum OutputMode {
    Always,
    Auto,
    Never,
}

fn output_mode_enabled(mode: OutputMode, is_tty: bool) -> bool {
    match mode {
        OutputMode::Always => true,
        OutputMode::Auto => is_tty,
        OutputMode::Never => false,
    }
}

fn write_size(out: &mut dyn Write, bytes: u64, colors: bool) -> io::Result<()> {
    let label = fsx::format_size_compact(bytes);
    let field = fsx::terminal::size_field(&label, bytes, colors);
    write!(out, "{field:>SIZE_COL_WIDTH$} ")
}

const SIZE_COL_WIDTH: usize = 7; // fits "1000.0K"

fn format_time(metadata: &Metadata) -> String {
    if let Ok(mtime) = metadata.modified() {
        let datetime: DateTime<Local> = mtime.into();
        let now = Local::now();
        fsx::format_time_display(datetime.timestamp(), now.year(), now.timestamp())
    } else {
        "-".to_string()
    }
}

fn format_count(value: u64) -> String {
    fsx::format_count(value)
}

fn count_num_len(value: u64) -> usize {
    format_count(value).len()
}

#[derive(Clone, Copy)]
struct CountColumnLayout {
    dir_width: usize,
    file_width: usize,
}

impl CountColumnLayout {
    fn pair_width(self) -> usize {
        self.dir_width + 1 + 1 + self.file_width + 1 // "<dir>d <file>f"
    }
}

fn write_recursive_count_pair(
    out: &mut dyn Write,
    dir_count: u64,
    file_count: u64,
    count_layout: CountColumnLayout,
    use_colors: bool,
) -> io::Result<()> {
    let dir_str = format_count(dir_count);
    let file_str = format_count(file_count);
    if use_colors {
        let count_color = "\x1b[1;33m";
        let color_reset = "\x1b[0m";
        write!(out, "{}{}{}d", count_color, dir_str, color_reset)?;
    } else {
        write!(out, "{}d", dir_str)?;
    }
    if count_layout.dir_width > dir_str.len() {
        write!(
            out,
            "{:width$}",
            "",
            width = count_layout.dir_width - dir_str.len()
        )?;
    }
    write!(out, " ")?;
    if use_colors {
        let count_color = "\x1b[1;33m";
        let color_reset = "\x1b[0m";
        write!(out, "{}{}{}f", count_color, file_str, color_reset)?;
    } else {
        write!(out, "{}f", file_str)?;
    }
    if count_layout.file_width > file_str.len() {
        write!(
            out,
            "{:width$}",
            "",
            width = count_layout.file_width - file_str.len()
        )?;
    }
    write!(out, " ")?;
    Ok(())
}

fn compute_count_column_layout(node: &Node, args: &Args) -> CountColumnLayout {
    let mut dir_width = 1usize;
    let mut file_width = 1usize;

    for child in &node.children {
        dir_width = dir_width.max(count_num_len(child.recursive_dir_count));
        file_width = file_width.max(count_num_len(child.recursive_file_count));
        if child.is_dir {
            let nested = compute_count_column_layout(child, args);
            dir_width = dir_width.max(nested.dir_width);
            file_width = file_width.max(nested.file_width);
        }
    }

    let child_count = node.children.len();
    if node.total_children_count > child_count
        && !args.hide_more_count
        && (!args.dirs_only || node.omitted_dirs_count > 0)
    {
        dir_width = dir_width.max(count_num_len(node.omitted_recursive_dir_count));
        file_width = file_width.max(count_num_len(node.omitted_recursive_file_count));
    }

    CountColumnLayout {
        dir_width,
        file_width,
    }
}

fn write_cache_raw_paths(dir_paths: &[PathBuf], file_paths: &[PathBuf]) -> std::io::Result<()> {
    fsx::path_cache::write_raw_paths(dir_paths, file_paths)
}

fn to_full_path(path: &Path) -> PathBuf {
    fsx::path::full_path(path)
}

fn is_executable_path(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .map(|md| md.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

fn shared_color_spec() -> &'static fsx::colors::ColorSpec {
    static SPEC: OnceLock<fsx::colors::ColorSpec> = OnceLock::new();
    SPEC.get_or_init(|| {
        fsx::colors::parse_ls_colors_value(&std::env::var("LS_COLORS").unwrap_or_default())
    })
}

fn cmp_name(a: &str, b: &str) -> Ordering {
    a.bytes()
        .map(|byte| byte.to_ascii_lowercase())
        .cmp(b.bytes().map(|byte| byte.to_ascii_lowercase()))
        .then_with(|| a.cmp(b))
}

struct Node {
    path: PathBuf,
    name: String,
    metadata: Option<Metadata>,
    children: Vec<Node>,
    total_children_count: usize,
    omitted_size: u64,
    omitted_nonadditive: bool,
    omitted_recursive_dir_count: u64,
    omitted_recursive_file_count: u64,
    omitted_dirs_count: usize,
    omitted_files_count: usize,
    is_dir: bool,
    is_symlink: bool,
    true_size: u64,
    recursive_dir_count: u64,
    recursive_file_count: u64,
    git_status: Option<fsx::git::Symbols>,
}

#[derive(Clone)]
struct EntryStub {
    name: String,
    path: PathBuf,
    metadata: Option<Metadata>,
    file_type: std::fs::FileType,
    is_symlink: bool,
}

struct ScanResult {
    dir_children: HashMap<PathBuf, Vec<EntryStub>>,
    totals: HashMap<PathBuf, fsx::scan::Aggregate>,
    git_statuses: HashMap<PathBuf, fsx::git::Symbols, FxBuildHasher>,
    errors: u64,
    overflowed: bool,
}

impl ScanResult {
    fn from_listing(listing: fsx::scan::DirectoryListing<EntryStub>, errors: u64) -> Self {
        Self {
            dir_children: listing.children,
            overflowed: listing.totals.values().any(|total| total.overflowed),
            totals: listing.totals,
            git_statuses: HashMap::default(),
            errors,
        }
    }
}

fn sort_requires_metadata(sort: &Option<Vec<String>>) -> bool {
    sort.as_ref()
        .and_then(|v| v.first())
        .map(|field| {
            matches!(
                field.to_ascii_lowercase().as_str(),
                "size" | "time" | "date" | "mtime"
            )
        })
        .unwrap_or(false)
}

fn scan_metadata_required(args: &Args) -> bool {
    // Classification and colours are presentation-only. print_node resolves
    // them for the selected nodes after truncation; sort/size/link traversal
    // still require a snapshot of entries that might never be printed.
    args.sizes || args.times || args.follow_links || sort_requires_metadata(&args.sort)
}

fn validate_sort(args: &Args) -> Result<(), String> {
    let Some(values) = &args.sort else {
        return Ok(());
    };
    if values.len() != 2 {
        return Err("--sort requires FIELD ORDER".to_string());
    }
    let field = values[0].to_ascii_lowercase();
    if !matches!(
        field.as_str(),
        "name" | "size" | "time" | "date" | "mtime" | "count" | "counts"
    ) {
        return Err(format!("invalid sort field {:?}", values[0]));
    }
    let order = values[1].to_ascii_lowercase();
    if !matches!(order.as_str(), "asc" | "desc") {
        return Err(format!("invalid sort order {:?}", values[1]));
    }
    Ok(())
}

/// Branches are oriented when rendering the tree, never by parsing a filename
/// or an OSC hyperlink. Reverse complete rows without allocating a second buffer.
fn reverse_rendered_output(output: &mut [u8]) {
    let len = output.len() - usize::from(output.ends_with(b"\n"));
    let content = &mut output[..len];
    content.reverse();
    for row in content.split_mut(|b| *b == b'\n') {
        row.reverse();
    }
}

fn recursive_scan_error(errors: u64) -> String {
    format!(
        "tree: recursive scan incomplete: {errors} unreadable entr{}",
        if errors == 1 { "y" } else { "ies" }
    )
}

fn parse_args_with_depth_shorthand() -> Args {
    let mut raw_args: Vec<OsString> = std::env::args_os().collect();
    if raw_args.len() >= 2 {
        let mut positional_indices: Vec<usize> = Vec::new();
        let mut shorthand_candidate: Option<usize> = None;
        let mut i = 1usize;
        let mut after_double_dash = false;

        while i < raw_args.len() {
            let arg = raw_args[i].to_string_lossy();

            if !after_double_dash {
                if arg == "--" {
                    after_double_dash = true;
                    i += 1;
                    continue;
                }

                // Options with value(s)
                if arg == "-L"
                    || arg == "--max-depth"
                    || arg == "-T"
                    || arg == "--trunc"
                    || arg == "-j"
                    || arg == "--threads"
                {
                    i += 2;
                    continue;
                }
                if arg == "--sort" {
                    i += 3;
                    continue;
                }
                if arg.starts_with("--max-depth=")
                    || arg.starts_with("--trunc=")
                    || arg.starts_with("--threads=")
                {
                    i += 1;
                    continue;
                }
                if arg.starts_with('-') {
                    i += 1;
                    continue;
                }
            }

            positional_indices.push(i);
            if !after_double_dash && !arg.is_empty() && arg.chars().all(|c| c.is_ascii_digit()) {
                shorthand_candidate = Some(i);
            }
            i += 1;
        }

        // If the only positional arg is numeric, treat it as -L shorthand.
        // Use `-- 3` to force numeric path literal.
        if positional_indices.len() == 1 && shorthand_candidate == Some(positional_indices[0]) {
            let idx = positional_indices[0];
            let depth = raw_args.remove(idx);
            raw_args.push(OsString::from("-L"));
            raw_args.push(depth);
        }
    }
    Args::parse_from(raw_args)
}

fn main() {
    app_version_runtime::handle_cli();
    let mut args = parse_args_with_depth_shorthand();
    if args.build_info {
        let info = fsx::build_info::BuildInfo {
            git_sha: env!("APP_VERSION_COMMIT"),
            git_dirty: env!("FSX_APP_GIT_DIRTY") == "true",
            ..fsx::build_info::current(env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION"))
        };
        fsx::build_info::print_json(info);
        return;
    }
    if args.long_listing {
        args.sizes = true;
        args.times = true;
        args.counts = true;
    }

    let show_all = args.all_toggles % 2 == 1;

    // .git expansion precedence:
    // - default: do not expand
    // - `-a` expands
    // - each `-G` flips the state (`-G -G` cancels back)
    let mut no_expand_git = !show_all;
    if args.no_expand_git_toggles % 2 == 1 {
        no_expand_git = !no_expand_git;
    }

    if args.deep {
        args.max_depth = 20;
        args.trunc = 2;
    }

    if let Err(error) = validate_sort(&args) {
        eprintln!("tree: {error}");
        std::process::exit(2);
    }

    let stdout_is_tty = io::stdout().is_terminal();
    let use_colors = output_mode_enabled(args.color, fsx::terminal::auto_color(stdout_is_tty));
    let use_hyperlinks = output_mode_enabled(args.hyperlink, stdout_is_tty);

    // The walker owns the invocation's configured pool. Creating a global Rayon
    // pool too doubles worker creation without providing any work for it.
    let lscolors = if use_colors {
        LsColors::from_env().unwrap_or_default()
    } else {
        LsColors::default()
    };

    let root_path = args
        .path
        .as_ref()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    if let Err(error) = std::fs::symlink_metadata(&root_path) {
        eprintln!("tree: {}: {error}", root_path.display());
        std::process::exit(1);
    }
    let root_abs = root_path
        .canonicalize()
        .unwrap_or_else(|_| root_path.clone());
    let need_metadata = scan_metadata_required(&args);
    let gitignore_matcher = build_gitignore_matcher(&root_abs, args.ignore);
    let use_git = args.git && !args.no_git;

    // PHASE 1: Scan
    let scan = if let Some(scan) = physical::scan(&root_abs, &args, show_all, no_expand_git) {
        scan
    } else {
        // `-L` caps scan depth unless recursive aggregates are requested.
        let mut scan_max_depth = if args.sizes || args.counts {
            usize::MAX
        } else {
            args.max_depth
        };
        if no_expand_git
            && root_abs
                .file_name()
                .map(|name| name == ".git")
                .unwrap_or(false)
        {
            scan_max_depth = 0;
        }
        perform_unified_scan(
            &root_abs,
            &args,
            scan_max_depth,
            need_metadata,
            show_all,
            no_expand_git,
            gitignore_matcher.as_ref().map(Arc::clone),
        )
    };
    let git_statuses = load_git_statuses(&root_abs, use_git);
    let scan = ScanResult {
        git_statuses,
        ..scan
    };
    if scan.overflowed {
        eprintln!(
            "tree: warning: one or more filesystem aggregates overflowed u64 and were saturated"
        );
    }

    let root_metadata = if need_metadata {
        if args.follow_links {
            root_abs.metadata().ok()
        } else {
            root_abs.symlink_metadata().ok()
        }
    } else {
        None
    };
    let root_file_type = root_abs.symlink_metadata().ok().map(|m| m.file_type());

    // PHASE 2: In-Memory Tree Build (Zero Disk IO)
    let sort = tree_sort(&args);
    // Select the largest entries before flipping, so -r changes only the
    // layout, not which entries survive truncation. Explicit sorts opt out.
    let implicit_size_sort =
        args.sort.is_none() && sort.is_some_and(|s| matches!(s.field, build::TreeSortField::Size));
    let root_node = build_tree_from_cache(
        &root_abs,
        root_metadata,
        root_file_type,
        None,
        0,
        &BuildContext {
            args: &args,
            scan: &scan,
            no_expand_git,
            sort,
        },
    );
    let scan_errors = scan.errors;
    // Nodes own all render facts. Release the duplicate paths, metadata and
    // aggregate maps before allocating the rendered output.
    drop(scan);

    let count_layout = if args.counts {
        root_node
            .as_ref()
            .map(|n| compute_count_column_layout(n, &args))
            .unwrap_or(CountColumnLayout {
                dir_width: 1,
                file_width: 1,
            })
    } else {
        CountColumnLayout {
            dir_width: 0,
            file_width: 0,
        }
    };

    let mut shown_dir_paths: Vec<PathBuf> = Vec::new();
    let mut shown_file_paths: Vec<PathBuf> = Vec::new();
    if args.cache_raw {
        let root_full_path = to_full_path(&root_abs);
        if let Some(root_node_ref) = root_node.as_ref() {
            if root_node_ref.is_dir {
                shown_dir_paths.push(root_full_path);
            } else {
                shown_file_paths.push(root_full_path);
            }
        } else if root_file_type.map(|ft| ft.is_dir()).unwrap_or(true) {
            shown_dir_paths.push(root_full_path);
        } else {
            shown_file_paths.push(root_full_path);
        }
    }

    let mut hyperlink_cache = fsx::terminal::HyperlinkCache::default();
    let root_label =
        fsx::terminal::escape_terminal_text(&root_path.display().to_string()).into_owned();
    let root_display = if use_hyperlinks {
        hyperlink_cache.direct_link(&root_abs, &root_label)
    } else {
        root_label
    };
    let mut out = Vec::new();
    let root_write_result = (|| -> io::Result<()> {
        if args.counts {
            write!(out, "{:width$}", "", width = count_layout.pair_width() + 1)?;
        }
        if use_git {
            write_git_status(&mut out, root_node.as_ref().and_then(|n| n.git_status))?;
        }
        if args.sizes {
            let root_size = root_node.as_ref().map(|n| n.true_size).unwrap_or(0);
            write_size(&mut out, root_size, use_colors)?;
        }
        if args.times {
            write!(out, "{:>17}", "")?;
        }
        writeln!(out, "{}", root_display)
    })();
    if let Err(err) = root_write_result {
        if err.kind() == io::ErrorKind::BrokenPipe {
            return;
        }
        eprintln!("failed to render output: {}", err);
        std::process::exit(1);
    }

    let reverse = args.reverse ^ implicit_size_sort;
    if let Some(root_node) = root_node
        && let Err(err) = print_node(
            &mut out,
            &root_node,
            &mut Vec::new(),
            &TreeStyle {
                reverse,
                args: &args,
                lscolors: &lscolors,
                use_hyperlinks,
                use_colors,
                use_git,
                count_layout,
            },
            &mut hyperlink_cache,
            &mut shown_dir_paths,
            &mut shown_file_paths,
        )
    {
        if err.kind() == io::ErrorKind::BrokenPipe {
            return;
        }
        eprintln!("failed to render output: {}", err);
        std::process::exit(1);
    }
    if reverse {
        reverse_rendered_output(&mut out);
        shown_dir_paths.reverse();
        shown_file_paths.reverse();
    }
    let mut stdout = io::stdout().lock();
    if let Err(err) = stdout.write_all(&out).and_then(|()| stdout.flush()) {
        if err.kind() == io::ErrorKind::BrokenPipe {
            return;
        }
        eprintln!("failed to write output: {}", err);
        std::process::exit(1);
    }
    if args.cache_raw
        && scan_errors == 0
        && let Err(err) = write_cache_raw_paths(&shown_dir_paths, &shown_file_paths)
    {
        eprintln!("failed to write --cache-raw file: {}", err);
        std::process::exit(1);
    }
    if scan_errors != 0 {
        // Preserve the usable portion of a recursive listing. A true-size walk
        // can encounter protected subtrees even when the requested root and
        // its visible entries were readable; report the exact incomplete count
        // after rendering, like Twig, while retaining a failing exit status.
        eprintln!("{}", recursive_scan_error(scan_errors));
        std::process::exit(1);
    }
}
