use super::*;
use fsx::scan::{Selection, SymlinkMode, scan_selected};

pub(super) fn perform_unified_scan(
    root: &Path,
    args: &Args,
    scan_max_depth: usize,
    collect_entry_metadata: bool,
    show_all: bool,
    no_expand_git: bool,
    gitignore_matcher: Option<Arc<fsx::ignore::IgnoreMatcher>>,
) -> ScanResult {
    let mut request = physical::request(root, args, show_all);
    request.max_depth = Some(scan_max_depth);
    if args.follow_links {
        request.symlinks = SymlinkMode::Follow;
    }
    let (listing, errors) = scan_selected(
        &request,
        collect_entry_metadata,
        |parent, name, kind| {
            if gitignore_matcher
                .as_ref()
                .is_some_and(|matcher| matcher.is_ignored(&parent.join(name), kind.is_dir()))
            {
                Selection::Skip
            } else if no_expand_git
                && !(args.sizes || args.counts)
                && kind.is_dir()
                && name == ".git"
            {
                Selection::Leaf
            } else {
                Selection::Visit
            }
        },
        |entry| EntryStub {
            path: entry.path,
            name: entry.name.to_string_lossy().into_owned(),
            metadata: entry.metadata,
            file_type: entry.file_type,
            is_symlink: entry.is_symlink,
        },
    );
    ScanResult::from_listing(listing, errors)
}
