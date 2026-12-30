use super::*;
use fsx::scan::{DirectoryListing, HardlinkMode, ScanRequest, SizeMode};

pub(super) fn scan(
    root: &Path,
    args: &Args,
    show_all: bool,
    no_expand_git: bool,
) -> Option<ScanResult> {
    if !(args.sizes || args.counts)
        || args.follow_links
        || args.ignore
        || (no_expand_git && root.file_name().is_some_and(|name| name == ".git"))
    {
        return None;
    }
    let request = ScanRequest {
        root: root.to_owned(),
        retain_depth: Some(args.max_depth),
        size_mode: if args.sizes {
            SizeMode::Allocated
        } else {
            SizeMode::None
        },
        count_dirs: args.counts,
        count_files: args.counts,
        hardlinks: if args.no_dedupe_hardlinks {
            HardlinkMode::CountEveryEntry
        } else {
            HardlinkMode::DeduplicateCandidates
        },
        show_hidden: show_all,
        threads: args
            .threads
            .unwrap_or_else(|| fsx::storage::Workload::Listing.for_path(root)),
        ..ScanRequest::default()
    };
    let live = || fsx::scan::physical_listing(&request);
    #[cfg(feature = "index")]
    let listing = indexed(&request).or_else(live)?;
    #[cfg(not(feature = "index"))]
    let listing = live()?;
    Some(render_data(listing, args))
}

#[cfg(feature = "index")]
fn indexed(request: &ScanRequest) -> Option<DirectoryListing> {
    if !request.show_hidden {
        return None;
    }
    // A full-depth rendering already visits the entire tree. Avoid paying
    // for both the filesystem walk and a large union of indexed roots.
    match request.retain_depth? {
        1 => (),
        2..=4 => return fsx::index::query_visible_levels(request),
        _ => return None,
    }
    let root = &request.root;
    let (stats, entries) = fsx::index::query_recursive_listing(
        root,
        request.hardlinks == HardlinkMode::DeduplicateCandidates,
        request.size_mode == SizeMode::Allocated,
    )?;
    let convert = |s: fsx::index::RecursiveStats| fsx::scan::Aggregate {
        allocated_size: s.allocated_size,
        files: s.files,
        dirs: s.dirs.saturating_sub(1),
        ..Default::default()
    };
    let mut listing = DirectoryListing::default();
    listing.children.insert(root.clone(), entries);
    listing.totals.insert(root.clone(), convert(stats.root));
    for (name, child) in stats.children {
        listing.totals.insert(root.join(name), convert(child));
    }
    Some(listing)
}

fn render_data(listing: DirectoryListing, args: &Args) -> ScanResult {
    let mut result = ScanResult {
        dir_children: Arc::new(DashMap::with_hasher(FxBuildHasher::default())),
        true_sizes: HashMap::default(),
        true_dir_counts: HashMap::default(),
        true_file_counts: HashMap::default(),
        git_statuses: HashMap::default(),
        errors: 0,
        overflowed: false,
    };
    for (dir, entries) in listing.children {
        let stubs = entries
            .into_iter()
            .map(|(name, metadata)| EntryStub {
                path: dir.join(&name),
                name: name.to_string_lossy().into_owned(),
                file_type: metadata.file_type(),
                is_symlink: metadata.is_symlink(),
                metadata: Some(metadata),
            })
            .collect();
        result.dir_children.insert(dir, stubs);
    }
    for (dir, totals) in listing.totals {
        result.overflowed |= totals.overflowed;
        if args.counts {
            result.true_dir_counts.insert(dir.clone(), totals.dirs);
            result.true_file_counts.insert(dir.clone(), totals.files);
        }
        if args.sizes {
            result.true_sizes.insert(dir, totals.allocated_size);
        }
    }
    result
}
