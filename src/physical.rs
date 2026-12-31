use super::*;
use fsx::scan::{DirectoryListing, HardlinkMode, ScanRequest, SizeMode};

pub(super) fn request(root: &Path, args: &Args, show_all: bool) -> ScanRequest {
    ScanRequest {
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
            .unwrap_or_else(|| fsx::storage::Workload::Metadata.for_path(root)),
        ..ScanRequest::default()
    }
}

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
    let request = request(root, args, show_all);
    let live = || DirectoryListing::scan_with_errors(&request);
    #[cfg(feature = "index")]
    let (listing, errors) = indexed(&request)
        .map(|listing| (listing, 0))
        .or_else(live)?;
    #[cfg(not(feature = "index"))]
    let (listing, errors) = live()?;
    Some(render_data(listing, errors))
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

fn render_data(listing: DirectoryListing, errors: u64) -> ScanResult {
    let children = listing
        .children
        .into_iter()
        .map(|(dir, entries)| {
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
            (dir, stubs)
        })
        .collect();
    ScanResult::from_listing(
        DirectoryListing {
            totals: listing.totals,
            children,
        },
        errors,
    )
}
