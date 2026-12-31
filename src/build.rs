use super::*;

#[derive(Clone, Copy)]
pub(super) enum TreeSortField {
    Name,
    Size,
    Time,
    Count,
}

#[derive(Clone, Copy)]
enum TreeSortOrder {
    Ascending,
    Descending,
}

#[derive(Clone, Copy)]
pub(super) struct TreeSort {
    pub(super) field: TreeSortField,
    order: TreeSortOrder,
}

pub(super) fn tree_sort(args: &Args) -> Option<TreeSort> {
    use TreeSortOrder::*;
    if let Some([field, order]) = args.sort.as_deref() {
        let field = if field.eq_ignore_ascii_case("size") {
            TreeSortField::Size
        } else if ["time", "date", "mtime"]
            .iter()
            .any(|value| field.eq_ignore_ascii_case(value))
        {
            TreeSortField::Time
        } else if ["count", "counts"]
            .iter()
            .any(|value| field.eq_ignore_ascii_case(value))
        {
            TreeSortField::Count
        } else {
            TreeSortField::Name
        };
        return Some(TreeSort {
            field,
            order: if order.eq_ignore_ascii_case("desc") {
                Descending
            } else {
                Ascending
            },
        });
    }
    let (field, order) = if args.sizes && !args.times && !args.counts {
        (TreeSortField::Size, Descending)
    } else if args.times && !args.sizes && !args.counts {
        (TreeSortField::Time, Descending)
    } else if args.counts && !args.sizes && !args.times {
        (TreeSortField::Count, Descending)
    } else {
        return None;
    };
    Some(TreeSort { field, order })
}

fn sort_cached_tree_keys<K: Ord>(
    entries: &mut Vec<&EntryStub>,
    limit: usize,
    order: TreeSortOrder,
    key: impl Fn(&EntryStub) -> K,
) {
    let mut keyed: Vec<_> = entries.drain(..).map(|entry| (key(entry), entry)).collect();
    let ascending = |(ak, a): &(K, &EntryStub), (bk, b): &(K, &EntryStub)| {
        ak.cmp(bk).then_with(|| a.path.cmp(&b.path))
    };
    let descending = |(ak, a): &(K, &EntryStub), (bk, b): &(K, &EntryStub)| {
        bk.cmp(ak).then_with(|| a.path.cmp(&b.path))
    };
    match order {
        TreeSortOrder::Ascending => aggregation::sort_prefix(&mut keyed, limit, ascending),
        TreeSortOrder::Descending => aggregation::sort_prefix(&mut keyed, limit, descending),
    }
    entries.extend(keyed.into_iter().map(|(_, entry)| entry));
}

pub(super) struct BuildContext<'a> {
    pub(super) args: &'a Args,
    pub(super) scan: &'a ScanResult,
    pub(super) no_expand_git: bool,
    pub(super) sort: Option<TreeSort>,
}

pub(super) fn build_tree_from_cache(
    path: &Path,
    metadata: Option<Metadata>,
    file_type: Option<std::fs::FileType>,
    is_symlink_hint: Option<bool>,
    depth: usize,
    context: &BuildContext<'_>,
) -> Option<Node> {
    let BuildContext {
        args,
        scan,
        no_expand_git,
        sort,
    } = *context;
    let is_dir = metadata
        .as_ref()
        .map(|m| m.is_dir())
        .or_else(|| file_type.map(|ft| ft.is_dir()))
        .unwrap_or(false);
    let is_symlink =
        is_symlink_hint.unwrap_or_else(|| file_type.map(|ft| ft.is_symlink()).unwrap_or(false));

    let totals = if is_dir && (args.sizes || args.counts) {
        scan.totals.get(path)
    } else {
        None
    };
    let true_size = if args.sizes && is_dir {
        totals.map_or(0, |t| t.allocated_size)
    } else {
        metadata
            .as_ref()
            .map(fsx::metadata::allocated_size)
            .unwrap_or(0)
    };
    let recursive_dir_count = totals.map_or(0, |t| t.dirs);
    let recursive_file_count = if args.counts {
        if is_dir {
            totals.map_or(0, |t| t.files)
        } else {
            1
        }
    } else {
        0
    };
    let direct_git_status = scan.git_statuses.get(path).copied();

    let mut node = Node {
        path: path.to_path_buf(),
        name: path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| ".".to_string()),
        metadata,
        children: Vec::new(),
        total_children_count: 0,
        omitted_size: 0,
        omitted_nonadditive: false,
        omitted_recursive_dir_count: 0,
        omitted_recursive_file_count: 0,
        omitted_dirs_count: 0,
        omitted_files_count: 0,
        is_dir,
        is_symlink,
        true_size,
        recursive_dir_count,
        recursive_file_count,
        git_status: direct_git_status,
    };

    let is_git_dir = path.file_name().map(|name| name == ".git").unwrap_or(false);

    if is_dir
        && depth < args.max_depth
        && !(no_expand_git && is_git_dir)
        && let Some(stubs) = scan.dir_children.get(path)
    {
        let mut entries = stubs
            .iter()
            .filter(|stub| !args.dirs_only || stub.file_type.is_dir())
            .collect::<Vec<_>>();

        let limit = if depth == 0 {
            entries.len()
        } else {
            entries.len().min(args.trunc)
        };
        let entry_size = |entry: &EntryStub| {
            if args.sizes && entry.file_type.is_dir() {
                scan.totals.get(&entry.path).map_or(0, |t| t.allocated_size)
            } else {
                entry
                    .metadata
                    .as_ref()
                    .map(fsx::metadata::allocated_size)
                    .unwrap_or(0)
            }
        };
        if let Some(sort) = sort {
            match sort.field {
                TreeSortField::Size => {
                    sort_cached_tree_keys(&mut entries, limit, sort.order, entry_size)
                }
                TreeSortField::Time => {
                    sort_cached_tree_keys(&mut entries, limit, sort.order, |entry| {
                        entry
                            .metadata
                            .as_ref()
                            .and_then(|metadata| metadata.modified().ok())
                    })
                }
                TreeSortField::Count => {
                    sort_cached_tree_keys(&mut entries, limit, sort.order, |entry| {
                        if entry.file_type.is_dir() {
                            scan.totals
                                .get(&entry.path)
                                .map_or(0, |t| t.dirs.saturating_add(t.files))
                        } else {
                            1
                        }
                    })
                }
                TreeSortField::Name => aggregation::sort_prefix(&mut entries, limit, |a, b| {
                    let primary = cmp_name(&a.name, &b.name);
                    if primary == Ordering::Equal {
                        a.path.cmp(&b.path)
                    } else if matches!(sort.order, TreeSortOrder::Descending) {
                        primary.reverse()
                    } else {
                        primary
                    }
                }),
            }
        } else {
            // Plain default: type grouping (directories first), then
            // alphabetical by name within each group.
            aggregation::sort_prefix(&mut entries, limit, |a, b| {
                b.file_type
                    .is_dir()
                    .cmp(&a.file_type.is_dir())
                    .then_with(|| cmp_name(&a.name, &b.name))
                    .then_with(|| a.path.cmp(&b.path))
            });
        }

        node.total_children_count = entries.len();
        // Only the suffix was omitted. Entries filtered by -d and the
        // displayed prefix must not contribute to the summary.
        let mut omitted_links = std::collections::HashSet::new();
        for stub in &entries[limit..] {
            let dir = stub.file_type.is_dir();
            if dir {
                node.omitted_dirs_count += 1;
            } else {
                node.omitted_files_count += 1;
            }
            if args.sizes {
                let duplicate = !args.no_dedupe_hardlinks
                    && !dir
                    && stub.metadata.as_ref().is_some_and(|md| {
                        md.nlink() > 1 && !omitted_links.insert((md.dev(), md.ino()))
                    });
                if !duplicate {
                    node.omitted_size = node.omitted_size.saturating_add(entry_size(stub));
                }
            }
            if args.counts {
                if dir {
                    let total = scan.totals.get(&stub.path);
                    let dirs = total.map_or(0, |t| t.dirs);
                    let files = total.map_or(0, |t| t.files);
                    node.omitted_recursive_dir_count = node
                        .omitted_recursive_dir_count
                        .saturating_add(dirs)
                        .saturating_add(1);
                    node.omitted_recursive_file_count =
                        node.omitted_recursive_file_count.saturating_add(files);
                } else {
                    node.omitted_recursive_file_count =
                        node.omitted_recursive_file_count.saturating_add(1);
                }
            }
        }

        // Sibling directories are independently sized: the same inode can
        // contribute to both. Never present that sum as a unique byte count.
        if args.sizes
            && !args.no_dedupe_hardlinks
            && node.omitted_dirs_count > 0
            && node.omitted_dirs_count + node.omitted_files_count > 1
        {
            let combined = entries[..limit]
                .iter()
                .fold(node.omitted_size, |size, stub| {
                    size.saturating_add(entry_size(stub))
                });
            let own = node
                .metadata
                .as_ref()
                .map(fsx::metadata::allocated_size)
                .unwrap_or_default();
            node.omitted_nonadditive = combined.saturating_add(own) > node.true_size;
        }
        for stub in entries.into_iter().take(limit) {
            if let Some(child_node) = build_tree_from_cache(
                &stub.path,
                stub.metadata.clone(),
                Some(stub.file_type),
                Some(stub.is_symlink),
                depth + 1,
                context,
            ) {
                node.children.push(child_node);
            }
        }
    }
    Some(node)
}
