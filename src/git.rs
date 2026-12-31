use super::*;

fn find_git_root(start: &Path) -> Option<PathBuf> {
    start.ancestors().find_map(|ancestor| {
        let git_path = ancestor.join(".git");
        if git_path.exists() {
            Some(ancestor.to_path_buf())
        } else {
            None
        }
    })
}

pub(super) fn build_gitignore_matcher(
    root: &Path,
    enabled: bool,
) -> Option<Arc<fsx::ignore::IgnoreMatcher>> {
    if !enabled {
        return None;
    }
    let matcher_root = find_git_root(root).unwrap_or_else(|| root.to_path_buf());
    fsx::ignore::IgnoreMatcher::from_root(&matcher_root).map(Arc::new)
}

pub(super) fn load_git_statuses(
    root: &Path,
    enabled: bool,
) -> HashMap<PathBuf, fsx::git::Symbols, FxBuildHasher> {
    let mut statuses = HashMap::with_hasher(FxBuildHasher);
    if !enabled {
        return statuses;
    }
    let Some(repo) = find_git_root(root) else {
        return statuses;
    };
    let Ok(output) = fsx::git::status_output(&repo) else {
        return statuses;
    };
    if !output.status.success() {
        return statuses;
    }
    // Propagate once, including hidden/truncated descendants, without
    // building another map of allocated status strings first.
    for (status, rel) in fsx::git::paths(&output.stdout) {
        let path = repo.join(rel);
        for current in path.ancestors().take_while(|p| p.starts_with(root)) {
            if let Some(old) = statuses.get_mut(current) {
                let merged = fsx::git::merge_symbols(*old, status);
                if *old == merged {
                    break;
                }
                *old = merged;
            } else {
                statuses.insert(current.to_owned(), status);
            }
        }
    }
    statuses
}

pub(super) fn write_git_status(
    out: &mut dyn Write,
    status: Option<fsx::git::Symbols>,
) -> io::Result<()> {
    let (x, y) = status.unwrap_or(('-', '-'));
    write!(out, "{x}{y} ")
}
