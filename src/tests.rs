use super::*;
use std::ffi::OsString;
use std::os::unix::fs::PermissionsExt;

#[test]
fn name_comparison_matches_allocating_ascii_order() {
    for a in ["", "a", "A", "Zoo", "zoo", "α", "é", "file12", "FILE2"] {
        for b in ["", "b", "B", "Zoo", "zoo", "α", "É", "file2", "FILE12"] {
            assert_eq!(
                cmp_name(a, b),
                a.to_ascii_lowercase()
                    .cmp(&b.to_ascii_lowercase())
                    .then_with(|| a.cmp(b))
            );
        }
    }
}

#[test]
fn presentation_does_not_force_a_full_metadata_scan() {
    for args in [
        ["tree", "--color=auto", "-F"],
        ["tree", "--color=always", "-d"],
    ] {
        assert!(!scan_metadata_required(&Args::parse_from(args)));
    }
    for flag in ["-S", "-f", "-t"] {
        assert!(scan_metadata_required(&Args::parse_from(["tree", flag])));
    }
    assert!(scan_metadata_required(&Args::parse_from([
        "tree", "--sort", "mtime", "asc"
    ])));
}

#[test]
fn truncated_classified_listing_does_not_stat_each_hidden_candidate() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("wide");
    std::fs::create_dir(&dir).unwrap();
    for i in 0..32 {
        std::fs::write(dir.join(format!("entry-{i:02}")), b"").unwrap();
    }
    let args = Args::parse_from(["tree", "-F", "-L", "2", "-T", "1", "--color=always"]);
    let scan = perform_unified_scan(
        temp.path(),
        &args,
        2,
        scan_metadata_required(&args),
        true,
        false,
        None,
    );
    let candidates = scan.dir_children.get(&dir).unwrap();
    assert_eq!(candidates.len(), 32);
    assert!(candidates.iter().all(|entry| entry.metadata.is_none()));
}

#[test]
fn reverse_render_preserves_ansi_links_and_newline_contract() {
    let text = ".\n├── \x1b[31mred\x1b[0m\n┌── \x1b]8;;file:///tmp/b\x1b\\b\x1b]8;;\x1b\\\n";
    let expected = "┌── \x1b]8;;file:///tmp/b\x1b\\b\x1b]8;;\x1b\\\n├── \x1b[31mred\x1b[0m\n.\n";
    for (source, expected) in [
        (text, expected),
        (text.trim_end(), expected.trim_end()),
        ("", ""),
        ("\n", "\n"),
    ] {
        let mut bytes = source.as_bytes().to_vec();
        reverse_rendered_output(&mut bytes);
        assert_eq!(bytes, expected.as_bytes());
    }
}

fn shallow_size_args(path: &Path) -> Args {
    Args::try_parse_from([
        OsString::from("tree"),
        OsString::from("-a"),
        OsString::from("-L"),
        OsString::from("1"),
        OsString::from("-S"),
        path.as_os_str().to_os_string(),
    ])
    .expect("parse tree test arguments")
}

fn allocated(path: &Path) -> u64 {
    let metadata = path.symlink_metadata().expect("fixture metadata");
    fsx::metadata::allocated_size(&metadata)
}

#[test]
fn reverse_render_keeps_top_level_and_root_punctuation() {
    let output = ".\n├── dir/\n│   ├── child\n│   ┌── child2\n┌── last\n";
    let mut bytes = output.as_bytes().to_vec();
    reverse_rendered_output(&mut bytes);
    let reversed = String::from_utf8(bytes).expect("utf8");
    let lines: Vec<&str> = reversed.lines().collect();
    assert_eq!(lines.first(), Some(&"┌── last"));
    assert_eq!(lines.get(1), Some(&"│   ┌── child2"));
    assert_eq!(lines.last(), Some(&"."));
}

#[test]
fn reverse_render_handles_wide_tree_glyphs_without_byte_slicing() {
    let mut bytes = ".\n  15.6G 2026-08-09 12:00 │   ┌── a ├── b └── c/\n"
        .as_bytes()
        .to_vec();
    reverse_rendered_output(&mut bytes);
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        "  15.6G 2026-08-09 12:00 │   ┌── a ├── b └── c/\n.\n"
    );
}

#[test]
fn recursive_scan_error_uses_counted_entry_grammar() {
    assert_eq!(
        recursive_scan_error(1),
        "tree: recursive scan incomplete: 1 unreadable entry"
    );
    assert_eq!(
        recursive_scan_error(86),
        "tree: recursive scan incomplete: 86 unreadable entries"
    );
}

#[test]
fn scans_count_unreadable_directory_errors_when_permissions_are_enforced() {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp.path();
    let blocked = root.join("blocked");
    std::fs::create_dir(&blocked).expect("blocked directory");
    std::fs::write(blocked.join("hidden"), b"payload").expect("hidden file");
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o0))
        .expect("remove permissions");

    if std::fs::read_dir(&blocked).is_ok() {
        std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o700))
            .expect("restore permissions");
        return;
    }

    let args = shallow_size_args(root);
    let shallow = physical::scan(root, &args, true, false).expect("physical scan");
    let unified = perform_unified_scan(root, &args, usize::MAX, true, true, false, None);
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o700))
        .expect("restore permissions");

    assert!(shallow.errors > 0);
    assert!(unified.errors > 0);
}

#[test]
fn all_size_scans_dedupe_root_but_count_hardlinks_in_each_visible_subtree() {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp.path();
    let left = root.join("left");
    let right = root.join("right");
    std::fs::create_dir_all(&left).expect("left directory");
    std::fs::create_dir_all(&right).expect("right directory");
    let original = left.join("payload");
    std::fs::write(&original, vec![0x5a; 16 * 1024]).expect("payload");
    std::fs::hard_link(&original, right.join("payload")).expect("hardlink");

    let args = shallow_size_args(root);
    let payload_size = allocated(&original);
    for scan in [
        physical::scan(root, &args, true, false).expect("physical scan"),
        perform_unified_scan(root, &args, usize::MAX, true, true, false, None),
    ] {
        assert_eq!(scan.errors, 0);
        assert_eq!(
            scan.totals.get(root).map(|t| t.allocated_size),
            Some(allocated(root) + allocated(&left) + allocated(&right) + payload_size)
        );
        assert_eq!(
            scan.totals.get(&left).map(|t| t.allocated_size),
            Some(allocated(&left) + payload_size)
        );
        assert_eq!(
            scan.totals.get(&right).map(|t| t.allocated_size),
            Some(allocated(&right) + payload_size)
        );
    }
}

#[test]
fn unified_scan_dedupes_hardlinks_at_deep_visible_levels() {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp.path();
    let left = root.join("left");
    let right = root.join("right");
    let left_inner = left.join("inner");
    let right_inner = right.join("inner");
    std::fs::create_dir_all(&left_inner).expect("left inner directory");
    std::fs::create_dir_all(&right_inner).expect("right inner directory");
    let original = left_inner.join("payload");
    std::fs::write(&original, vec![0x6b; 16 * 1024]).expect("payload");
    std::fs::hard_link(&original, right_inner.join("payload")).expect("hardlink");

    let mut args = shallow_size_args(root);
    args.max_depth = 3;
    let scan = perform_unified_scan(root, &args, usize::MAX, true, true, false, None);
    assert_eq!(scan.errors, 0);

    let payload_size = allocated(&original);
    assert_eq!(
        scan.totals.get(root).map(|t| t.allocated_size),
        Some(
            allocated(root)
                + allocated(&left)
                + allocated(&right)
                + allocated(&left_inner)
                + allocated(&right_inner)
                + payload_size
        )
    );
    assert_eq!(
        scan.totals.get(&left_inner).map(|t| t.allocated_size),
        Some(allocated(&left_inner) + payload_size)
    );
    assert_eq!(
        scan.totals.get(&right_inner).map(|t| t.allocated_size),
        Some(allocated(&right_inner) + payload_size)
    );
}

#[test]
fn shallow_reductions_respect_hardlink_policy_at_both_visible_depths() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let top = root.join("top");
    let left = top.join("left");
    let right = top.join("right");
    std::fs::create_dir_all(&left).unwrap();
    std::fs::create_dir(&right).unwrap();
    let original = left.join("data");
    std::fs::write(&original, vec![42; 8192]).unwrap();
    std::fs::hard_link(&original, left.join("second-name")).unwrap();
    std::fs::hard_link(&original, right.join("third-name")).unwrap();
    let file_bytes = allocated(&original);
    let dir_bytes = allocated(&top) + allocated(&left) + allocated(&right);
    let mut args = shallow_size_args(root);
    for (no_dedupe, top_links, left_links) in [(false, 1, 1), (true, 3, 2)] {
        args.no_dedupe_hardlinks = no_dedupe;
        let top_bytes = dir_bytes + top_links * file_bytes;
        for depth in [1, 2] {
            args.max_depth = depth;
            for threads in [1, 4] {
                args.threads = Some(threads);
                let scan = physical::scan(root, &args, true, false).expect("physical scan");
                assert_eq!(scan.errors, 0);
                assert_eq!(
                    scan.totals[root].allocated_size,
                    allocated(root) + top_bytes
                );
                assert_eq!(scan.totals[&top].allocated_size, top_bytes);
                if depth == 2 {
                    assert_eq!(
                        scan.totals[&left].allocated_size,
                        allocated(&left) + left_links * file_bytes
                    );
                    assert_eq!(
                        scan.totals[&right].allocated_size,
                        allocated(&right) + file_bytes
                    );
                }
            }
        }
    }
}

#[test]
fn ignored_directories_are_neither_rendered_nor_aggregated() {
    let temp = tempfile::tempdir().expect("tempdir");
    let root = temp.path();
    let ignored = root.join("ignored");
    std::fs::create_dir(&ignored).expect("ignored directory");
    std::fs::write(ignored.join("large.bin"), vec![0x33; 64 * 1024]).expect("ignored payload");
    let ignore_file = root.join(".gitignore");
    std::fs::write(&ignore_file, b"ignored/\n").expect("ignore rules");
    let kept = root.join("kept.bin");
    std::fs::write(&kept, vec![0x22; 8 * 1024]).expect("kept payload");

    let matcher = build_gitignore_matcher(root, true);
    for threads in [1, 4] {
        let mut args = shallow_size_args(root);
        args.threads = Some(threads);
        let scan =
            perform_unified_scan(root, &args, usize::MAX, true, true, false, matcher.clone());
        assert_eq!(scan.errors, 0);

        let root_children = scan.dir_children.get(root).expect("root children");
        let visible_names = root_children
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>();
        assert!(!visible_names.contains(&"ignored"));
        assert!(!scan.totals.contains_key(&ignored));
        assert_eq!(
            scan.totals.get(root).map(|t| t.allocated_size),
            Some(allocated(root) + allocated(&ignore_file) + allocated(&kept))
        );
    }
}
