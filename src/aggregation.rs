/// Keep the omitted suffix for its counts/sizes, but only sort displayed rows.
pub(crate) fn sort_prefix<T>(
    entries: &mut [T],
    limit: usize,
    mut compare: impl FnMut(&T, &T) -> std::cmp::Ordering,
) {
    let limit = limit.min(entries.len());
    if limit == 0 {
        return;
    }
    if limit < entries.len() {
        entries.select_nth_unstable_by(limit, &mut compare);
    }
    entries[..limit].sort_unstable_by(compare);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_matches_full_sort_and_preserves_omitted_entries() {
        let source: Vec<_> = (0..1000).rev().collect();
        for limit in [0, 1, 9, 999, 1000, 2000] {
            let mut selected = source.clone();
            let mut full = source.clone();
            full.sort_unstable();
            sort_prefix(&mut selected, limit, Ord::cmp);
            let n = limit.min(source.len());
            assert_eq!(selected[..n], full[..n]);
            assert_eq!(selected[n..].iter().sum::<usize>(), full[n..].iter().sum());
        }
    }
}
