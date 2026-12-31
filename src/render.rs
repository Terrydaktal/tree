use super::*;

pub(super) struct TreeStyle<'a> {
    pub(super) reverse: bool,
    pub(super) args: &'a Args,
    pub(super) lscolors: &'a LsColors,
    pub(super) use_hyperlinks: bool,
    pub(super) use_colors: bool,
    pub(super) use_git: bool,
    pub(super) count_layout: CountColumnLayout,
}

pub(super) fn print_node(
    out: &mut dyn Write,
    node: &Node,
    prefixes: &mut Vec<bool>,
    style: &TreeStyle<'_>,
    hyperlink_cache: &mut fsx::terminal::HyperlinkCache,
    shown_dir_paths: &mut Vec<PathBuf>,
    shown_file_paths: &mut Vec<PathBuf>,
) -> io::Result<()> {
    let TreeStyle {
        reverse,
        args,
        lscolors,
        use_hyperlinks,
        use_colors,
        use_git,
        count_layout,
    } = *style;
    let child_count = node.children.len();
    let total_count = node.total_children_count;

    for (i, child) in node.children.iter().enumerate() {
        let is_last = i == child_count - 1 && (total_count <= child_count || args.hide_more_count);

        if args.sizes {
            write_size(out, child.true_size, use_colors)?;
        }

        if args.times {
            let time_str = child
                .metadata
                .as_ref()
                .map(format_time)
                .unwrap_or_else(|| "-".to_string());
            if use_colors {
                write!(out, "\x1b[37m{:>16}\x1b[0m ", time_str)?;
            } else {
                write!(out, "{:>16} ", time_str)?;
            }
        }

        if args.counts {
            write_recursive_count_pair(
                out,
                child.recursive_dir_count,
                child.recursive_file_count,
                count_layout,
                use_colors,
            )?;
        }
        if use_git {
            write_git_status(out, child.git_status)?;
        }

        // Print prefix
        for &last in prefixes.iter() {
            if last {
                write!(out, "    ")?;
            } else {
                write!(out, "│   ")?;
            }
        }

        if is_last {
            write!(out, "{}", if reverse { "┌── " } else { "└── " })?;
        } else {
            write!(out, "├── ")?;
        }

        let is_exec_file = (args.classify || use_colors)
            && !child.is_dir
            && !child.is_symlink
            && child
                .metadata
                .as_ref()
                .map(|md| md.permissions().mode() & 0o111 != 0)
                .unwrap_or_else(|| is_executable_path(&child.path));

        let mut display_name = child.name.clone();
        if args.classify {
            if child.is_symlink {
                display_name.push('@');
            } else if child.is_dir {
                display_name.push('/');
            } else {
                if is_exec_file {
                    display_name.push('*');
                }
            }
        }

        let display_name = fsx::terminal::escape_terminal_text(&display_name).into_owned();
        let colored_name = if use_colors {
            // Styling
            let style = if child.is_symlink {
                lscolors.style_for_path(&child.path)
            } else if child.is_dir {
                if let Some(m) = child.metadata.as_ref() {
                    lscolors.style_for_path_with_metadata(&child.path, Some(m))
                } else {
                    lscolors.style_for_path(&child.path)
                }
            } else {
                // For regular files (including executables), prefer suffix mapping first.
                lscolors
                    .style_for_str(&child.name)
                    .or_else(|| lscolors.style_for_indicator(lscolors::Indicator::RegularFile))
            };
            let shared_code = if !child.is_dir && !child.is_symlink {
                fsx::colors::color_code_for_path(
                    &child.path.to_string_lossy(),
                    false,
                    false,
                    false,
                    is_exec_file,
                    shared_color_spec(),
                )
            } else {
                None
            };
            if let Some(code) = shared_code {
                format!("\x1b[{code}m{display_name}\x1b[0m")
            } else {
                let ansi_style = style.map(|s| s.to_nu_ansi_term_style()).unwrap_or_default();
                ansi_style.paint(&display_name).to_string()
            }
        } else {
            display_name
        };

        if use_hyperlinks {
            write!(
                out,
                "{}",
                hyperlink_cache.direct_link(&child.path, &colored_name)
            )?;
        } else {
            write!(out, "{}", colored_name)?;
        }
        writeln!(out)?;
        if args.cache_raw {
            if child.is_dir {
                shown_dir_paths.push(child.path.clone());
            } else {
                shown_file_paths.push(child.path.clone());
            }
        }

        if child.is_dir {
            prefixes.push(is_last);
            print_node(
                out,
                child,
                prefixes,
                style,
                hyperlink_cache,
                shown_dir_paths,
                shown_file_paths,
            )?;
            prefixes.pop();
        }
    }

    if total_count > child_count && !args.hide_more_count {
        let (dim, reset) = if use_colors {
            ("\x1b[2m", "\x1b[0m")
        } else {
            ("", "")
        };
        if args.sizes {
            let label = fsx::format_size_compact(node.omitted_size);
            let field = fsx::terminal::size_field(&label, node.omitted_size, use_colors).dimmed();
            write!(out, "{field:>SIZE_COL_WIDTH$} ")?;
        }
        if args.times {
            write!(out, "{:>16} ", "")?;
        }
        // The size field resets itself. Keep other dim metadata separate
        // from the unstyled tree guides and branch connector.
        if args.counts || use_git {
            write!(out, "{dim}")?;
        }
        if args.counts {
            write_recursive_count_pair(
                out,
                node.omitted_recursive_dir_count,
                node.omitted_recursive_file_count,
                count_layout,
                false,
            )?;
        }
        if use_git {
            write_git_status(out, None)?;
        }
        if args.counts || use_git {
            write!(out, "{reset}")?;
        }
        for &last in prefixes.iter() {
            if last {
                write!(out, "    ")?;
            } else {
                write!(out, "│   ")?;
            }
        }
        let mut omitted_parts = Vec::new();
        if node.omitted_dirs_count > 0 {
            let suffix = if node.omitted_dirs_count == 1 {
                "dir"
            } else {
                "dirs"
            };
            omitted_parts.push(format!("{} more {}", node.omitted_dirs_count, suffix));
        }
        if node.omitted_files_count > 0 {
            let suffix = if node.omitted_files_count == 1 {
                "file"
            } else {
                "files"
            };
            omitted_parts.push(format!("{} more {}", node.omitted_files_count, suffix));
        }
        write!(
            out,
            "{}{dim}... and ",
            if reverse { "┌── " } else { "└── " }
        )?;
        if omitted_parts.is_empty() {
            writeln!(out, "{} more{reset}", total_count - child_count)?;
        } else {
            let note = if node.omitted_nonadditive {
                " (sum; shared links possible)"
            } else {
                ""
            };
            writeln!(out, "{}{note}{reset}", omitted_parts.join(" "))?;
        }
    }
    Ok(())
}
