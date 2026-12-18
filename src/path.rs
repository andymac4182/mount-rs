use std::borrow::Cow;

/// Normalize an absolute POSIX-style path and clamp `..` at the virtual root.
pub fn normalize_path(path: &str) -> String {
    normalize_path_cow(path).into_owned()
}

/// Normalize like [`normalize_path`], borrowing paths that are already canonical.
/// A driver can resolve an inode without allocating a second copy of its path.
pub fn normalize_path_cow(path: &str) -> Cow<'_, str> {
    if path == "/"
        || path
            .strip_prefix('/')
            .is_some_and(|rest| rest.split('/').all(|part| !matches!(part, "" | "." | "..")))
    {
        return Cow::Borrowed(path);
    }
    let mut segments: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                segments.pop();
            }
            value => segments.push(value),
        }
    }
    if segments.is_empty() {
        Cow::Borrowed("/")
    } else {
        let mut normalized = String::with_capacity(segments.iter().map(|s| s.len() + 1).sum());
        for name in segments {
            normalized.push('/');
            normalized.push_str(name);
        }
        Cow::Owned(normalized)
    }
}

pub fn split_path(path: &str) -> Vec<String> {
    normalize_path_cow(path)
        .split('/')
        .filter(|segment| !segment.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

pub fn join_path(parts: &[&str]) -> String {
    normalize_path(&parts.join("/"))
}

pub fn dirname(path: &str) -> String {
    let normalized = normalize_path_cow(path);
    match normalized.rfind('/') {
        Some(0) | None => "/".to_owned(),
        Some(index) => normalized[..index].to_owned(),
    }
}

pub fn basename(path: &str) -> String {
    let normalized = normalize_path_cow(path);
    normalized
        .rsplit('/')
        .next()
        .filter(|name| !name.is_empty())
        .unwrap_or("/")
        .to_owned()
}

pub fn is_path_inside(path: &str, parent: &str) -> bool {
    let path = normalize_path_cow(path);
    let parent = normalize_path_cow(parent);
    has_component_prefix(&path, &parent)
}

fn has_component_prefix(path: &str, parent: &str) -> bool {
    path == parent
        || (parent == "/" && path.starts_with('/'))
        || (path.starts_with(parent) && path.as_bytes().get(parent.len()) == Some(&b'/'))
}

#[cfg(kani)]
mod verification {
    use super::*;

    #[kani::proof]
    #[kani::unwind(8)]
    fn namespace_path_boundaries() {
        let suffix: u8 = kani::any();
        kani::assume(suffix < 4);
        let candidate = ["/a", "/a/x", "/ab", "/ab/x"][suffix as usize];
        let inside = has_component_prefix(candidate, "/a");
        kani::cover!(inside);
        kani::cover!(!inside);
        assert_eq!(inside, suffix < 2);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_paths_can_be_borrowed() {
        for path in ["/", "/file", "/β/🦀", "/.cache/..tmp", "/a/..."] {
            assert!(matches!(normalize_path_cow(path), Cow::Borrowed(p) if p == path));
        }
        for (path, expected) in [("x/é", "/x/é"), ("//β/./x//", "/β/x"), ("/file/..", "/")] {
            assert_eq!(normalize_path_cow(path), expected);
        }
    }

    #[test]
    fn normalizes_and_clamps() {
        assert_eq!(normalize_path("a//b/../c/"), "/a/c");
        assert_eq!(normalize_path("../../"), "/");
        assert_eq!(dirname("/a/b"), "/a");
        assert_eq!(basename("/a/b"), "b");
    }

    #[test]
    fn absolute_paths_only_skip_normalization_for_canonical_components() {
        for a in ["", ".", "..", ".tmp", "...", "🦀"] {
            for b in ["", ".", "..", "x", "..foo", "é"] {
                for c in ["", ".", "..", "file", "β"] {
                    let mut expected = Vec::new();
                    for name in [a, b, c] {
                        match name {
                            "" | "." => {}
                            ".." => {
                                expected.pop();
                            }
                            _ => expected.push(name),
                        }
                    }
                    let path = format!("/{a}/{b}/{c}");
                    assert_eq!(
                        normalize_path(&path),
                        format!("/{}", expected.join("/")),
                        "{path}"
                    );
                }
            }
        }
    }

    #[test]
    fn canonical_paths_are_closed_and_idempotent() {
        for input in ["", "/", "a//..", "//a/./b//../c", "../../a", "/a/../a"] {
            let canonical = normalize_path(input);
            assert!(canonical.starts_with('/'), "{input}");
            assert_eq!(normalize_path(&canonical), canonical, "{input}");
            assert!(canonical == "/" || !canonical.ends_with('/'), "{input}");
            assert!(
                split_path(&canonical)
                    .iter()
                    .all(|part| !part.is_empty() && part != "." && part != "..")
            );
            let parts = split_path(&canonical);
            let refs: Vec<&str> = parts.iter().map(String::as_str).collect();
            assert_eq!(join_path(&refs), canonical, "{input}");
        }
    }

    #[test]
    fn containment_respects_name_boundaries_after_normalization() {
        assert!(is_path_inside("/a", "/a"));
        assert!(is_path_inside("/a/b", "/a"));
        assert!(is_path_inside("/a/./b", "/a"));
        assert!(!is_path_inside("/ab", "/a"));
        assert!(!is_path_inside("/a/../ab", "/a"));
    }
}
