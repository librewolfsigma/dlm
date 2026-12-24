//! Collision-safe destination filename resolver (preserves compound `.tar.*` extensions).

use std::collections::HashSet;
use std::path::{Path, PathBuf};

const COMPOUND_EXTS: &[&str] = &[".tar.gz", ".tar.bz2", ".tar.xz", ".tar.zst"];

pub fn unique_destination(
    save_dir: &Path,
    sanitized_name: &str,
    reserved_names: &HashSet<String>,
) -> (String, PathBuf, PathBuf) {
    let mut candidate = sanitized_name.to_owned();
    let (stem, ext) = split_compound_ext(sanitized_name);

    for n in 1..=9999u32 {
        let final_path = save_dir.join(&candidate);
        let part_path = save_dir.join(format!("{candidate}.dlmpart"));
        let taken = final_path.exists()
            || part_path.exists()
            || reserved_names.contains(&candidate.to_ascii_lowercase());
        if !taken {
            return (candidate, final_path, part_path);
        }
        candidate = format!("{stem} ({n}){ext}");
    }

    let fallback = format!("{stem}_{}{ext}", std::process::id());
    let fp = save_dir.join(&fallback);
    let pp = save_dir.join(format!("{fallback}.dlmpart"));
    (fallback, fp, pp)
}

fn split_compound_ext(name: &str) -> (&str, &str) {
    let low = name.to_ascii_lowercase();
    for ce in COMPOUND_EXTS {
        if low.ends_with(ce) && name.len() > ce.len() {
            let cut = name.len() - ce.len();
            return (&name[..cut], &name[cut..]);
        }
    }
    if let Some(dot) = name.rfind('.') {
        if dot > 0 && name.len() - dot <= 32 {
            return (&name[..dot], &name[dot..]);
        }
    }
    (name, "")
}
