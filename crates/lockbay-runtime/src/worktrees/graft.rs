use super::{
    DetachedState, PrepareContext, Worktree, git, layout,
    manifest::{self, Manifest},
};
use crate::artifacts::{ArtifactError as E, Result};
use cap_fs_ext::{DirExt, FollowSymlinks, MetadataExt, OpenOptionsFollowExt};
use cap_std::{
    ambient_authority,
    fs::{Dir, OpenOptions},
};
use lockbay_core::private_env;
use std::{
    fs,
    io::{self, Write},
    path::Path,
};

pub(super) fn matches(t: &Worktree, p: &Path) -> bool {
    if p != t.path.join("node_modules") {
        return false;
    }
    let src = t.repo.join("node_modules");
    if layout::plain(&src).is_err() {
        return false;
    }
    let Ok(raw) = fs::read_link(p) else {
        return false;
    };
    let dst = t.path.join(raw);
    // Cache grafts can become dangling after a dependency reinstall.
    let dst = dunce::simplified(&dst);
    dst == src
        || (dst.file_name() == src.file_name()
            && dst
                .parent()
                .is_some_and(|parent| same_file::is_same_file(parent, &t.repo).unwrap_or(false)))
}

pub(super) fn exclude_at(repo: &Path, names: &[String]) -> Result<()> {
    let common = git::common(repo)?;
    let common = Dir::open_ambient_dir(common, ambient_authority())?;
    if let Err(e) = common.create_dir("info")
        && e.kind() != io::ErrorKind::AlreadyExists
    {
        return Err(e.into());
    }
    let dir = common.open_dir_nofollow("info")?;
    let mut read = OpenOptions::new();
    read.read(true).follow(FollowSymlinks::No);
    #[cfg(unix)]
    cap_fs_ext::OpenOptionsExt::custom_flags(&mut read, libc::O_NONBLOCK);
    let old = match dir.open_with("exclude", &read) {
        Ok(f) => {
            use std::io::Read;
            let m = f.metadata()?;
            if !m.is_file() || m.nlink() != 1 {
                return Err(E::Forbidden("Refusing linked Git exclusions".into()));
            }
            let mut b = Vec::new();
            f.take(1024 * 1024 + 1).read_to_end(&mut b)?;
            if b.len() > 1024 * 1024 {
                return Err(E::Conflict("Git exclude file too large".into()));
            }
            b
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(e.into()),
    };
    let text = String::from_utf8_lossy(&old);
    let mut extra = Vec::new();
    for name in [".lockbay/", ".harness/"]
        .into_iter()
        .chain(names.iter().map(String::as_str))
    {
        let rule = format!("/{name}");
        if !text.lines().any(|line| line.trim_end_matches('\r') == rule) {
            extra.push(rule)
        }
    }
    if !extra.is_empty() {
        let mut opts = OpenOptions::new();
        opts.append(true).create(true).follow(FollowSymlinks::No);
        #[cfg(unix)]
        cap_fs_ext::OpenOptionsExt::custom_flags(&mut opts, libc::O_NONBLOCK);
        let mut out = dir.open_with("exclude", &opts)?;
        let m = out.metadata()?;
        if !m.is_file() || m.nlink() != 1 {
            return Err(E::Forbidden("Refusing linked Git exclusions".into()));
        }
        if !old.is_empty() && !old.ends_with(b"\n") {
            writeln!(out)?;
        }
        writeln!(out, "{}", extra.join("\n"))?;
    }
    Ok(())
}

pub(super) fn install(t: &Worktree, base: &str) -> Result<()> {
    let mut m = manifest::load(t)?.unwrap_or_default();
    let mut copied = Vec::new();
    let src = t.repo.join("node_modules");
    let dest = t.path.join("node_modules");
    let repo = Dir::open_ambient_dir(&t.repo, ambient_authority())?;
    let wt = Dir::open_ambient_dir(&t.path, ambient_authority())?;
    if src.is_dir() && !layout::exists(&dest)? {
        layout::plain(&src)?;
        #[cfg(windows)]
        junction::create(&src, &dest)?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(&src, &dest)?;
    }
    for entry in repo.entries()? {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if !private_env(&name) || !entry.file_type()?.is_file() {
            continue;
        }
        if layout::exists(&t.path.join(&name))? {
            if m.copied_files.contains(&name) {
                copied.push(name);
            }
            continue;
        }
        copy_private(&repo, &wt, &name)?;
        copied.push(name);
    }
    copied.sort();
    m.copied_files = copied;
    m.links = if matches(t, &dest) {
        vec!["node_modules".into()]
    } else {
        vec![]
    };
    m.worktree_id = t.id.to_string();
    m.base_commit = base.into();
    m.branch_owned = true;
    m.links_known = true;
    manifest::save(t, &m)?;
    exclude_at(&t.repo, &manifest::exclusions(t, Some(&m))?)
}

fn copy_private(repo: &Dir, wt: &Dir, name: &str) -> Result<()> {
    let mut input = OpenOptions::new();
    input.read(true).follow(FollowSymlinks::No);
    #[cfg(unix)]
    cap_fs_ext::OpenOptionsExt::custom_flags(&mut input, libc::O_NONBLOCK);
    let mut source = repo.open_with(name, &input)?;
    if !source.metadata()?.is_file() {
        return Err(E::Conflict("Invalid private environment source".into()));
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use cap_fs_ext::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut output = wt.open_with(name, &options)?;
    io::copy(&mut source, &mut output)?;
    Ok(())
}

pub(super) fn detach_env(
    ctx: &PrepareContext,
    expected: Option<&Manifest>,
) -> Result<DetachedState> {
    let (t, m) = (ctx.tree, &ctx.baseline);
    let nm = t.path.join("node_modules");
    let link = layout::exists(&nm)? && layout::link(&nm.symlink_metadata()?);
    if link && !matches(t, &nm) {
        return Err(E::Conflict("Unmanaged node_modules pointer".into()));
    }
    let mut removed = DetachedState::default();
    if m.pending.is_some() && !layout::exists(&nm)? && m.links.iter().any(|s| s == "node_modules") {
        removed.link = true;
    }
    let mut files = Vec::new();
    for name in &m.copied_files {
        if !private_env(name) {
            return Err(E::Conflict("Invalid private environment entry".into()));
        }
        let path = t.path.join(name);
        if layout::exists(&path)? {
            layout::plain(&path)?;
            layout::plain(&t.repo.join(name))?;
            if !path.is_file() || !t.repo.join(name).is_file() {
                return Err(E::Conflict(format!("Cannot restore {name}")));
            }
            files.push(name.clone());
        } else if m.pending.is_some() {
            removed.files.push(name.clone());
        }
    }
    let root = Dir::open_ambient_dir(&t.path, ambient_authority())?;
    let result = (|| -> Result<()> {
        if link {
            super::pointers::unlink(&nm)?;
            removed.link = true;
        }
        for name in files {
            root.remove_file(&name)?;
            removed.files.push(name);
        }
        Ok(())
    })();
    if let Err(e) = result {
        let recovery = ctx.verify(expected).and_then(|_| restore(t, &removed));
        return match recovery {
            Ok(()) => Err(e),
            Err(r) => {
                ctx.recovery_blocked.set(true);
                Err(E::Conflict(format!("{e}; unresolved graft rollback: {r}")))
            }
        };
    }
    Ok(removed)
}

pub(super) fn restore(t: &Worktree, state: &DetachedState) -> Result<()> {
    let repo = Dir::open_ambient_dir(&t.repo, ambient_authority())?;
    let wt = Dir::open_ambient_dir(&t.path, ambient_authority())?;
    if state.link {
        let src = t.repo.join("node_modules");
        let dest = t.path.join("node_modules");
        layout::plain(&src)?;
        #[cfg(windows)]
        junction::create(&src, &dest)?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(&src, &dest)?;
    }
    for name in &state.files {
        copy_private(&repo, &wt, name)?;
    }
    Ok(())
}
