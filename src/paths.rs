use anyhow::{Context, Result, bail};
use std::env;
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone)]
pub struct AirTubePaths {
    pub data_dir: PathBuf,
    pub socket_path: PathBuf,
    pub lock_path: PathBuf,
    pub db_path: PathBuf,
    pub blobs_dir: PathBuf,
    pub wake_config_path: PathBuf,
}

pub fn effective_uid() -> u32 {
    unsafe { libc::geteuid() }
}

impl AirTubePaths {
    pub fn resolve() -> Self {
        let uid = effective_uid();
        let data_dir = env::var_os("AIRTUBE_DATA_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                if let Some(xdg) = env::var_os("XDG_DATA_HOME").filter(|v| !v.is_empty()) {
                    PathBuf::from(xdg).join("airtube")
                } else if let Some(home) = env::var_os("HOME").filter(|v| !v.is_empty()) {
                    PathBuf::from(home).join(".local/share/airtube")
                } else {
                    PathBuf::from(format!("/tmp/airtube-data-{uid}"))
                }
            });

        let socket_path = env::var_os("AIRTUBE_SOCKET")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                if let Some(runtime) = env::var_os("XDG_RUNTIME_DIR").filter(|v| !v.is_empty()) {
                    PathBuf::from(runtime).join("airtube/airtube.sock")
                } else {
                    // GUI harnesses (e.g. ChatGPT Desktop, OpenClaw) often strip XDG_RUNTIME_DIR.
                    // Check /run/user/<uid> directly so GUI and CLI processes always share one daemon socket.
                    let run_user = PathBuf::from(format!("/run/user/{uid}"));
                    if fs::symlink_metadata(&run_user)
                        .is_ok_and(|m| !m.file_type().is_symlink() && m.is_dir() && m.uid() == uid)
                    {
                        run_user.join("airtube/airtube.sock")
                    } else {
                        PathBuf::from(format!("/tmp/airtube-{uid}/airtube.sock"))
                    }
                }
            });

        let lock_path = socket_path.with_extension("lock");
        let db_path = data_dir.join("airtube.db");
        let blobs_dir = data_dir.join("blobs");
        let wake_config_path = data_dir.join("wake.json");

        Self {
            data_dir,
            socket_path,
            lock_path,
            db_path,
            blobs_dir,
            wake_config_path,
        }
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        ensure_private_dir(&self.data_dir, true)?;
        ensure_private_dir(&self.blobs_dir, true)?;
        ensure_private_dir(&self.blobs_dir.join("tmp"), true)?;
        if let Some(parent) = self.socket_path.parent()
            && !parent.as_os_str().is_empty() {
                ensure_private_dir(parent, parent == self.data_dir)?;
            }
        Ok(())
    }

    /// Canonicalizes storage roots after ensure_dirs() so daemon Status and CAS paths
    /// are always authoritative absolute paths regardless of daemon/bridge cwd (P1-1).
    pub fn canonicalized(&self) -> Result<Self> {
        let data_dir = fs::canonicalize(&self.data_dir)
            .with_context(|| format!("failed to canonicalize data_dir {}", self.data_dir.display()))?;
        let blobs_dir = fs::canonicalize(&self.blobs_dir)
            .with_context(|| format!("failed to canonicalize blobs_dir {}", self.blobs_dir.display()))?;
        let sock_name = self
            .socket_path
            .file_name()
            .ok_or_else(|| anyhow::anyhow!("socket_path has no file name"))?;
        let sock_parent = self
            .socket_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let canon_sock_parent = fs::canonicalize(sock_parent)
            .with_context(|| format!("failed to canonicalize socket parent {}", sock_parent.display()))?;
        let socket_path = canon_sock_parent.join(sock_name);
        let lock_path = socket_path.with_extension("lock");
        let db_path = data_dir.join("airtube.db");
        let wake_config_path = data_dir.join("wake.json");
        Ok(Self {
            data_dir,
            socket_path,
            lock_path,
            db_path,
            blobs_dir,
            wake_config_path,
        })
    }
}

pub fn ensure_private_dir(path: &Path, chmod_if_existing: bool) -> Result<()> {
    let uid = effective_uid();
    if path.as_os_str().is_empty() {
        bail!("empty directory path");
    }
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                bail!("refusing symlink directory: {}", path.display());
            }
            if !meta.is_dir() {
                bail!("path exists and is not a directory: {}", path.display());
            }
            if meta.uid() != uid {
                bail!(
                    "directory {} is owned by uid {}, expected {}",
                    path.display(),
                    meta.uid(),
                    uid
                );
            }
            if chmod_if_existing {
                fs::set_permissions(path, fs::Permissions::from_mode(0o700))
                    .with_context(|| format!("failed to chmod 0700 {}", path.display()))?;
            } else {
                let mode = meta.mode() & 0o777;
                if mode & 0o022 != 0 {
                    bail!(
                        "existing parent directory {} is group/world writable (mode {:o})",
                        path.display(),
                        mode
                    );
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(path)
                .with_context(|| format!("failed to create directory {}", path.display()))?;
            let meta = fs::symlink_metadata(path)?;
            if meta.file_type().is_symlink() || !meta.is_dir() || meta.uid() != uid {
                bail!(
                    "created directory failed ownership/type check: {}",
                    path.display()
                );
            }
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))
                .with_context(|| format!("failed to chmod 0700 {}", path.display()))?;
        }
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

pub fn verify_private_file(path: &Path) -> Result<()> {
    let uid = effective_uid();
    let meta = fs::symlink_metadata(path)
        .with_context(|| format!("cannot stat {}", path.display()))?;
    if meta.file_type().is_symlink() {
        bail!("refusing symlink file: {}", path.display());
    }
    if !meta.is_file() {
        bail!("not a regular file: {}", path.display());
    }
    if meta.uid() != uid {
        bail!(
            "file {} is owned by uid {}, expected {}",
            path.display(),
            meta.uid(),
            uid
        );
    }
    let mode = meta.mode() & 0o777;
    if mode & 0o077 != 0 {
        bail!(
            "file {} has overly permissive mode {:o}; expected 0600 or stricter",
            path.display(),
            mode
        );
    }
    Ok(())
}

// Resolves the parent directory of target by canonicalizing the deepest existing
// ancestor of the parent, while PRESERVING the final component verbatim (so a final
// symlink is NEVER resolved before symlink_metadata checks it!). Rejects '..' traversal.
pub fn resolve_lexical_canonical(target: &Path) -> Result<PathBuf> {
    let abs = if target.is_absolute() {
        target.to_path_buf()
    } else {
        env::current_dir()?.join(target)
    };
    if abs
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        bail!("parent traversal ('..') is not allowed in path: {}", target.display());
    }
    let Some(final_name) = abs.file_name() else {
        return fs::canonicalize(&abs)
            .with_context(|| format!("failed to canonicalize {}", abs.display()));
    };
    let parent = abs
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("/"));

    let mut existing = parent.to_path_buf();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            bail!("cannot resolve ancestor for {}", target.display());
        };
        tail.push(name.to_os_string());
        let Some(p) = existing.parent() else {
            bail!("cannot resolve ancestor for {}", target.display());
        };
        existing = p.to_path_buf();
    }
    let mut resolved = fs::canonicalize(&existing)
        .with_context(|| format!("failed to canonicalize {}", existing.display()))?;
    for seg in tail.into_iter().rev() {
        resolved.push(seg);
    }
    resolved.push(final_name);
    Ok(resolved)
}

// Fail-closed containment check: if root cannot be canonicalized, returns Err
// so protected-root checks never fail open.
pub fn path_is_within_strict(target: &Path, root: &Path) -> Result<bool> {
    let canon_root = fs::canonicalize(root)
        .with_context(|| format!("failed to canonicalize root {}", root.display()))?;
    let canon_target = resolve_lexical_canonical(target)?;
    Ok(canon_target.starts_with(&canon_root))
}
