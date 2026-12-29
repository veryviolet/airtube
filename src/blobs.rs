use crate::paths::{
    effective_uid, ensure_private_dir, path_is_within_strict, resolve_lexical_canonical,
};
use crate::protocol::{BlobMeta, MAX_BLOB_BYTES, MAX_PREVIEW_BYTES};
use anyhow::{Context, Result, bail};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use image::ImageReader;
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{Cursor, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use ulid::Ulid;

const MAX_IMAGE_FILE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_IMAGE_DIM: u32 = 16_384;
const MAX_IMAGE_PIXELS: u64 = 64_000_000;

#[derive(Debug, Clone)]
pub struct BlobStore {
    root: PathBuf,
}

#[derive(Debug, Clone)]
pub struct RenderedImage {
    pub mime: String,
    pub base64_data: String,
    pub width: u32,
    pub height: u32,
    pub resized: bool,
    pub bytes: usize,
}

struct TempFileGuard {
    path: Option<PathBuf>,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }
    fn path(&self) -> &Path {
        self.path.as_ref().unwrap()
    }
    fn disarm(&mut self) {
        if let Some(p) = self.path.take() {
            let _ = fs::remove_file(p);
        }
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(p) = self.path.take() {
            let _ = fs::remove_file(p);
        }
    }
}

fn verify_existing_cas_object(dest: &Path, expected_sha256: &str, expected_size: u64) -> Result<()> {
    let meta = fs::symlink_metadata(dest)?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        bail!("existing CAS path is not a regular file: {}", dest.display());
    }
    if meta.uid() != effective_uid() {
        bail!("existing CAS object has unexpected owner: {}", dest.display());
    }
    if meta.len() != expected_size {
        bail!("existing CAS object size mismatch at {}", dest.display());
    }
    let mut f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(dest)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let actual = format!("{:x}", hasher.finalize());
    if actual != expected_sha256 {
        bail!("existing CAS object digest mismatch at {}", dest.display());
    }
    Ok(())
}

fn sync_dir(dir: &Path) -> Result<()> {
    let d = File::open(dir).with_context(|| format!("failed to open dir {}", dir.display()))?;
    d.sync_all()
        .with_context(|| format!("failed to fsync dir {}", dir.display()))?;
    Ok(())
}

impl BlobStore {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    pub fn blob_path(&self, sha256: &str) -> PathBuf {
        let p1 = &sha256[0..2];
        let p2 = &sha256[2..4];
        self.root.join("sha256").join(p1).join(p2).join(sha256)
    }

    fn create_temp_file(&self) -> Result<(File, TempFileGuard)> {
        let tmp_dir = self.root.join("tmp");
        ensure_private_dir(&tmp_dir, true)?;
        let tmp_path = tmp_dir.join(format!("ingest-{}.tmp", Ulid::new()));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp_path)
            .with_context(|| format!("failed to create temp file {}", tmp_path.display()))?;
        Ok((file, TempFileGuard::new(tmp_path)))
    }

    fn publish_atomic(&self, tmp_guard: &mut TempFileGuard, sha256: &str, size: u64) -> Result<PathBuf> {
        let dest = self.blob_path(sha256);
        let parent = dest
            .parent()
            .ok_or_else(|| anyhow::anyhow!("invalid CAS destination path"))?;
        ensure_private_dir(parent, true)?;
        fs::set_permissions(tmp_guard.path(), fs::Permissions::from_mode(0o400))
            .with_context(|| format!("failed to chmod 0400 {}", tmp_guard.path().display()))?;

        match fs::hard_link(tmp_guard.path(), &dest) {
            Ok(()) => {
                sync_dir(parent)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                verify_existing_cas_object(&dest, sha256, size)?;
            }
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("failed to publish blob {}", dest.display()));
            }
        }
        tmp_guard.disarm();
        Ok(dest)
    }

    pub fn put_file(&self, source: &Path, explicit_name: Option<&str>) -> Result<BlobMeta> {
        let meta = fs::symlink_metadata(source)
            .with_context(|| format!("cannot stat {}", source.display()))?;
        if meta.file_type().is_symlink() {
            bail!("refusing to ingest symlink: {}", source.display());
        }
        if !meta.is_file() {
            bail!("not a regular file: {}", source.display());
        }

        let mut src = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(source)
            .with_context(|| format!("failed to open {}", source.display()))?;

        let (mut tmp_file, mut guard) = self.create_temp_file()?;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        let mut size: u64 = 0;
        let mut head = Vec::new();

        loop {
            let n = src.read(&mut buf)?;
            if n == 0 {
                break;
            }
            size = size
                .checked_add(n as u64)
                .ok_or_else(|| anyhow::anyhow!("file size overflow"))?;
            if size > MAX_BLOB_BYTES {
                bail!("file exceeds maximum blob size of {MAX_BLOB_BYTES} bytes");
            }
            if head.len() < 4096 {
                let take = (4096 - head.len()).min(n);
                head.extend_from_slice(&buf[..take]);
            }
            hasher.update(&buf[..n]);
            tmp_file.write_all(&buf[..n])?;
        }
        tmp_file.flush()?;
        tmp_file.sync_all()?;
        drop(tmp_file);

        let sha256 = format!("{:x}", hasher.finalize());
        let dest = self.publish_atomic(&mut guard, &sha256, size)?;

        let name = explicit_name
            .map(sanitize_filename)
            .or_else(|| source.file_name().map(|n| sanitize_filename(&n.to_string_lossy())))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("blob-{}", &sha256[..8]));

        let mime = detect_mime(&name, &head, None);
        let (width, height) = detect_image_dims(&dest, &mime);

        Ok(BlobMeta {
            blob_id: format!("sha256:{sha256}"),
            sha256,
            name,
            mime,
            size,
            path: dest.to_string_lossy().to_string(),
            width,
            height,
            created_at: Utc::now().to_rfc3339(),
        })
    }

    pub fn put_bytes(&self, bytes: &[u8], name: &str, explicit_mime: Option<&str>) -> Result<BlobMeta> {
        if bytes.len() as u64 > MAX_BLOB_BYTES {
            bail!("payload exceeds maximum blob size of {MAX_BLOB_BYTES} bytes");
        }
        let (mut tmp_file, mut guard) = self.create_temp_file()?;
        tmp_file.write_all(bytes)?;
        tmp_file.flush()?;
        tmp_file.sync_all()?;
        drop(tmp_file);

        let mut hasher = Sha256::new();
        hasher.update(bytes);
        let sha256 = format!("{:x}", hasher.finalize());
        let dest = self.publish_atomic(&mut guard, &sha256, bytes.len() as u64)?;

        let clean_name = sanitize_filename(name);
        let final_name = if clean_name.is_empty() {
            format!("blob-{}", &sha256[..8])
        } else {
            clean_name
        };

        let head = &bytes[..bytes.len().min(4096)];
        let mime = detect_mime(&final_name, head, explicit_mime);
        let (width, height) = detect_image_dims(&dest, &mime);

        Ok(BlobMeta {
            blob_id: format!("sha256:{sha256}"),
            sha256,
            name: final_name,
            mime,
            size: bytes.len() as u64,
            path: dest.to_string_lossy().to_string(),
            width,
            height,
            created_at: Utc::now().to_rfc3339(),
        })
    }
}

fn sanitize_filename(raw: &str) -> String {
    Path::new(raw)
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default()
        .chars()
        .filter(|c| !c.is_control() && *c != '/' && *c != '\\')
        .take(200)
        .collect()
}

fn detect_mime(name: &str, head: &[u8], explicit: Option<&str>) -> String {
    if let Some(m) = explicit {
        let trimmed = m.trim();
        if !trimmed.is_empty() && trimmed.len() <= 128 && !trimmed.chars().any(|c| c.is_control()) {
            return trimmed.to_string();
        }
    }
    if head.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        return "image/png".to_string();
    }
    if head.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return "image/jpeg".to_string();
    }
    if head.starts_with(b"GIF87a") || head.starts_with(b"GIF89a") {
        return "image/gif".to_string();
    }
    if head.len() >= 12 && &head[0..4] == b"RIFF" && &head[8..12] == b"WEBP" {
        return "image/webp".to_string();
    }
    if head.starts_with(b"%PDF-") {
        return "application/pdf".to_string();
    }
    mime_guess::from_path(name)
        .first_or_octet_stream()
        .essence_str()
        .to_string()
}

fn detect_image_dims(path: &Path, mime: &str) -> (Option<u32>, Option<u32>) {
    if !mime.starts_with("image/") {
        return (None, None);
    }
    match ImageReader::open(path).and_then(|r| r.with_guessed_format()) {
        Ok(reader) => match reader.into_dimensions() {
            Ok((w, h)) => (Some(w), Some(h)),
            Err(_) => (None, None),
        },
        Err(_) => (None, None),
    }
}

pub fn render_image_for_vision(path: &Path, mime: &str, max_dim: u32) -> Result<RenderedImage> {
    let max_dim = max_dim.clamp(64, 4096);
    let meta = fs::metadata(path).with_context(|| format!("cannot stat {}", path.display()))?;
    if meta.len() > MAX_IMAGE_FILE_BYTES {
        bail!(
            "image file too large to render ({} bytes > limit {} bytes); read it directly from {}",
            meta.len(),
            MAX_IMAGE_FILE_BYTES,
            path.display()
        );
    }

    let dim_reader = ImageReader::open(path)?.with_guessed_format()?;
    let (w, h) = dim_reader.into_dimensions()?;
    if w > MAX_IMAGE_DIM || h > MAX_IMAGE_DIM || (w as u64) * (h as u64) > MAX_IMAGE_PIXELS {
        bail!("image dimensions {w}x{h} exceed safety limits");
    }

    let raw = fs::read(path).with_context(|| format!("failed to read {}", path.display()))?;
    let needs_resize = w > max_dim || h > max_dim || raw.len() > 2 * 1024 * 1024;

    if !needs_resize && matches!(mime, "image/png" | "image/jpeg" | "image/webp" | "image/gif") {
        return Ok(RenderedImage {
            mime: mime.to_string(),
            base64_data: BASE64.encode(&raw),
            width: w,
            height: h,
            resized: false,
            bytes: raw.len(),
        });
    }

    let img = ImageReader::new(Cursor::new(&raw))
        .with_guessed_format()?
        .decode()
        .context("failed to decode image")?;
    let resized_img = if w > max_dim || h > max_dim {
        img.resize(max_dim, max_dim, image::imageops::FilterType::Lanczos3)
    } else {
        img
    };
    let (nw, nh) = (resized_img.width(), resized_img.height());
    let mut out = Vec::new();
    let out_mime = if mime == "image/png" && (nw as u64) * (nh as u64) <= 1_200_000 {
        resized_img.write_to(&mut Cursor::new(&mut out), image::ImageFormat::Png)?;
        "image/png"
    } else {
        resized_img
            .to_rgb8()
            .write_to(&mut Cursor::new(&mut out), image::ImageFormat::Jpeg)?;
        "image/jpeg"
    };

    Ok(RenderedImage {
        mime: out_mime.to_string(),
        base64_data: BASE64.encode(&out),
        width: nw,
        height: nh,
        resized: true,
        bytes: out.len(),
    })
}

pub fn read_text_preview(path: &Path, max_bytes: usize) -> Result<(String, bool)> {
    let clamped = max_bytes.clamp(1, MAX_PREVIEW_BYTES);
    let mut f = File::open(path)?;
    let mut buf = vec![0u8; clamped + 1];
    let n = f.read(&mut buf)?;
    let truncated = n > clamped;
    let slice = &buf[..n.min(clamped)];
    let text = String::from_utf8_lossy(slice).to_string();
    Ok((text, truncated))
}

pub fn export_blob_safe(
    blob_path: &Path,
    dest_path: &Path,
    protected_roots: &[&Path],
    allowed_roots: Option<&[PathBuf]>,
    overwrite: bool,
) -> Result<u64> {
    // Authorize resolved path BEFORE creating any directories!
    let pre_resolved = resolve_lexical_canonical(dest_path)?;
    for root in protected_roots {
        if path_is_within_strict(&pre_resolved, root)? {
            bail!(
                "refusing to export blob into protected AirTube internal directory: {}",
                root.display()
            );
        }
    }
    if let Some(roots) = allowed_roots {
        let mut allowed = false;
        for r in roots {
            if r.exists() && path_is_within_strict(&pre_resolved, r)? {
                allowed = true;
                break;
            }
        }
        if !allowed {
            bail!(
                "MCP export destination {} is outside allowed directories",
                pre_resolved.display()
            );
        }
    }

    let parent = pre_resolved
        .parent()
        .ok_or_else(|| anyhow::anyhow!("destination path has no parent directory"))?;
    if !parent.exists() {
        fs::create_dir_all(parent)?;
    }
    let canon_parent = fs::canonicalize(parent)?;
    let file_name = pre_resolved
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("destination path has no file name"))?;
    let resolved_dest = canon_parent.join(file_name);

    // Re-check BOTH protected roots and allowed roots after directory creation
    for root in protected_roots {
        if path_is_within_strict(&resolved_dest, root)? {
            bail!(
                "refusing to export blob into protected AirTube internal directory: {}",
                root.display()
            );
        }
    }
    if let Some(roots) = allowed_roots {
        let mut allowed = false;
        for r in roots {
            if r.exists() && path_is_within_strict(&resolved_dest, r)? {
                allowed = true;
                break;
            }
        }
        if !allowed {
            bail!(
                "MCP export destination {} is outside allowed directories",
                resolved_dest.display()
            );
        }
    }

    if let Ok(meta) = fs::symlink_metadata(&resolved_dest) {
        if meta.file_type().is_symlink() {
            bail!(
                "refusing to overwrite symlink destination: {}",
                resolved_dest.display()
            );
        }
        if !overwrite {
            bail!(
                "destination already exists (pass overwrite=true to replace): {}",
                resolved_dest.display()
            );
        }
    }

    let mut src = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(blob_path)?;
    if !overwrite {
        let mut dst = OpenOptions::new()
            .write(true)
            .create_new(true)
            .custom_flags(libc::O_NOFOLLOW)
            .mode(0o600)
            .open(&resolved_dest)
            .with_context(|| format!("failed to create {}", resolved_dest.display()))?;
        let n = std::io::copy(&mut src, &mut dst)?;
        dst.flush()?;
        dst.sync_all()?;
        sync_dir(&canon_parent)?;
        Ok(n)
    } else {
        let tmp_name = format!(
            ".{}.airtube-export-{}",
            file_name.to_string_lossy(),
            Ulid::new()
        );
        let tmp_path = canon_parent.join(tmp_name);
        let mut guard = TempFileGuard::new(tmp_path.clone());
        let mut dst = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp_path)?;
        let n = std::io::copy(&mut src, &mut dst)?;
        dst.flush()?;
        dst.sync_all()?;
        drop(dst);
        fs::rename(&tmp_path, &resolved_dest)?;
        guard.path.take();
        sync_dir(&canon_parent)?;
        Ok(n)
    }
}
