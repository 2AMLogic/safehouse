//! Build the daemon's inline image request from a local file for CLI and MCP.

use std::{fs::File, io::Read, path::Path};

use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use rustix::fs::{open, Mode, OFlags};
use serde_json::{json, Value};

/// Decoded-byte limit of safehoused's `send_image` RPC.
const MAX_BYTES: u64 = 10 * 1024 * 1024;

pub fn build_op(args: &Value) -> Result<Value> {
    let path = Path::new(
        args.get("file")
            .context("send-image requires a file (--file PATH)")?
            .as_str()
            .context("send-image `file` must be a string")?,
    );
    let filename = path
        .file_name()
        .and_then(|f| f.to_str())
        .context("send-image file must have a UTF-8 basename")?;
    ensure!(
        filename.len() <= 255 && !filename.contains('\\'),
        "send-image file basename must be 1–255 UTF-8 bytes without path separators"
    );
    let mut op = json!({"op": "send_image", "filename": filename});
    for field in ["room", "caption", "to", "reply_to"] {
        if let Some(value) = args.get(field) {
            // Only omission may select a default (especially the sole room).
            ensure!(value.is_string(), "send-image `{field}` must be a string");
            op[field] = value.clone();
        }
    }

    let bytes = read_image(path)?;
    op["content_type"] = json!(content_type(&bytes)?);
    op["image_base64"] = Value::String(STANDARD.encode(bytes));
    Ok(op)
}

fn read_image(path: &Path) -> Result<Vec<u8>> {
    // Open nonblocking so even a FIFO substituted just before open cannot
    // wait for a writer. Check the descriptor that we will actually read.
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
    let file = File::from(open(path, flags, Mode::empty()).context("opening image file")?);
    let metadata = file.metadata().context("inspecting image file")?;
    ensure!(metadata.is_file(), "send-image requires a regular file");
    ensure!(metadata.len() <= MAX_BYTES, "image file exceeds 10 MiB");
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .context("reading image file")?;
    // The file may have grown since the metadata check.
    ensure!(bytes.len() as u64 <= MAX_BYTES, "image file exceeds 10 MiB");
    ensure!(!bytes.is_empty(), "image file is empty");
    Ok(bytes)
}

fn content_type(bytes: &[u8]) -> Result<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Ok("image/png")
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Ok("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Ok("image/gif")
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Ok("image/webp")
    } else {
        bail!("unrecognized image signature: expected PNG, JPEG, GIF or WebP")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn accepts_an_image_of_exactly_ten_mib() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(b"GIF89a").unwrap();
        file.as_file().set_len(10 * 1024 * 1024).unwrap();
        let op = build_op(&json!({"file": file.path()})).unwrap();
        assert_eq!(op["content_type"], "image/gif");
        let bytes = STANDARD
            .decode(op["image_base64"].as_str().unwrap())
            .unwrap();
        assert_eq!(bytes.len(), 10 * 1024 * 1024);
        assert!(bytes.starts_with(b"GIF89a"));
    }
}
