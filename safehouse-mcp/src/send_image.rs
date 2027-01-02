//! Build the daemon's inline image request from a local file for CLI and MCP.

use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, write::EncoderStringWriter};
use rustix::fs::{open, Mode, OFlags};
use serde_json::{json, Value};

/// Decoded-byte limit of safehoused's `send_image` RPC.
const MAX_BYTES: u64 = 10 * 1024 * 1024;

/// The longest signature that `content_type` looks at, which is WebP's.
const SIGNATURE_BYTES: usize = 12;

/// Takes `args` so that the forwarded strings are moved into the request: a
/// long caption is not held twice while the daemon uploads the image.
pub fn build_op(mut args: Value) -> Result<Value> {
    let file = args
        .get_mut("file")
        .context("send-image requires a file (--file PATH)")?
        .take();
    let path = Path::new(
        file.as_str()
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
        if let Some(value) = args.get_mut(field) {
            // Only omission may select a default (especially the sole room).
            ensure!(value.is_string(), "send-image `{field}` must be a string");
            op[field] = value.take();
        }
    }

    let (content_type, image_base64) = read_image(path)?;
    op["content_type"] = json!(content_type);
    op["image_base64"] = Value::String(image_base64);
    Ok(op)
}

/// The image's type and its standard Base64.
fn read_image(path: &Path) -> Result<(&'static str, String)> {
    // Open nonblocking so even a FIFO substituted just before open cannot
    // wait for a writer. Check the descriptor that we will actually read.
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
    let file = File::from(open(path, flags, Mode::empty()).context("opening image file")?);
    let metadata = file.metadata().context("inspecting image file")?;
    ensure!(metadata.is_file(), "send-image requires a regular file");
    ensure!(metadata.len() <= MAX_BYTES, "image file exceeds 10 MiB");
    encode_image(file, metadata.len())
}

/// Encodes `image` as it is read (#597), so that a full-size one is never
/// held beside its 14 MB of Base64: only its signature is kept. `len` is how
/// long the image said it was, and sizes the Base64 once.
///
/// Whatever the signature, the image is read to its end or to one byte past
/// the limit. A failed read, then an image that is too long, then an empty
/// one are each reported before a signature that is not an image's.
fn encode_image(image: impl Read, len: u64) -> Result<(&'static str, String)> {
    // The file may have grown since the metadata check.
    let mut image = image.take(MAX_BYTES + 1);
    // One read may return less than the signature, so read until it is whole
    // or the image ends. A JPEG of three bytes is complete.
    let mut signature = Vec::with_capacity(SIGNATURE_BYTES);
    image
        .by_ref()
        .take(SIGNATURE_BYTES as u64)
        .read_to_end(&mut signature)
        .context("reading image file")?;
    let content_type = content_type(&signature);
    // A shorter signature is the whole image: its end has been read.
    let more = signature.len() == SIGNATURE_BYTES;
    let encoded = if content_type.is_some() {
        let padded = len.div_ceil(3) as usize * 4;
        let mut encoder =
            EncoderStringWriter::from_consumer(String::with_capacity(padded), &STANDARD);
        encoder.write_all(&signature)?;
        if more {
            io::copy(&mut image, &mut encoder).context("reading image file")?;
        }
        // Encodes what is left of the last three bytes, and pads it.
        encoder.into_inner()
    } else {
        if more {
            io::copy(&mut image, &mut io::sink()).context("reading image file")?;
        }
        String::new()
    };
    ensure!(image.limit() > 0, "image file exceeds 10 MiB");
    ensure!(!signature.is_empty(), "image file is empty");
    let content_type =
        content_type.context("unrecognized image signature: expected PNG, JPEG, GIF or WebP")?;
    Ok((content_type, encoded))
}

/// The type of an image that starts with `signature`: at least its first
/// `SIGNATURE_BYTES`, or all of a shorter one.
fn content_type(signature: &[u8]) -> Option<&'static str> {
    if signature.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if signature.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if signature.starts_with(b"GIF87a") || signature.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if signature.starts_with(b"RIFF") && signature.get(8..12) == Some(b"WEBP") {
        Some("image/webp")
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;

    /// An image that arrives in pieces of at most `step` bytes, and whose
    /// last read fails if `fails`. `read` counts the bytes handed out, and
    /// `ended` is set once a read has reported the end.
    struct Pieces<'a> {
        bytes: &'a [u8],
        step: usize,
        fails: bool,
        read: usize,
        ended: bool,
    }

    impl<'a> Pieces<'a> {
        fn new(bytes: &'a [u8], step: usize, fails: bool) -> Self {
            Pieces {
                bytes,
                step,
                fails,
                read: 0,
                ended: false,
            }
        }
    }

    impl Read for Pieces<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let rest = &self.bytes[self.read..];
            let len = rest.len().min(self.step).min(buf.len());
            if rest.is_empty() && self.fails {
                return Err(io::Error::other("the disk went away"));
            }
            buf[..len].copy_from_slice(&rest[..len]);
            self.read += len;
            self.ended |= rest.is_empty() && !buf.is_empty();
            Ok(len)
        }
    }

    /// Counts what is read of an image that has no end.
    struct Counted<R>(R, u64);

    impl<R: Read> Read for Counted<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let len = self.0.read(buf)?;
            self.1 += len as u64;
            Ok(len)
        }
    }

    /// `head` made up to `len` bytes by a pattern 251 bytes long, so that a
    /// lost, repeated or misplaced piece shows in the Base64.
    fn image(head: &[u8], len: usize) -> Vec<u8> {
        let mut bytes = head.to_vec();
        bytes.extend((head.len()..len).map(|at| (at % 251) as u8));
        bytes
    }

    #[test]
    fn accepts_an_image_of_exactly_ten_mib() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(b"GIF89a").unwrap();
        file.as_file().set_len(10 * 1024 * 1024).unwrap();
        let op = build_op(json!({"file": file.path()})).unwrap();
        assert_eq!(op["content_type"], "image/gif");
        let bytes = STANDARD
            .decode(op["image_base64"].as_str().unwrap())
            .unwrap();
        assert_eq!(bytes.len(), 10 * 1024 * 1024);
        assert!(bytes.starts_with(b"GIF89a"));
    }

    /// The request holds the very strings it was given, not copies of them,
    /// and nothing that is not an option.
    #[test]
    fn options_are_moved_into_the_request() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(b"GIF89a").unwrap();
        let fields = ["room", "caption", "to", "reply_to"];
        let mut args = json!({"file": file.path(), "op": "send", "other": "ignored"});
        for field in fields {
            args[field] = json!(format!("the {field}"));
        }
        let given = fields.map(|field| args[field].as_str().unwrap().as_ptr());
        let op = build_op(args).unwrap();
        for (field, given) in fields.into_iter().zip(given) {
            assert_eq!(op[field], format!("the {field}"));
            assert_eq!(op[field].as_str().unwrap().as_ptr(), given, "{field}");
        }
        assert_eq!(op["op"], "send_image");
        // With `op`, `filename`, `content_type` and `image_base64`.
        assert_eq!(op.as_object().unwrap().len(), fields.len() + 4);
    }

    /// The signature is read apart from the rest, and the Base64 is built
    /// from both. However the reads fall, and whatever length the image gave
    /// for itself, nothing is lost or repeated where the two meet, and the
    /// image is read to its end.
    #[test]
    fn an_image_in_pieces_of_any_size_is_typed_and_encoded_whole() {
        let webp = b"RIFF\x04\0\0\0WEBP";
        for (head, mime) in [
            (b"\x89PNG\r\n\x1a\n".as_slice(), "image/png"),
            (b"\xff\xd8\xff", "image/jpeg"),
            (b"GIF87a", "image/gif"),
            (b"GIF89a", "image/gif"),
            (webp, "image/webp"),
        ] {
            // From the signature alone, past the 12 bytes read for it, to
            // more than `io::copy` or the encoder takes at once.
            let lens = (head.len()..=20).chain([767, 768, 769, 8191, 8192, 8193, 20_000]);
            for bytes in lens.map(|len| image(head, len)) {
                for step in (1..=14).chain([767, 768, 8192, usize::MAX]) {
                    for said in [0, bytes.len() / 2, bytes.len(), 3 * bytes.len()] {
                        let mut pieces = Pieces::new(&bytes, step, false);
                        let (content_type, encoded) =
                            encode_image(&mut pieces, said as u64).unwrap();
                        let case = format!("{mime}, {} bytes by {step}, said {said}", bytes.len());
                        assert_eq!(content_type, mime, "{case}");
                        assert!(encoded == STANDARD.encode(&bytes), "{case}");
                        assert!(pieces.read == bytes.len() && pieces.ended, "{case}");
                    }
                }
            }
        }
    }

    /// Only a failed read is reported, wherever it falls: before the first
    /// byte, inside the signature or after it, and in an image or not.
    #[test]
    fn a_failed_read_is_reported_before_anything_else() {
        for head in [b"GIF89a".as_slice(), b"RIFF\x04\0\0\0WEBP", b"text"] {
            let bytes = image(head, 9000);
            for cut in (0..=14).chain([768, 8192, 9000]) {
                for step in [1, 5, usize::MAX] {
                    let mut pieces = Pieces::new(&bytes[..cut], step, true);
                    let err = encode_image(&mut pieces, 9000).unwrap_err();
                    assert_eq!(
                        format!("{err:#}"),
                        "reading image file: the disk went away",
                        "{head:?} cut at {cut} by {step}"
                    );
                    assert_eq!(pieces.read, cut);
                }
            }
        }
    }

    /// An image can grow after it has said how long it is. Whether or not it
    /// is an image, it is read one byte past the limit and no further, and
    /// its size is what is reported.
    #[test]
    fn an_image_that_outgrows_the_limit_is_refused_one_byte_past_it() {
        for head in [b"GIF89a".as_slice(), b"text"] {
            let mut endless = Counted(head.chain(io::repeat(0)), 0);
            let err = encode_image(&mut endless, 6).unwrap_err();
            assert_eq!(format!("{err:#}"), "image file exceeds 10 MiB", "{head:?}");
            assert_eq!(endless.1, MAX_BYTES + 1, "{head:?}");
        }
    }

    /// With nothing else wrong, a file that is not an image is still read to
    /// its end, and then refused for its signature.
    #[test]
    fn empty_and_unrecognized_images_are_refused_once_read() {
        let mut empty = Pieces::new(b"", 1, false);
        let err = encode_image(&mut empty, 0).unwrap_err();
        assert_eq!(format!("{err:#}"), "image file is empty");
        assert!(empty.ended);

        let full = vec![b'x'; MAX_BYTES as usize];
        for bytes in [
            b"RIFF1234WEB".as_slice(),
            b"RIFF1234WEBX",
            b"RIFF1234WAVEfmt ",
            &full,
        ] {
            for step in [1, 5, usize::MAX] {
                // A full-size file, a byte at a time, proves nothing more.
                if bytes.len() > 16 && step < 16 {
                    continue;
                }
                let mut pieces = Pieces::new(bytes, step, false);
                let err = encode_image(&mut pieces, bytes.len() as u64).unwrap_err();
                assert_eq!(
                    format!("{err:#}"),
                    "unrecognized image signature: expected PNG, JPEG, GIF or WebP"
                );
                assert!(pieces.read == bytes.len() && pieces.ended);
            }
        }
    }
}
