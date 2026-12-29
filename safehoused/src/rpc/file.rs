//! `send_file` and `fetch_file` (#388): opaque bytes through the room's
//! encrypted attachment path, for programs that move archives, snapshots and
//! other binaries. Deliberately separate from `fetch_media`, which keeps
//! refusing them, and not exposed as MCP tools.

use anyhow::{Context, Result};
use base64::Engine as _;
use matrix_sdk::{
    attachment::{AttachmentConfig, AttachmentInfo, BaseFileInfo},
    ruma::{
        events::{
            room::{
                message::{
                    FileMessageEventContent, MessageType, SyncRoomMessageEvent,
                    TextMessageEventContent,
                },
                MediaSource,
            },
            AnySyncMessageLikeEvent, AnySyncTimelineEvent,
        },
        OwnedEventId, UInt,
    },
    Client, Room,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::envelope;

/// Largest file `send_file` accepts and `fetch_file` returns, decoded;
/// advertised as `max_file_bytes` by `hello` and `status`.
///
/// The value is about memory, not the protocol. A file crosses the socket as
/// base64 on one JSON line and matrix-sdk buffers a whole upload or download,
/// so one transfer holds several copies of it (request line, decoded bytes,
/// ciphertext) — about 50 MiB at this limit, per concurrent transfer, on a
/// daemon that shares its host with the agents. It also matches the
/// `send_image`/`fetch_media` limit. A homeserver has its own upload limit,
/// which may be lower; it then refuses the upload.
pub(super) const MAX_FILE_BYTES: usize = 10 * 1024 * 1024;

/// What every file is sent as. The sender's own idea of the type is not
/// taken: `fetch_media` serves anything claiming to be `text/*` if it happens
/// to be valid UTF-8, which an uncompressed archive can be.
const FILE_MIME: &str = "application/octet-stream";

fn too_large() -> String {
    format!("file larger than {MAX_FILE_BYTES} bytes (`max_file_bytes`)")
}

fn sha256_hex(data: &[u8]) -> String {
    Sha256::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[derive(Debug)]
struct SendFile {
    data: Vec<u8>,
    filename: String,
    caption: Option<String>,
    to: Option<String>,
}

/// `{"op":"send_file","file_base64":...,"filename"?,"caption"?,"to"?,"room"?}`.
/// As with `send_image`, the bytes travel inline so the daemon never opens a
/// path an agent names. An empty file is a valid file.
fn parse_send_file(req: &Value) -> Result<SendFile> {
    let b64 = req
        .get("file_base64")
        .and_then(Value::as_str)
        .context("send_file requires `file_base64`")?;
    // Refuse an oversized payload before decoding it.
    anyhow::ensure!(
        b64.len() <= MAX_FILE_BYTES.div_ceil(3) * 4,
        "{}",
        too_large()
    );
    let data = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .context("`file_base64` is not valid base64")?;
    anyhow::ensure!(data.len() <= MAX_FILE_BYTES, "{}", too_large());
    Ok(SendFile {
        data,
        filename: super::parse_filename(req)?.unwrap_or_else(|| "file.bin".to_owned()),
        caption: super::parse_caption(req),
        to: super::parse_caption_to(req)?,
    })
}

async fn ensure_encrypted(op: &str, room: &Room) -> Result<()> {
    anyhow::ensure!(
        room.latest_encryption_state()
            .await
            .context("reading the room's encryption state")?
            .is_encrypted(),
        "{op} refuses unencrypted room {}",
        room.room_id()
    );
    Ok(())
}

pub(super) async fn send_file(req: &Value, persona: &str, client: &Client) -> Result<Value> {
    let file = parse_send_file(req)?;
    let room = super::resolve_room(client, req.get("room").and_then(Value::as_str))?;
    // Before the upload, so a refusal leaves nothing on the homeserver.
    ensure_encrypted("send_file", &room).await?;
    let sha256 = sha256_hex(&file.data);
    let size = file.data.len();
    // D4: one Matrix account speaks for every persona, so the caption names
    // the sender.
    let (plain, html) =
        envelope::attachment_caption(persona, file.to.as_deref(), "file", file.caption.as_deref());
    let config = AttachmentConfig::new()
        .info(AttachmentInfo::File(BaseFileInfo {
            size: UInt::new(size as u64),
        }))
        .caption(Some(TextMessageEventContent::html(plain, html)));
    let mime: mime::Mime = FILE_MIME.parse().context("file mime type")?;
    let response = room
        .send_attachment(file.filename, &mime, file.data, config)
        .await
        .context("sending file to room")?;
    Ok(json!({
        "ok": true,
        "event_id": response.event_id.to_string(),
        "room_id": room.room_id().as_str(),
        "sha256": sha256,
        "size": size,
    }))
}

/// The `m.file` an event carries and the size it advertises, if `fetch_file`
/// may download it: encrypted bytes, of a stated size within the limit.
fn downloadable(msgtype: &MessageType) -> Result<(&FileMessageEventContent, u64)> {
    let MessageType::File(file) = msgtype else {
        anyhow::bail!("fetch_file serves `m.file` events only");
    };
    anyhow::ensure!(
        matches!(file.source, MediaSource::Encrypted(_)),
        "that file was not uploaded encrypted"
    );
    let advertised: u64 = file
        .info
        .as_ref()
        .and_then(|i| i.size)
        .context("that file states no size")?
        .into();
    anyhow::ensure!(advertised <= MAX_FILE_BYTES as u64, "{}", too_large());
    Ok((file, advertised))
}

/// The real bytes against the limit, the event's size and the caller's hash.
fn verify(data: &[u8], advertised: u64, expected_sha256: &str) -> Result<()> {
    anyhow::ensure!(data.len() <= MAX_FILE_BYTES, "{}", too_large());
    anyhow::ensure!(
        data.len() as u64 == advertised,
        "length mismatch: the event states {advertised} bytes, the file has {}",
        data.len()
    );
    anyhow::ensure!(
        sha256_hex(data).eq_ignore_ascii_case(expected_sha256),
        "sha256 mismatch: the file is not the one expected"
    );
    Ok(())
}

/// `{"op":"fetch_file","event_id":"$…","sha256":"…","room"?}`.
pub(super) async fn fetch_file(req: &Value, client: &Client) -> Result<Value> {
    let event_id: OwnedEventId = super::parse_event_id("fetch_file", req)?;
    let expected = req
        .get("sha256")
        .and_then(Value::as_str)
        .context("fetch_file requires `sha256`")?;
    anyhow::ensure!(
        expected.len() == 64 && expected.bytes().all(|b| b.is_ascii_hexdigit()),
        "`sha256` must be 64 hex characters"
    );
    let room = super::resolve_room(client, req.get("room").and_then(Value::as_str))?;
    ensure_encrypted("fetch_file", &room).await?;
    let event = room
        .event(&event_id, None)
        .await
        .context("fetching the event")?;
    let parsed: AnySyncTimelineEvent = event
        .raw()
        .deserialize()
        .context("deserializing the event")?;
    let AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(
        SyncRoomMessageEvent::Original(ev),
    )) = parsed
    else {
        anyhow::bail!("that event is not a readable message");
    };
    anyhow::ensure!(
        event.encryption_info().is_some(),
        "that event was not sent encrypted"
    );
    let (file, advertised) = downloadable(&ev.content.msgtype)?;
    // `use_cache: false`: no decrypted copy is left in the media store.
    let data = client
        .media()
        .get_file(file, false)
        .await
        .context("downloading the file")?
        .context("the event carries no media source")?;
    verify(&data, advertised, expected)?;
    Ok(json!({
        "ok": true,
        "event_id": event_id.as_str(),
        "name": file.filename(),
        "mimetype": file.info.as_ref().and_then(|i| i.mimetype.as_deref()),
        "size": data.len(),
        "sha256": sha256_hex(&data),
        "data_base64": base64::engine::general_purpose::STANDARD.encode(&data),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msgtype(content: Value) -> MessageType {
        serde_json::from_value(content).expect("message content")
    }

    fn encrypted_file(size: Option<u64>) -> Value {
        let mut content = json!({
            "msgtype": "m.file", "body": "a.bin",
            "file": {
                "url": "mxc://example.org/a", "v": "v2",
                "key": {"kty": "oct", "key_ops": ["encrypt", "decrypt"], "alg": "A256CTR",
                        "k": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", "ext": true},
                "iv": "AAAAAAAAAAAAAAAAAAAAAA",
                "hashes": {"sha256": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
            },
        });
        if let Some(size) = size {
            content["info"] = json!({"size": size});
        }
        content
    }

    #[test]
    fn only_an_encrypted_file_of_a_stated_size_in_limit_is_downloaded() {
        let max = MAX_FILE_BYTES as u64;
        let ok = msgtype(encrypted_file(Some(max)));
        assert_eq!(downloadable(&ok).unwrap().1, max);
        let err = |content: Value| format!("{:#}", downloadable(&msgtype(content)).unwrap_err());
        assert!(err(encrypted_file(Some(max + 1))).contains("larger than"));
        assert!(err(encrypted_file(None)).contains("states no size"));
        assert!(err(json!({"msgtype": "m.file", "body": "a.bin",
                           "url": "mxc://example.org/a", "info": {"size": 1}}))
        .contains("not uploaded encrypted"));
        assert!(
            err(json!({"msgtype": "m.image", "body": "a.png", "url": "mxc://x/y"}))
                .contains("`m.file` events only")
        );
    }

    #[test]
    fn verify_checks_the_real_bytes() {
        let sha = sha256_hex(b"abc");
        assert_eq!(
            sha,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        verify(b"abc", 3, &sha).unwrap();
        verify(b"abc", 3, &sha.to_uppercase()).unwrap();
        let err = |r: Result<()>| format!("{:#}", r.unwrap_err());
        assert!(err(verify(b"abc", 4, &sha)).contains("length mismatch"));
        assert!(err(verify(b"abd", 3, &sha)).contains("sha256 mismatch"));
        let big = vec![0; MAX_FILE_BYTES + 1];
        // The real length is held to the limit whatever the event stated.
        assert!(err(verify(&big, 1, &sha256_hex(&big))).contains("larger than"));
    }

    #[test]
    fn send_file_holds_the_limit_to_the_byte() {
        let req = |len: usize| {
            let data = vec![7u8; len];
            json!({"file_base64": base64::engine::general_purpose::STANDARD.encode(data)})
        };
        assert_eq!(
            parse_send_file(&req(MAX_FILE_BYTES)).unwrap().data.len(),
            MAX_FILE_BYTES
        );
        let err = parse_send_file(&req(MAX_FILE_BYTES + 1)).unwrap_err();
        assert!(format!("{err:#}").contains("larger than"), "{err:#}");
        assert!(parse_send_file(&req(0)).unwrap().data.is_empty());
        assert!(parse_send_file(&json!({})).is_err());
        assert!(parse_send_file(&json!({"file_base64": "!!"})).is_err());
        assert!(parse_send_file(&json!({"file_base64": "", "filename": "../x"})).is_err());
    }
}
