//! The unit tests' successful `fetch_media` reply, in one place so a change to
//! the daemon's shape is one edit. It is here and not beside `media_fixture`
//! because an integration test also compiles that file and would not use this.

use base64::Engine as _;
use serde_json::{json, Value};

/// Standard, padded Base64, encoded independently of the code under test.
pub fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// A successful `fetch_media` reply, exactly the shape the daemon sends.
pub fn media_reply(event_id: &str, content_type: &str, name: &str, bytes: &[u8]) -> Value {
    json!({
        "ok": true,
        "event_id": event_id,
        "content_type": content_type,
        "name": name,
        "size": bytes.len(),
        "data_base64": b64(bytes),
    })
}
