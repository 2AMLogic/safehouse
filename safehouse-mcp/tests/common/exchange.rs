//! What `send_image` and `outbound_refusal` share for one MCP exchange: a
//! tool call and then a ping. They include this file by path. It is kept out
//! of `common`, which the other targets include as well and would leave
//! unused.

use std::{io::Write, path::Path};

use crate::common::{finish, shim};
use serde_json::{json, Value};

/// One `tools/call`, after which the server must still answer a ping. Both
/// replies are required, so a server that died with the call fails the test.
/// Returns whether the tool succeeded and the text of its reply.
pub fn tool(socket: &Path, timeout: &str, name: &str, arguments: Value) -> (bool, String) {
    let mut child = shim(socket, timeout, &[]).spawn().unwrap();
    let call = json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": name, "arguments": arguments}
    });
    let ping = json!({"jsonrpc": "2.0", "id": 8, "method": "ping"});
    writeln!(child.stdin.take().unwrap(), "{call}\n{ping}").unwrap();
    let output = finish(child);
    assert!(output.status.success(), "{output:?}");
    let replies: Vec<Value> = serde_json::Deserializer::from_slice(&output.stdout)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(replies.len(), 2, "{replies:?}");
    assert_eq!(replies[0]["id"], 7);
    assert_eq!(replies[1], json!({"jsonrpc": "2.0", "id": 8, "result": {}}));
    let result = &replies[0]["result"];
    (
        !result["isError"].as_bool().unwrap(),
        result["content"][0]["text"].as_str().unwrap().into(),
    )
}
