//! #804: every command and tool the agent skill teaches is one the built shim
//! offers. The skill may leave some out (#489), so only its own names are
//! checked, and they are checked by asking the binary, not by reading its
//! source.

mod common;

use std::{collections::BTreeSet, io::Write, path::Path};

use common::{finish, shim};
use serde_json::{json, Value};
use tempfile::tempdir;

const SKILL: &str = include_str!("../../skills/safehouse/SKILL.md");

/// The names, `[a-z][a-z0-9_-]*`, that directly follow `prefix` in `text`.
/// With `spaced`, blanks on the same line must stand between the two.
fn names_after<'a>(text: &'a str, prefix: &str, spaced: bool) -> BTreeSet<&'a str> {
    text.match_indices(prefix)
        .filter_map(|(at, _)| {
            let rest = &text[at + prefix.len()..];
            let name = rest.trim_start_matches([' ', '\t']);
            let blanks = name.len() < rest.len();
            if blanks != spaced || !name.starts_with(|c: char| c.is_ascii_lowercase()) {
                return None;
            }
            let end = name.find(|c| !matches!(c, 'a'..='z' | '0'..='9' | '_' | '-'));
            Some(&name[..end.unwrap_or(name.len())])
        })
        .collect()
}

/// Whether the shim takes `sub` as a subcommand. A flag no command has makes
/// a known one stop with an error that names it, before it opens the socket.
/// (`--help` would not do: it is answered after any word.)
fn is_command(socket: &Path, sub: &str) -> bool {
    let args = [sub, "--no-such-flag"];
    let output = finish(shim(socket, "3", &args).spawn().unwrap());
    let err = String::from_utf8_lossy(&output.stderr);
    output.status.code() == Some(1)
        && err.contains(&format!("{sub}: unknown argument \"--no-such-flag\""))
}

#[test]
fn every_command_the_skill_documents_is_one_the_shim_accepts() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("no-daemon.sock");
    assert!(
        !is_command(&socket, "not-a-subcommand"),
        "the probe does not tell an unknown command from a known one"
    );

    let documented = names_after(SKILL, "safehouse-mcp", true);
    assert!(!documented.is_empty(), "no CLI commands found in SKILL.md");
    let unknown: Vec<_> = documented
        .into_iter()
        .filter(|sub| !is_command(&socket, sub))
        .collect();
    assert!(
        unknown.is_empty(),
        "SKILL.md documents commands safehouse-mcp does not accept: {unknown:?}"
    );
}

#[test]
fn every_tool_the_skill_documents_is_one_the_shim_lists() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("no-daemon.sock");
    let mut child = shim(&socket, "3", &[]).spawn().unwrap();
    // The reply outgrows a small pipe, so this fails if nothing reads it
    // until the shim exits.
    #[cfg(target_os = "linux")]
    rustix::pipe::fcntl_setpipe_size(child.stdout.as_ref().unwrap(), 4096).unwrap();
    let request = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"});
    // Dropping stdin afterwards ends the server.
    writeln!(child.stdin.take().unwrap(), "{request}").unwrap();
    let output = finish(child);
    assert!(output.status.success(), "{output:?}");
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    let listed: BTreeSet<_> = reply["result"]["tools"]
        .as_array()
        .expect("the tools/list reply should carry a result.tools array")
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();

    let documented = names_after(SKILL, "safehouse_", false);
    assert!(!documented.is_empty(), "no MCP tools found in SKILL.md");
    let unknown: Vec<_> = documented
        .into_iter()
        .map(|name| format!("safehouse_{name}"))
        .filter(|tool| !listed.contains(tool.as_str()))
        .collect();
    assert!(
        unknown.is_empty(),
        "SKILL.md documents tools safehouse-mcp does not list: {unknown:?}"
    );
}
