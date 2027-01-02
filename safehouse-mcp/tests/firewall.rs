//! The built shim under deny files of the invention firewall.
//!
//! #592: in a repository that a `remote` rule denies. A remote URL can carry a
//! credential, so the refusal must not repeat it.
//!
//! #681: beside a directory whose name contains `#`. The rule for it must
//! cover that directory, and not the one its name begins with. A deny file
//! from before that reading must not change meaning on upgrade.

mod common;

use std::{
    fs,
    io::{BufRead, BufReader, ErrorKind, Write},
    os::unix::net::UnixListener,
    path::Path,
    thread,
};

use common::{finish, shim};
use serde_json::{json, Value};
use tempfile::tempdir;

/// Not a credential: it only has to be recognizable in the shim's output.
const TOKEN: &str = "SYNTHETIC-TOKEN-0123456789";
const HOST: &str = "git.example.test";

/// Says the deny file was written for the current reading of `#`.
const FORMAT_MARKER: &str = "# firewall-format: 2";

/// A repository with one remote, written by hand so the test needs no `git`.
/// `HEAD`, `objects` and `refs` are what git checks for, so it is a repository
/// to git as well as to the shim's own reading of `.git/config`.
fn repository(dir: &Path, remote_url: &str) {
    let git = dir.join(".git");
    fs::create_dir_all(git.join("objects")).unwrap();
    fs::create_dir_all(git.join("refs")).unwrap();
    fs::write(git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
    fs::write(
        git.join("config"),
        format!("[remote \"origin\"]\n\turl = {remote_url}\n"),
    )
    .unwrap();
}

#[test]
fn remote_refusal_names_the_rule_and_never_the_remote_url() {
    let dir = tempdir().unwrap();
    // The shim reports the directory as the kernel spells it.
    let repo = fs::canonicalize(dir.path()).unwrap().join("notebook");
    repository(
        &repo,
        &format!("https://x-access-token:{TOKEN}@{HOST}/acme/secret-notebook.git"),
    );
    let firewall = dir.path().join("firewall");
    fs::write(&firewall, "remote acme/secret-notebook\n").unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();

    // A one-shot command, then the MCP server.
    for args in [&["status"][..], &[]] {
        let mut child = shim(&socket, "3", args)
            .current_dir(&repo)
            .env("SAFEHOUSE_FIREWALL", &firewall)
            .spawn()
            .unwrap();
        // A server that was not refused ends at end of input, not at `finish`.
        drop(child.stdin.take());
        let output = finish(child);

        assert!(!output.status.success(), "{args:?}: {output:?}");
        for stream in [&output.stdout, &output.stderr] {
            // Catch both the lowercased URL used for matching and a URL
            // printed with just the credentials stripped.
            let text = String::from_utf8_lossy(stream).to_ascii_lowercase();
            assert!(
                !text.contains(&TOKEN.to_ascii_lowercase()),
                "{args:?}: {output:?}"
            );
            assert!(!text.contains(HOST), "{args:?}: {output:?}");
        }
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(
            err.contains("invention firewall: refusing")
                && err.contains("`remote acme/secret-notebook`"),
            "{args:?}: {err}"
        );
        // With no URL to go by, the directory is what leads to the repository.
        assert!(err.contains(repo.to_str().unwrap()), "{args:?}: {err}");
    }

    // Refused means the daemon never heard from either run.
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

/// A deny file written for a release that cut every line at its first `#`. Both
/// rules used to deny, and read the new way neither does, so the shim must not
/// reach the daemon until the operator has said which reading is meant.
#[test]
fn an_upgrade_refuses_a_deny_file_whose_comments_could_be_names() {
    let dir = tempdir().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap();
    let plain = root.join("plain");
    fs::create_dir_all(plain.join("src")).unwrap();
    let checkout = root.join("checkout");
    repository(&checkout, &format!("https://{HOST}/Acme/proj.git"));
    let firewall = root.join("firewall");
    let socket = root.join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    listener.set_nonblocking(true).unwrap();

    let path_rule = format!("path {}", plain.display());
    let remote_rule = "remote acme/proj".to_owned();
    for (rule, cwd) in [(path_rule, plain.join("src")), (remote_rule, checkout)] {
        for (text, reason, ambiguous) in [
            // Unchanged since the older release.
            (format!("# mine\n{rule}#note\n"), "line(s) 2.", true),
            // The comment spaced, as the refusal asks: the rule denies again.
            (format!("# mine\n{rule} #note\n"), rule.as_str(), false),
        ] {
            fs::write(&firewall, &text).unwrap();
            // A one-shot command, then the MCP server.
            for args in [&["status"][..], &[]] {
                let mut child = shim(&socket, "3", args)
                    .current_dir(&cwd)
                    .env("SAFEHOUSE_FIREWALL", &firewall)
                    .spawn()
                    .unwrap();
                // A server that was not refused ends at end of input.
                drop(child.stdin.take());
                let output = finish(child);
                assert!(!output.status.success(), "{text:?} {args:?}: {output:?}");
                let err = String::from_utf8_lossy(&output.stderr);
                assert!(
                    err.contains("invention firewall: ") && err.contains(reason),
                    "{text:?} {args:?}: {err}"
                );
                // The way out is offered only where there is a question.
                assert_eq!(
                    err.contains(FORMAT_MARKER),
                    ambiguous,
                    "{text:?} {args:?}: {err}"
                );
                assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
            }
        }
    }
}

/// `path <root>/c#-notes`, with a comment after it, read by the shim itself:
/// refused in that directory and below it, and allowed in `<root>/c`, which is
/// all the rule named when the parser cut it at the `#`.
#[test]
fn a_hash_in_a_directory_name_is_part_of_the_path_rule() {
    let dir = tempdir().unwrap();
    // The shim reports the directory as the kernel spells it.
    let root = fs::canonicalize(dir.path()).unwrap();
    let named = root.join("c#-notes");
    fs::create_dir_all(named.join("src")).unwrap();
    let prefix = root.join("c");
    fs::create_dir(&prefix).unwrap();
    let firewall = root.join("firewall");
    fs::write(
        &firewall,
        format!("{FORMAT_MARKER}\npath {}   # C# scratch\n", named.display()),
    )
    .unwrap();
    let socket = root.join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let status = |cwd: &Path| {
        let mut command = shim(&socket, "3", &["status"]);
        command
            .current_dir(cwd)
            .env("SAFEHOUSE_FIREWALL", &firewall);
        finish(command.spawn().unwrap())
    };

    for cwd in [&named, &named.join("src")] {
        let output = status(cwd);
        assert!(!output.status.success(), "{cwd:?}: {output:?}");
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(
            err.contains("invention firewall: refusing")
                && err.contains(&format!("`path {}`", named.display())),
            "{cwd:?}: {err}"
        );
    }
    // Refused means the daemon never heard from either run.
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);

    // Past the firewall, `status` is the daemon's to answer. It needs no
    // persona, so it is the first thing the daemon hears.
    listener.set_nonblocking(false).unwrap();
    let daemon = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut line = String::new();
        BufReader::new(stream.try_clone().unwrap())
            .read_line(&mut line)
            .unwrap();
        writeln!(stream, "{}", json!({"id": 1, "ok": true})).unwrap();
        serde_json::from_str::<Value>(&line).unwrap()
    });
    let output = status(&prefix);
    // Checked first: a run that was refused leaves the daemon waiting.
    assert!(output.status.success(), "{output:?}");
    assert_eq!(daemon.join().unwrap(), json!({"id": 1, "op": "status"}));
}
