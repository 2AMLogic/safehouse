//! #592: the built shim in a repository that a `remote` rule of the invention
//! firewall denies. A remote URL can carry a credential, so the refusal must
//! not repeat it.

mod common;

use std::{fs, io::ErrorKind, os::unix::net::UnixListener, path::Path};

use common::{finish, shim, socket_dir};
use tempfile::tempdir;

/// Not a credential: it only has to be recognizable in the shim's output.
const TOKEN: &str = "SYNTHETIC-TOKEN-0123456789";
const HOST: &str = "git.example.test";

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
    let (_socket_dir, socket) = socket_dir();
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
