//! The built shim against the invention firewall.
//!
//! #592: in a repository that a `remote` rule denies. A remote URL can carry a
//! credential, so the refusal must not repeat it.
//!
//! #642: with `SAFEHOUSE_FIREWALL`, `XDG_CONFIG_HOME` or `HOME` holding a path
//! that is not UTF-8. Such a value used to count as unset, which skipped the
//! deny file it led to.

mod common;

use std::{
    ffi::OsStr,
    fs,
    io::ErrorKind,
    os::unix::{ffi::OsStrExt, net::UnixListener},
    path::Path,
    process::Command,
};

use common::{finish, shim};
use tempfile::tempdir;

/// `café` in Latin-1, which is not UTF-8: the kind of directory name a host
/// keeps from before its locale was UTF-8.
const LATIN1: &[u8] = b"caf\xe9";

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

/// Runs `command` to the end, expects it to fail, and returns what it said.
fn refusal(command: &mut Command) -> String {
    let output = finish(command.spawn().unwrap());
    assert!(!output.status.success(), "{output:?}");
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn a_missing_deny_file_is_refused_when_its_name_is_not_utf8() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    // Never created, so the file system is not asked to accept the name.
    let firewall = dir.path().join(OsStr::from_bytes(LATIN1));
    assert!(firewall.to_str().is_none());

    let err = refusal(shim(&socket, "3", &["status"]).env("SAFEHOUSE_FIREWALL", &firewall));
    // A deny file the operator named and the shim cannot read is a refusal.
    // Before #642 the name counted as no name at all, and the shim went on to
    // the daemon.
    assert!(err.contains("invention firewall: cannot read"), "{err}");

    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

/// Every place a non-UTF-8 path can reach the firewall from, with the
/// directories really there. Linux only: APFS refuses to create the name.
#[cfg(target_os = "linux")]
#[test]
fn a_deny_file_or_home_under_a_non_utf8_directory_still_denies() {
    let dir = tempdir().unwrap();
    // The shim reports the directory as the kernel spells it.
    let root = fs::canonicalize(dir.path()).unwrap();
    let socket = root.join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();

    let odd = root.join(OsStr::from_bytes(LATIN1));
    fs::create_dir(&odd).expect("the temporary directory must accept a name that is not UTF-8");
    let denied = root.join("denied");
    let rule = format!("path {}", denied.display());
    let deny_file = |path: &Path, rule: &str| {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, format!("{rule}\n")).unwrap();
    };
    // No deny file under here. It stands in for the runner's own home, which
    // the shim falls back to when it takes `XDG_CONFIG_HOME` for unset.
    let bare_home = root.join("bare-home");
    let secret = odd.join("home/secret");
    for made in [&denied, &bare_home, &secret] {
        fs::create_dir_all(made).unwrap();
    }

    // 1. The deny file itself, named by `SAFEHOUSE_FIREWALL`.
    let explicit = odd.join("deny");
    deny_file(&explicit, &rule);
    let err = refusal(
        shim(&socket, "3", &["status"])
            .current_dir(&denied)
            .env("SAFEHOUSE_FIREWALL", &explicit),
    );
    assert!(refuses(&err, &rule), "SAFEHOUSE_FIREWALL: {err}");

    // 2. The default location under `XDG_CONFIG_HOME`.
    let xdg = odd.join("xdg");
    deny_file(&xdg.join("safehouse/firewall"), &rule);
    let err = refusal(
        shim(&socket, "3", &["status"])
            .current_dir(&denied)
            .env_remove("SAFEHOUSE_FIREWALL")
            .env("XDG_CONFIG_HOME", &xdg)
            .env("HOME", &bare_home),
    );
    assert!(refuses(&err, &rule), "XDG_CONFIG_HOME: {err}");

    // 3. The default location under `HOME`.
    let home = odd.join("home");
    deny_file(&home.join(".config/safehouse/firewall"), &rule);
    let err = refusal(
        shim(&socket, "3", &["status"])
            .current_dir(&denied)
            .env_remove("SAFEHOUSE_FIREWALL")
            .env_remove("XDG_CONFIG_HOME")
            .env("HOME", &home),
    );
    assert!(refuses(&err, &rule), "HOME: {err}");

    // 4. A `~` rule. The deny file has to be UTF-8, so `~` is how it reaches
    //    into a home whose own name is not.
    let tilde = root.join("tilde-deny");
    deny_file(&tilde, "path ~/secret");
    let err = refusal(
        shim(&socket, "3", &["status"])
            .current_dir(&secret)
            .env("SAFEHOUSE_FIREWALL", &tilde)
            .env("HOME", &home),
    );
    assert!(refuses(&err, "path ~/secret"), "~ rule: {err}");

    // Refused means the daemon never heard from any of the four.
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

/// Whether `err` is the firewall refusing on `rule`, as opposed to any other
/// way for the shim to fail.
#[cfg(target_os = "linux")]
fn refuses(err: &str, rule: &str) -> bool {
    err.contains("invention firewall: refusing") && err.contains(&format!("`{rule}`"))
}
