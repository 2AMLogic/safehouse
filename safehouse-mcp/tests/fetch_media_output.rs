//! #657: the built shim given an `--output` whose name is held by a link that
//! leads to no file. It used to find such a name free, have the daemon
//! download the whole attachment, and only then refuse to publish over it.

mod common;

use std::{
    fs,
    io::ErrorKind,
    os::unix::{fs::symlink, net::UnixListener},
    path::Path,
};

use common::{finish, shim};
use tempfile::tempdir;

#[test]
fn an_output_link_that_leads_to_no_file_is_refused_and_reaches_no_daemon() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();

    // One link dangles and one names itself.
    for (name, target) in [("dangling.pdf", "missing.pdf"), ("loop.pdf", "loop.pdf")] {
        let link = dir.path().join(name);
        symlink(target, &link).unwrap();
        let path = link.to_str().unwrap();

        let args = ["fetch-media", "--event-id", "$media:x", "--output", path];
        let output = finish(shim(&socket, "3", &args).spawn().unwrap());

        assert_eq!(output.status.code(), Some(1), "{name}: {output:?}");
        assert_eq!(output.stdout, b"", "{name}");
        assert_eq!(
            String::from_utf8(output.stderr).unwrap(),
            format!("Error: fetch-media: refusing to overwrite {path}, which already exists\n"),
            "{name}"
        );
        assert_eq!(fs::read_link(&link).unwrap(), Path::new(target), "{name}");
    }

    // Nothing was written, through the dangling link or beside it, and nobody
    // called.
    let mut names: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    assert_eq!(names, ["daemon.sock", "dangling.pdf", "loop.pdf"]);
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}
