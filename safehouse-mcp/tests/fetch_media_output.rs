//! #657: the built shim given an `--output` whose name is taken already. A
//! link that leads to no file used to look free, so the daemon downloaded the
//! whole attachment and only then refused to publish over it.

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
fn a_taken_output_is_refused_and_reaches_no_daemon() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();

    // One name is held by a file and two by links that lead to no file: one
    // dangles and one names itself. Each still holds its name.
    let file = dir.path().join("keep.pdf");
    fs::write(&file, b"original").unwrap();
    let links =
        [("dangling.pdf", "missing.pdf"), ("loop.pdf", "loop.pdf")].map(|(name, target)| {
            let link = dir.path().join(name);
            symlink(target, &link).unwrap();
            (link, Some(target))
        });

    for (entry, link_to) in [(file, None)].into_iter().chain(links) {
        let path = entry.to_str().unwrap();
        let args = ["fetch-media", "--event-id", "$media:x", "--output", path];
        let output = finish(shim(&socket, "3", &args).spawn().unwrap());

        assert_eq!(output.status.code(), Some(1), "{path}: {output:?}");
        assert_eq!(output.stdout, b"", "{path}");
        assert_eq!(
            String::from_utf8(output.stderr).unwrap(),
            format!("Error: fetch-media: refusing to overwrite {path}, which already exists\n"),
            "{path}"
        );
        // Left as it was: the file's bytes, or where the link points.
        match link_to {
            None => assert_eq!(fs::read(&entry).unwrap(), b"original", "{path}"),
            Some(target) => assert_eq!(fs::read_link(&entry).unwrap(), Path::new(target), "{path}"),
        }
    }

    // Nothing was written, through the dangling link or beside it, and nobody
    // called.
    let mut names: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    assert_eq!(
        names,
        ["daemon.sock", "dangling.pdf", "keep.pdf", "loop.pdf"]
    );
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}
