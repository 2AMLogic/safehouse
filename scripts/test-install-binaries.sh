#!/usr/bin/env bash
set -euo pipefail
unset CDPATH
HERE=$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT=${HERE%/*}
INSTALL="$HERE/install.sh"
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok - $*"; }

command -v cargo >/dev/null 2>&1 || fail "cargo not found"

export CARGO_HOME="${CARGO_HOME:-$HOME/.cargo}"
export RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}"
export HOME="$T/home"
# The workspace checks below compare against $ROOT/target/release, so the real
# builds get exactly that layout: the target directory is pinned here, and a
# build target exported by the caller is dropped, because Cargo would put the
# pair under target/<triple>/release instead.
export CARGO_TARGET_DIR="$ROOT/target"
unset CARGO_BUILD_TARGET
BIN_DIR="$HOME/.local/bin"
export PATH="$BIN_DIR:$PATH"
want=$(sed -n 's/^version = "\(.*\)"$/\1/p' "$ROOT/safehouse-mcp/Cargo.toml")
[ -n "$want" ] || fail "could not read safehouse-mcp's version from $ROOT/safehouse-mcp/Cargo.toml"

outside() (cd "$T" && "$@")

if "$INSTALL" --bogus >/dev/null 2>&1; then fail "unknown flag should fail"; fi

outside "$INSTALL" --binaries-only || fail "installer --binaries-only failed"
[ -x "$BIN_DIR/safehoused" ] || fail "installer did not install safehoused into $BIN_DIR"
[ -x "$BIN_DIR/safehouse-mcp" ] || fail "installer did not install the safehouse-mcp shim into $BIN_DIR"
if [ -e "$HOME/.config/safehoused" ] || [ -e "$HOME/.local/state/safehoused" ] ||
	[ -e "$HOME/.config/systemd" ] || [ -e "$HOME/Library" ]; then
	fail "--binaries-only went past the binary-install step"
fi
pass "first run installs safehoused and safehouse-mcp into ~/.local/bin, nothing else"

got=$(outside safehouse-mcp --version)
[ "$got" = "safehouse-mcp $want" ] || fail "installed shim printed '$got', expected 'safehouse-mcp $want'"
schema=$(outside safehoused --schema-version)
[[ "$schema" =~ ^[1-9][0-9]*$ ]] || fail "installed daemon answered --schema-version with '$schema'"
cmp -s "$ROOT/target/release/safehoused" "$BIN_DIR/safehoused" || fail "installed safehoused differs from target/release/safehoused"
cmp -s "$ROOT/target/release/safehouse-mcp" "$BIN_DIR/safehouse-mcp" || fail "installed safehouse-mcp differs from target/release/safehouse-mcp"
pass "installed shim runs --version and installed daemon answers --schema-version, from outside the checkout"

printf '#!/bin/sh\necho stale\n' >"$BIN_DIR/safehouse-mcp"
cp "$BIN_DIR/safehouse-mcp" "$BIN_DIR/safehoused"
outside "$INSTALL" --binaries-only || fail "installer --binaries-only failed on rerun"
[ "$(outside safehouse-mcp --version)" = "safehouse-mcp $want" ] || fail "rerun left the stale safehouse-mcp in place"
[[ "$(outside safehoused --schema-version)" =~ ^[1-9][0-9]*$ ]] || fail "rerun left the stale safehoused in place"
cmp -s "$ROOT/target/release/safehouse-mcp" "$BIN_DIR/safehouse-mcp" || fail "rerun did not replace the stale safehouse-mcp"
cmp -s "$ROOT/target/release/safehoused" "$BIN_DIR/safehoused" || fail "rerun did not replace the stale safehoused"
pass "rerun replaces a stale safehouse-mcp and safehoused"

# The installer must install what its own build produced, wherever Cargo put
# it, and never whatever is sitting in the checkout's target/release.
# CARGO_TARGET_DIR (like build.target-dir and build.target) moves the output,
# and the checkout may still hold an earlier build. Two dependency-free crates
# stand in for the workspace so each build takes seconds. The installer is the
# real one, copied in because it finds its checkout from its own location. Each
# stand-in prints the generation it was built from.
FIX="$T/checkout \"A\""
FIX_INSTALL="$FIX/scripts/install.sh"
FIX_HOME="$T/fixture-home"
FIX_BIN="$FIX_HOME/.local/bin"
mkdir -p "$FIX/scripts" "$FIX/safehoused/src" "$FIX/safehouse-mcp/src"
cp "$INSTALL" "$FIX_INSTALL"
printf '[workspace]\nresolver = "2"\nmembers = ["safehoused", "safehouse-mcp"]\n' >"$FIX/Cargo.toml"
for crate in safehoused safehouse-mcp; do
	printf '[package]\nname = "%s"\nversion = "0.0.0"\nedition = "2021"\n' "$crate" >"$FIX/$crate/Cargo.toml"
done
# From here on every command is for the stand-in checkout: its own home, and no
# Cargo output override except the ones a case names in front of its command.
export HOME="$FIX_HOME"
unset CARGO_TARGET_DIR

generation() {
	local crate
	for crate in safehoused safehouse-mcp; do
		printf 'fn main() { println!("%s"); }\n' "$1" >"$FIX/$crate/src/main.rs"
	done
}
# installed_from <generation> <directory Cargo built into> <case>
installed_from() {
	local bin got
	for bin in safehoused safehouse-mcp; do
		got=$("$FIX_BIN/$bin") || fail "$3: the installed $bin did not run"
		[ "$got" = "$1" ] || fail "$3: the installed $bin is from build '$got', expected build '$1'"
		cmp -s "$2/$bin" "$FIX_BIN/$bin" || fail "$3: the installed $bin differs from $2/$bin"
	done
}

generation one
CARGO_TARGET_DIR="$T/target-one" outside "$FIX_INSTALL" --binaries-only ||
	fail "installer failed on a clean checkout with CARGO_TARGET_DIR set"
installed_from one "$T/target-one/release" "clean checkout, CARGO_TARGET_DIR set"
pass "with CARGO_TARGET_DIR set, a clean checkout installs the pair Cargo built there"

generation two
outside "$FIX_INSTALL" --binaries-only || fail "installer failed with the default target directory"
installed_from two "$FIX/target/release" "default target directory in a quoted checkout path"
pass "both installed files match Cargo's output when the checkout path contains double quotes"
generation three
CARGO_TARGET_DIR="$T/target-three" outside "$FIX_INSTALL" --binaries-only ||
	fail "installer failed with CARGO_TARGET_DIR set over a checkout holding an earlier build"
for bin in safehoused safehouse-mcp; do
	[ "$("$FIX/target/release/$bin")" = two ] ||
		fail "expected the checkout's target/release/$bin to still be the earlier build"
done
installed_from three "$T/target-three/release" "earlier build in the checkout, CARGO_TARGET_DIR set"
pass "with CARGO_TARGET_DIR set, a checkout holding an earlier build still installs the current one"

host=$(rustc -vV | sed -n 's/^host: //p')
[ -n "$host" ] || fail "could not read the host triple from rustc -vV"
generation four
CARGO_TARGET_DIR="$T/target-three" CARGO_BUILD_TARGET="$host" outside "$FIX_INSTALL" --binaries-only ||
	fail "installer failed with a build target set"
installed_from four "$T/target-three/$host/release" "build target set"
pass "with a build target set, the pair comes from the per-target directory, not the earlier build beside it"

# The checkout is the one the installer's own path leads to, not the caller's
# (#764). Run as `link/../scripts/install.sh`, with `link` pointing into this
# checkout from another, the installer used to resolve its workspace the way a
# logical cd does — cancelling `link/..` — and built the CALLER's directory
# instead (bash's logical cd goes there when it exists). Exit status alone
# misses that: the caller is a valid workspace too, so its build still installs
# cleanly. Both installed files must be this checkout's build, byte for byte.
CALLER="$T/caller"
mkdir -p "$CALLER/scripts" "$CALLER/safehoused/src" "$CALLER/safehouse-mcp/src" "$FIX/sub"
cp "$FIX/Cargo.toml" "$CALLER/Cargo.toml"
for crate in safehoused safehouse-mcp; do
	cp "$FIX/$crate/Cargo.toml" "$CALLER/$crate/Cargo.toml"
	printf 'fn main() { println!("caller"); }\n' >"$CALLER/$crate/src/main.rs"
done
ln -s "../checkout \"A\"/sub" "$CALLER/link"
generation five
(cd "$CALLER" && link/../scripts/install.sh --binaries-only) ||
	fail "installer failed when run as link/../scripts/install.sh"
installed_from five "$FIX/target/release" "run as link/../scripts/install.sh"
pass "run as link/../scripts/install.sh, both installed files are the wanted checkout's build, not the caller's"

# A set CDPATH used to make the installer's first cd print its directory into
# the second lookup, so it exited before building anything.
(cd "$FIX" && CDPATH=. scripts/install.sh --binaries-only) ||
	fail "installer failed with CDPATH set"
installed_from five "$FIX/target/release" "CDPATH set"
pass "with CDPATH set, the installer still installs the pair"

echo "all passed"
