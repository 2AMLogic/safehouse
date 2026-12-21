#!/usr/bin/env bash
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
INSTALL="$HERE/install.sh"
ROOT=$(cd "$HERE/.." && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok - $*"; }

command -v cargo >/dev/null 2>&1 || fail "cargo not found"

export CARGO_HOME="${CARGO_HOME:-$HOME/.cargo}"
export RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}"
export HOME="$T/home"
export CARGO_TARGET_DIR="$ROOT/target"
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

echo "all passed"
