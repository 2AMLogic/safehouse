#!/usr/bin/env bash
# Stand-in for `cargo build` in the hermetic installer suites (test-install.sh
# and test-install-verify.sh). Each suite copies this file onto its private
# PATH as `cargo`; nothing is compiled.
#
# It models the one contract scripts/install.sh relies on: every requested
# package (-p NAME) gets an executable under ./target/release, reported on
# stdout as a JSON compiler-artifact message whose "executable" is that path.
# One message per requested package and no more, so an installer that stopped
# asking for a binary would stop getting it. jq encodes the path, so a checkout
# whose name holds a double quote or a backslash still yields valid JSON.
#
# safehoused is a copy of $STUB_DAEMON, the calling suite's own stand-in
# daemon. Other packages use $STUB_TOOL for provisioning tests, or an inert
# script when the installer only needs to copy the binary.
set -euo pipefail
while [ $# -gt 0 ]; do
	if [ "$1" = "-p" ] && [ $# -ge 2 ]; then
		exe="$PWD/target/release/$2"
		mkdir -p target/release
		if [ "$2" = safehoused ]; then
			cp "${STUB_DAEMON:?set it to the stand-in daemon to build as safehoused}" "$exe"
		elif [ -n "${STUB_TOOL:-}" ]; then
			cp "$STUB_TOOL" "$exe"
		else
			printf '#!/bin/sh\n' >"$exe"
		fi
		jq -cn --arg bin "$2" --arg exe "$exe" \
			'{reason: "compiler-artifact", target: {kind: ["bin"], name: $bin}, executable: $exe}'
		shift
	fi
	shift
done
