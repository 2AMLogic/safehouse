#!/usr/bin/env bash
#
# host-args.sh — the command-line parser, help and error exit shared by
# provision-host.sh and deprovision-host.sh (issue #711). Each wrapper sources
# it from its own directory; it is not run on its own.
#
# An option that takes a value takes the next word. -h and --help are never
# that value: `--host --help` is an error naming both words, not a host called
# "--help". Read literally, a command line that had lost a value went on to
# send `users create_user` or `users deactivate` for an account nobody named —
# and after `--user retired-bot --host --help`, for retired-bot itself. Any
# other value is kept as given, leading dashes included.

die() {
	printf 'fail: %s\n' "$*" >&2
	exit 1
}

# Prints the header of the wrapper being run: $0 names it, not this file.
usage() {
	awk 'NR > 1 { if (!/^#/) exit; sub(/^# ?/, ""); print }' "$0"
	exit 0
}

# parse_host_args ALLOW_USER [ARGUMENT...]
#
# Reads a wrapper's command line into HOST and USER_OVERRIDE. --host is always
# accepted. ALLOW_USER says whether --user is too: "no" for onboarding, "yes"
# for teardown. Anything but "yes" makes --user an unknown argument, like any
# other word.
#
# An option that is not given leaves its variable empty, whatever the
# environment held, and a repeated one keeps its last value. -h or --help
# where an option is expected calls `usage`. A missing, empty or help-flag
# value calls `die` before anything is assigned, so this returns only with
# values the caller gave.
#
# shellcheck disable=SC2034 # HOST and USER_OVERRIDE are read by the wrapper
parse_host_args() {
	local allow_user=$1
	shift
	HOST=""
	USER_OVERRIDE=""
	while [ $# -gt 0 ]; do
		case "$1" in
		-h | --help) usage ;;
		--host | --user)
			# [[ ]] matches --user as the case above does, nocasematch included.
			if [[ "$1" == --user ]] && [ "$allow_user" != yes ]; then
				die "unknown argument: $1 (try --help)"
			fi
			[ -n "${2:-}" ] || die "$1 requires a value"
			case "$2" in
			-h | --help)
				die "$1 requires a value, but the next argument is the flag $2 — nothing was sent"
				;;
			esac
			if [ "$1" = --host ]; then
				HOST=$2
			else
				USER_OVERRIDE=$2
			fi
			shift 2
			;;
		*) die "unknown argument: $1 (try --help)" ;;
		esac
	done
}
