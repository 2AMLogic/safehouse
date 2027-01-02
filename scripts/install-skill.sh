#!/usr/bin/env bash
# Install the safehouse agent skill (skills/safehouse/SKILL.md) for Claude
# Code, Codex, pi and opencode (issue #181).
#
#   scripts/install-skill.sh                 user-level: ~/.agents/skills + ~/.claude/skills
#   scripts/install-skill.sh --repo <dir>    into one repo: <dir>/.agents/skills + <dir>/.claude/skills
#   scripts/install-skill.sh --check [...]   exit 1 if any installed copy is missing or stale; change nothing
#
# Two targets cover all four agents: Codex, pi and opencode all discover
# `.agents/skills/<name>/SKILL.md`; Claude Code discovers
# `.claude/skills/<name>/SKILL.md`. The file is copied byte-for-byte to both.
# It is one canonical body in the Repo Skills shared-body sense, and its
# frontmatter is the portable name/description pair every runtime reads.
#
# Copies rather than symlinks so an installed skill survives this checkout
# moving or being deleted; re-run (or --check) after pulling to pick up edits.
#
# This installs instructions only. The agent still needs a reachable daemon
# and a persona in its allowlist; the MCP registration lines for each agent are
# printed at the end, and live in the skill's own "Setup" section.
set -euo pipefail

script=${BASH_SOURCE[0]}
[[ $script == /* ]] || script=$PWD/$script
SRC="${script%/*}/../skills/safehouse/SKILL.md"
NAME=safehouse

usage() { sed -n '2,8p' "$script" | sed 's/^# \{0,1\}//'; }

base="$HOME" check=0
while [ $# -gt 0 ]; do
    case "$1" in
        --repo)
            [ $# -ge 2 ] || { echo "install-skill: --repo needs a directory" >&2; exit 2; }
            [ -d "$2" ] || { echo "install-skill: no such directory: $2" >&2; exit 2; }
            # Keep the path that passed -d. A logical cd can collapse link/..
            # before following the link, or search CDPATH for a different repo.
            base=$2
            [[ $base == /* ]] || base="${PWD%/}/${base#./}"
            while [[ $base == */ ]]; do base=${base%/}; done
            base=${base%/.}
            shift 2 ;;
        --check) check=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "install-skill: unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

[ -f "$SRC" ] || { echo "install-skill: missing $SRC" >&2; exit 2; }

targets=("$base/.agents/skills/$NAME/SKILL.md" "$base/.claude/skills/$NAME/SKILL.md")

if [ "$check" = 1 ]; then
    stale=0
    for t in "${targets[@]}"; do
        if [ ! -f "$t" ]; then echo "missing  $t"; stale=1
        elif ! cmp -s "$SRC" "$t"; then echo "stale    $t"; stale=1
        else echo "current  $t"; fi
    done
    exit "$stale"
fi

mkdir -p "${targets[@]%/*}"
for t in "${targets[@]}"; do
    if [[ ${t%/*} -ef ${SRC%/*} ]]; then
        echo "install-skill: refusing to replace $SRC: $t is in the skill's own directory" >&2
        exit 2
    fi
done

for t in "${targets[@]}"; do
    # rm first: if $t is a symlink into some other checkout, replace the
    # link rather than writing through it.
    if [[ $t == "${targets[0]}" || ! ${t%/*} -ef ${targets[0]%/*} ]]; then
        rm -f "$t"
        cp "$SRC" "$t"
    fi
    echo "installed $t"
done

echo
awk '
    setup && /^## / { exit }
    /^## Setup( |$)/ { setup = 1 }
    setup { print }
    END { if (!setup) exit 1 }
' "${targets[0]}" || { echo "install-skill: could not print the installed Setup section" >&2; exit 1; }
