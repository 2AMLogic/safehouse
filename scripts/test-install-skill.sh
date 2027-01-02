#!/usr/bin/env bash
# Tests for scripts/install-skill.sh and the skill it installs (issue #181).
# Hermetic: installs into a temp HOME / temp repo, touches nothing real.
#
#   scripts/test-install-skill.sh
set -euo pipefail
script=${BASH_SOURCE[0]}
[[ $script == /* ]] || script=$PWD/$script
HERE=${script%/*}
INSTALL="$HERE/install-skill.sh"
SRC="$HERE/../skills/safehouse/SKILL.md"
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok - $*"; }

# --- the skill itself: portable frontmatter ---------------------------------
# Codex, pi and opencode reject a skill whose `name` is not lowercase
# [a-z0-9-] or does not match its directory, or that has no description.
[ "$(sed -n 1p "$SRC")" = "---" ] || fail "SKILL.md must open with frontmatter"
fm=$(awk 'NR==1{next} /^---$/{exit} {print}' "$SRC")
name=$(sed -n 's/^name: *//p' <<<"$fm")
desc=$(sed -n 's/^description: *//p' <<<"$fm")
[ "$name" = "$(basename "$(dirname "$SRC")")" ] || fail "name '$name' != directory name"
[[ "$name" =~ ^[a-z0-9-]{1,64}$ ]] || fail "name '$name' not [a-z0-9-]{1,64}"
if [ -z "$desc" ] || [ "${#desc}" -gt 1024 ]; then fail "description missing or > 1024 chars"; fi
pass "frontmatter portable (name=$name, description ${#desc} chars)"

# --- the skill may document a subset of the shim's commands and tools -------
LC_ALL=C grep -Eo '(safehouse-mcp[[:blank:]]+|safehouse_)[a-z][a-z0-9_-]*' "$SRC" |
    tr -s '[:blank:]' ' ' | LC_ALL=C sort -u >"$T/used"

# Read only the CLI dispatch arms and advertised tools. Private parser names
# can change, and test requests can still mention a removed tool.
awk -F'"' '
    /^fn build_cli_op\(/, /^}/ {
        if (/^[[:space:]]*"[^"]+"[[:space:]]*=>/) print "safehouse-mcp " $2
    }
    /^fn tool_definitions\(/, /^}/ {
        if (/^[[:space:]]*"name":[[:space:]]*"safehouse_/) print $4
    }
' "$HERE/../safehouse-mcp/src/main.rs" | LC_ALL=C sort -u >"$T/offered"
missing=$(LC_ALL=C comm -23 "$T/used" "$T/offered")
[ -z "$missing" ] || fail "skill documents unknown commands or tools: $missing"
pass "documented subcommands and MCP tools exist in safehouse-mcp"

# --- user-level install -----------------------------------------------------
HOME="$T/home" "$INSTALL" >/dev/null
for d in .agents .claude; do
    cmp -s "$SRC" "$T/home/$d/skills/safehouse/SKILL.md" || fail "user install: $d copy differs"
done
HOME="$T/home" "$INSTALL" --check >/dev/null || fail "--check after install should pass"
pass "user-level install to .agents and .claude; --check clean"

# --- drift is detected, and a reinstall fixes it -----------------------------
echo "local edit" >>"$T/home/.claude/skills/safehouse/SKILL.md"
out=$(HOME="$T/home" "$INSTALL" --check) && fail "--check missed a stale copy"
grep -q "^stale .*\.claude" <<<"$out" || fail "--check did not name the stale copy: $out"
HOME="$T/home" "$INSTALL" >/dev/null
HOME="$T/home" "$INSTALL" --check >/dev/null || fail "reinstall did not fix drift"
pass "--check reports a stale copy; reinstall fixes it"

# --- a symlinked target is replaced, not written through ----------------------
echo "someone else's file" >"$T/other.md"
rm "$T/home/.agents/skills/safehouse/SKILL.md"
ln -s "$T/other.md" "$T/home/.agents/skills/safehouse/SKILL.md"
HOME="$T/home" "$INSTALL" >/dev/null
[ "$(cat "$T/other.md")" = "someone else's file" ] || fail "install wrote through a symlink"
[ ! -L "$T/home/.agents/skills/safehouse/SKILL.md" ] || fail "symlink not replaced"
pass "symlinked target replaced, its target untouched"

# --- repo install, and argument errors ---------------------------------------
export HOME="$T/home2"
mkdir -p "$T/repo"
"$INSTALL" --repo "$T/repo" >"$T/install.out"
agents_skill="$T/repo/.agents/skills/safehouse/SKILL.md"
claude_skill="$T/repo/.claude/skills/safehouse/SKILL.md"
for skill in "$agents_skill" "$claude_skill"; do
    cmp -s "$SRC" "$skill" || fail "--repo install: $skill differs or is missing"
done
[ ! -e "$T/home2/.agents" ] || fail "--repo also wrote to HOME"

awk '/^## / {setup = ($0 == "## Setup (for the human)")} setup' "$agents_skill" >"$T/setup.md"
for recipe in 'claude mcp add' 'codex mcp add' '.config/opencode/opencode.jsonc' \
    '"command": ["safehouse-mcp"]' '"SAFEHOUSE_PERSONA": "opencode"' 'SAFEHOUSE_PERSONA=pi' 'CLI' \
    'socket_path' '<state_dir>/safehoused.sock' 'SAFEHOUSED_SOCKET=/path/safehoused.sock safehouse-mcp status'; do
    grep -Fq "$recipe" "$T/setup.md" || fail "Setup is missing: $recipe"
done
{
    printf 'installed %s\n' "$agents_skill" "$claude_skill"
    echo
    cat "$T/setup.md"
} >"$T/expected.out"
diff -u "$T/expected.out" "$T/install.out" || fail "installer did not print the installed Setup section"

"$INSTALL" --repo "$T/repo" --check >"$T/check.out"
printf 'current  %s\n' "$agents_skill" "$claude_skill" >"$T/expected.out"
diff -u "$T/expected.out" "$T/check.out" || fail "--check should report only copy status"
pass "--repo prints the installed Setup section; --check prints only copy status"

if "$INSTALL" --repo "$T/nope" 2>/dev/null; then fail "--repo on a missing dir should fail"; fi
if "$INSTALL" --bogus 2>/dev/null; then fail "unknown flag should fail"; fi
pass "--repo installs only into the repo; bad arguments fail"

# --- the filesystem follows the link before resolving .. (#736) -------------
(
    mkdir -p "$T/caller" "$T/wanted/sub"
    cd "$T/caller"
    ln -s ../wanted/sub link
    for d in .agents .claude; do
        mkdir -p "$d/skills/safehouse"
        echo "keep $d" >"$d/skills/safehouse/SKILL.md"
    done

    "$INSTALL" --repo link/.. >/dev/null
    for d in .agents .claude; do
        skill="$d/skills/safehouse/SKILL.md"
        [ "$(cat "$skill")" = "keep $d" ] || fail "--repo link/.. overwrote caller/$skill"
        cmp -s "$SRC" "../wanted/$skill" || fail "--repo link/.. did not install wanted/$skill"
    done
    for repo in link/.. ../wanted; do
        out=$("$INSTALL" --repo "$repo" --check) || fail "--check failed for $repo: $out"
        [ "$(grep -c '^current ' <<<"$out")" = 2 ] || fail "expected two current copies for $repo: $out"
    done

    echo "local edit" >>../wanted/.claude/skills/safehouse/SKILL.md
    cp -R ../wanted ../before-check
    for repo in link/.. ../wanted; do
        status=0
        out=$("$INSTALL" --repo "$repo" --check) || status=$?
        [ "$status" = 1 ] || fail "--check returned $status for drift in $repo"
        grep -q '^stale .*\.claude/' <<<"$out" || fail "missing stale copy for $repo: $out"
        grep -q '^current .*\.agents/' <<<"$out" || fail "missing current copy for $repo: $out"
        diff -r ../before-check ../wanted || fail "--check changed files in $repo"
    done
)
pass "--repo link/.. installs and checks in the link target's parent without touching the caller"

# --- CDPATH must not redirect a relative repository name (#736) -------------
(
    mkdir -p "$T/project" "$T/search/project"
    cd "$T"
    export CDPATH="$PWD/search"
    "$INSTALL" --repo project >/dev/null
    "$INSTALL" --repo project --check >/dev/null
    for d in .agents .claude; do
        cmp -s "$SRC" "project/$d/skills/safehouse/SKILL.md" || fail "missing local project/$d copy"
        [ ! -e "search/project/$d" ] || fail "--repo installed into the CDPATH project"
    done
)
pass "--repo project ignores a second project on CDPATH"

echo "all passed"
