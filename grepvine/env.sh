# shellcheck shell=bash
# Shared settings for the Grepvine adapter scripts (sourced, not executed).
#
#   GREPVINE_URL      API base (default https://api.grepvine.ai/v1)
#   GREPVINE_API_KEY  bearer API key (required)
#   GREPVINE_INDEX    ORGANIZATION/INDEX (required)
#   GREPVINE_PYTHON   python with pyarrow, for ./load (default: ./.venv/bin/python, made by ./install)
: "${GREPVINE_URL:=https://api.grepvine.ai/v1}"
: "${GREPVINE_INDEX:?GREPVINE_INDEX must be ORGANIZATION/INDEX}"
: "${GREPVINE_API_KEY:?GREPVINE_API_KEY must be set}"
[[ "$GREPVINE_INDEX" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] || { echo "GREPVINE_INDEX must be ORGANIZATION/INDEX, got: $GREPVINE_INDEX" >&2; exit 2; }
GV_HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GV_API="${GREPVINE_URL%/}/organizations/${GREPVINE_INDEX%%/*}/indexes/${GREPVINE_INDEX#*/}"
# shellcheck disable=SC2034  # used by the scripts that source this file
# ./stop leaves this marker so ./check reports the engine down until ./start (see ./check).
GV_STOPPED="${GV_HERE}/.grepvine-stopped"

# The key goes to curl in a header file, not on its command line (visible in ps).
GV_TMP=$(mktemp -d)
trap 'rm -rf "$GV_TMP"' EXIT
GV_AUTH="${GV_TMP}/auth"
( umask 077; printf 'Authorization: Bearer %s\n' "$GREPVINE_API_KEY" > "$GV_AUTH" )

# gv_index: GET the index as JSON on stdout; non-zero exit on any HTTP error.
gv_index() {
    curl -fsS --max-time "${1:-15}" -H @"$GV_AUTH" "$GV_API"
}

# gv_hook NAME: run the operator command in $NAME, if set, through bash.
gv_hook() {
    local cmd="${!1:-}"
    [[ -z "$cmd" ]] && return 0
    bash -c "$cmd"
}
