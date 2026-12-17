#!/usr/bin/env bash
# Diff Grepvine's answers against ClickHouse's, query by query.
#
#   ./compare.sh            all 92 queries
#   ./compare.sh 1 3 54     only these
#
# Prerequisites: the same corpus (otel_logs_1m is the intended scale) loaded into both
#   - ClickHouse, through ../clickhouse (e.g. SEARCHBENCH_DATASET=otel_logs_1m ./benchmark.sh --index,
#     or its ./install, ./start and ./load), server running;
#   - Grepvine, through this adapter's ./load, with GREPVINE_URL, GREPVINE_API_KEY and
#     GREPVINE_INDEX set as for ./query.
# Needs bash 4+, curl, jq and python3 (standard library only).
#
# Env:
#   CH_QUERIES       ClickHouse query file, relative to ../clickhouse (default queries.sql: its
#                    regexp/prefix queries scan tokens row by row, the exact reference)
#   CH_BACKEND       docker (default) or binary, as in ../clickhouse/benchmark.sh; with docker,
#                    CLICKHOUSE_BIN defaults to ../clickhouse/ch-exec
#   GV_QUERIES       Grepvine request file (default queries.dsl next to this script)
#   COMPARE_OUT      directory for each query's raw answers (default: a temporary dir, removed)
#
# Each query runs once on each engine. ClickHouse's SQL gets
# `SETTINGS session_timezone = 'UTC' FORMAT JSONCompactEachRow` appended (the Grepvine requests
# give their time windows in UTC); Grepvine's ./query already prints one JSON array per row.
# Cells are compared as text, so ClickHouse's quoted 64-bit counts equal Grepvine's numbers. Per
# query, by the shape of the ClickHouse query:
#   count                         the single value
#   GROUP BY, no ORDER BY         the rows as a multiset
#   ORDER BY minute               the rows in order
#   ORDER BY cnt DESC [LIMIT n]   the counts in order; the rows whose count is above the last
#                                 one, as a set (rows tied at the cut may differ)
#   ORDER BY Timestamp DESC LIMIT n
#                                 the timestamps in order; the rows newer than the last one, as
#                                 a multiset (rows tied at the cut may differ)
#   LIMIT n, no ORDER BY          any n matching rows are right: the row count is min(n, all
#                                 matches) and every row is one of ClickHouse's matches (taken
#                                 from the same query with a LIMIT of 1,000,000)
# A query either side marks UNSUPPORTED is SKIP. Exit status 1 if any query FAILs.
set -euo pipefail
(( BASH_VERSINFO[0] >= 4 )) || { echo "bash 4+ required" >&2; exit 2; }
HERE="$(cd "$(dirname "$0")" && pwd)"
CH_DIR="$(cd "$HERE/../clickhouse" && pwd)"
: "${CH_QUERIES:=queries.sql}"
: "${GV_QUERIES:=$HERE/queries.dsl}"
: "${CH_BACKEND:=docker}"
export CH_BACKEND
if [[ "$CH_BACKEND" == docker && -z "${CLICKHOUSE_BIN:-}" ]]; then
    export CLICKHOUSE_BIN="$CH_DIR/ch-exec"
fi
for bin in curl jq python3; do
    command -v "$bin" >/dev/null || { echo "$bin not found on PATH" >&2; exit 2; }
done
: "${GREPVINE_INDEX:?set GREPVINE_INDEX (and GREPVINE_API_KEY, GREPVINE_URL) as for ./query}"
[[ -f "$CH_DIR/$CH_QUERIES" ]] || { echo "no $CH_DIR/$CH_QUERIES" >&2; exit 2; }

if [[ -n "${COMPARE_OUT:-}" ]]; then
    OUT="$COMPARE_OUT"; mkdir -p "$OUT"
else
    OUT=$(mktemp -d); trap 'rm -rf "$OUT"' EXIT
fi

# entries FILE: print "NN<TAB>tag<TAB>query" for each tagged query of a queries file.
entries() {
    awk '
        /^[[:space:]]*--.*task=/ { if (match($0, /Q[0-9]+/)) { n = substr($0, RSTART + 1, RLENGTH - 1); tag = $0 }; next }
        /^[[:space:]]*--/ || /^[[:space:]]*$/ { next }
        n != "" { printf "%d\t%s\t%s\n", n, tag, $0; n = "" }
    ' "$1"
}
declare -A CH_Q GV_Q
while IFS=$'\t' read -r n _ q; do CH_Q[$n]=$q; done < <(entries "$CH_DIR/$CH_QUERIES")
while IFS=$'\t' read -r n _ q; do GV_Q[$n]=$q; done < <(entries "$GV_QUERIES")

if (( $# )); then wanted=("$@"); else mapfile -t wanted < <(seq 1 92); fi

# ch_run SQL OUTFILE: run one query through ../clickhouse/query, JSON rows to OUTFILE.
ch_run() {
    local sql="${1%;}"
    sql="${sql%"${sql##*[![:space:]]}"}"
    sql="${sql%;}"
    (cd "$CH_DIR" && printf '%s SETTINGS session_timezone = '\''UTC'\'' FORMAT JSONCompactEachRow\n' "$sql" | ./query) \
        > "$2" 2> "$2.err"
}

pass=0 fail=0 skip=0
for n in "${wanted[@]}"; do
    id=$(printf 'Q%02d' "$n")
    ch=${CH_Q[$n]:-} gv=${GV_Q[$n]:-}
    if [[ -z "$ch" || -z "$gv" ]]; then
        echo "$id FAIL  missing from $( [[ -z "$ch" ]] && echo "$CH_QUERIES" || echo queries.dsl )"; fail=$((fail + 1)); continue
    fi
    if [[ "$ch" == UNSUPPORTED:* || "$gv" == UNSUPPORTED:* ]]; then
        echo "$id SKIP  $( [[ "$gv" == UNSUPPORTED:* ]] && echo "grepvine: ${gv#UNSUPPORTED: }" || echo "clickhouse: ${ch#UNSUPPORTED: }")"
        skip=$((skip + 1)); continue
    fi
    if ! ch_run "$ch" "$OUT/$id.ch"; then
        echo "$id FAIL  clickhouse error: $(tail -n 3 "$OUT/$id.ch.err" | tr '\n' ' ')"; fail=$((fail + 1)); continue
    fi
    full=""
    if [[ "$ch" != *"ORDER BY"* && "$ch" =~ LIMIT[[:space:]]+[0-9]+ ]]; then
        full="$OUT/$id.ch-all"
        if ! ch_run "$(sed -E 's/LIMIT[[:space:]]+[0-9]+/LIMIT 1000000/' <<< "$ch")" "$full"; then
            echo "$id FAIL  clickhouse error: $(tail -n 3 "$full.err" | tr '\n' ' ')"; fail=$((fail + 1)); continue
        fi
    fi
    if ! printf '%s\n' "$gv" | "$HERE/query" > "$OUT/$id.gv" 2> "$OUT/$id.gv.err"; then
        echo "$id FAIL  grepvine error: $(tail -n 3 "$OUT/$id.gv.err" | tr '\n' ' ')"; fail=$((fail + 1)); continue
    fi
    if verdict=$(python3 - "$ch" "$OUT/$id.ch" "$OUT/$id.gv" "$full" <<'PY'
import json, re, sys
from collections import Counter

sql, ch_file, gv_file, full_file = sys.argv[1:5]

def cell(v):
    s = str(v) if not isinstance(v, str) else v
    # toStartOfMinute over DateTime64 prints fractional zeros; Grepvine prints whole seconds.
    return re.sub(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)\.0+$', r'\1', s)

def rows(path):
    with open(path, encoding='utf-8') as f:
        return [tuple(cell(c) for c in json.loads(l)) for l in f if l.strip()]

ch, gv = rows(ch_file), rows(gv_file)
limit = re.search(r'LIMIT\s+(\d+)', sql)
limit = int(limit.group(1)) if limit else None
order = re.search(r'ORDER BY\s+(\w+)', sql)
order = order.group(1) if order else None

def show(r):
    return json.dumps(list(r), ensure_ascii=False)[:160]

def fail(msg):
    print(msg)
    sys.exit(1)

def diff_multiset(a, b, what):
    ca, cb = Counter(a), Counter(b)
    if ca != cb:
        only_ch, only_gv = list((ca - cb).elements()), list((cb - ca).elements())
        fail('%s differ: %d only in clickhouse (e.g. %s), %d only in grepvine (e.g. %s)' % (
            what, len(only_ch), show(only_ch[0]) if only_ch else '-', len(only_gv), show(only_gv[0]) if only_gv else '-'))

if 'GROUP BY' not in sql and 'count()' in sql and len(ch) == 1 and len(ch[0]) == 1:
    if gv != ch:
        fail('count: clickhouse %s, grepvine %s' % (ch[0][0], gv[0][0] if gv else 'no row'))
    print('count %s' % ch[0][0])
elif 'GROUP BY' in sql:
    if order is None or (order == 'cnt' and limit is None):
        diff_multiset(ch, gv, 'groups')
        if order == 'cnt' and [r[-1] for r in ch] != [r[-1] for r in gv]:
            fail('group counts out of order')
    elif order == 'minute':
        if ch != gv:
            diff_multiset(ch, gv, 'minutes')
            fail('minutes out of order')
    else:                                           # ORDER BY cnt DESC LIMIT n
        if [r[-1] for r in ch] != [r[-1] for r in gv]:
            fail('top counts: clickhouse %s, grepvine %s' % ([r[-1] for r in ch], [r[-1] for r in gv]))
        if ch:
            last = int(ch[-1][-1])
            diff_multiset([r for r in ch if int(r[-1]) > last], [r for r in gv if int(r[-1]) > last], 'groups above the cut')
    print('%d groups' % len(ch))
elif order == 'Timestamp':
    if [r[0] for r in ch] != [r[0] for r in gv]:
        fail('timestamps differ: clickhouse %d rows (newest %s), grepvine %d rows (newest %s)' % (
            len(ch), ch[0][0] if ch else '-', len(gv), gv[0][0] if gv else '-'))
    if ch:
        last = ch[-1][0]
        diff_multiset([r for r in ch if r[0] > last], [r for r in gv if r[0] > last], 'rows above the cut')
    print('%d rows' % len(ch))
elif limit is not None and full_file:
    every = Counter(rows(full_file))
    if len(gv) != min(limit, sum(every.values())):
        fail('row count: grepvine %d, expected %d' % (len(gv), min(limit, sum(every.values()))))
    extra = Counter(gv) - every
    if extra:
        fail('%d grepvine rows are not clickhouse matches, e.g. %s' % (sum(extra.values()), show(next(iter(extra)))))
    print('%d rows, all matches' % len(gv))
else:
    diff_multiset(ch, gv, 'rows')
    print('%d rows' % len(ch))
PY
    ); then
        echo "$id PASS  $verdict"; pass=$((pass + 1))
    else
        echo "$id FAIL  $verdict"; fail=$((fail + 1))
    fi
done
echo "pass=${pass} fail=${fail} skip=${skip}"
(( fail == 0 ))
