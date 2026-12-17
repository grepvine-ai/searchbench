#!/usr/bin/env bash
# Grepvine entrypoint: one JSON query request per line of queries.dsl, POSTed to the
# hosted query API (see README.md for the required environment).
set -e
cd "$(dirname "$0")"
export ENGINE_NAME="Grepvine"
export ENGINE_TAGS='["SaaS","REST","RE2","regex","line-oriented"]'
export SEARCHBENCH_QUERIES="${SEARCHBENCH_QUERIES:-queries.dsl}"
exec ../lib/benchmark.sh "$@"
