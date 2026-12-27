#!/bin/sh
# One entry point for everything. Needs only Docker with the compose plugin.
set -eu
cd "$(dirname "$0")"
up() { docker compose up -d --build --wait; }
cli() { docker compose run --rm --no-deps -T cli "$@"; }

case "${1:-help}" in
  up)    up; echo "gateway http://localhost:8080   dashboard http://localhost:3000   traces http://localhost:16686" ;;
  demo)  up; cli demo ;;
  test)  up; docker compose run --rm --build tests ;;
  bench) up; shift; cli bench "$@" ;;
  dlq | verify | send) cli "$@" ;;
  down)  docker compose --profile tools down -v ;;   # also deletes the demo data
  *) echo "usage: ./run.sh up | demo | test | bench [-rate N] [-for 20s] | dlq ... | verify | send < event.json | down" ;;
esac
