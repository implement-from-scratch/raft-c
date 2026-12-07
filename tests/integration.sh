#!/bin/sh
# Integration tests: a cluster of raftd processes on this machine.
# Usage: tests/integration.sh ./raftd [wrapper...]
set -eu
APP=$1
shift
case "$APP" in
    /*) ;;
    *) APP="$(pwd)/$APP" ;;
esac
HERE=$(cd "$(dirname "$0")" && pwd)
exec python3 "$HERE/integration.py" "$APP" "$@"
