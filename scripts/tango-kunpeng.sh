#!/bin/sh
set -eu

case ${1-} in
    build|test|run|install) command=$1 ;;
    *) printf '%s\n' 'Usage: tango-kunpeng.sh {build|test|run|install} [go arguments]' >&2; exit 2 ;;
esac
shift

tango_go=${TANGO_GO:-go}
export GOTOOLCHAIN=local
export GOARM64='v8.0'
export GOEXPERIMENT='memmoveopt'

if ! "$tango_go" tool compile -d help 2>&1 | grep -q aarch64ldst; then
    printf '%s\n' 'Set TANGO_GO to the Tango Go toolchain.' >&2
    exit 2
fi
if [ "$("$tango_go" env GOOS)" != linux ] || [ "$("$tango_go" env GOARCH)" != arm64 ]; then
    printf '%s\n' 'The Kunpeng profile targets Linux/arm64.' >&2
    exit 2
fi

exec "$tango_go" "$command" -pgo=off '-gcflags=github.com/coocood/freecache=-d=aarch64ldst=all' "$@"
