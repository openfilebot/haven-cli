#!/bin/sh
# Use a disposable build tree. Neither the checkout nor the upstream source is edited.
set -eu
here=$(CDPATH='' cd "$(dirname "$0")" && pwd)
src=$(realpath "$1")
out=$(realpath -m "$2")
pin=e572a59b84a7c76d3e3886cf72e8a48c5e787d53
test "$(git -C "$src" rev-parse HEAD)" = "$pin"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git -C "$src" archive "$pin" -o "$tmp/src.tar"
cd "$tmp"
tar xf src.tar
git apply --recount --unidiff-zero "$here/riffgrep-stop.patch"
go build -o "$out" .
