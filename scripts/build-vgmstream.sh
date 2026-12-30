#!/bin/sh
# Build the pinned vgmstream-cli that decodes the Wwise audio inside PSARC files.
# Needs git, cmake, a C compiler, libvorbis and libogg headers.
set -eu
out=$(realpath -m "${1:?usage: build-vgmstream.sh OUTPUT_PATH}")
tag=r2168
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git clone -q --depth 1 --branch "$tag" https://github.com/vgmstream/vgmstream "$tmp/src"
cmake -S "$tmp/src" -B "$tmp/build" -DCMAKE_BUILD_TYPE=Release \
    -DUSE_MPEG=OFF -DUSE_FFMPEG=OFF -DUSE_G719=OFF -DUSE_ATRAC9=OFF \
    -DUSE_G7221=OFF -DUSE_CELT=OFF -DUSE_SPEEX=OFF -DUSE_VORBIS=ON \
    -DBUILD_AUDACIOUS=OFF -DBUILD_V123=OFF >/dev/null
cmake --build "$tmp/build" --target vgmstream_cli -j >/dev/null
install -m 755 "$tmp/build/cli/vgmstream-cli" "$out"
