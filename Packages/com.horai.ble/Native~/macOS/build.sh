#!/bin/bash
set -euo pipefail
out="${1:?output dylib path}"
mkdir -p "$(dirname "$out")"
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
for cpu in arm64 x86_64; do
    xcrun swiftc -swift-version 5 -target "$cpu-apple-macos13" -O -emit-library -module-name HoraiBLE \
        -Xlinker -install_name -Xlinker '@rpath/libHoraiBLE.dylib' \
        "$(dirname "$0")/HoraiBLE.swift" -o "$dir/$cpu.dylib"
done
xcrun lipo -create "$dir/arm64.dylib" "$dir/x86_64.dylib" -output "$out"
codesign --force --sign - "$out" 2>&1
codesign --verify --strict "$out"
