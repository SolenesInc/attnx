#!/usr/bin/env bash
# Builds attnx for one target and packs it with its licenses, as a release has it.
#
#   scripts/package.sh TARGET
#
# TARGET is one that a release has, such as x86_64-unknown-linux-gnu, and the archive becomes
# target/package/attnx-linux-amd64.tar.gz. A program for Linux needs Zig, which links it for glibc 2.28,
# so that it starts wherever attn's daemon does.
set -euo pipefail
cd "$(dirname "$0")/.."

target=$1
case $target in
x86_64-unknown-linux-gnu) platform=linux-amd64 ;;
aarch64-unknown-linux-gnu) platform=linux-arm64 ;;
x86_64-apple-darwin) platform=darwin-amd64 ;;
aarch64-apple-darwin) platform=darwin-arm64 ;;
*) echo "A release has no $target" >&2 && exit 1 ;;
esac

case $platform in
linux-*)
    export ZIG_TARGET=${target%%-*}-linux-gnu.2.28
    name=${target//-/_}
    export "CC_$name=$PWD/scripts/zig/cc" "AR_$name=$PWD/scripts/zig/ar"
    name=$(tr a-z A-Z <<<"$name")
    export "CARGO_TARGET_${name}_LINKER=$PWD/scripts/zig/cc"
    ;;
darwin-*)
    # The oldest macOS that Rust supports on Apple silicon. Without it, the parts in C ask for the
    # newest one.
    export MACOSX_DEPLOYMENT_TARGET=11.0
    ;;
esac

rustup target add "$target"
cargo build --profile dist --locked -p attnx --target "$target"

packed=target/package/$platform
rm -rf "$packed"
mkdir -p "$packed"
cp "target/$target/dist/attnx" LICENSE THIRD_PARTY.md "$packed"
scripts/licenses.py "$target" >"$packed/LICENSES.txt"
tar -czf "target/package/attnx-$platform.tar.gz" -C "$packed" attnx LICENSE THIRD_PARTY.md LICENSES.txt
ls -l "$packed" "target/package/attnx-$platform.tar.gz"
