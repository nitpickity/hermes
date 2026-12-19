#!/usr/bin/env bash
# Rebuild the four isolated variants without editing the checkout.
set -euo pipefail
cd "$(dirname "$0")/../.."
mkdir -p target
d=$(mktemp -d "$PWD/target/variants.XXXXXXXX")
trap 'rm -rf "$d"' EXIT
cp -R Cargo.toml Cargo.lock hermes-core hermes-transfer hermes-demo "$d/"
root=$PWD
cd "$d"
export CARGO_TARGET_DIR="$d/target"
build() {
    cargo build --locked --release -p hermes-transfer --example envelope
    cp target/release/examples/envelope "$root/target/$1-micro"
    if [[ $1 == base || $1 == final ]]; then
        cargo build --locked --release -p hermes-demo
        cp target/release/hermes-demo "$root/target/$1-daemon"
    fi
}
build final
patch -R -p1 < "$root/bench/envelope/deadline.patch"
build counter
patch -R -p1 < "$root/bench/envelope/counter.patch"
shasum -a 256 -c "$root/bench/envelope/raw/baseline.sha256"
build base
patch -p1 < "$root/bench/envelope/alternative.patch"
build alternative
