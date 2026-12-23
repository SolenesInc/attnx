#!/usr/bin/env bash
# Publishes the archives in target/package as the release of the version in Cargo.toml.
#
# attn finds the latest release through attnx.json, which names the version, the protocol that attnx
# serves, and the address and the digest of each archive. CI runs this once every archive is there. When
# it does so for an old version, the newer one stays the latest.
set -euo pipefail
cd "$(dirname "$0")/.."

repo=SolenesInc/attnx
version=$(scripts/version.sh)
protocol=$(sed -n 's/^pub const VERSION: u32 = \([0-9]*\);$/\1/p' crates/attnx-protocol/src/wire.rs)

cd target/package
archives=()
for platform in linux-amd64 linux-arm64 darwin-amd64 darwin-arm64; do
    archive=attnx-$platform.tar.gz
    read -r digest _ < <(shasum -a 256 "$archive")
    archives+=("$(jq -n --arg platform "$platform" \
        --arg url "https://github.com/$repo/releases/download/v$version/$archive" \
        --arg digest "sha256:$digest" '{($platform): {url: $url, digest: $digest}}')")
done
printf '%s\n' "${archives[@]}" |
    jq -s --arg version "$version" --argjson protocol "$protocol" \
        '{version: $version, protocol: $protocol, archives: add}' >attnx.json
cat attnx.json
newest=$({
    echo "v$version"
    gh release list --repo "$repo" --exclude-pre-releases --exclude-drafts --limit 1000 \
        --json tagName --jq '.[].tagName'
} | sort -V | tail -n 1)
latest=$([ "$newest" = "v$version" ] && echo true || echo false)
gh release create "v$version" attnx.json attnx-*.tar.gz --repo "$repo" --latest="$latest" \
    --target "$(git rev-parse HEAD)" --title "attnx $version" --generate-notes
