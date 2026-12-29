#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $(uname -sm) == 'Linux x86_64' ]]
bin=${CARGO_TARGET_DIR:-target}/release/airtube
version=$("$bin" --version | cut -d' ' -f2)
[[ ${1:-v$version} == "v$version" ]]
jq -e --arg v "$version" '.version==$v' packaging/manifest.json >/dev/null
jq -e --arg v "$version" '.version==$v and (.packages[0].identifier|contains("/v"+$v+"/"))' packaging/server.template.json >/dev/null
work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
mkdir -p dist "$work/server"; out=$PWD/dist; base=airtube-linux-x86_64
install -m755 "$bin" "$work/airtube"; cp LICENSE README.md SECURITY.md "$work/"
tar --numeric-owner --owner=0 --group=0 -czf "$out/$base.tar.gz" -C "$work" airtube LICENSE README.md SECURITY.md
cp packaging/manifest.json "$work/"; mv "$work/airtube" "$work/server/"
(cd "$work"; zip -q -X bundle.zip manifest.json server/airtube LICENSE README.md SECURITY.md)
mv "$work/bundle.zip" "$out/$base.mcpb"
jq -e --arg v "$version" '.version==$v' packaging/package.json >/dev/null
cp packaging/package.json "$work/"
(cd "$work"; npm pack --ignore-scripts --pack-destination "$out" --silent)
hash=$(sha256sum "$out/$base.mcpb" | cut -d' ' -f1)
jq --arg h "$hash" '.packages[0].fileSha256=$h' packaging/server.template.json > "$out/server.json"
(cd "$out"; sha256sum "$base.tar.gz" "$base.mcpb" "veryviolet-airtube-$version.tgz" server.json > SHA256SUMS; sha256sum -c SHA256SUMS)
