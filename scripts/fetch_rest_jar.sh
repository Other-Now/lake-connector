#!/usr/bin/env bash
# Extracts iceberg-rest-adapter.jar from the apache/iceberg-rest-fixture image without Docker:
# registry token -> amd64 manifest -> the last layer (which holds the jar) -> tar x.
set -euo pipefail
TAG=${1:-1.9.1}
OUT=${2:-$HOME/lc-deps/rest}
REPO=apache/iceberg-rest-fixture
mkdir -p "$OUT"
tok=$(curl -s "https://auth.docker.io/token?service=registry.docker.io&scope=repository:$REPO:pull" |
      python3 -c 'import sys,json;print(json.load(sys.stdin)["token"])')
idx=$(curl -s -H "Authorization: Bearer $tok" \
      -H "Accept: application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.list.v2+json" \
      "https://registry-1.docker.io/v2/$REPO/manifests/$TAG")
dig=$(echo "$idx" | python3 -c 'import sys,json
m=json.load(sys.stdin)["manifests"]
print([x["digest"] for x in m if x.get("platform",{}).get("architecture")=="amd64"][0])')
layer=$(curl -s -H "Authorization: Bearer $tok" -H "Accept: application/vnd.oci.image.manifest.v1+json" \
        "https://registry-1.docker.io/v2/$REPO/manifests/$dig" |
        python3 -c 'import sys,json;print(json.load(sys.stdin)["layers"][-1]["digest"])')
curl -sL -H "Authorization: Bearer $tok" "https://registry-1.docker.io/v2/$REPO/blobs/$layer" | tar xz -C "$OUT"
find "$OUT" -name '*.jar'
