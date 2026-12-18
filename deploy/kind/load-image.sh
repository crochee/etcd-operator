#!/usr/bin/env bash
# Load a local image into every node of a kind cluster.
#
# kind load docker-image fails for images that were pulled through a mirror as
# a multi-arch list ("content digest ... not found"), so when it does, the
# image is saved and imported into each node's containerd for amd64 only.
set -euo pipefail

image=${1:?usage: load-image.sh <image> [cluster]}
cluster=${2:-kcm}

if kind load docker-image "$image" --name "$cluster" 2>/dev/null; then
  exit 0
fi

nodes=$(docker ps --filter "label=io.x-k8s.kind.cluster=$cluster" --format '{{.Names}}')
[[ -n $nodes ]] || { echo "no container of kind cluster $cluster is running" >&2; exit 1; }
for node in $nodes; do
  docker save "$image" | docker exec -i "$node" ctr --namespace=k8s.io images import \
    --platform linux/amd64 --digests --snapshotter=overlayfs - >/dev/null
done
echo "imported $image into: $nodes"
