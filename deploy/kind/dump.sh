#!/usr/bin/env bash
# Dump what a failed end-to-end left in the kind cluster into a directory:
# the Pods, the events that say why one did not start, the operator's logs,
# the etcd custom resources and the node. Every command writes its own file
# and its own errors, so one that fails does not hide the rest.
set -u

dir=${1:?usage: dump.sh <directory>}
mkdir -p "$dir"

kubectl get pods -A -o wide >"$dir/pods.txt" 2>&1
kubectl get events -A --sort-by=.lastTimestamp >"$dir/events.txt" 2>&1
kubectl describe pods -A >"$dir/pods-describe.txt" 2>&1
kubectl logs -n etcd-operator-system -l app.kubernetes.io/name=etcd-operator \
  --all-containers --prefix --tail=-1 >"$dir/operator.log" 2>&1
kubectl get etcdclusters.etcd.crochee.io etcdmembers.etcd.crochee.io \
  etcdsnapshots.etcd.crochee.io -A -o yaml >"$dir/etcd.yaml" 2>&1
kubectl get persistentvolumeclaims -A -o wide >"$dir/claims.txt" 2>&1
kubectl get nodes -o yaml >"$dir/nodes.yaml" 2>&1
