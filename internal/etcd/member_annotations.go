package etcd

import (
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The annotation protocol between the EtcdCluster controller and the
// EtcdMember controller: the cluster controller marks a member removed once
// etcd no longer lists it, writes the restart token of the member — the Pod
// hash it wants the member's Pod to be built from, or recreate-<n> — and
// records the template hash the member last answered under; the member
// controller stamps the Pod it builds with the token of its member and the
// hash it was built from, and deletes a Pod that does not carry the token of
// its member. This module owns the keys, how they are read and how they move;
// the callers keep the patch plumbing.

// setAnnotation stores key=value in annotations, creating the map if needed.
func setAnnotation(annotations *map[string]string, key, value string) {
	if *annotations == nil {
		*annotations = map[string]string{}
	}
	(*annotations)[key] = value
}

// memberRemoved reports whether the EtcdMember was marked taken out of etcd.
func memberRemoved(member *etcdv1alpha1.EtcdMember) bool {
	return member.Annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] == "true"
}

// markMemberRemovedAnnotation marks the member taken out of etcd and reports
// whether it changed it; the caller patches the member.
func markMemberRemovedAnnotation(member *etcdv1alpha1.EtcdMember) bool {
	if memberRemoved(member) {
		return false
	}
	setAnnotation(&member.Annotations, etcdv1alpha1.EtcdMemberRemovedAnnotation, "true")
	return true
}

// memberToken returns the token of the member: what the Pod it runs must
// carry.
func memberToken(member *etcdv1alpha1.EtcdMember) string {
	return member.Annotations[etcdv1alpha1.EtcdRestartAnnotation]
}

// requestToken writes the token of the member and reports whether it changed
// it; the caller patches the member.
func requestToken(member *etcdv1alpha1.EtcdMember, token string) bool {
	if memberToken(member) == token {
		return false
	}
	setAnnotation(&member.Annotations, etcdv1alpha1.EtcdRestartAnnotation, token)
	return true
}

// nextRecreateToken returns the token of the next recreate of the member's
// Pod, count being the recreate budget spent. The budget starts over when
// the member is Ready again, and a roll may have replaced the token of the
// member with a Pod hash since: a token the member or its running Pod already
// carries would not ask for a recreate, so the number never goes back to one
// either of them carries. A token that is not a recreate carries no number.
func nextRecreateToken(member *etcdv1alpha1.EtcdMember, pod *corev1.Pod, count int32) string {
	n := int(count)
	for _, token := range []string{memberToken(member), podToken(pod)} {
		if current := recreateNumber(token); current >= n {
			n = current + 1
		}
	}
	return fmt.Sprintf("recreate-%d", n)
}

// recreateNumber returns the number of a recreate token, zero for a token
// that is not one.
func recreateNumber(token string) int {
	number, ok := strings.CutPrefix(token, "recreate-")
	if !ok {
		return 0
	}
	n, err := strconv.Atoi(number)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// podAnnotation returns the value of key on the annotations of the Pod.
func podAnnotation(pod *corev1.Pod, key string) string {
	return pod.Annotations[key]
}

// podToken returns the token the Pod was started with.
func podToken(pod *corev1.Pod) string {
	return podAnnotation(pod, etcdv1alpha1.EtcdRestartAnnotation)
}

// restartRequested reports whether the Pod does not carry the token of its
// member: the member controller deletes it and starts it again from the
// template and the certificates the member's spec and Secrets give now.
func restartRequested(member *etcdv1alpha1.EtcdMember, pod *corev1.Pod) bool {
	return podToken(pod) != memberToken(member)
}

// stampPodToken tells the Pod which token of its member it starts with.
func stampPodToken(pod *corev1.Pod, member *etcdv1alpha1.EtcdMember) {
	setAnnotation(&pod.Annotations, etcdv1alpha1.EtcdRestartAnnotation, memberToken(member))
}

// readyTemplateHash returns the Pod template hash the member last answered
// the etcd protocol under.
func readyTemplateHash(member *etcdv1alpha1.EtcdMember) string {
	return member.Annotations[etcdv1alpha1.EtcdMemberReadyTemplateHashAnnotation]
}

// readyOnTemplate reports whether the member last answered the etcd protocol
// under the Pod template hash.
func readyOnTemplate(member *etcdv1alpha1.EtcdMember, hash string) bool {
	return readyTemplateHash(member) == hash
}

// recordReadyTemplateHash records the Pod template hash the member last
// answered under and reports whether it changed it; the caller patches the
// member.
func recordReadyTemplateHash(member *etcdv1alpha1.EtcdMember, hash string) bool {
	if readyOnTemplate(member, hash) {
		return false
	}
	setAnnotation(&member.Annotations, etcdv1alpha1.EtcdMemberReadyTemplateHashAnnotation, hash)
	return true
}

// podTemplateHash returns the Pod template hash the Pod was built with.
func podTemplateHash(pod *corev1.Pod) string {
	return podAnnotation(pod, etcdv1alpha1.EtcdPodTemplateHashAnnotation)
}

// podBuiltFrom reports whether the Pod was built from the Pod template hash.
func podBuiltFrom(pod *corev1.Pod, hash string) bool {
	return podTemplateHash(pod) == hash
}

// memberPodAnnotations returns the annotations a member Pod starts with: its
// Pod template hash.
func memberPodAnnotations(hash string) map[string]string {
	return map[string]string{etcdv1alpha1.EtcdPodTemplateHashAnnotation: hash}
}
