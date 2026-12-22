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
// etcd no longer lists it, advances its recreate token to recreate its Pod,
// authorizes the restart to a Pod template hash and records the template hash
// the member last answered under; the member controller stamps the Pod it
// builds with the template hash and the recreate token of its member. This
// module owns the keys, how they are read and how they move; the callers
// keep the patch plumbing.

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

// recreateToken returns the token of the recreate of the member's Pod.
func recreateToken(member *etcdv1alpha1.EtcdMember) string {
	return member.Annotations[etcdv1alpha1.EtcdMemberRestartAnnotation]
}

// requestRecreate advances the recreate token of the member and reports
// whether it changed it; the caller patches the member.
func requestRecreate(member *etcdv1alpha1.EtcdMember, token string) bool {
	if recreateToken(member) == token {
		return false
	}
	setAnnotation(&member.Annotations, etcdv1alpha1.EtcdMemberRestartAnnotation, token)
	return true
}

// nextRecreateToken returns the token of the next recreate of the member's
// Pod, count being the recreate budget spent. The budget starts over when
// the member is Ready again, the token of its running Pod does not: a token
// the Pod already carries would not ask for a recreate, so the number never
// goes back to one the member carries.
func nextRecreateToken(member *etcdv1alpha1.EtcdMember, count int32) string {
	n := int(count)
	if current, ok := recreateNumber(recreateToken(member)); ok && current >= n {
		n = current + 1
	}
	return fmt.Sprintf("recreate-%d", n)
}

// recreateNumber returns the number of a recreate token.
func recreateNumber(token string) (int, bool) {
	number, ok := strings.CutPrefix(token, "recreate-")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(number)
	if err != nil {
		return 0, false
	}
	return n, true
}

// podAnnotation returns the value of key on the annotations of the Pod.
func podAnnotation(pod *corev1.Pod, key string) string {
	return pod.Annotations[key]
}

// podRecreateToken returns the recreate token the Pod was started with.
func podRecreateToken(pod *corev1.Pod) string {
	return podAnnotation(pod, etcdv1alpha1.EtcdPodRestartTokenAnnotation)
}

// recreateRequested reports whether the Pod does not carry the recreate token
// of its member: the member controller deletes it and starts it again.
func recreateRequested(member *etcdv1alpha1.EtcdMember, pod *corev1.Pod) bool {
	return podRecreateToken(pod) != recreateToken(member)
}

// stampPodRecreateToken tells the Pod which recreate token of its member it
// starts with.
func stampPodRecreateToken(pod *corev1.Pod, member *etcdv1alpha1.EtcdMember) {
	setAnnotation(&pod.Annotations, etcdv1alpha1.EtcdPodRestartTokenAnnotation, recreateToken(member))
}

// restartHash returns the Pod template hash the member is authorized to
// restart to.
func restartHash(member *etcdv1alpha1.EtcdMember) string {
	return member.Annotations[etcdv1alpha1.EtcdMemberRestartHashAnnotation]
}

// restartAuthorized reports whether the member is authorized to restart to
// the Pod template hash.
func restartAuthorized(member *etcdv1alpha1.EtcdMember, hash string) bool {
	return restartHash(member) == hash
}

// authorizeRestartHash lets the member restart to the Pod template hash and
// reports whether it changed it; the caller patches the member.
func authorizeRestartHash(member *etcdv1alpha1.EtcdMember, hash string) bool {
	if restartAuthorized(member, hash) {
		return false
	}
	setAnnotation(&member.Annotations, etcdv1alpha1.EtcdMemberRestartHashAnnotation, hash)
	return true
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
