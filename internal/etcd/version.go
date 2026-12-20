package etcd

import (
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The etcd version of a Pod template and what a rolling upgrade allows:
// etcd rolls one minor version at a time and never downgrades. The version
// is read from the image tag of the etcd container of the template; a
// template that names no image tag is taken as the version of the
// EtcdCluster's spec.

// templateVersion returns the etcd version a Pod template runs: the tag of
// its etcd container image without a leading v and without a -0 style
// suffix, else fallback, the version of the EtcdCluster's spec.
func templateVersion(template *corev1.PodTemplateSpec, fallback string) string {
	if template != nil {
		for _, container := range template.Spec.Containers {
			if container.Name != "etcd" {
				continue
			}
			if i := strings.LastIndexByte(container.Image, ':'); i >= 0 && i < len(container.Image)-1 {
				return container.Image[i+1:]
			}
			break
		}
	}
	return fallback
}

// versionNumbers parses an etcd version into its major and minor numbers: a
// leading v is dropped and so is a -0 style suffix. The second result is
// false for a version that does not carry both numbers.
func versionNumbers(version string) (major, minor int, ok bool) {
	v := strings.TrimPrefix(strings.TrimSpace(version), "v")
	if i := strings.IndexByte(v, '-'); i >= 0 {
		v = v[:i]
	}
	parts := strings.Split(v, ".")
	if len(parts) < 2 {
		return 0, 0, false
	}
	major, errMajor := strconv.Atoi(parts[0])
	minor, errMinor := strconv.Atoi(parts[1])
	if errMajor != nil || errMinor != nil {
		return 0, 0, false
	}
	return major, minor, true
}

// upgradeCompatible reports whether a member running current may be rolled
// to desired: the same major and minor version (any patch), or exactly one
// minor above. A downgrade and a jump of more than one minor are refused. A
// version that does not parse is taken as compatible: the operator does not
// block what it cannot judge.
func upgradeCompatible(desired, current string) bool {
	desiredMajor, desiredMinor, desiredOK := versionNumbers(desired)
	currentMajor, currentMinor, currentOK := versionNumbers(current)
	if !desiredOK || !currentOK {
		return true
	}
	if desiredMajor != currentMajor {
		return false
	}
	return desiredMinor == currentMinor || desiredMinor == currentMinor+1
}

// upgradeBlock says why the operator cannot move the members to the Pod
// template the cluster renders now: the etcd version it asks for is a
// downgrade of the version a member runs, or more than one minor above it.
type upgradeBlock struct {
	member  string
	desired string
	current string
}

// message names the member and both versions, and why the move is refused.
func (b *upgradeBlock) message() string {
	desiredMajor, desiredMinor, desiredOK := versionNumbers(b.desired)
	currentMajor, currentMinor, currentOK := versionNumbers(b.current)
	if desiredOK && currentOK && (desiredMajor < currentMajor ||
		(desiredMajor == currentMajor && desiredMinor < currentMinor)) {
		return fmt.Sprintf("%s runs etcd %s and the Pod template the cluster renders asks for %s: etcd cannot be downgraded",
			b.member, b.current, b.desired)
	}
	return fmt.Sprintf("%s runs etcd %s and the Pod template the cluster renders asks for %s: a rolling upgrade changes at most one minor version at a time",
		b.member, b.current, b.desired)
}

// upgradeBlockOf returns the block that keeps the cluster from moving its
// members to the Pod template it renders now, or nil when every member the
// operator manages runs a version the desired one can roll to. A manual
// member keeps the template its user gave it and is not moved, so it neither
// blocks nor is blocked.
func upgradeBlockOf(cluster *etcdv1alpha1.EtcdCluster, template *corev1.PodTemplateSpec,
	members []*etcdv1alpha1.EtcdMember) *upgradeBlock {
	desired := templateVersion(template, cluster.Spec.Version)
	for _, member := range members {
		if !member.DeletionTimestamp.IsZero() || foreignOwner(member, cluster) != nil || isManualMember(member) {
			continue
		}
		current := templateVersion(member.Spec.PodTemplate, cluster.Spec.Version)
		if !upgradeCompatible(desired, current) {
			return &upgradeBlock{member: member.Name, desired: desired, current: current}
		}
	}
	// No member runs at zero: the version the retained data last ran on
	// gates resuming it the same way the running members gate a scale-up.
	if len(members) == 0 && cluster.Status.Version != "" {
		if name, ok := retainedMemberName(cluster); ok {
			if !upgradeCompatible(desired, cluster.Status.Version) {
				return &upgradeBlock{member: name, desired: desired, current: cluster.Status.Version}
			}
		}
	}
	return nil
}
