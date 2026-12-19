package etcd

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// The etcd version of a Pod template comes from the tag of its etcd
// container image, and a rolling upgrade may change at most one minor
// version: a downgrade and a jump of two minors are refused.
func TestUpgradeCompatibilityFollowsTheImageTag(t *testing.T) {
	cluster := testCluster()
	if got := templateVersion(mustTemplate(t, cluster), "9.9.9"); got != "3.7.0-0" {
		t.Errorf("the version should come from the tag of the etcd image, got %q", got)
	}
	if got := templateVersion(&corev1.PodTemplateSpec{}, "3.7.0"); got != "3.7.0" {
		t.Errorf("a template without an etcd container should take the fallback, got %q", got)
	}
	if got := templateVersion(nil, "3.7.0"); got != "3.7.0" {
		t.Errorf("no template should take the fallback, got %q", got)
	}
	for _, tc := range []struct {
		desired, current string
		want             bool
	}{
		{"3.7.0", "3.7.0", true},
		{"3.7.1", "3.7.0", true},
		{"3.7.0-0", "3.7.0-0", true},
		{"3.7.1-0", "3.7.0-0", true},
		{"3.8.0", "3.7.0", true},
		{"3.8.0-0", "3.7.5", true},
		{"v3.8.1", "v3.7.2", true},
		{"3.6.0", "3.7.0", false},
		{"3.7.0", "3.7.1", true},
		{"3.9.0", "3.7.0", false},
		{"3.8.0", "3.6.0", false},
		{"4.0.0", "3.7.0", false},
		{"not-a-version", "3.7.0", true},
	} {
		if got := upgradeCompatible(tc.desired, tc.current); got != tc.want {
			t.Errorf("rolling from %s to %s compatible = %v, want %v", tc.current, tc.desired, got, tc.want)
		}
	}

	downgrade := &upgradeBlock{member: "east-0", desired: "3.6.0", current: "3.7.0"}
	if message := downgrade.message(); !strings.Contains(message, "3.6.0") || !strings.Contains(message, "3.7.0") ||
		!strings.Contains(message, "downgrade") {
		t.Errorf("a downgrade should name both versions and say so, got %q", message)
	}
	jump := &upgradeBlock{member: "east-0", desired: "3.9.0", current: "3.7.0"}
	if message := jump.message(); !strings.Contains(message, "3.9.0") || !strings.Contains(message, "3.7.0") ||
		!strings.Contains(message, "one minor") {
		t.Errorf("a jump of two minors should name both versions and say so, got %q", message)
	}
}
