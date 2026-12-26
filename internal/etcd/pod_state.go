package etcd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// What a member's Pod should be, in one place: the effective template of the
// member (its own template with what the etcd protocol requires overlaid and
// the cluster's etcd args under its own), the two hashes that identify a Pod
// (the Pod hash of the template, the certificate Secrets and the trust
// bundle; the template hash alone), and the etcd version verdict that gates
// moving the member to another template. The member controller, the cluster
// pass, the never-ready guard and the roll read these instead of recomputing
// them.

// memberPodState is the state a member Pod is built from: the effective
// template and the two hashes of it.
type memberPodState struct {
	Template     *corev1.PodTemplateSpec
	PodHash      string // the template, the certificate Secrets and the trust bundle
	TemplateHash string // the template alone
}

// stalePod reports whether pod is not the current Pod state of its member: it
// is absent, terminating, or was built from another Pod hash. The cluster pass
// is the only judge of a Stale Pod and rebuilds it through the Restart token.
func stalePod(pod *corev1.Pod, state memberPodState) bool {
	return pod == nil || !pod.DeletionTimestamp.IsZero() || !podBuiltFrom(pod, state.PodHash)
}

// invalidTemplateError reports that the Pod template of a member cannot be
// rendered: a template without the etcd container, or one that sets an etcd
// flag the operator owns.
type invalidTemplateError struct{ err error }

func (e *invalidTemplateError) Error() string { return e.err.Error() }
func (e *invalidTemplateError) Unwrap() error { return e.err }

// notReadyError reports that the desired Pod state of a member cannot be
// computed yet because a certificate Secret its Pod mounts is not issued.
type notReadyError struct{ member string }

func (e *notReadyError) Error() string {
	return fmt.Sprintf("the certificates of EtcdMember %s are not issued yet", e.member)
}

// renderedMemberTemplate returns the effective template of member from
// template: the template with what the etcd protocol requires overlaid. A
// template that cannot be rendered is an invalidTemplateError.
func renderedMemberTemplate(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
	template *corev1.PodTemplateSpec) (*corev1.PodTemplateSpec, error) {
	effective, err := effectiveMemberTemplate(cluster, member, template)
	if err != nil {
		return nil, &invalidTemplateError{err: err}
	}
	return effective, nil
}

// memberPodStateFor returns the desired Pod state of a rendered template: the
// template and its two hashes. The Pod hash covers the template, the Secrets
// the Pod mounts and the trust bundle; the template hash covers the template
// alone, so a renewed certificate is not a template change.
func memberPodStateFor(effective *corev1.PodTemplateSpec, secrets map[string]*corev1.Secret,
	trustBundle map[string]string) memberPodState {
	return memberPodState{
		Template:     effective,
		PodHash:      podHash(effective, secrets, trustBundle),
		TemplateHash: templateHash(effective),
	}
}

// memberTemplateHash returns the TemplateHash of the desired Pod state of
// member from template: the effective template alone, without the certificate
// Secrets the Pod mounts and the trust bundle. It is the one digest entry
// that reads nothing, because the never-ready verdict must not depend on the
// certificates being issued. A template that cannot be rendered is an
// invalidTemplateError.
func memberTemplateHash(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
	template *corev1.PodTemplateSpec) (string, error) {
	effective, err := renderedMemberTemplate(cluster, member, template)
	if err != nil {
		return "", err
	}
	return templateHash(effective), nil
}

// desiredMemberPodState returns the desired state of the Pod of member from
// template: the effective template and the two hashes of it, reading the
// certificate Secrets through pki and the trust bundle through c. A template
// that cannot be rendered is an invalidTemplateError; a certificate Secret
// that is not issued yet is a notReadyError.
func desiredMemberPodState(ctx context.Context, c, pki client.Client,
	cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
	template *corev1.PodTemplateSpec) (memberPodState, error) {
	effective, err := renderedMemberTemplate(cluster, member, template)
	if err != nil {
		return memberPodState{}, err
	}
	secrets, ok, err := readMemberSecrets(ctx, pki, cluster, member)
	if err != nil {
		return memberPodState{}, err
	}
	if !ok {
		return memberPodState{}, &notReadyError{member: member.Name}
	}
	trustBundle, err := readTrustBundle(ctx, c, cluster)
	if err != nil {
		return memberPodState{}, err
	}
	return memberPodStateFor(effective, secrets, trustBundle), nil
}

// readMemberSecrets reads the peer and server Secrets of the member and the
// admin Secret of the cluster: false when one of them is not there yet.
func readMemberSecrets(ctx context.Context, c client.Client, cluster *etcdv1alpha1.EtcdCluster,
	member *etcdv1alpha1.EtcdMember) (map[string]*corev1.Secret, bool, error) {
	secrets := make(map[string]*corev1.Secret, 3)
	for _, name := range []string{member.Name + peerSuffix, member.Name + serverSuffix, cluster.Name + adminSuffix} {
		secret := &corev1.Secret{}
		err := c.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: name}, secret)
		switch {
		case apierrors.IsNotFound(err):
			return nil, false, nil
		case err != nil:
			return nil, false, fmt.Errorf("reading the Secret %s/%s: %w", cluster.Namespace, name, err)
		}
		if len(secret.Data["ca.crt"]) == 0 || len(secret.Data["tls.crt"]) == 0 || len(secret.Data["tls.key"]) == 0 {
			return nil, false, nil
		}
		secrets[name] = secret
	}
	return secrets, true, nil
}

// readTrustBundle reads the data of the trust bundle ConfigMap of the
// cluster, empty when it is not there yet.
func readTrustBundle(ctx context.Context, c client.Client, cluster *etcdv1alpha1.EtcdCluster) (map[string]string, error) {
	bundle := &corev1.ConfigMap{}
	switch err := c.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: trustedCAName(cluster)}, bundle); {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("reading the trust bundle of EtcdCluster %s: %w", cluster.Name, err)
	default:
		return bundle.Data, nil
	}
}

// effectiveMemberTemplate returns the Pod template of a member: the template
// its spec carries with what the etcd protocol requires overlaid, the etcd
// args of the cluster's Pod template under the member's own args, and the
// certificate volumes of the member pointing at the member's own Secrets.
func effectiveMemberTemplate(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
	template *corev1.PodTemplateSpec) (*corev1.PodTemplateSpec, error) {
	clusterArgs, err := clusterTemplateArgs(cluster)
	if err != nil {
		return nil, err
	}
	out, err := overlayTemplate(cluster, template, clusterArgs)
	if err != nil {
		return nil, err
	}
	out.Spec.Volumes = ensureVolumes(out.Spec.Volumes, memberCertificateVolumes(cluster, member.Name))
	return out, nil
}

// clusterTemplateArgs returns the etcd container arguments the user wrote in
// the Pod template of the cluster.
func clusterTemplateArgs(cluster *etcdv1alpha1.EtcdCluster) ([]string, error) {
	if cluster.Spec.PodTemplate == nil {
		return nil, fmt.Errorf("the Pod template of EtcdCluster %s is missing", cluster.Name)
	}
	etcd, ok := etcdContainerIn(&cluster.Spec.PodTemplate.Spec)
	if !ok {
		return nil, fmt.Errorf("the Pod template of EtcdCluster %s has no container named %s", cluster.Name, etcdContainerName)
	}
	return slices.Clone(etcd.Args), nil
}

// podHash returns the hash a member Pod is annotated with: the sha256 of the
// Pod template, as its JSON encoding, and of the data of every Secret the Pod
// mounts, each accounted of by name and key in order and by the bytes
// themselves. It is by the bytes and not by the resourceVersion of a Secret
// that it counts, so that a Secret touched with nothing changed hashes the
// same, and a renewed certificate does not.
func podHash(template *corev1.PodTemplateSpec, secrets map[string]*corev1.Secret, trustBundle map[string]string) string {
	h := sha256.New()
	// feed writes to the hash; the write of a hash never fails.
	feed := func(format string, args ...any) {
		_, _ = fmt.Fprintf(h, format, args...) // a hash.Hash takes every write
	}
	feedTemplate(feed, template)
	for _, name := range slices.Sorted(maps.Keys(secrets)) {
		feed("secret %s:", name)
		data := secrets[name].Data
		for _, key := range slices.Sorted(maps.Keys(data)) {
			feed("%s=%d:%s", key, len(data[key]), data[key])
		}
	}
	// The trust bundle is a ConfigMap the members mount the same way: a CA
	// added to or removed from it rolls them, one at a time.
	for _, key := range slices.Sorted(maps.Keys(trustBundle)) {
		feed("configmap %s=%d:%s", key, len(trustBundle[key]), trustBundle[key])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// templateHash returns the hash of the Pod template alone: what the member
// records as the template it last answered etcd under. Secrets and the trust
// bundle are not part of it.
func templateHash(template *corev1.PodTemplateSpec) string {
	h := sha256.New()
	// feed writes to the hash; the write of a hash never fails.
	feed := func(format string, args ...any) {
		_, _ = fmt.Fprintf(h, format, args...) // a hash.Hash takes every write
	}
	feedTemplate(feed, template)
	return hex.EncodeToString(h.Sum(nil))
}

// feedTemplate writes the JSON encoding of template into the hash.
func feedTemplate(feed func(format string, args ...any), template *corev1.PodTemplateSpec) {
	encoded, err := json.Marshal(template)
	if err != nil {
		// encoding/json refuses a channel, a func or a cyclic value, none of
		// which a PodTemplateSpec holds; should one ever appear, it must not
		// hash as the empty template.
		feed("unencodable template: %v", err)
		return
	}
	feed("template=%d:%s", len(encoded), encoded)
}

// The etcd version of a Pod template and what a rolling upgrade allows: etcd
// rolls one minor version at a time and never downgrades. The version is read
// from the image tag of the etcd container of the template; a template that
// names no image tag is taken as the version of the EtcdCluster's spec.

// templateVersion returns the etcd version tag the etcd container image of the
// template names, as written, else fallback, the version of the EtcdCluster's
// spec.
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

// versionVerdict says whether etcd lets a member running current move to a
// template that asks for desired.
type versionVerdict struct {
	desired    string
	current    string
	compatible bool
}

// versionVerdictOf judges moving a member from current to desired.
func versionVerdictOf(desired, current string) versionVerdict {
	return versionVerdict{desired: desired, current: current, compatible: upgradeCompatible(desired, current)}
}

// memberVersion returns the verdict for moving member from the template in its
// spec to the template the cluster renders now.
func memberVersion(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
	desiredTemplate *corev1.PodTemplateSpec) versionVerdict {
	return versionVerdictOf(templateVersion(desiredTemplate, cluster.Spec.Version),
		templateVersion(member.Spec.PodTemplate, cluster.Spec.Version))
}

// block names member and returns the block that keeps it from moving to the
// template the cluster renders now.
func (v versionVerdict) block(member string) *upgradeBlock {
	return &upgradeBlock{member: member, desired: v.desired, current: v.current}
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
	m *membership) *upgradeBlock {
	for _, member := range m.managed() {
		if verdict := memberVersion(cluster, member, template); !verdict.compatible {
			return verdict.block(member.Name)
		}
	}
	// No member runs at zero: the version the retained data last ran on
	// gates resuming it the same way the running members gate a scale-up.
	if len(m.all()) == 0 && cluster.Status.Version != "" {
		if name, ok := retainedMemberName(cluster); ok {
			if verdict := versionVerdictOf(templateVersion(template, cluster.Spec.Version),
				cluster.Status.Version); !verdict.compatible {
				return verdict.block(name)
			}
		}
	}
	return nil
}
