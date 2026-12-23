package etcd

import (
	"context"
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// memberPodSecrets returns the three certificate Secrets the seed member
// mounts, named after the member.
func memberPodSecrets(memberName string) map[string]*corev1.Secret {
	base := certificateSecrets()
	secrets := map[string]*corev1.Secret{}
	for suffix, from := range map[string]string{
		"-peer": "events-peer", "-server": "events-server", "-admin": "events-admin",
	} {
		name := memberName + suffix
		if suffix == "-admin" {
			name = "events-admin"
		}
		secret := base[from].DeepCopy()
		secret.Name = name
		secrets[name] = secret
	}
	return secrets
}

// podStateClient returns a client holding the Secrets and the trust bundle
// the desired Pod state of testCluster reads.
func podStateClient(t *testing.T, secrets map[string]*corev1.Secret, bundle map[string]string) client.Client {
	t.Helper()
	cluster := testCluster()
	objects := make([]client.Object, 0, len(secrets)+1)
	for _, secret := range secrets {
		objects = append(objects, secret.DeepCopy())
	}
	if bundle != nil {
		objects = append(objects, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: trustedCAName(cluster), Namespace: cluster.Namespace},
			Data:       bundle,
		})
	}
	return fake.NewClientBuilder().WithScheme(etcdScheme).WithObjects(objects...).Build()
}

// testPodStateMember returns the seed member of testCluster carrying the
// user's Pod template.
func testPodStateMember(cluster *etcdv1alpha1.EtcdCluster) *etcdv1alpha1.EtcdMember {
	return &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: MemberName(cluster, 0), Namespace: cluster.Namespace},
		Spec:       etcdv1alpha1.EtcdMemberSpec{PodTemplate: testPodTemplate()},
	}
}

// testMemberPodState returns the desired Pod state of a member from a
// template, the certificate Secrets and the trust bundle, without reading
// the API: what the reader-backed module has to agree with.
func testMemberPodState(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
	template *corev1.PodTemplateSpec, secrets map[string]*corev1.Secret,
	trustBundle map[string]string) (memberPodState, error) {
	effective, err := effectiveMemberTemplate(cluster, member, template)
	if err != nil {
		return memberPodState{}, err
	}
	return memberPodStateFor(effective, secrets, trustBundle), nil
}

// The reader-backed desired state reads the certificate Secrets and the
// trust bundle the same way the pure hash does: same template, same Pod hash
// and same template hash.
func TestDesiredMemberPodStateReadsSecretsAndBundle(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	member := testPodStateMember(cluster)
	bundle := map[string]string{"ca.crt": "the-ca"}
	secrets := memberPodSecrets(member.Name)
	c := podStateClient(t, secrets, bundle)

	got, err := desiredMemberPodState(ctx, c, c, cluster, member, member.Spec.PodTemplate)
	if err != nil {
		t.Fatalf("desired state: %v", err)
	}
	want, err := testMemberPodState(cluster, member, member.Spec.PodTemplate, secrets, bundle)
	if err != nil {
		t.Fatalf("pure state: %v", err)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("desired state mismatch (-pure +reader):\n%s", diff)
	}
	templateHashOnly, err := memberTemplateHash(cluster, member, member.Spec.PodTemplate)
	if err != nil {
		t.Fatalf("template hash: %v", err)
	}
	if templateHashOnly != got.TemplateHash {
		t.Errorf("template hash: want %s, got %s", got.TemplateHash, templateHashOnly)
	}
}

// A certificate Secret that is not issued yet is a typed not-ready error.
func TestDesiredMemberPodStateNotReady(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	member := testPodStateMember(cluster)
	secrets := memberPodSecrets(member.Name)
	delete(secrets, member.Name+"-server")
	c := podStateClient(t, secrets, map[string]string{"ca.crt": "the-ca"})

	_, err := desiredMemberPodState(ctx, c, c, cluster, member, member.Spec.PodTemplate)
	var notReady *notReadyError
	if !errors.As(err, &notReady) {
		t.Fatalf("a missing certificate Secret should be a notReadyError, got %v", err)
	}
	var invalid *invalidTemplateError
	if errors.As(err, &invalid) {
		t.Errorf("a missing certificate Secret is not an invalid template: %v", err)
	}
}

// A template that cannot be rendered is an invalid-template error, and a
// protected flag inside it stays reachable through the wrap.
func TestDesiredMemberPodStateInvalidTemplate(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	member := testPodStateMember(cluster)
	c := podStateClient(t, memberPodSecrets(member.Name), map[string]string{"ca.crt": "the-ca"})

	missing := testPodTemplate()
	missing.Spec.Containers = nil
	_, err := desiredMemberPodState(ctx, c, c, cluster, member, missing)
	var invalid *invalidTemplateError
	if !errors.As(err, &invalid) {
		t.Fatalf("a template without the etcd container should be an invalidTemplateError, got %v", err)
	}

	protected := testPodTemplate()
	protected.Spec.Containers[0].Args = []string{"--name=events-0"}
	_, err = desiredMemberPodState(ctx, c, c, cluster, member, protected)
	var protectedErr *protectedArgError
	if !errors.As(err, &invalid) || !errors.As(err, &protectedErr) {
		t.Errorf("a protected flag should stay reachable through the invalidTemplateError, got %v", err)
	}
}

// The entry that reads nothing classifies an unrenderable template the same
// way: the never-ready verdict branches on its error, so a template without
// the etcd container and a template that sets a protected flag both come back
// as an invalidTemplateError through it.
func TestMemberTemplateHashInvalidTemplate(t *testing.T) {
	cluster := testCluster()
	member := testPodStateMember(cluster)
	missing := testPodTemplate()
	missing.Spec.Containers = nil
	protected := testPodTemplate()
	protected.Spec.Containers[0].Args = []string{"--name=events-0"}
	for _, tc := range []struct {
		name     string
		template *corev1.PodTemplateSpec
	}{
		{"a template without the etcd container", missing},
		{"a template that sets a protected flag", protected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := memberTemplateHash(cluster, member, tc.template)
			var invalid *invalidTemplateError
			if !errors.As(err, &invalid) {
				t.Errorf("memberTemplateHash should answer an invalidTemplateError for %s, got %v", tc.name, err)
			}
		})
	}
}

// A missing trust bundle leaves the Pod hash computed from the template and
// the Secrets alone, as the readers do.
func TestDesiredMemberPodStateWithoutTrustBundle(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	member := testPodStateMember(cluster)
	secrets := memberPodSecrets(member.Name)
	c := podStateClient(t, secrets, nil)
	got, err := desiredMemberPodState(ctx, c, c, cluster, member, member.Spec.PodTemplate)
	if err != nil {
		t.Fatalf("desired state without a trust bundle: %v", err)
	}
	want, err := testMemberPodState(cluster, member, member.Spec.PodTemplate, secrets, nil)
	if err != nil {
		t.Fatalf("pure state: %v", err)
	}
	if got.PodHash != want.PodHash || got.TemplateHash != want.TemplateHash {
		t.Errorf("a missing trust bundle should hash like an empty one: want %s/%s, got %s/%s",
			want.PodHash, want.TemplateHash, got.PodHash, got.TemplateHash)
	}
}
