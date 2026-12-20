package etcd

import (
	"slices"
	"strings"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	"github.com/crochee/etcd-operator/internal/etcd/argmerge"
)

// The tests in this file judge the pure builders: what each object of an
// EtcdCluster is made of, and what each member adds to it.

// testScheme knows the types whose owner references the builders set.
var testScheme = etcdScheme

// testCluster is an EtcdCluster as the API server stores one: with a UID,
// three members, a CA of its own, a 1Gi data claim and the user's Pod
// template.
func testCluster() *etcdv1alpha1.EtcdCluster {
	return &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "events", Namespace: "etcd-system", UID: types.UID("11111111-1111-1111-1111-111111111111")},
		Spec:       testClusterSpec(),
	}
}

// testClusterSpec is the spec of the test clusters: the etcd image repository
// and version, three members, a 1Gi data claim and the user's Pod template.
func testClusterSpec() etcdv1alpha1.EtcdClusterSpec {
	return etcdv1alpha1.EtcdClusterSpec{
		Repository: EtcdImageRepository, Version: "3.7.0-0", Replicas: 3,
		VolumeClaimTemplates: []etcdv1alpha1.EtcdClaimTemplate{{
			Name: "data",
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}},
		PodTemplate: testPodTemplate(),
	}
}

// testPodTemplate is the user's Pod template of the tests: one etcd container
// with the resources, the probes and the security context a member runs with.
func testPodTemplate() *corev1.PodTemplateSpec {
	return &corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:      "etcd",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}},
			LivenessProbe: &corev1.Probe{Exec: &corev1.ExecAction{
				Command: etcdctl("--command-timeout=5s", "endpoint", "status")}},
			ReadinessProbe: &corev1.Probe{Exec: &corev1.ExecAction{
				Command: etcdctl("--command-timeout=5s", "endpoint", "health")}},
			SecurityContext: leastPrivilegeSecurityContext(),
		}}},
	}
}

// mustTemplate returns the Pod template a member of the cluster is built
// from: the user's template with what the etcd protocol requires overlaid.
func mustTemplate(t *testing.T, cluster *etcdv1alpha1.EtcdCluster) *corev1.PodTemplateSpec {
	t.Helper()
	template, err := EffectiveTemplate(cluster)
	if err != nil {
		t.Fatalf("the effective Pod template of the cluster: %v", err)
	}
	return template
}

// testPodState returns the Pod state MemberPod is built from for member, with
// the Pod hash the test names.
func testPodState(t *testing.T, cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember, hash string) memberPodState {
	t.Helper()
	template, err := effectiveMemberTemplate(cluster, member, member.Spec.PodTemplate)
	if err != nil {
		t.Fatalf("rendering the effective template of member %s: %v", member.Name, err)
	}
	return memberPodState{Template: template, PodHash: hash, TemplateHash: templateHash(template)}
}

// mustBuild returns what build made of the cluster, failing the test on an error.
func mustBuild[T any](t *testing.T, build func(*etcdv1alpha1.EtcdCluster, *runtime.Scheme) (T, error)) T {
	t.Helper()
	object, err := build(testCluster(), testScheme)
	if err != nil {
		t.Fatalf("building: %v", err)
	}
	return object
}

// certificateSecrets returns the Secrets the certificates of the cluster are
// issued into, as cert-manager writes them.
func certificateSecrets() map[string]*corev1.Secret {
	secrets := map[string]*corev1.Secret{}
	for name, pair := range map[string][2]string{
		"events-peer": {"peer.crt", "peer.key"}, "events-server": {"server.crt", "server.key"}, "events-admin": {"admin.crt", "admin.key"},
	} {
		secrets[name] = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "etcd-system"},
			Data: map[string][]byte{"ca.crt": []byte("ca"), "tls.crt": []byte(pair[0]), "tls.key": []byte(pair[1])}}
	}
	return secrets
}

func TestRenderHeadlessServiceGivesEveryMemberAName(t *testing.T) {
	service := mustBuild(t, HeadlessService)
	if service.Name != "events" || service.Namespace != "etcd-system" {
		t.Errorf("the headless Service should be events in etcd-system, got %s/%s", service.Namespace, service.Name)
	}
	if service.Labels[etcdv1alpha1.EtcdClusterLabel] != "events" {
		t.Errorf("the headless Service should carry the cluster label, got %v", service.Labels)
	}
	if service.Spec.ClusterIP != corev1.ClusterIPNone || !service.Spec.PublishNotReadyAddresses {
		t.Error("the headless Service should be headless and publish the addresses of members that are not Ready")
	}
	ports := map[string]int32{}
	for _, port := range service.Spec.Ports {
		ports[port.Name] = port.Port
	}
	if diff := cmp.Diff(map[string]int32{"peer": 2380, "client": 2379}, ports); diff != "" {
		t.Errorf("the headless Service should serve the peer and the client port, diff (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(map[string]string{etcdv1alpha1.EtcdClusterLabel: "events"}, service.Spec.Selector); diff != "" {
		t.Errorf("the headless Service should select the members by their cluster label, diff (-want +got):\n%s", diff)
	}
	if owner := metav1.GetControllerOf(service); owner == nil || owner.Kind != "EtcdCluster" || owner.Name != "events" || owner.UID != testCluster().UID {
		t.Errorf("the headless Service should be controlled by the EtcdCluster, got %+v", owner)
	}
}

// Every object the builders make is controlled by its owner, and the owner
// reference carries the UID the API server gave it: an owner without one, a
// rendered object for instance, names nothing and is refused.
func TestObjectsRefuseAnOwnerWithoutUID(t *testing.T) {
	cluster := testCluster()
	cluster.UID = ""
	if _, err := HeadlessService(cluster, testScheme); err == nil || !strings.Contains(err.Error(), "no UID") {
		t.Errorf("a UID-less EtcdCluster should be refused, got %v", err)
	}
	if _, err := PDB(cluster, 3, 3, testScheme); err == nil || !strings.Contains(err.Error(), "no UID") {
		t.Errorf("a UID-less EtcdCluster should be refused by the PDB, got %v", err)
	}
	if _, err := HeadlessService(testCluster(), testScheme); err != nil {
		t.Fatalf("an EtcdCluster with a UID should do: %v", err)
	}
}

// With no Issuer named, the CA of the EtcdCluster is built in its namespace:
// a selfsigned Issuer signs the root certificate, and the CA Issuer signs with
// what the root is issued into. The names mirror the Cluster CA's.
func TestRenderTheCAIsBuiltWhereNoIssuerIsNamed(t *testing.T) {
	issuers, err := Issuers(testCluster(), testScheme)
	if err != nil {
		t.Fatalf("building the Issuers: %v", err)
	}
	if len(issuers) != 2 {
		t.Fatalf("two Issuers should be built, got %+v", issuers)
	}
	bootstrap, ca := issuers[0], issuers[1]
	if bootstrap.Name != "events-ca-bootstrap" || bootstrap.Spec.SelfSigned == nil {
		t.Errorf("the first Issuer should be the selfsigned events-ca-bootstrap, got %+v", bootstrap)
	}
	if ca.Name != "events-ca" || ca.Spec.CA == nil || ca.Spec.CA.SecretName != "events-ca" {
		t.Errorf("the second Issuer should be the CA Issuer events-ca signing with Secret events-ca, got %+v", ca)
	}
	for _, issuer := range issuers {
		if owner := metav1.GetControllerOf(issuer); owner == nil || owner.UID != testCluster().UID {
			t.Errorf("Issuer %s should be controlled by the EtcdCluster, got %+v", issuer.Name, owner)
		}
	}

	certificates, err := Certificates(testCluster(), testScheme)
	if err != nil {
		t.Fatalf("building the Certificates: %v", err)
	}
	var names []string
	for _, certificate := range certificates {
		names = append(names, certificate.Name)
	}
	if diff := cmp.Diff([]string{"events-ca", "events-admin"}, names); diff != "" {
		t.Fatalf("the cluster Certificates, the CA first, diff (-want +got):\n%s", diff)
	}
	root := certificates[0].Spec
	if !root.IsCA || root.SecretName != "events-ca" || root.IssuerRef.Name != "events-ca-bootstrap" ||
		root.CommonName != "etcd:events:ca" || root.Duration == nil || root.Duration.Duration < 10*365*24*time.Hour {
		t.Errorf("the root should be a CA for etcd:events:ca good for ten years, issued into events-ca by the bootstrap Issuer, got %+v", root)
	}
	issuer := cmmeta.IssuerReference{Name: "events-ca", Kind: "Issuer", Group: "cert-manager.io"}
	admin := certificates[1].Spec
	if admin.IssuerRef != issuer {
		t.Errorf("the admin certificate should be issued by events-ca, got %+v", admin.IssuerRef)
	}
	if admin.CommonName != etcdv1alpha1.EtcdAdminUser || !slices.Contains(admin.Usages, certmanagerv1.UsageClientAuth) || len(admin.DNSNames) != 0 {
		t.Errorf("the admin certificate should be a client certificate for %s, got %+v", etcdv1alpha1.EtcdAdminUser, admin)
	}
	for _, certificate := range certificates {
		if certificate.Spec.SecretName != certificate.Name || certificate.Spec.SecretTemplate == nil ||
			certificate.Spec.SecretTemplate.Labels[etcdv1alpha1.EtcdClusterLabel] != "events" {
			t.Errorf("Certificate %s should be issued into a Secret of its name labelled for the EtcdCluster, got %+v", certificate.Name, certificate.Spec)
		}
		if owner := metav1.GetControllerOf(certificate); owner == nil || owner.UID != testCluster().UID {
			t.Errorf("Certificate %s should be controlled by the EtcdCluster, got %+v", certificate.Name, owner)
		}
	}

	// The peer and server certificates are the member's own: named after it,
	// valid for its name under the headless Service; issued by the same CA and
	// owned by the member.
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: "events-0", Namespace: "etcd-system",
		UID: types.UID("44444444-4444-4444-4444-444444444444")}}
	memberCertificates, err := MemberCertificates(testCluster(), member, testScheme)
	if err != nil {
		t.Fatalf("building the Certificates of the member: %v", err)
	}
	var memberNames []string
	for _, certificate := range memberCertificates {
		memberNames = append(memberNames, certificate.Name)
	}
	if diff := cmp.Diff([]string{"events-0-peer", "events-0-server"}, memberNames); diff != "" {
		t.Fatalf("the Certificates of the member, diff (-want +got):\n%s", diff)
	}
	peer, server := memberCertificates[0].Spec, memberCertificates[1].Spec
	if peer.IssuerRef != issuer || server.IssuerRef != issuer {
		t.Errorf("the peer and server certificates should be issued by events-ca, got %+v and %+v", peer.IssuerRef, server.IssuerRef)
	}
	for dns, want := range map[string][]string{
		"peer":   {"events-0", "events-0.events", "events-0.events.etcd-system.svc", "localhost"},
		"server": {"events-0.events.etcd-system.svc", "localhost"},
	} {
		got := peer.DNSNames
		if dns == "server" {
			got = server.DNSNames
		}
		for _, name := range want {
			if !slices.Contains(got, name) {
				t.Errorf("the %s certificate should be valid for %s, got %v", dns, name, got)
			}
		}
	}
	if !slices.Equal(peer.IPAddresses, []string{"127.0.0.1"}) || !slices.Equal(server.IPAddresses, []string{"127.0.0.1"}) {
		t.Errorf("the peer and server certificates should be valid on the loopback, for the probes, got %v and %v", peer.IPAddresses, server.IPAddresses)
	}
	for _, certificate := range memberCertificates {
		if certificate.Spec.SecretName != certificate.Name || certificate.Spec.SecretTemplate == nil ||
			certificate.Spec.SecretTemplate.Labels[etcdv1alpha1.EtcdMemberLabel] != "events-0" {
			t.Errorf("Certificate %s should be issued into a Secret of its name labelled for the member, got %+v", certificate.Name, certificate.Spec)
		}
		if owner := metav1.GetControllerOf(certificate); owner == nil || owner.UID != member.UID {
			t.Errorf("Certificate %s should be controlled by its EtcdMember, got %+v", certificate.Name, owner)
		}
	}
}

// An Issuer named is the one that signs: nothing of a CA is built, and every
// certificate is issued by it.
func TestRenderTheIssuerNamedIsTheOneThatSigns(t *testing.T) {
	cluster := testCluster()
	cluster.Spec.CA = &etcdv1alpha1.EtcdCASpec{IssuerRef: &etcdv1alpha1.EtcdIssuerRef{Name: "cluster-ca"}}
	issuers, err := Issuers(cluster, testScheme)
	if err != nil || len(issuers) != 0 {
		t.Errorf("no Issuer should be built where one is named, got %+v and %v", issuers, err)
	}
	certificates, err := Certificates(cluster, testScheme)
	if err != nil {
		t.Fatalf("building the Certificates: %v", err)
	}
	if len(certificates) != 1 {
		t.Fatalf("the admin Certificate alone should be built, got %+v", certificates)
	}
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: "events-0", Namespace: "etcd-system",
		UID: types.UID("55555555-5555-5555-5555-555555555555")}}
	memberCertificates, err := MemberCertificates(cluster, member, testScheme)
	if err != nil {
		t.Fatalf("building the Certificates of the member: %v", err)
	}
	for _, certificate := range append(certificates, memberCertificates...) {
		if certificate.Spec.IssuerRef.Name != "cluster-ca" {
			t.Errorf("Certificate %s should be issued by cluster-ca, got %+v", certificate.Name, certificate.Spec.IssuerRef)
		}
	}
}

// The template a member is built from is the user's, with what the etcd
// protocol requires overlaid: the image and the flags of the etcd container,
// the certificate volumes and mounts, the labels of the cluster and no
// service account token. The user's resources, probes, affinity and other
// volumes stay.
func TestOverlayTemplateKeepsTheUserAndAddsTheProtocol(t *testing.T) {
	cluster := testCluster()
	cluster.Spec.PodTemplate.Spec.Containers[0].Image = "example.com/etcd:9.9.9"
	cluster.Spec.PodTemplate.Spec.Volumes = []corev1.Volume{
		{Name: "admin", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
	}
	cluster.Spec.PodTemplate.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{
		{Name: "admin", MountPath: "/etc/etcd/admin"},
		{Name: "scratch", MountPath: "/scratch"},
	}
	template := mustTemplate(t, cluster)
	if template.Labels[etcdv1alpha1.EtcdClusterLabel] != "events" || template.Labels[etcdv1alpha1.EtcdMemberLabel] != "" ||
		template.Labels[etcdv1alpha1.EtcdMemberRoleLabel] != "" {
		t.Errorf("the template should be labelled for its EtcdCluster and for no member, got %v", template.Labels)
	}
	if template.Spec.AutomountServiceAccountToken == nil || *template.Spec.AutomountServiceAccountToken {
		t.Error("a member Pod should not automount a service account token")
	}
	if len(template.Spec.Containers) != 1 || template.Spec.Containers[0].Name != "etcd" {
		t.Fatalf("the template should hold the one etcd container, got %+v", template.Spec.Containers)
	}
	etcd := template.Spec.Containers[0]
	if etcd.Image != "registry.k8s.io/etcd:3.7.0-0" {
		t.Errorf("the image should be the repository and version of the cluster, got %s", etcd.Image)
	}
	if diff := cmp.Diff(testPodTemplate().Spec.Containers[0].Resources, etcd.Resources); diff != "" {
		t.Errorf("the member should keep the resources of its user template, diff (-want +got):\n%s", diff)
	}
	assertLeastPrivilege(t, etcd.SecurityContext)
	// Flags and their values are separate words; the line is compared whole.
	line := " " + strings.Join(etcd.Args, " ") + " "
	for _, flag := range []string{"--client-cert-auth ", "--trusted-ca-file /etc/etcd/ca/ca.crt ", "--peer-client-cert-auth ",
		"--peer-trusted-ca-file /etc/etcd/ca/ca.crt ", "--name $(POD_NAME) ", "--initial-cluster $(INITIAL_CLUSTER) ",
		"--initial-cluster-state $(INITIAL_CLUSTER_STATE) ", "--initial-cluster-token $(INITIAL_CLUSTER_TOKEN) ",
		"--initial-advertise-peer-urls $(PEER_URL) ", "--advertise-client-urls $(CLIENT_URL) "} {
		if !strings.Contains(line, " "+flag) {
			t.Errorf("the etcd container should take %q, got %s", strings.TrimSpace(flag), line)
		}
	}
	var mounts []string
	for _, mount := range etcd.VolumeMounts {
		mounts = append(mounts, mount.Name+" at "+mount.MountPath)
	}
	for _, mount := range []string{"peer at /etc/etcd/peer", "server at /etc/etcd/server", "admin at /etc/etcd/admin", "ca at /etc/etcd/ca", "scratch at /scratch"} {
		if !slices.Contains(mounts, mount) {
			t.Errorf("the etcd container should mount %s, got %v", mount, mounts)
		}
	}
	if got := len(mounts); got != 5 {
		t.Errorf("a mount overlaid by the operator should not stay beside the overlaid one, got %v", mounts)
	}
	// The probes are the ones that tell a member waiting for its peers from
	// one that serves: liveness asks for the status, readiness for health.
	if etcd.LivenessProbe == nil || etcd.ReadinessProbe == nil || etcd.LivenessProbe.Exec == nil || etcd.ReadinessProbe.Exec == nil {
		t.Fatal("the etcd container should have an exec liveness probe and an exec readiness probe")
	}
	if !slices.Contains(etcd.ReadinessProbe.Exec.Command, "health") || !slices.Contains(etcd.LivenessProbe.Exec.Command, "status") {
		t.Errorf("readiness should ask for the health and liveness for the status, got %v and %v", etcd.ReadinessProbe.Exec.Command, etcd.LivenessProbe.Exec.Command)
	}
	// The certificates come from the Secrets cert-manager issues, named
	// after the cluster, and the trust from the bundle ConfigMap.
	var volumes []string
	for _, volume := range template.Spec.Volumes {
		switch {
		case volume.Secret != nil:
			volumes = append(volumes, "secret "+volume.Secret.SecretName)
		case volume.ConfigMap != nil:
			volumes = append(volumes, "configmap "+volume.ConfigMap.Name)
		case volume.EmptyDir != nil:
			volumes = append(volumes, "emptydir "+volume.Name)
		default:
			t.Errorf("test bug: a volume of another kind, %+v", volume)
		}
	}
	slices.Sort(volumes)
	if diff := cmp.Diff([]string{"configmap events-trusted-ca", "emptydir scratch", "secret events-admin"}, volumes); diff != "" {
		t.Errorf("the template's volumes, diff (-want +got):\n%s", diff)
	}

	// A template without an etcd container is refused, and so is a missing
	// one: there is no container to put the protocol on.
	cluster.Spec.PodTemplate.Spec.Containers[0].Name = "sidecar"
	if _, err := EffectiveTemplate(cluster); err == nil || !strings.Contains(err.Error(), "no container named etcd") {
		t.Errorf("a template without the etcd container should be refused, got %v", err)
	}
	cluster.Spec.PodTemplate = nil
	if _, err := EffectiveTemplate(cluster); err == nil {
		t.Error("a missing template should be refused")
	}
}

// The arguments a user writes in the Pod template of the etcd container are
// merged into the operator's command line: the operator's flags keep their
// order and place, a user flag of the same name replaces the operator's
// (whether written `--flag value` or `--flag=value`), and the user's own
// flags follow the operator's in the user's order.
func TestOverlayTemplateMergesTheUserEtcdArgs(t *testing.T) {
	cluster := testCluster()
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{
		"--quota-backend-bytes", "1024",
		"--auto-compaction-retention=10m",
		"--feature-gates=Example=true",
		"--experimental-initial-corrupt-check",
		"--logger", "zap",
	}
	template := mustTemplate(t, cluster)
	want := []string{
		"--name", "$(POD_NAME)",
		"--data-dir", "/var/lib/etcd",
		"--listen-peer-urls", "https://0.0.0.0:2380",
		"--initial-advertise-peer-urls", "$(PEER_URL)",
		"--listen-client-urls", "https://0.0.0.0:2379",
		"--advertise-client-urls", "$(CLIENT_URL)",
		"--initial-cluster", "$(INITIAL_CLUSTER)",
		"--initial-cluster-token", "$(INITIAL_CLUSTER_TOKEN)",
		"--initial-cluster-state", "$(INITIAL_CLUSTER_STATE)",
		"--client-cert-auth",
		"--trusted-ca-file", "/etc/etcd/ca/ca.crt",
		"--cert-file", "/etc/etcd/server/tls.crt",
		"--key-file", "/etc/etcd/server/tls.key",
		"--peer-client-cert-auth",
		"--peer-trusted-ca-file", "/etc/etcd/ca/ca.crt",
		"--peer-cert-file", "/etc/etcd/peer/tls.crt",
		"--peer-key-file", "/etc/etcd/peer/tls.key",
		"--auto-compaction-mode", "periodic",
		"--auto-compaction-retention=10m",
		"--quota-backend-bytes", "1024",
		"--listen-metrics-urls", "http://0.0.0.0:2381",
		"--feature-gates=Example=true",
		"--experimental-initial-corrupt-check",
		"--logger", "zap",
	}
	if got := template.Spec.Containers[0].Args; !slices.Equal(got, want) {
		t.Errorf("the etcd args should be the operator's with the user's merged over them\n got %v\nwant %v", got, want)
	}
}

// The overlay is idempotent: a template that already carries the merged args
// (the effective template a member keeps in its spec) overlays to the same
// args again, and so does the member's own template.
func TestOverlayTemplateWithUserArgsIsIdempotent(t *testing.T) {
	cluster := testCluster()
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{
		"--quota-backend-bytes", "1024",
		"--auto-compaction-retention=10m",
		"--feature-gates=Example=true",
		"--experimental-initial-corrupt-check",
		"--logger", "zap",
	}
	first := mustTemplate(t, cluster)
	cluster.Spec.PodTemplate = first
	second := mustTemplate(t, cluster)
	if diff := cmp.Diff(first, second); diff != "" {
		t.Errorf("overlaying an already overlaid template should change nothing, diff (-first +second):\n%s", diff)
	}
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: MemberName(cluster, 0), Namespace: cluster.Namespace, UID: types.UID("33333333-3333-3333-3333-333333333333")},
		Spec:       etcdv1alpha1.EtcdMemberSpec{PodTemplate: first},
	}
	overlaid, err := effectiveMemberTemplate(cluster, member, member.Spec.PodTemplate)
	if err != nil {
		t.Fatalf("overlaying the member template: %v", err)
	}
	if diff := cmp.Diff(first.Spec.Containers[0].Args, overlaid.Spec.Containers[0].Args); diff != "" {
		t.Errorf("the args of a member built from an already overlaid template should be the same, diff (-first +member):\n%s", diff)
	}
}

// The merge works on flag groups: a token starting with -- starts a group, a
// following token starting no flag is its value, --flag=value is a group on
// its own and a boolean flag without a value is a group on its own.
func TestMergeArgsLaysUserFlagsOverOperatorFlags(t *testing.T) {
	operator := []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "2147483648"}
	cases := []struct {
		name string
		user []string
		want []string
	}{
		{
			name: "no user args keep the operator's",
			want: operator,
		},
		{
			name: "user-only flags follow the operator's in the user's order",
			user: []string{"--logger", "zap", "--feature-gates=A=true", "--experimental-x"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "2147483648",
				"--logger", "zap", "--feature-gates=A=true", "--experimental-x"},
		},
		{
			name: "a same-named --flag value replaces the operator's group in place",
			user: []string{"--quota-backend-bytes", "1024", "--logger", "zap"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "1024", "--logger", "zap"},
		},
		{
			name: "a same-named --flag=value replaces the operator's group in place",
			user: []string{"--quota-backend-bytes=1024"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes=1024"},
		},
		{
			name: "a valueless flag does not take the next flag as its value",
			user: []string{"--experimental-x", "--logger", "zap"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "2147483648",
				"--experimental-x", "--logger", "zap"},
		},
		{
			name: "a repeated user flag resolves to the last, as etcd parses them",
			user: []string{"--quota-backend-bytes", "1", "--quota-backend-bytes=2"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes=2"},
		},
		{
			name: "a single-dash user flag replaces the operator's flag of the same name",
			user: []string{"-quota-backend-bytes", "1024"},
			want: []string{"--name", "op", "--client-cert-auth", "-quota-backend-bytes", "1024"},
		},
		{
			name: "a repeated user-only flag collapses to its last occurrence",
			user: []string{"--logger", "zap", "--feature-gates=A=true", "--logger", "json"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "2147483648",
				"--feature-gates=A=true", "--logger", "json"},
		},
		{
			name: "a token starting no flag is kept in the user's order",
			user: []string{"stray", "--x", "1"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "2147483648", "stray", "--x", "1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := argmerge.Merge(operator, tc.user); !slices.Equal(got, tc.want) {
				t.Errorf("argmerge.Merge\n got %v\nwant %v", got, tc.want)
			}
			merged := argmerge.Merge(operator, tc.user)
			if again := argmerge.Merge(operator, merged); !slices.Equal(again, merged) {
				t.Errorf("merging an already merged list should change nothing\nonce %v\n twice %v", merged, again)
			}
		})
	}
}

// The flags the operator owns are refused in the Pod template instead of
// being overridden or dropped, in both `--flag value` and `--flag=value`
// forms, and the error names the offending flag.
func TestOverlayTemplateRefusesProtectedEtcdArgs(t *testing.T) {
	flags := []string{
		"--name", "--data-dir", "--listen-peer-urls", "--listen-client-urls",
		"--initial-advertise-peer-urls", "--advertise-client-urls", "--initial-cluster",
		"--initial-cluster-token", "--initial-cluster-state", "--cert-file", "--key-file",
		"--trusted-ca-file", "--peer-cert-file", "--peer-key-file", "--peer-trusted-ca-file",
		"--client-cert-auth", "--peer-client-cert-auth",
	}
	for _, flag := range flags {
		single := "-" + strings.TrimPrefix(flag, "--")
		for _, args := range [][]string{
			{flag, "value"}, {flag + "=value"}, {flag},
			{single, "value"}, {single + "=value"}, {single},
		} {
			t.Run(strings.Join(args, " "), func(t *testing.T) {
				cluster := testCluster()
				cluster.Spec.PodTemplate.Spec.Containers[0].Args = args
				if _, err := EffectiveTemplate(cluster); err == nil {
					t.Fatalf("the template setting %s should be refused", flag)
				} else if !strings.Contains(err.Error(), flag) {
					t.Errorf("the refusal should name %s, got %v", flag, err)
				}
			})
		}
	}
}

// The etcd args of the cluster's Pod template are part of every member's
// effective args: the operator's defaults first, then the cluster template's
// args, then the member template's own args, which win when a flag is named
// twice.
func TestMemberTemplateMergesClusterArgsUnderMemberArgs(t *testing.T) {
	cluster := testCluster()
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{
		"--quota-backend-bytes", "1024",
		"--feature-gates=Cluster=true",
	}
	own := testPodTemplate()
	own.Spec.Containers[0].Args = []string{"--quota-backend-bytes=512", "--logger", "zap"}
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: MemberName(cluster, 0), Namespace: cluster.Namespace, UID: types.UID("66666666-6666-6666-6666-666666666666")},
		Spec:       etcdv1alpha1.EtcdMemberSpec{PodTemplate: own},
	}
	template, err := effectiveMemberTemplate(cluster, member, own)
	if err != nil {
		t.Fatalf("overlaying the member template: %v", err)
	}
	args := template.Spec.Containers[0].Args
	joined := " " + strings.Join(args, " ") + " "
	for _, want := range []string{
		" --name $(POD_NAME) ", " --quota-backend-bytes=512 ",
		" --feature-gates=Cluster=true ", " --logger zap ",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("the member's etcd args should carry %q, got %v", strings.TrimSpace(want), args)
		}
	}
	for _, unwanted := range []string{" --quota-backend-bytes 1024 ", " --quota-backend-bytes 2147483648 "} {
		if strings.Contains(joined, unwanted) {
			t.Errorf("the member's --quota-backend-bytes should replace the cluster and operator values, got %v", args)
		}
	}
	clusterFlag, memberFlag := slices.Index(args, "--feature-gates=Cluster=true"), slices.Index(args, "--logger")
	if clusterFlag < 0 || memberFlag < 0 || clusterFlag > memberFlag {
		t.Errorf("the cluster's args should come before the member's own args, got %v", args)
	}
	if got := own.Spec.Containers[0].Args; !slices.Equal(got, []string{"--quota-backend-bytes=512", "--logger", "zap"}) {
		t.Errorf("the member's template should not be modified, got %v", got)
	}
}

// Flags outside the protected list merge and pass through unchanged: no
// per-version allowlist.
func TestOverlayTemplateAllowsUnprotectedEtcdArgs(t *testing.T) {
	cluster := testCluster()
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{
		"--feature-gates=Example=true",
		"--experimental-initial-corrupt-check",
		"--quota-backend-bytes", "1024",
	}
	template := mustTemplate(t, cluster)
	joined := strings.Join(template.Spec.Containers[0].Args, " ")
	for _, want := range []string{"--feature-gates=Example=true", "--experimental-initial-corrupt-check", "--quota-backend-bytes 1024"} {
		if !strings.Contains(joined, want) {
			t.Errorf("the etcd args should carry %q, got %v", want, template.Spec.Containers[0].Args)
		}
	}
}

// Merging the operator's arguments over an already merged list leaves it
// alone for any shape of user arguments.
func TestMergeArgsIsIdempotent(t *testing.T) {
	for _, user := range [][]string{
		{"--quota-backend-bytes", "1024", "--feature-gates=A=true"},
		{"--quota-backend-bytes=1024", "--auto-compaction-retention=10m"},
		{"--logger", "zap", "--logger", "json"},
		{"-quota-backend-bytes", "1024", "-logger", "zap"},
		{"--logger", "zap", "--feature-gates=A=true", "--logger", "json"},
		{"stray", "--experimental-x"},
		{"--experimental-x", "stray", "--quota-backend-bytes", "1"},
		{"--listen-metrics-urls"},
		{"--quota-backend-bytes", "1", "--quota-backend-bytes", "2"},
	} {
		once := argmerge.Merge(etcdArgs(), user)
		if twice := argmerge.Merge(etcdArgs(), once); !slices.Equal(twice, once) {
			t.Errorf("merging %v over the operator's args should be idempotent\nonce %v\n twice %v", user, once, twice)
		}
	}
}

func TestTrustedCAConfigMapHoldsTheBundle(t *testing.T) {
	configMap, err := TrustedCAConfigMap(testCluster(), testScheme, []byte("-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----\n"))
	if err != nil {
		t.Fatalf("building the trust bundle ConfigMap: %v", err)
	}
	if configMap.Name != "events-trusted-ca" || configMap.Namespace != "etcd-system" ||
		string(configMap.Data["ca.crt"]) != "-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----\n" {
		t.Errorf("the ConfigMap events-trusted-ca should hold the bundle under ca.crt, got %+v", configMap)
	}
	if owner := metav1.GetControllerOf(configMap); owner == nil || owner.UID != testCluster().UID {
		t.Errorf("the trust bundle ConfigMap should be controlled by the EtcdCluster, got %+v", owner)
	}

	withOwn, err := TrustedCAConfigMapWithOwn(testCluster(), testScheme, []byte("bundle"), []byte("own"))
	if err != nil {
		t.Fatalf("building the trust bundle ConfigMap with the own CA: %v", err)
	}
	if diff := cmp.Diff(map[string]string{"ca.crt": "bundle", etcdv1alpha1.EtcdOwnCAKey: "own"}, withOwn.Data); diff != "" {
		t.Errorf("the ConfigMap should hold the bundle under ca.crt and the own CA under own.crt, diff (-want +got):\n%s", diff)
	}
	if etcdv1alpha1.EtcdOwnCAKey != "own.crt" || withOwn.Data["own.crt"] != "own" {
		t.Errorf("the own CA should be under own.crt, got %v", withOwn.Data)
	}
}

// A member adds its identity to the template: the cluster it joins is itself
// alone when it forms the cluster, and everyone etcd lists when it joins;
// its Pod has the name and the domain of the headless Service, and its data comes
// from its claim.
func TestPodMemberCarriesItsIdentity(t *testing.T) {
	cluster := testCluster()
	cluster.UID = types.UID("22222222-2222-2222-2222-222222222222")
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: MemberName(cluster, 0), Namespace: cluster.Namespace, UID: types.UID("33333333-3333-3333-3333-333333333333")},
		Spec:       etcdv1alpha1.EtcdMemberSpec{PodTemplate: mustTemplate(t, cluster)},
	}
	others := []Member{
		{ID: 1, Name: MemberName(cluster, 1), PeerURL: PeerURL(cluster, MemberName(cluster, 1)), Ready: true, Leader: true},
		{ID: 2, Name: MemberName(cluster, 2), PeerURL: PeerURL(cluster, MemberName(cluster, 2))},
	}
	state := testPodState(t, cluster, member, "hash-a")
	first, err := MemberPod(cluster, member, state, PodSpec{Bootstrap: true, Members: others, Role: etcdv1alpha1.EtcdRoleVoter}, testScheme)
	if err != nil {
		t.Fatalf("building the Pod of the first member: %v", err)
	}
	joining, err := MemberPod(cluster, member, state, PodSpec{Bootstrap: false, Members: others, Role: etcdv1alpha1.EtcdRoleLearner}, testScheme)
	if err != nil {
		t.Fatalf("building the Pod of a joining member: %v", err)
	}
	if member.Name != "events-0" || first.Name != "events-0" || first.Namespace != "etcd-system" {
		t.Errorf("member 0 should be called events-0, got member %q and Pod %s/%s", member.Name, first.Namespace, first.Name)
	}
	if first.Spec.Hostname != "events-0" || first.Spec.Subdomain != "events" {
		t.Errorf("the Pod should be named events-0 under the headless Service, got hostname %q and subdomain %q", first.Spec.Hostname, first.Spec.Subdomain)
	}
	token := "etcd-system-events-22222222-2222-2222-2222-222222222222"
	for pod, want := range map[*corev1.Pod]string{
		first:   "events-0=https://events-0.events.etcd-system.svc:2380",
		joining: "events-0=https://events-0.events.etcd-system.svc:2380,events-1=https://events-1.events.etcd-system.svc:2380,events-2=https://events-2.events.etcd-system.svc:2380",
	} {
		env := map[string]string{}
		for _, variable := range pod.Spec.Containers[0].Env {
			env[variable.Name] = variable.Value
		}
		if env["POD_NAME"] != "events-0" || env["PEER_URL"] != "https://events-0.events.etcd-system.svc:2380" ||
			env["CLIENT_URL"] != "https://events-0.events.etcd-system.svc:2379" {
			t.Errorf("the identity should name the member and where it is reached, got %v", env)
		}
		if env["INITIAL_CLUSTER"] != want {
			t.Errorf("the member should join %q, got %q", want, env["INITIAL_CLUSTER"])
		}
		if env["INITIAL_CLUSTER_TOKEN"] != token {
			t.Errorf("the bootstrap token should be <namespace>-<name>-<uid> %q, got %q", token, env["INITIAL_CLUSTER_TOKEN"])
		}
		if pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] != state.PodHash || pod.Labels[etcdv1alpha1.EtcdMemberLabel] != "events-0" ||
			pod.Labels[etcdv1alpha1.EtcdClusterLabel] != "events" {
			t.Errorf("the Pod should carry its template hash, member and cluster labels, got %v and %v", pod.Annotations, pod.Labels)
		}
		var data *corev1.Volume
		for i := range pod.Spec.Volumes {
			if pod.Spec.Volumes[i].Name == "data" {
				data = &pod.Spec.Volumes[i]
			}
		}
		if data == nil || data.PersistentVolumeClaim == nil || data.PersistentVolumeClaim.ClaimName != "data-events-0" {
			t.Errorf("the data of the member should come from its claim, got %+v", data)
		}
		if owner := metav1.GetControllerOf(pod); owner == nil || owner.Kind != "EtcdMember" || owner.UID != member.UID {
			t.Errorf("the Pod should be controlled by its EtcdMember, got %+v", owner)
		}
		if len(pod.Spec.InitContainers) != 0 {
			t.Errorf("a member without Restore should have no init containers, got %+v", pod.Spec.InitContainers)
		}
	}
	if first.Labels[etcdv1alpha1.EtcdMemberRoleLabel] != etcdv1alpha1.EtcdRoleVoter {
		t.Errorf("the first member's Pod should be labelled a voter, got %q", first.Labels[etcdv1alpha1.EtcdMemberRoleLabel])
	}
	if joining.Labels[etcdv1alpha1.EtcdMemberRoleLabel] != etcdv1alpha1.EtcdRoleLearner {
		t.Errorf("the joining member's Pod should be labelled a learner, got %q", joining.Labels[etcdv1alpha1.EtcdMemberRoleLabel])
	}
	if state := envOf(first, "INITIAL_CLUSTER_STATE"); state != "new" {
		t.Errorf("the first member should form the cluster, got state %q", state)
	}
	if state := envOf(joining, "INITIAL_CLUSTER_STATE"); state != "existing" {
		t.Errorf("a joining member should join the cluster, got state %q", state)
	}

	claim, err := MemberClaim(cluster, member, cluster.Spec.VolumeClaimTemplates[0], testScheme)
	if err != nil {
		t.Fatalf("building the claim of the member: %v", err)
	}
	if claim.Name != "data-events-0" || claim.Namespace != "etcd-system" ||
		claim.Spec.Resources.Requests[corev1.ResourceStorage] != resource.MustParse("1Gi") ||
		claim.Spec.StorageClassName != nil || !slices.Contains(claim.Spec.AccessModes, corev1.ReadWriteOnce) {
		t.Errorf("the claim should be data-events-0 of 1Gi from the default StorageClass, got %+v", claim)
	}
	if claim.Labels[etcdv1alpha1.EtcdClusterLabel] != "events" || claim.Labels[etcdv1alpha1.EtcdMemberLabel] != "events-0" {
		t.Errorf("the claim should carry the cluster and member labels, got %v", claim.Labels)
	}
	if owner := metav1.GetControllerOf(claim); owner == nil || owner.UID != member.UID {
		t.Errorf("the claim should be controlled by its EtcdMember, got %+v", owner)
	}
	custom := testCluster()
	custom.Spec.VolumeClaimTemplates[0].Spec.StorageClassName = ptr.To("fast")
	claim, err = MemberClaim(custom, member, custom.Spec.VolumeClaimTemplates[0], testScheme)
	if err != nil {
		t.Fatalf("building the claim with a StorageClass: %v", err)
	}
	if claim.Spec.StorageClassName == nil || *claim.Spec.StorageClassName != "fast" {
		t.Errorf("the claim should ask for the StorageClass of its template, got %v", claim.Spec.StorageClassName)
	}
	member.UID = ""
	if _, err := MemberClaim(cluster, member, cluster.Spec.VolumeClaimTemplates[0], testScheme); err == nil || !strings.Contains(err.Error(), "no UID") {
		t.Errorf("a UID-less EtcdMember should be refused, got %v", err)
	}
}

// The Pod of a member is built from its own spec template, and runs the
// etcd repository and version of the cluster whatever image the template
// names; a member without a template has no Pod.
func TestMemberPodIsBuiltFromTheMemberSpecTemplate(t *testing.T) {
	cluster := testCluster()
	cluster.Spec.Version = "3.7.1"
	own := testPodTemplate()
	own.Spec.Containers[0].Image = "example.com/etcd:9.9.9"
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: MemberName(cluster, 0), Namespace: cluster.Namespace, UID: types.UID("55555555-5555-5555-5555-555555555555")},
		Spec:       etcdv1alpha1.EtcdMemberSpec{PodTemplate: own},
	}
	pod, err := MemberPod(cluster, member, testPodState(t, cluster, member, "hash-a"), PodSpec{Bootstrap: true, Role: etcdv1alpha1.EtcdRoleVoter}, testScheme)
	if err != nil {
		t.Fatalf("building the Pod: %v", err)
	}
	if pod.Spec.Containers[0].Image != Image(cluster.Spec.Repository, "3.7.1") {
		t.Errorf("the Pod should run the image of the repository and version of the cluster, got %s", pod.Spec.Containers[0].Image)
	}
	member.Spec.PodTemplate = nil
	if _, err := effectiveMemberTemplate(cluster, member, member.Spec.PodTemplate); err == nil {
		t.Error("a member without a template should not get a Pod state")
	}
	member.Spec.PodTemplate = testPodTemplate()
	member.Spec.PodTemplate.Spec.Containers[0].Name = "sidecar"
	if _, err := effectiveMemberTemplate(cluster, member, member.Spec.PodTemplate); err == nil {
		t.Error("a member whose template has no etcd container should not get a Pod state")
	}
}

// The seed member of a cluster bootstrapped from a snapshot gets the two
// restore init containers, the volumes they mount and the arguments that
// name the snapshot object and the seed's identity; no member gets them
// when Restore is nil or partial (optional endpoint and CA Secret left out).
func TestPodRestoreInitContainers(t *testing.T) {
	cluster := testCluster()
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: MemberName(cluster, 0), Namespace: cluster.Namespace, UID: types.UID("44444444-4444-4444-4444-444444444444")},
		Spec:       etcdv1alpha1.EtcdMemberSpec{PodTemplate: mustTemplate(t, cluster)},
	}
	restore := &SeedRestore{
		AgentImage:   "ghcr.io/crochee/etcd-operator:test",
		SecretName:   "snapshot-credentials",
		CASecretName: "snapshot-ca",
		Bucket:       "backups",
		Key:          "clusters/events/snapshot.db",
		Endpoint:     "https://s3.example.test",
		Region:       "us-east-1",
		Token:        "restore-token",
	}
	pod, err := MemberPod(cluster, member, testPodState(t, cluster, member, "hash-r"), PodSpec{
		Bootstrap: true, Role: etcdv1alpha1.EtcdRoleVoter, Restore: restore,
	}, testScheme)
	if err != nil {
		t.Fatalf("building the seed Pod with restore: %v", err)
	}
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Error("the restore init containers should run without a service account token")
	}
	if len(pod.Spec.InitContainers) != 2 {
		t.Fatalf("two init containers should be prepended, got %+v", pod.Spec.InitContainers)
	}
	install, restoreContainer := pod.Spec.InitContainers[0], pod.Spec.InitContainers[1]
	if install.Name != "install-tools" {
		t.Errorf("the first init container should be install-tools, got %q", install.Name)
	}
	if install.Image != restore.AgentImage {
		t.Errorf("install-tools should run the agent image %q, got %q", restore.AgentImage, install.Image)
	}
	if diff := cmp.Diff([]string{"/etcd-operator", "copy-self", "/tools/etcd-operator"}, install.Command); diff != "" {
		t.Errorf("install-tools should copy the operator binary, diff (-want +got):\n%s", diff)
	}
	if len(install.VolumeMounts) != 1 || install.VolumeMounts[0].Name != toolsVolume || install.VolumeMounts[0].MountPath != "/tools" {
		t.Errorf("install-tools should mount the tools emptyDir at /tools, got %+v", install.VolumeMounts)
	}
	assertLeastPrivilege(t, install.SecurityContext)

	peerURL := PeerURL(cluster, "events-0")
	if restoreContainer.Name != "restore" {
		t.Errorf("the second init container should be restore, got %q", restoreContainer.Name)
	}
	if restoreContainer.Image != Image(cluster.Spec.Repository, cluster.Spec.Version) {
		t.Errorf("restore should run in the etcd image %q, got %q", Image(cluster.Spec.Repository, cluster.Spec.Version), restoreContainer.Image)
	}
	if diff := cmp.Diff([]string{"/tools/etcd-operator", "snapshot-restore"}, restoreContainer.Command); diff != "" {
		t.Errorf("restore should run snapshot-restore from the shared tools dir, diff (-want +got):\n%s", diff)
	}
	wantArgs := []string{
		"--data-dir=/var/lib/etcd",
		"--snapshot-dir=/snapshot",
		"--name=events-0",
		"--initial-cluster=events-0=" + peerURL,
		"--initial-cluster-token=restore-token",
		"--initial-advertise-peer-urls=" + peerURL,
		"--bucket=backups",
		"--key=clusters/events/snapshot.db",
		"--region=us-east-1",
		"--credentials-dir=/etc/etcd-snapshot",
		"--endpoint=https://s3.example.test",
		"--ca-cert=/etc/etcd-snapshot-ca/ca.crt",
	}
	if diff := cmp.Diff(wantArgs, restoreContainer.Args); diff != "" {
		t.Errorf("restore args, diff (-want +got):\n%s", diff)
	}
	wantMounts := []corev1.VolumeMount{
		{Name: toolsVolume, MountPath: "/tools"},
		{Name: snapshotVolume, MountPath: "/snapshot"},
		{Name: dataVolume, MountPath: "/var/lib/etcd"},
		{Name: snapshotCredentialsVolume, MountPath: "/etc/etcd-snapshot", ReadOnly: true},
		{Name: snapshotCAVolume, MountPath: "/etc/etcd-snapshot-ca", ReadOnly: true},
	}
	if diff := cmp.Diff(wantMounts, restoreContainer.VolumeMounts); diff != "" {
		t.Errorf("restore mounts, diff (-want +got):\n%s", diff)
	}
	assertLeastPrivilege(t, restoreContainer.SecurityContext)
	checkRestoreVolumes(t, pod, "snapshot-credentials", "snapshot-ca")
	if dataVolumeOf(t, pod) == nil {
		t.Error("the restore seed should still mount its data claim")
	}

	withoutOptional := *restore
	withoutOptional.Endpoint, withoutOptional.CASecretName = "", ""
	partial, err := MemberPod(cluster, member, testPodState(t, cluster, member, "hash-r"), PodSpec{
		Bootstrap: true, Role: etcdv1alpha1.EtcdRoleVoter, Restore: &withoutOptional,
	}, testScheme)
	if err != nil {
		t.Fatalf("building the seed Pod with a partial restore spec: %v", err)
	}
	if len(partial.Spec.InitContainers) != 2 {
		t.Fatalf("two init containers should be prepended, got %+v", partial.Spec.InitContainers)
	}
	partialArgs := partial.Spec.InitContainers[1].Args
	for _, arg := range partialArgs {
		if strings.HasPrefix(arg, "--endpoint=") || strings.HasPrefix(arg, "--ca-cert=") {
			t.Errorf("restore without endpoint or CA Secret should not take %q, got %v", arg, partialArgs)
		}
	}
	if len(partial.Spec.InitContainers[1].VolumeMounts) != 4 {
		t.Errorf("restore without a CA Secret should mount four volumes, got %+v", partial.Spec.InitContainers[1].VolumeMounts)
	}
	if volumeOf(partial, snapshotCAVolume) != nil {
		t.Errorf("restore without a CA Secret should not declare the CA Secret volume, got %+v", volumeOf(partial, snapshotCAVolume))
	}

	plain, err := MemberPod(cluster, member, testPodState(t, cluster, member, "hash-p"), PodSpec{
		Bootstrap: true, Role: etcdv1alpha1.EtcdRoleVoter,
	}, testScheme)
	if err != nil {
		t.Fatalf("building the seed Pod without restore: %v", err)
	}
	if len(plain.Spec.InitContainers) != 0 {
		t.Errorf("a member without Restore should have no init containers, got %+v", plain.Spec.InitContainers)
	}
	for _, name := range []string{toolsVolume, snapshotVolume, snapshotCredentialsVolume, snapshotCAVolume} {
		if volumeOf(plain, name) != nil {
			t.Errorf("a member without Restore should not declare the %s volume", name)
		}
	}
}

// The state of a member Pod carries two hashes: the Pod hash covers the
// effective template, the certificate Secrets it mounts and the trust bundle
// by their bytes; the template hash covers the template alone, so a renewed
// certificate changes the first and not the second.
func TestMemberPodStateHashesTheTemplateAndTheCertificates(t *testing.T) {
	cluster := testCluster()
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: MemberName(cluster, 0), Namespace: cluster.Namespace},
		Spec:       etcdv1alpha1.EtcdMemberSpec{PodTemplate: testPodTemplate()},
	}
	bundle := map[string]string{"ca.crt": "the-ca"}
	stateOf := func(secrets map[string]*corev1.Secret, trustBundle map[string]string) memberPodState {
		t.Helper()
		state, err := memberPodStateOf(cluster, member, member.Spec.PodTemplate, secrets, trustBundle)
		if err != nil {
			t.Fatalf("rendering the Pod state of member %s: %v", member.Name, err)
		}
		return state
	}
	first := stateOf(certificateSecrets(), bundle)
	if again := stateOf(certificateSecrets(), bundle); again.PodHash != first.PodHash || again.TemplateHash != first.TemplateHash {
		t.Error("the same template, the same Secrets and the same bundle should hash the same")
	}
	if len(first.PodHash) != 64 || len(first.TemplateHash) != 64 {
		t.Errorf("both hashes should be the hex of a sha256, got %q and %q", first.PodHash, first.TemplateHash)
	}
	if first.PodHash == first.TemplateHash {
		t.Error("the Pod hash covers the certificate Secrets: with Secrets it should differ from the template hash")
	}
	renewed := certificateSecrets()
	renewed["events-peer"].Data["tls.crt"] = []byte("peer-renewed.crt")
	afterRenewal := stateOf(renewed, bundle)
	if afterRenewal.PodHash == first.PodHash {
		t.Error("a renewed certificate should change the Pod hash")
	}
	if afterRenewal.TemplateHash != first.TemplateHash {
		t.Error("a renewed certificate is not a template change: the template hash should stay the same")
	}
	same := certificateSecrets()
	same["events-peer"].ResourceVersion = "99"
	if stateOf(same, bundle).PodHash != first.PodHash {
		t.Error("a change of nothing but the resourceVersion should not change the Pod hash")
	}
	if changed := stateOf(certificateSecrets(), map[string]string{"ca.crt": "the-ca\nand-another"}); changed.PodHash == first.PodHash {
		t.Error("a changed trust bundle should change the Pod hash, so the members roll")
	} else if changed.TemplateHash != first.TemplateHash {
		t.Error("the trust bundle is not part of the template: the template hash should stay the same")
	}
	editedCluster := testCluster()
	editedCluster.Spec.Version = "3.7.1"
	edited := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: MemberName(editedCluster, 0), Namespace: editedCluster.Namespace},
		Spec:       etcdv1alpha1.EtcdMemberSpec{PodTemplate: testPodTemplate()},
	}
	editedState, err := memberPodStateOf(editedCluster, edited, edited.Spec.PodTemplate, certificateSecrets(), bundle)
	if err != nil {
		t.Fatalf("rendering the Pod state of the edited template: %v", err)
	}
	if editedState.PodHash == first.PodHash || editedState.TemplateHash == first.TemplateHash {
		t.Error("an edited template should change both hashes")
	}
}

// The status tells a client where the cluster is: the client URL of each
// member, by name.
func TestEndpointURLs(t *testing.T) {
	cluster := testCluster()
	want := []string{
		"https://events-0.events.etcd-system.svc:2379",
		"https://events-1.events.etcd-system.svc:2379",
		"https://events-2.events.etcd-system.svc:2379",
	}
	if diff := cmp.Diff(want, EndpointURLs(cluster, []string{"events-2", "events-0", "events-1"})); diff != "" {
		t.Errorf("the endpoints should be the client URL of each member, sorted by name, diff (-want +got):\n%s", diff)
	}
	if got := EndpointURLs(cluster, nil); len(got) != 0 {
		t.Errorf("a cluster without members has no endpoint, got %v", got)
	}
}

// The trust bundle is the EtcdCluster's own CA followed by the extra client
// CAs, sorted and distinct, so that a pass renders the same bytes however
// the client CAs are listed.
func TestTrustedCABundleIsTheOwnCAAndTheClientCAsSorted(t *testing.T) {
	clientCAs := [][]byte{[]byte("client-ca-b"), []byte("client-ca-a"), []byte("client-ca-b"), []byte("own-ca")}
	if diff := cmp.Diff("own-ca\nclient-ca-a\nclient-ca-b\n", string(TrustedCABundle([]byte("own-ca\n"), clientCAs))); diff != "" {
		t.Errorf("the trust bundle, diff (-want +got):\n%s", diff)
	}
	if got := string(TrustedCABundle([]byte("own-ca"), nil)); got != "own-ca\n" {
		t.Errorf("a bundle without clients should hold the own CA, got %q", got)
	}
	if got := TrustedCABundle(nil, nil); got != nil {
		t.Errorf("an empty bundle should be nil, got %q", got)
	}
}

// The PDB selects the voter Pods of the cluster and lets no disruption take
// the answering voters below a majority of the larger of the live voters and
// the desired replicas: 1/3/5/7 members, and a scale-up under way.
func TestPDBSelectsVoterPodsAndKeepsQuorum(t *testing.T) {
	for _, tc := range []struct {
		name             string
		live, desired    int
		wantMinAvailable int
	}{
		{"one member", 1, 1, 1},
		{"three members", 3, 3, 2},
		{"five members", 5, 5, 3},
		{"seven members", 7, 7, 4},
		{"scale-up in progress: desired decides", 1, 3, 2},
		{"scale-up to five", 3, 5, 3},
		{"scale-down in progress: live voters decide", 5, 3, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pdb, err := PDB(testCluster(), tc.live, tc.desired, testScheme)
			if err != nil {
				t.Fatalf("building the PDB: %v", err)
			}
			if pdb.Name != "events" || pdb.Namespace != "etcd-system" {
				t.Errorf("the PDB should be events in etcd-system, got %s/%s", pdb.Namespace, pdb.Name)
			}
			if pdb.Labels[etcdv1alpha1.EtcdClusterLabel] != "events" {
				t.Errorf("the PDB should carry the cluster label, got %v", pdb.Labels)
			}
			wantSelector := map[string]string{
				etcdv1alpha1.EtcdClusterLabel:    "events",
				etcdv1alpha1.EtcdMemberRoleLabel: etcdv1alpha1.EtcdRoleVoter,
			}
			if pdb.Spec.Selector == nil {
				t.Fatal("the PDB should select the voter Pods")
			}
			if diff := cmp.Diff(wantSelector, pdb.Spec.Selector.MatchLabels); diff != "" {
				t.Errorf("the PDB selector, diff (-want +got):\n%s", diff)
			}
			if pdb.Spec.MinAvailable == nil {
				t.Fatal("the PDB should set minAvailable")
			}
			if got := pdb.Spec.MinAvailable.IntValue(); got != tc.wantMinAvailable {
				t.Errorf("minAvailable for %d live voters and %d desired replicas should be %d, got %d",
					tc.live, tc.desired, tc.wantMinAvailable, got)
			}
			if owner := metav1.GetControllerOf(pdb); owner == nil || owner.Kind != "EtcdCluster" || owner.UID != testCluster().UID {
				t.Errorf("the PDB should be controlled by the EtcdCluster, got %+v", owner)
			}
		})
	}
}

// assertLeastPrivilege checks the security context every container of a
// member Pod runs with.
func assertLeastPrivilege(t *testing.T, sc *corev1.SecurityContext) {
	t.Helper()
	if sc == nil {
		t.Fatal("the container should have a security context")
	}
	if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
		t.Error("the container should not allow privilege escalation")
	}
	if sc.Capabilities == nil || !slices.Contains(sc.Capabilities.Drop, corev1.Capability("ALL")) {
		t.Errorf("the container should drop ALL capabilities, got %+v", sc.Capabilities)
	}
	if sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem {
		t.Error("the container should run with a read-only root filesystem")
	}
}

func checkRestoreVolumes(t *testing.T, pod *corev1.Pod, credentialsSecret, caSecret string) {
	t.Helper()
	if v := volumeOf(pod, toolsVolume); v == nil || v.EmptyDir == nil {
		t.Errorf("the Pod should declare the tools emptyDir, got %+v", v)
	}
	if v := volumeOf(pod, snapshotVolume); v == nil || v.EmptyDir == nil {
		t.Errorf("the Pod should declare the snapshot emptyDir, got %+v", v)
	}
	if v := volumeOf(pod, snapshotCredentialsVolume); v == nil || v.Secret == nil || v.Secret.SecretName != credentialsSecret {
		t.Errorf("the Pod should declare the credentials Secret %q, got %+v", credentialsSecret, v)
	}
	if v := volumeOf(pod, snapshotCAVolume); v == nil || v.Secret == nil || v.Secret.SecretName != caSecret {
		t.Errorf("the Pod should declare the CA Secret %q, got %+v", caSecret, v)
	}
}

func volumeOf(pod *corev1.Pod, name string) *corev1.Volume {
	for i := range pod.Spec.Volumes {
		if pod.Spec.Volumes[i].Name == name {
			return &pod.Spec.Volumes[i]
		}
	}
	return nil
}

func dataVolumeOf(t *testing.T, pod *corev1.Pod) *corev1.Volume {
	t.Helper()
	v := volumeOf(pod, dataVolume)
	if v == nil || v.PersistentVolumeClaim == nil {
		return nil
	}
	return v
}

// envOf returns the value of the environment variable of the etcd container.
func envOf(pod *corev1.Pod, name string) string {
	for _, variable := range pod.Spec.Containers[0].Env {
		if variable.Name == name {
			return variable.Value
		}
	}
	return ""
}
