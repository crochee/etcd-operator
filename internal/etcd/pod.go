package etcd

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// Where a member keeps its data and reads its certificates from, and the
// names of the volumes it mounts.
const (
	dataDir         = "/var/lib/etcd"
	certificatesDir = "/etc/etcd"
	dataVolume      = "data"

	// The two states a member starts in: it forms the cluster, or joins it.
	initialStateNew      = "new"
	initialStateExisting = "existing"
)

// The names under which a member's environment carries its identity; the
// arguments of etcd read them.
const (
	envPodName             = "POD_NAME"
	envPeerURL             = "PEER_URL"
	envClientURL           = "CLIENT_URL"
	envInitialCluster      = "INITIAL_CLUSTER"
	envInitialState        = "INITIAL_CLUSTER_STATE"
	envInitialClusterToken = "INITIAL_CLUSTER_TOKEN"
)

// The volumes and paths of the snapshot restore init containers, which only
// the seed member of an EtcdCluster bootstrapped from a snapshot mounts.
const (
	toolsVolume               = "tools"
	toolsDir                  = "/tools"
	snapshotVolume            = "snapshot"
	snapshotDir               = "/snapshot"
	snapshotCredentialsVolume = "snapshot-credentials"
	snapshotCredentialsDir    = "/etc/etcd-snapshot"
	snapshotCAVolume          = "snapshot-ca"
	snapshotCADir             = "/etc/etcd-snapshot-ca"
)

// PodSpec is what MemberPod adds to the Pod template of an EtcdCluster: the
// member's place in the cluster, the hash of what the Pod was made from, the
// role the Pod is labelled with, and the restore seed, when the member is the
// seed of a cluster bootstrapped from a snapshot.
type PodSpec struct {
	Template  *corev1.PodTemplateSpec
	Bootstrap bool
	Members   []Member
	Hash      string
	Role      string       // EtcdRoleVoter or EtcdRoleLearner
	Restore   *SeedRestore // non-nil only for the seed at bootstrap restore
}

// SeedRestore is what the restore init containers of the seed member need:
// the snapshot object in S3-compatible storage, the Secret holding the
// credentials, the optional Secret holding the CA the endpoint is verified
// with, and the initial-cluster token the restored member starts with.
type SeedRestore struct {
	AgentImage   string
	SecretName   string // credentials Secret: accessKeyID, secretAccessKey, optional sessionToken
	CASecretName string // optional: ca.crt
	Bucket       string
	Key          string
	Endpoint     string
	Region       string
	Token        string
}

// memberResources is what a member is asked for where the EtcdCluster leaves
// resources out: what etcd gets in the control plane of a Cluster.
func memberResources() corev1.ResourceRequirements {
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("100m"),
			corev1.ResourceMemory: resource.MustParse("256Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1000m"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		},
	}
}

// PodTemplate returns the Pod every member starts from, rendered from the
// spec of its EtcdCluster: the etcd container at the version of the spec,
// with its resources, and the certificates of the EtcdCluster mounted. A
// member adds its identity to it (MemberPod). Every client has to show a
// certificate the trust bundle knows from the first member on; whether the
// cluster knows the users behind the certificates is what AuthEnable decides.
func PodTemplate(cluster *etcdv1alpha1.EtcdCluster) *corev1.PodTemplateSpec {
	resources := cluster.Spec.Resources
	if len(resources.Limits) == 0 && len(resources.Requests) == 0 {
		resources = memberResources()
	}
	return &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			etcdv1alpha1.EtcdClusterLabel: cluster.Name,
			"app.kubernetes.io/name":      "etcd",
			"app.kubernetes.io/instance":  cluster.Name,
		}},
		Spec: corev1.PodSpec{
			// etcd talks to nobody of the Kubernetes API.
			AutomountServiceAccountToken: ptr.To(false),
			Containers:                   []corev1.Container{etcdContainer(cluster, resources)},
			Volumes:                      certificateVolumes(cluster),
			// Voters prefer different nodes: one node failure must not take
			// the quorum with it. Preferred, not required, so a small
			// cluster still schedules on fewer nodes.
			Affinity: &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
					Weight: 100,
					PodAffinityTerm: corev1.PodAffinityTerm{
						TopologyKey: corev1.LabelHostname,
						LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
							etcdv1alpha1.EtcdClusterLabel: cluster.Name,
						}},
					},
				}},
			}},
		},
	}
}

// certificateVolumes is what a member mounts besides its data: the Secrets
// cert-manager issues the peer, the server and the admin certificates into,
// and the trust bundle.
func certificateVolumes(cluster *etcdv1alpha1.EtcdCluster) []corev1.Volume {
	var volumes []corev1.Volume
	for _, role := range []string{"peer", "server", "admin"} {
		volumes = append(volumes, corev1.Volume{
			Name:         role,
			VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: cluster.Name + "-" + role}},
		})
	}
	return append(volumes, corev1.Volume{
		Name: "ca",
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: trustedCAName(cluster)}},
		},
	})
}

// etcdContainer is the etcd member of the Pod: listening on every address for
// peers and clients over TLS, admitting only the clients the trust bundle
// knows, and joined to the cluster its environment names. It runs with the
// least the image allows: the image has no entrypoint, so the binary is
// named, and its user is root, but with no capability and nothing writable
// but the data directory.
func etcdContainer(cluster *etcdv1alpha1.EtcdCluster, resources corev1.ResourceRequirements) corev1.Container {
	return corev1.Container{
		Name:    "etcd",
		Image:   Image(cluster.Spec.Version),
		Command: []string{"/usr/local/bin/etcd"},
		Args: []string{
			"--name", "$(" + envPodName + ")",
			"--data-dir", dataDir,
			"--listen-peer-urls", fmt.Sprintf("https://0.0.0.0:%d", peerPort),
			"--initial-advertise-peer-urls", "$(" + envPeerURL + ")",
			// Every address, the loopback the probes use included: etcd cannot
			// listen on 0.0.0.0 and 127.0.0.1 on one port, the second bind
			// fails with address already in use.
			"--listen-client-urls", fmt.Sprintf("https://0.0.0.0:%d", clientPort),
			"--advertise-client-urls", "$(" + envClientURL + ")",
			"--initial-cluster", "$(" + envInitialCluster + ")",
			"--initial-cluster-token", "$(" + envInitialClusterToken + ")",
			"--initial-cluster-state", "$(" + envInitialState + ")",
			"--client-cert-auth",
			"--trusted-ca-file", certificatesDir + "/ca/ca.crt",
			"--cert-file", certificatesDir + "/server/tls.crt",
			"--key-file", certificatesDir + "/server/tls.key",
			"--peer-client-cert-auth",
			"--peer-trusted-ca-file", certificatesDir + "/ca/ca.crt",
			"--peer-cert-file", certificatesDir + "/peer/tls.crt",
			"--peer-key-file", certificatesDir + "/peer/tls.key",
			"--auto-compaction-mode", "periodic",
			"--auto-compaction-retention", "1h",
			"--quota-backend-bytes", "2147483648",
			"--listen-metrics-urls", "http://0.0.0.0:2381",
		},
		Env: []corev1.EnvVar{{Name: "ETCDCTL_API", Value: "3"}},
		VolumeMounts: []corev1.VolumeMount{
			{Name: "peer", MountPath: certificatesDir + "/peer", ReadOnly: true},
			{Name: "server", MountPath: certificatesDir + "/server", ReadOnly: true},
			{Name: "admin", MountPath: certificatesDir + "/admin", ReadOnly: true},
			{Name: "ca", MountPath: certificatesDir + "/ca", ReadOnly: true},
			{Name: dataVolume, MountPath: dataDir},
		},
		Resources: resources,
		// Liveness asks the member for its status, which a member waiting for
		// its peers answers too: the cluster is not formed yet, and restarting
		// the member would not form it. Readiness asks for its health, which
		// needs a leader: only a member of a formed cluster takes traffic.
		// The probe is an etcdctl exec: on a loaded node it needs room. The
		// command bounds itself, and the probe waits past that before it
		// counts a timeout — a member whose probe is slow is no member to
		// kill, the cluster loses its quorum with it and the apiserver its
		// etcd for as long as the member takes to come back.
		LivenessProbe: &corev1.Probe{
			Exec:           &corev1.ExecAction{Command: etcdctl("--command-timeout=5s", "endpoint", "status")},
			TimeoutSeconds: 10, PeriodSeconds: 15, FailureThreshold: 3,
		},
		ReadinessProbe: &corev1.Probe{
			Exec:           &corev1.ExecAction{Command: etcdctl("--command-timeout=5s", "endpoint", "health")},
			TimeoutSeconds: 10, PeriodSeconds: 10, FailureThreshold: 3,
		},
		SecurityContext: leastPrivilegeSecurityContext(),
	}
}

// leastPrivilegeSecurityContext is what every container of a member Pod
// runs with: no capability, no privilege escalation and a read-only root
// filesystem. etcd needs only its data directory writable.
func leastPrivilegeSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr.To(false),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		ReadOnlyRootFilesystem:   ptr.To(true),
	}
}

// etcdctl is etcdctl asking the member it runs in on its loopback address,
// authenticating with the admin certificate: once the cluster authenticates
// its clients, that is the identity with the root role.
func etcdctl(args ...string) []string {
	return append([]string{
		"etcdctl", "--endpoints", fmt.Sprintf("https://127.0.0.1:%d", clientPort),
		"--cacert", certificatesDir + "/ca/ca.crt",
		"--cert", certificatesDir + "/admin/tls.crt",
		"--key", certificatesDir + "/admin/tls.key",
	}, args...)
}

// encodePodTemplate returns the template as the Pod template ConfigMap holds it.
func encodePodTemplate(template *corev1.PodTemplateSpec) (string, error) {
	encoded, err := json.Marshal(template)
	if err != nil {
		return "", fmt.Errorf("encoding the Pod template: %w", err)
	}
	return string(encoded), nil
}

// decodePodTemplate returns the template the Pod template ConfigMap holds.
func decodePodTemplate(encoded string) (*corev1.PodTemplateSpec, error) {
	var template corev1.PodTemplateSpec
	if err := json.Unmarshal([]byte(encoded), &template); err != nil {
		return nil, fmt.Errorf("decoding the Pod template: %w", err)
	}
	return &template, nil
}

// identityEnv is what a member adds to the Pod template: its name, where the
// others reach it, and the cluster it starts in. A member that forms the
// cluster is alone in it; one that joins lists every member etcd knows,
// itself among them. The token is the namespace, name and UID of the
// EtcdCluster, which makes the cluster the only one these members can ever
// have formed together.
func identityEnv(cluster *etcdv1alpha1.EtcdCluster, member string, bootstrap bool, members []Member) []corev1.EnvVar {
	state, initial := initialStateExisting, initialCluster(cluster, member, members)
	if bootstrap {
		state, initial = initialStateNew, member+"="+PeerURL(cluster, member)
	}
	return []corev1.EnvVar{
		{Name: envPodName, Value: member},
		{Name: envPeerURL, Value: PeerURL(cluster, member)},
		{Name: envClientURL, Value: ClientURL(cluster, member)},
		{Name: envInitialCluster, Value: initial},
		{Name: envInitialState, Value: state},
		{Name: envInitialClusterToken, Value: MemberToken(cluster)},
	}
}

// initialCluster is the --initial-cluster of a member that joins: every
// member etcd lists, the member itself included, each by name and peer URL,
// in the order of the names.
func initialCluster(cluster *etcdv1alpha1.EtcdCluster, member string, members []Member) string {
	entries := map[string]string{PeerURL(cluster, member): member}
	for _, listed := range members {
		// A member etcd has not seen started has no name yet: the first
		// label of its peer URL is the name it was started with.
		name := listed.Name
		if name == "" {
			host, _, _ := strings.Cut(strings.TrimPrefix(listed.PeerURL, "https://"), ":")
			name, _, _ = strings.Cut(host, ".")
		}
		entries[listed.PeerURL] = name
	}
	urls := slices.Sorted(maps.Keys(entries))
	slices.SortFunc(urls, func(a, b string) int { return strings.Compare(entries[a], entries[b]) })
	pairs := make([]string, 0, len(entries))
	for _, url := range urls {
		pairs = append(pairs, entries[url]+"="+url)
	}
	return strings.Join(pairs, ",")
}

// MemberPod returns the Pod of a member: the Pod template of its EtcdCluster
// with the member's identity and its claim, annotated with the hash of what
// it was made from. bootstrap says whether the member forms the cluster;
// members is what etcd lists as it starts. A seed restoring from a snapshot
// gets the restore init containers ahead of its etcd container.
func MemberPod(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember, spec PodSpec, scheme *runtime.Scheme) (*corev1.Pod, error) {
	if spec.Template == nil || len(spec.Template.Spec.Containers) == 0 {
		return nil, fmt.Errorf("the Pod of member %s: the template has no container", member.Name)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        member.Name,
			Namespace:   member.Namespace,
			Labels:      maps.Clone(spec.Template.Labels),
			Annotations: map[string]string{etcdv1alpha1.EtcdPodTemplateHashAnnotation: spec.Hash},
		},
		// The member is named and hosted as its name under the peer Service:
		// that is where the others reach it.
		Spec: *spec.Template.Spec.DeepCopy(),
	}
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	pod.Labels[etcdv1alpha1.EtcdMemberLabel] = member.Name
	pod.Labels[etcdv1alpha1.EtcdMemberRoleLabel] = spec.Role
	pod.Spec.Hostname = member.Name
	pod.Spec.Subdomain = peerServiceName(cluster)
	etcd := &pod.Spec.Containers[0]
	etcd.Env = append(etcd.Env, identityEnv(cluster, member.Name, spec.Bootstrap, spec.Members)...)
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name: dataVolume,
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: member.Name + dataSuffix},
		},
	})
	if spec.Restore != nil {
		pod.Spec.InitContainers = append(restoreInitContainers(cluster, member, spec.Restore), pod.Spec.InitContainers...)
		pod.Spec.Volumes = append(pod.Spec.Volumes, restoreVolumes(spec.Restore)...)
	}
	if err := own(member, pod, scheme); err != nil {
		return nil, fmt.Errorf("the Pod of member %s: %w", member.Name, err)
	}
	return pod, nil
}

// restoreInitContainers returns the two init containers of the seed member of
// a cluster bootstrapped from a snapshot: install-tools copies the operator
// binary out of the agent image into a shared emptyDir, and restore runs it
// there, inside the etcd image of the spec's version, to download and restore
// the snapshot before etcd starts.
func restoreInitContainers(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
	restore *SeedRestore) []corev1.Container {
	peerURL := PeerURL(cluster, member.Name)
	args := []string{
		"--data-dir=" + dataDir,
		"--snapshot-dir=" + snapshotDir,
		"--name=" + member.Name,
		"--initial-cluster=" + member.Name + "=" + peerURL,
		"--initial-cluster-token=" + restore.Token,
		"--initial-advertise-peer-urls=" + peerURL,
		"--bucket=" + restore.Bucket,
		"--key=" + restore.Key,
		"--region=" + restore.Region,
		"--credentials-dir=" + snapshotCredentialsDir,
	}
	if restore.Endpoint != "" {
		args = append(args, "--endpoint="+restore.Endpoint)
	}
	if restore.CASecretName != "" {
		args = append(args, "--ca-cert="+snapshotCADir+"/ca.crt")
	}
	restoreMounts := []corev1.VolumeMount{
		{Name: toolsVolume, MountPath: toolsDir},
		{Name: snapshotVolume, MountPath: snapshotDir},
		{Name: dataVolume, MountPath: dataDir},
		{Name: snapshotCredentialsVolume, MountPath: snapshotCredentialsDir, ReadOnly: true},
	}
	if restore.CASecretName != "" {
		restoreMounts = append(restoreMounts, corev1.VolumeMount{Name: snapshotCAVolume, MountPath: snapshotCADir, ReadOnly: true})
	}
	return []corev1.Container{
		{
			Name:    "install-tools",
			Image:   restore.AgentImage,
			Command: []string{"/etcd-operator", "copy-self", toolsDir + "/etcd-operator"},
			VolumeMounts: []corev1.VolumeMount{
				{Name: toolsVolume, MountPath: toolsDir},
			},
			SecurityContext: leastPrivilegeSecurityContext(),
		},
		{
			Name:            "restore",
			Image:           Image(cluster.Spec.Version),
			Command:         []string{toolsDir + "/etcd-operator", "snapshot-restore"},
			Args:            args,
			VolumeMounts:    restoreMounts,
			SecurityContext: leastPrivilegeSecurityContext(),
		},
	}
}

// restoreVolumes returns the volumes the restore init containers mount: the
// shared tools and snapshot directory emptyDirs, the credentials Secret, and
// the optional CA Secret of the snapshot endpoint.
func restoreVolumes(restore *SeedRestore) []corev1.Volume {
	volumes := []corev1.Volume{
		{Name: toolsVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: snapshotVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: snapshotCredentialsVolume, VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: restore.SecretName},
		}},
	}
	if restore.CASecretName != "" {
		volumes = append(volumes, corev1.Volume{
			Name: snapshotCAVolume,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: restore.CASecretName},
			},
		})
	}
	return volumes
}

// MemberPVC returns the claim a member keeps its data on: <member>-data, of
// the size and the StorageClass the EtcdCluster names.
func MemberPVC(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
	scheme *runtime.Scheme) (*corev1.PersistentVolumeClaim, error) {
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      member.Name + dataSuffix,
			Namespace: member.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel: cluster.Name,
				etcdv1alpha1.EtcdMemberLabel:  member.Name,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: cluster.Spec.Storage.Size.DeepCopy()},
			},
			StorageClassName: cluster.Spec.Storage.StorageClassName,
		},
	}
	if err := own(member, claim, scheme); err != nil {
		return nil, fmt.Errorf("the claim of member %s: %w", member.Name, err)
	}
	return claim, nil
}

// TemplateHash returns the hash a member Pod is annotated with: the sha256 of
// the Pod template and of the data of every Secret the Pod mounts, each
// accounted of by name and key in order and by the bytes themselves. It is
// by the bytes and not by the resourceVersion of a Secret that it counts, so
// that a Secret touched with nothing changed hashes the same, and a renewed
// certificate does not.
func TemplateHash(template map[string]string, secrets map[string]*corev1.Secret, trustBundle map[string]string) string {
	h := sha256.New()
	// feed writes to the hash; the write of a hash never fails.
	feed := func(format string, args ...any) {
		_, _ = fmt.Fprintf(h, format, args...) // a hash.Hash takes every write
	}
	for _, key := range slices.Sorted(maps.Keys(template)) {
		feed("%s=%d:%s", key, len(template[key]), template[key])
	}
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
