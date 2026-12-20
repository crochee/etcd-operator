package etcd

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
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

// PodSpec is what MemberPod adds to the Pod template of its EtcdMember: the
// member's place in the cluster, the hash of what the Pod was made from, the
// role the Pod is labelled with, and the restore seed, when the member is the
// seed of a cluster bootstrapped from a snapshot.
type PodSpec struct {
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

// EffectiveTemplate returns the Pod template a member is built from: the
// template of the EtcdCluster with what the etcd protocol requires overlaid.
// The etcd container is the one named etcd; a template without it is
// refused. The overlay is idempotent.
func EffectiveTemplate(cluster *etcdv1alpha1.EtcdCluster) (*corev1.PodTemplateSpec, error) {
	return overlayTemplate(cluster, cluster.Spec.PodTemplate, nil)
}

// overlayTemplate puts on the template what the etcd protocol requires: the
// labels of the cluster, the image and the command line of the etcd
// container with the arguments the user wrote in it merged over the
// operator's, the certificate volumes and mounts, and no service account
// token. clusterArgs are the user arguments of the cluster's Pod template,
// applied under templateArgs; nil for the cluster's own effective template.
// The rest of the template (resources, probes, affinity, other volumes and
// containers) is the user's.
func overlayTemplate(cluster *etcdv1alpha1.EtcdCluster, template *corev1.PodTemplateSpec,
	clusterArgs []string) (*corev1.PodTemplateSpec, error) {
	if template == nil {
		return nil, fmt.Errorf("the Pod template of EtcdCluster %s is missing", cluster.Name)
	}
	out := template.DeepCopy()
	etcd, ok := etcdContainerIn(&out.Spec)
	if !ok {
		return nil, fmt.Errorf("the Pod template of EtcdCluster %s has no container named %s", cluster.Name, etcdContainerName)
	}
	if out.Labels == nil {
		out.Labels = map[string]string{}
	}
	out.Labels[etcdv1alpha1.EtcdClusterLabel] = cluster.Name
	out.Labels["app.kubernetes.io/name"] = "etcd"
	out.Labels["app.kubernetes.io/instance"] = cluster.Name
	// etcd talks to nobody of the Kubernetes API.
	out.Spec.AutomountServiceAccountToken = ptr.To(false)
	etcd.Image = Image(cluster.Spec.Repository, cluster.Spec.Version)
	etcd.Command = []string{"/usr/local/bin/etcd"}
	operatorArgs := etcdArgs()
	if flag, ok := protectedArgIn(operatorArgs, clusterArgs); ok {
		return nil, &protectedArgError{flag: flag}
	}
	if flag, ok := protectedArgIn(operatorArgs, etcd.Args); ok {
		return nil, &protectedArgError{flag: flag}
	}
	etcd.Args = mergeArgs(mergeArgs(operatorArgs, clusterArgs), etcd.Args)
	etcd.VolumeMounts = ensureVolumeMounts(etcd.VolumeMounts, certificateMounts())
	out.Spec.Volumes = ensureVolumes(out.Spec.Volumes, certificateVolumes(cluster))
	return out, nil
}

// memberTemplate returns the Pod template of a member: the template its spec
// carries with what the etcd protocol requires overlaid, the etcd args of the
// cluster's Pod template under the member's own args, and the certificate
// volumes of the member pointing at the member's own Secrets.
func memberTemplate(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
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

// ensureVolumes lays the required volumes over the template's: a required
// volume replaces the one of the same name, the others stay.
func ensureVolumes(volumes, required []corev1.Volume) []corev1.Volume {
	for _, want := range required {
		replaced := false
		for i := range volumes {
			if volumes[i].Name == want.Name {
				volumes[i] = *want.DeepCopy()
				replaced = true
				break
			}
		}
		if !replaced {
			volumes = append(volumes, *want.DeepCopy())
		}
	}
	return volumes
}

// ensureVolumeMounts lays the required mounts over the container's: a
// required mount replaces the one of the same name or at the same path, the
// others stay.
func ensureVolumeMounts(mounts, required []corev1.VolumeMount) []corev1.VolumeMount {
	for _, want := range required {
		if slices.ContainsFunc(mounts, func(mount corev1.VolumeMount) bool {
			return mount.Name == want.Name || mount.MountPath == want.MountPath
		}) {
			mounts = slices.DeleteFunc(mounts, func(mount corev1.VolumeMount) bool {
				return mount.Name == want.Name || mount.MountPath == want.MountPath
			})
		}
		mounts = append(mounts, want)
	}
	return mounts
}

// ensureEnv lays the required environment variables over the container's: a
// required variable replaces the one of the same name, the others stay.
func ensureEnv(env, required []corev1.EnvVar) []corev1.EnvVar {
	for _, want := range required {
		replaced := false
		for i := range env {
			if env[i].Name == want.Name {
				env[i] = want
				replaced = true
				break
			}
		}
		if !replaced {
			env = append(env, want)
		}
	}
	return env
}

// claimVolumes returns the volumes of the claims of a member: one volume per
// claim template, named after it and claiming <template>-<member>.
func claimVolumes(cluster *etcdv1alpha1.EtcdCluster, member string) []corev1.Volume {
	volumes := make([]corev1.Volume, 0, len(cluster.Spec.VolumeClaimTemplates))
	for _, template := range cluster.Spec.VolumeClaimTemplates {
		volumes = append(volumes, corev1.Volume{
			Name: template.Name,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: ClaimName(template.Name, member)},
			},
		})
	}
	return volumes
}

// certificateVolumes is what the cluster mounts besides the member's own
// certificates: the admin certificate the probes authenticate with and the
// trust bundle. The peer and server certificates belong to the member
// (memberCertificateVolumes).
func certificateVolumes(cluster *etcdv1alpha1.EtcdCluster) []corev1.Volume {
	return []corev1.Volume{
		{Name: "admin", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: cluster.Name + adminSuffix}}},
		{Name: "ca", VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: trustedCAName(cluster)}},
		}},
	}
}

// memberCertificateVolumes is the certificate volumes of a member: the peer
// and server certificates issued into the Secrets named after the member,
// and the admin certificate and the trust bundle of the cluster.
func memberCertificateVolumes(cluster *etcdv1alpha1.EtcdCluster, member string) []corev1.Volume {
	volumes := []corev1.Volume{
		{Name: "peer", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: member + peerSuffix}}},
		{Name: "server", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: member + serverSuffix}}},
	}
	return append(volumes, certificateVolumes(cluster)...)
}

// etcdContainerName is the name of the etcd container of every member Pod.
const etcdContainerName = "etcd"

// etcdContainerIn returns the etcd container of a Pod spec, nil when it has
// none.
func etcdContainerIn(spec *corev1.PodSpec) (*corev1.Container, bool) {
	for i := range spec.Containers {
		if spec.Containers[i].Name == etcdContainerName {
			return &spec.Containers[i], true
		}
	}
	return nil, false
}

// certificateMounts is where the etcd container finds the certificates and
// the trust bundle.
func certificateMounts() []corev1.VolumeMount {
	return []corev1.VolumeMount{
		{Name: "peer", MountPath: certificatesDir + "/peer", ReadOnly: true},
		{Name: "server", MountPath: certificatesDir + "/server", ReadOnly: true},
		{Name: "admin", MountPath: certificatesDir + "/admin", ReadOnly: true},
		{Name: "ca", MountPath: certificatesDir + "/ca", ReadOnly: true},
	}
}

// etcdArgs is the command line of the etcd container: listening on every
// address for peers and clients over TLS, admitting only the clients the
// trust bundle knows, and joined to the cluster its environment names. The
// image has no entrypoint, so the binary is named.
func etcdArgs() []string {
	return []string{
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
	}
}

// protectedArgError is the permanent failure of a Pod template that sets an
// etcd flag the operator owns instead of leaving it to the operator.
type protectedArgError struct{ flag string }

func (e *protectedArgError) Error() string {
	return fmt.Sprintf("the etcd arguments of the Pod template set %s, which the operator owns and refuses to override", e.flag)
}

// validateMemberTemplates reports the first protected flag in a member-level
// Pod template. A member template the operator rendered carries the
// operator's own protected flags, which protectedArgIn allows; other render
// errors are left to the member controller and the cluster-level validation.
func validateMemberTemplates(cluster *etcdv1alpha1.EtcdCluster, members []*etcdv1alpha1.EtcdMember) error {
	for _, member := range members {
		if !member.DeletionTimestamp.IsZero() || foreignOwner(member, cluster) != nil ||
			member.Spec.PodTemplate == nil {
			continue
		}
		_, err := memberTemplate(cluster, member, member.Spec.PodTemplate)
		if err == nil {
			continue
		}
		var protected *protectedArgError
		if errors.As(err, &protected) {
			return err
		}
	}
	return nil
}

// protectedArgIn returns the first flag of the user's etcd arguments that the
// operator owns. A template the operator already overlaid carries the
// operator's own protected flags; those are not the user's and are allowed,
// so the overlay stays idempotent.
func protectedArgIn(operator, args []string) (string, bool) {
	own := map[string]argGroup{}
	for _, group := range groupArgs(operator) {
		if isProtectedArg(group.name) {
			own[group.name] = group
		}
	}
	alreadyMerged := slices.Equal(mergeArgs(operator, args), args)
	for _, group := range groupArgs(args) {
		if !isProtectedArg(group.name) {
			continue
		}
		if alreadyMerged && slices.Equal(group.tokens, own[group.name].tokens) {
			continue
		}
		return group.name, true
	}
	return "", false
}

// isProtectedArg reports whether name is one of the etcd flags the operator
// owns.
func isProtectedArg(name string) bool {
	return slices.Contains(etcdv1alpha1.EtcdProtectedArgs, name)
}

// argGroup is one flag of a command line and the value token that follows
// it, when it has one: `-flag value`, `--flag value`, `-flag=value` and
// `--flag=value` are one group each, and a boolean flag written without a
// value is a group on its own. The name is normalised to two leading dashes,
// as etcd's stdlib flag parser reads -flag and --flag alike. A token
// starting no flag is a group with an empty name.
type argGroup struct {
	name   string
	tokens []string
}

// startsFlagToken reports whether token begins a flag, one or two leading
// dashes alike: a lone "-" and "--" do not.
func startsFlagToken(token string) bool {
	return len(token) > 1 && token[0] == '-'
}

// flagName returns the normalised name of a flag token, and false when the
// token starts no flag. A lone "-" and "--" start no flag.
func flagName(token string) (string, bool) {
	if len(token) < 2 || token[0] != '-' || token == "--" {
		return "", false
	}
	name, _, _ := strings.Cut(token, "=")
	if strings.HasPrefix(name, "--") {
		return name, len(name) > 2
	}
	if len(name) < 2 {
		return "", false
	}
	return "-" + name, true
}

// groupArgs cuts a command line into its flag groups: a token starting one
// or two dashes starts a group, a following token that starts no flag is its
// value. The group name is normalised to two leading dashes.
func groupArgs(args []string) []argGroup {
	groups := make([]argGroup, 0, len(args))
	for i := 0; i < len(args); i++ {
		token := args[i]
		name, isFlag := flagName(token)
		if !isFlag {
			groups = append(groups, argGroup{tokens: []string{token}})
			continue
		}
		_, _, hasValue := strings.Cut(token, "=")
		group := argGroup{name: name, tokens: []string{token}}
		if !hasValue && i+1 < len(args) && !startsFlagToken(args[i+1]) {
			group.tokens = append(group.tokens, args[i+1])
			i++
		}
		groups = append(groups, group)
	}
	return groups
}

// mergeArgs lays the user's etcd arguments over the operator's: the
// operator's flags keep their order and place, a user flag of the same name
// takes the operator's place with the user's value, the last of a repeated
// name wins as etcd parses them, and the user's other flags are appended in
// the user's order, each flag name once. Flag names match across one and two
// leading dashes. Merging is idempotent: merging an already merged list
// leaves it as it is.
func mergeArgs(operator, user []string) []string {
	userGroups := groupArgs(user)
	byName := make(map[string]argGroup, len(userGroups))
	last := make(map[string]int, len(userGroups))
	for i, group := range userGroups {
		if group.name != "" {
			byName[group.name] = group
			last[group.name] = i
		}
	}
	ownGroups := groupArgs(operator)
	operatorNames := make(map[string]bool, len(ownGroups))
	merged := make([]string, 0, len(operator)+len(user))
	for _, own := range ownGroups {
		if own.name != "" {
			operatorNames[own.name] = true
		}
		if replacement, ok := byName[own.name]; ok {
			own = replacement
		}
		merged = append(merged, own.tokens...)
	}
	for i, group := range userGroups {
		if group.name == "" {
			merged = append(merged, group.tokens...)
			continue
		}
		if operatorNames[group.name] || last[group.name] != i {
			continue
		}
		merged = append(merged, group.tokens...)
	}
	return merged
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

// MemberPod returns the Pod of a member: the Pod template the member carries
// in its own spec, with the member's identity and its claim, annotated with
// the hash of what it was made from. bootstrap says whether the member forms
// the cluster; members is what etcd lists as it starts. A seed restoring from
// a snapshot gets the restore init containers ahead of its etcd container.
func MemberPod(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember, spec PodSpec, scheme *runtime.Scheme) (*corev1.Pod, error) {
	template, err := memberTemplate(cluster, member, member.Spec.PodTemplate)
	if err != nil {
		return nil, fmt.Errorf("the Pod of member %s: %w", member.Name, err)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        member.Name,
			Namespace:   member.Namespace,
			Labels:      maps.Clone(template.Labels),
			Annotations: map[string]string{etcdv1alpha1.EtcdPodTemplateHashAnnotation: spec.Hash},
		},
		// The member is named and hosted as its name under the headless Service:
		// that is where the others reach it.
		Spec: *template.Spec.DeepCopy(),
	}
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	pod.Labels[etcdv1alpha1.EtcdMemberLabel] = member.Name
	pod.Labels[etcdv1alpha1.EtcdMemberRoleLabel] = spec.Role
	pod.Spec.Hostname = member.Name
	pod.Spec.Subdomain = cluster.Name
	etcd, ok := etcdContainerIn(&pod.Spec)
	if !ok {
		return nil, fmt.Errorf("the Pod of member %s: the template has no container named %s", member.Name, etcdContainerName)
	}
	etcd.Env = ensureEnv(etcd.Env, identityEnv(cluster, member.Name, spec.Bootstrap, spec.Members))
	// The claims of the member: one volume per claim template, named after
	// it, the claim <template>-<member>; the one named data is mounted at the
	// data directory the etcd flags name.
	pod.Spec.Volumes = ensureVolumes(pod.Spec.Volumes, claimVolumes(cluster, member.Name))
	etcd.VolumeMounts = ensureVolumeMounts(etcd.VolumeMounts, []corev1.VolumeMount{{Name: dataVolume, MountPath: dataDir}})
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
			Image:           Image(cluster.Spec.Repository, cluster.Spec.Version),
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

// MemberClaim returns the claim of a member from one of the claim templates
// of the EtcdCluster: <template>-<member>, with the spec of the template.
func MemberClaim(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
	template etcdv1alpha1.EtcdClaimTemplate, scheme *runtime.Scheme) (*corev1.PersistentVolumeClaim, error) {
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ClaimName(template.Name, member.Name),
			Namespace: member.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel: cluster.Name,
				etcdv1alpha1.EtcdMemberLabel:  member.Name,
			},
		},
		Spec: *template.Spec.DeepCopy(),
	}
	if err := own(member, claim, scheme); err != nil {
		return nil, fmt.Errorf("the claim of member %s: %w", member.Name, err)
	}
	return claim, nil
}

// TemplateHash returns the hash a member Pod is annotated with: the sha256 of
// the Pod template, as its JSON encoding, and of the data of every Secret the
// Pod mounts, each accounted of by name and key in order and by the bytes
// themselves. It is by the bytes and not by the resourceVersion of a Secret
// that it counts, so that a Secret touched with nothing changed hashes the
// same, and a renewed certificate does not.
func TemplateHash(template *corev1.PodTemplateSpec, secrets map[string]*corev1.Secret, trustBundle map[string]string) string {
	h := sha256.New()
	// feed writes to the hash; the write of a hash never fails.
	feed := func(format string, args ...any) {
		_, _ = fmt.Fprintf(h, format, args...) // a hash.Hash takes every write
	}
	encoded, err := json.Marshal(template)
	if err != nil {
		// encoding/json refuses a channel, a func or a cyclic value, none of
		// which a PodTemplateSpec holds; should one ever appear, it must not
		// hash as the empty template.
		feed("unencodable template: %v", err)
	} else {
		feed("template=%d:%s", len(encoded), encoded)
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
