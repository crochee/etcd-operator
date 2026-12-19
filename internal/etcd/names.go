package etcd

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// EtcdImageRepository is the repository a member runs from unless the
// EtcdCluster names another. The tag Kubernetes names for etcd, 3.7.0-0, is
// the one kubeadm pulls, so a kind node holds it already.
const EtcdImageRepository = "registry.k8s.io/etcd"

// Image returns the image of the etcd version in the repository: the tag is
// the version the spec names.
func Image(repository, version string) string { return repository + ":" + version }

// ClaimName returns the name of the claim of a member from a claim template:
// <template>-<member>.
func ClaimName(template, member string) string { return template + "-" + member }

// SnapshotClaimName returns the name of the claim an EtcdSnapshot keeps its
// data on: <snapshot>-data.
func SnapshotClaimName(snapshot string) string { return snapshot + "-data" }

// maxNameLength is the 63-character limit on Kubernetes object names and
// label values.
const maxNameLength = 63

// snapshotJobName returns the name of the Job that takes a snapshot: the
// snapshot's own name when it fits in 63 characters, and otherwise a
// deterministic name from the first 54 characters (trimmed of trailing '-')
// and the first 8 hex characters of the SHA-256 of the snapshot's name.
func snapshotJobName(snapshot string) string {
	if len(snapshot) <= maxNameLength {
		return snapshot
	}
	sum := sha256.Sum256([]byte(snapshot))
	prefix := strings.TrimRight(snapshot[:maxNameLength-9], "-")
	return fmt.Sprintf("%s-%x", prefix, sum[:4])
}

// snapshotLabelValue returns the value of the snapshot label: the snapshot's
// name when it fits in a label value, and otherwise the derived Job name.
func snapshotLabelValue(snapshot string) string {
	if len(snapshot) <= maxNameLength {
		return snapshot
	}
	return snapshotJobName(snapshot)
}

// scheduledSnapshotName returns the name of the scheduled snapshot of member
// at tick: <cluster>-<member>-<tick>, or when that exceeds 63 characters a
// deterministic sched-<8 hex of the SHA-256 of cluster/member/tick>-<tick>.
func scheduledSnapshotName(cluster, member string, tick int64) string {
	name := fmt.Sprintf("%s-%s-%d", cluster, member, tick)
	if len(name) <= maxNameLength {
		return name
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%s/%d", cluster, member, tick)))
	return fmt.Sprintf("sched-%x-%d", sum[:4], tick)
}

// The suffixes of the names of the objects an EtcdCluster owns, each appended
// to its name, and of the claim of a member.
const (
	peerServiceSuffix   = "-peers"
	clientServiceSuffix = "-client"
	trustedCASuffix     = etcdv1alpha1.EtcdTrustedCAConfigMapSuffix
	bootstrapSuffix     = "-ca-bootstrap"
	caSuffix            = "-ca"
	caRotatingSuffix    = "-ca-rotating"
	peerSuffix          = "-peer"
	serverSuffix        = "-server"
	adminSuffix         = "-admin"
)

// The ports of an etcd member: peers on 2380, clients on 2379.
const (
	peerPort   = 2380
	clientPort = 2379
)

// MemberName returns the name of the member of the EtcdCluster at ordinal:
// <cluster>-<ordinal>. It is the name of the EtcdMember, the name its Pod
// carries and the hostname etcd knows it by.
func MemberName(cluster *etcdv1alpha1.EtcdCluster, ordinal int) string {
	return fmt.Sprintf("%s-%d", cluster.Name, ordinal)
}

// MemberToken returns the initial-cluster token of the EtcdCluster: its
// namespace, its name and its UID. It makes the cluster the only one these
// members can ever have formed together.
func MemberToken(cluster *etcdv1alpha1.EtcdCluster) string {
	return fmt.Sprintf("%s-%s-%s", cluster.Namespace, cluster.Name, cluster.UID)
}

// The names under the EtcdCluster's name.
func peerServiceName(cluster *etcdv1alpha1.EtcdCluster) string {
	return cluster.Name + peerServiceSuffix
}
func clientServiceName(cluster *etcdv1alpha1.EtcdCluster) string {
	return cluster.Name + clientServiceSuffix
}
func trustedCAName(cluster *etcdv1alpha1.EtcdCluster) string {
	return cluster.Name + trustedCASuffix
}

// peerDomain is the domain of the headless peer Service: every member is
// reached on its name under it.
func peerDomain(cluster *etcdv1alpha1.EtcdCluster) string {
	return peerServiceName(cluster) + "." + cluster.Namespace + ".svc"
}

// PeerURL returns where the other members reach the member.
func PeerURL(cluster *etcdv1alpha1.EtcdCluster, member string) string {
	return fmt.Sprintf("https://%s.%s:%d", member, peerDomain(cluster), peerPort)
}

// ClientURL returns where clients reach the member.
func ClientURL(cluster *etcdv1alpha1.EtcdCluster, member string) string {
	return fmt.Sprintf("https://%s.%s:%d", member, peerDomain(cluster), clientPort)
}

// ClientServiceURL returns where clients reach the etcd cluster by one name:
// the headless client Service, which resolves to every member that answers.
func ClientServiceURL(cluster *etcdv1alpha1.EtcdCluster) string {
	return fmt.Sprintf("https://%s.%s.svc:%d", clientServiceName(cluster), cluster.Namespace, clientPort)
}

// EndpointURLs returns where clients reach each of the members named, sorted
// by member name.
func EndpointURLs(cluster *etcdv1alpha1.EtcdCluster, members []string) []string {
	names := slices.Sorted(slices.Values(members))
	urls := make([]string, 0, len(names))
	for _, name := range names {
		urls = append(urls, ClientURL(cluster, name))
	}
	return urls
}

// objectMeta returns the metadata of an object the EtcdCluster owns inside
// its namespace: named after the cluster and labelled for it. The controller
// owner reference is set by own, on the object, once the builder is done.
func objectMeta(cluster *etcdv1alpha1.EtcdCluster, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:      name,
		Namespace: cluster.Namespace,
		Labels:    map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name},
	}
}

// own makes object controlled by owner with SetControllerReference. The
// owner has to be one the API server gave a UID, an object read from it: an
// owner reference is that UID, and one set from a rendered object names
// nothing, leaving the object uncollected when its owner goes. An owner
// without a UID is refused.
func own(owner client.Object, object metav1.Object, scheme *runtime.Scheme) error {
	if owner.GetUID() == "" {
		return fmt.Errorf("%T %s has no UID: only an object read from the API server can own another", owner, owner.GetName())
	}
	if err := controllerutil.SetControllerReference(owner, object, scheme); err != nil {
		return fmt.Errorf("setting the owner reference of %s: %w", object.GetName(), err)
	}
	return nil
}
