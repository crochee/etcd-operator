package etcd

import (
	"fmt"

	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// PDB returns the PodDisruptionBudget of the voter Pods of the EtcdCluster:
// it lets no disruption take the voters answering below a majority of the
// larger of what etcd lists and what the spec asks for. While a scale-up is
// under way the desired replicas decide; while a scale-down is under way the
// live voters do, so that a member leaving does not let another go with it.
// The PDB selects the Pods by the cluster and voter role labels the operator
// puts on them.
func PDB(cluster *etcdv1alpha1.EtcdCluster, liveVoters, desiredReplicas int,
	scheme *runtime.Scheme) (*policyv1.PodDisruptionBudget, error) {
	minAvailable := intstr.FromInt(quorumOf(max(liveVoters, desiredReplicas)))
	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: objectMeta(cluster, cluster.Name),
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: &minAvailable,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel:    cluster.Name,
				etcdv1alpha1.EtcdMemberRoleLabel: etcdv1alpha1.EtcdRoleVoter,
			}},
		},
	}
	if err := own(cluster, pdb, scheme); err != nil {
		return nil, fmt.Errorf("the PodDisruptionBudget %s: %w", pdb.Name, err)
	}
	return pdb, nil
}
