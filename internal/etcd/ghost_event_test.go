package etcd

import (
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The event of a removal says which kind of ghost left. An entry no
// EtcdMember stands for is one kind; a second entry for a member whose first
// entry stands for it is the other, what two passes adding one member as a
// learner at once leave behind. There a member does stand for the peer URL,
// so "no EtcdMember stands for it" would send the technician after a member
// that is not missing: the event names the member the entry duplicated.
func TestTheEventOfARemovedGhostSaysWhichKindLeft(t *testing.T) {
	for _, tc := range []struct {
		name string
		// ghost is the entry etcd lists next to the member of the cluster.
		ghost func(cluster *etcdv1alpha1.EtcdCluster, member etcdv1alpha1.EtcdMember) Member
		// want is the message of the event, for the member of the cluster.
		want func(member string) string
	}{
		{
			name: "an entry no EtcdMember stands for",
			ghost: func(*etcdv1alpha1.EtcdCluster, etcdv1alpha1.EtcdMember) Member {
				return Member{ID: 4242, Name: "old-member", PeerURL: "https://old-member:2380", Ready: true}
			},
			want: func(string) string {
				return "removed old-member from the etcd configuration: no EtcdMember stands for it"
			},
		},
		{
			name: "a second entry for a member",
			ghost: func(cluster *etcdv1alpha1.EtcdCluster, member etcdv1alpha1.EtcdMember) Member {
				return Member{ID: 4242, PeerURL: PeerURL(cluster, member.Name), Learner: true}
			},
			want: func(member string) string {
				return "removed 4242 from the etcd configuration: a second entry for EtcdMember " + member
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			cluster, members := h.readyCluster("ghostkind", 1)
			h.protocol.mu.Lock()
			h.protocol.members = append(slices.Clone(h.protocol.members), tc.ghost(cluster, members[0]))
			h.protocol.mu.Unlock()
			// The events of the forming are not the removal's.
			h.events()

			h.settle(cluster)

			want := tc.want(members[0].Name)
			var removals []string
			for _, event := range h.events() {
				if prefix := corev1.EventTypeNormal + " " + eventMemberRemoved + " "; strings.HasPrefix(event, prefix) {
					removals = append(removals, strings.TrimPrefix(event, prefix))
				}
			}
			if !slices.Equal(removals, []string{want}) {
				t.Errorf("the removal should be announced once as %q, got %q", want, removals)
			}
		})
	}
}
