package etcd

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// listingState says whether live etcd answered and lists a member: unknown
// when live etcd could not be asked, notListed when it answered and does not
// list the member, listed with the etcd member entry.
type listingState int

const (
	listingUnknown listingState = iota
	listingNotListed
	listingListed
)

// membership owns the three membership views of one pass: the EtcdMembers of
// the cluster, what etcd lists live, and the members of the status, together
// with how live they are. It observes live etcd — the member list, and each
// member probed on its own — and is the only place that joins the views,
// filters the members an action may touch and mutates the views.
type membership struct {
	cluster *etcdv1alpha1.EtcdCluster
	members []*etcdv1alpha1.EtcdMember
	status  []etcdv1alpha1.EtcdClusterMember
	listed  []Member
	// live is whether etcd answered the member list; liveErr is why it did
	// not; liveClusterID is the cluster ID it reported.
	live          bool
	liveErr       error
	liveClusterID uint64
	// endpoints is the client URLs of the non-terminating members of the
	// last observation, what a protocol removal dials.
	endpoints []string
	// formingTimeout is how long the member list is waited for while the
	// status knows no member, that is, while etcd has never answered this
	// cluster; zero keeps the whole protocolTimeout.
	formingTimeout time.Duration
}

// newMembership returns the membership of cluster over its members and the
// members its status last recorded.
func newMembership(cluster *etcdv1alpha1.EtcdCluster, members []*etcdv1alpha1.EtcdMember,
	status []etcdv1alpha1.EtcdClusterMember) *membership {
	m := &membership{cluster: cluster, members: members}
	m.listed = statusMembers(cluster, status, listedFromStatusOptions)
	m.projectStatus()
	return m
}

// all returns every EtcdMember of the cluster, in ordinal order.
func (m *membership) all() []*etcdv1alpha1.EtcdMember {
	return m.members
}

// terminating returns the EtcdMembers being deleted.
func (m *membership) terminating() []*etcdv1alpha1.EtcdMember {
	return m.filter(func(member *etcdv1alpha1.EtcdMember) bool {
		return !member.DeletionTimestamp.IsZero()
	})
}

// nonTerminating returns the EtcdMembers not being deleted and not marked
// removed from etcd.
func (m *membership) nonTerminating() []*etcdv1alpha1.EtcdMember {
	return m.filter(func(member *etcdv1alpha1.EtcdMember) bool {
		return member.DeletionTimestamp.IsZero() && !memberRemoved(member)
	})
}

// active returns the members the pass may act on: not being deleted, not
// marked removed from etcd and not owned by another controller. A manual
// member is active.
func (m *membership) active() []*etcdv1alpha1.EtcdMember {
	return m.filter(func(member *etcdv1alpha1.EtcdMember) bool {
		return member.DeletionTimestamp.IsZero() && !memberRemoved(member) && foreignOwner(member, m.cluster) == nil
	})
}

// managed returns the active members the operator manages: not owned by
// another controller, not created by hand and not marked removed from etcd.
func (m *membership) managed() []*etcdv1alpha1.EtcdMember {
	return m.filter(func(member *etcdv1alpha1.EtcdMember) bool {
		return member.DeletionTimestamp.IsZero() && !memberRemoved(member) &&
			foreignOwner(member, m.cluster) == nil && !isManualMember(member)
	})
}

// filter returns the members matching keep, in the order of all.
func (m *membership) filter(keep func(*etcdv1alpha1.EtcdMember) bool) []*etcdv1alpha1.EtcdMember {
	out := make([]*etcdv1alpha1.EtcdMember, 0, len(m.members))
	for _, member := range m.members {
		if keep(member) {
			out = append(out, member)
		}
	}
	return out
}

// isLive reports whether etcd answered the member list.
func (m *membership) isLive() bool {
	return m.live
}

// liveError returns why live etcd did not answer the member list, nil when
// it did or was never asked.
func (m *membership) liveError() error {
	return m.liveErr
}

// observedClusterID returns the etcd cluster ID the last observation
// reported, zero when etcd did not answer.
func (m *membership) observedClusterID() uint64 {
	return m.liveClusterID
}

// listedMembers returns what etcd lists.
func (m *membership) listedMembers() []Member {
	return m.listed
}

// clientEndpoints returns the client URLs the last observation dialed.
func (m *membership) clientEndpoints() []string {
	return m.endpoints
}

// statusEntries returns a snapshot of the status view.
func (m *membership) statusEntries() []etcdv1alpha1.EtcdClusterMember {
	return slices.Clone(m.status)
}

// statusEndpoints returns where clients reach the members of the EtcdMember
// view, sorted by name: a member being deleted or already marked removed from
// etcd is not an endpoint.
func (m *membership) statusEndpoints() []string {
	names := make([]string, 0, len(m.members))
	for _, member := range m.members {
		if !member.DeletionTimestamp.IsZero() || memberRemoved(member) {
			continue
		}
		names = append(names, member.Name)
	}
	if len(names) == 0 {
		return nil
	}
	return EndpointURLs(m.cluster, names)
}

// projectStatus derives the status view from the listed view, the one input
// it has: the entry that stands for each EtcdMember, the name it is known by,
// its state and whether it answers.
func (m *membership) projectStatus() {
	m.status = statusFromListed(m.cluster, m.members, m.reported())
}

// statusEntry returns what the status view records of the member called
// name.
func (m *membership) statusEntry(name string) (etcdv1alpha1.EtcdClusterMember, bool) {
	for _, member := range m.status {
		if member.Name == name {
			return member, true
		}
	}
	return etcdv1alpha1.EtcdClusterMember{}, false
}

// lookup returns what etcd lists for the member and whether live etcd could
// be asked: unknown when it could not, not listed when it answered and does
// not list the member, listed with a copy of the entry.
func (m *membership) lookup(member *etcdv1alpha1.EtcdMember) (*Member, listingState) {
	if !m.live {
		return nil, listingUnknown
	}
	found := listedMember(member.Name, PeerURL(m.cluster, member.Name), m.listed)
	if found == nil {
		return nil, listingNotListed
	}
	copied := *found
	return &copied, listingListed
}

// standsFor returns, by EtcdMember name, the place in the listed view of the
// entry that stands for the member. Two passes over the cluster at once —
// the handoff window of a sharded operator — may each add the same member as
// a learner before either sees the other's, and etcd then lists two entries
// at one peer URL: the member starts on one of them and nothing ever starts
// on the other. Of the entries claiming one EtcdMember, the one that answers
// is its member's; else the first listed.
func (m *membership) standsFor() map[string]int {
	stands := make(map[string]int, len(m.members))
	for i, entry := range m.listed {
		member := m.memberFor(entry)
		if member == nil {
			continue
		}
		if kept, ok := stands[member.Name]; !ok || entry.Ready && !m.listed[kept].Ready {
			stands[member.Name] = i
		}
	}
	return stands
}

// ghosts returns the members etcd lists that no EtcdMember stands for: one
// at a peer URL no EtcdMember has and under a name none carries, and one
// that another entry stands for the EtcdMember of already. The latter never
// starts, and a pass that waited on it as a learner would wait for good.
func (m *membership) ghosts() []Member {
	stands := m.standsFor()
	var ghosts []Member
	for i, entry := range m.listed {
		member := m.memberFor(entry)
		if member == nil || stands[member.Name] != i {
			ghosts = append(ghosts, entry)
		}
	}
	return ghosts
}

// reported returns the members etcd lists as the status names them: the
// entry that stands for each EtcdMember, and a member nobody stands for
// under the name etcd knows it by. A second entry for a member is left out,
// since the status names a member once and the API server refuses it twice.
func (m *membership) reported() []Member {
	stands := m.standsFor()
	reported := make([]Member, 0, len(m.listed))
	for i, entry := range m.listed {
		if member := m.memberFor(entry); member == nil || stands[member.Name] == i {
			reported = append(reported, entry)
		}
	}
	return reported
}

// memberFor returns the EtcdMember etcd lists as entry: the one whose peer
// URL matches, else the one whose name matches.
func (m *membership) memberFor(entry Member) *etcdv1alpha1.EtcdMember {
	for _, candidate := range m.members {
		if PeerURL(m.cluster, candidate.Name) == entry.PeerURL {
			return candidate
		}
	}
	if entry.Name != "" {
		for _, candidate := range m.members {
			if candidate.Name == entry.Name {
				return candidate
			}
		}
	}
	return nil
}

// nameOf returns the EtcdMember name of a listed member.
func (m *membership) nameOf(entry Member) string {
	if found := m.memberFor(entry); found != nil {
		return found.Name
	}
	if entry.Name != "" {
		return entry.Name
	}
	return strconv.FormatUint(entry.ID, 10)
}

// recordLearner adds a newly added learner to the listed view and re-derives
// the status view from it.
func (m *membership) recordLearner(name string, id uint64) {
	m.listed = append(slices.Clone(m.listed), Member{
		ID: id, Name: name, PeerURL: PeerURL(m.cluster, name), ClientURL: ClientURL(m.cluster, name),
		Learner: true,
	})
	m.projectStatus()
}

// remove drops the member from the listed view by member ID when id is
// non-zero, else by name, and re-derives the status view from it, without
// touching any slice a caller already holds; only the targeted EtcdMember
// (the one with that member ID, or the one with that name when id is zero)
// is marked removed from etcd in the view the endpoints are derived from.
func (m *membership) remove(name string, id uint64) {
	if id != 0 {
		idText := strconv.FormatUint(id, 10)
		for _, member := range m.members {
			if member.Status.MemberID == idText {
				markMemberRemovedAnnotation(member)
			}
		}
	} else if name != "" {
		for _, member := range m.members {
			if member.Name == name {
				markMemberRemovedAnnotation(member)
			}
		}
	}
	m.listed = slices.DeleteFunc(slices.Clone(m.listed), func(member Member) bool {
		if id != 0 {
			return member.ID == id
		}
		return name != "" && member.Name == name
	})
	m.projectStatus()
}

// clearStatus empties the listed view and the status view projected from it.
func (m *membership) clearStatus() {
	m.listed = nil
	m.status = nil
}

// create creates the EtcdMember called name owned by the cluster, carrying
// template, and adds it to the CR view.
func (m *membership) create(ctx context.Context, c client.Client, scheme *runtime.Scheme, name string,
	template *corev1.PodTemplateSpec) (*etcdv1alpha1.EtcdMember, error) {
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Namespace:  m.cluster.Namespace,
			Labels:     map[string]string{etcdv1alpha1.EtcdClusterLabel: m.cluster.Name},
			Finalizers: []string{etcdv1alpha1.EtcdMemberFinalizer},
		},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: template.DeepCopy()},
	}
	if err := own(m.cluster, member, scheme); err != nil {
		return nil, &permanentError{err: err}
	}
	if err := c.Create(ctx, member); err != nil {
		return nil, permanent(fmt.Errorf("creating EtcdMember %s: %w", name, err))
	}
	m.members = append(slices.Clone(m.members), member)
	m.projectStatus()
	return member, nil
}

// refresh observes live etcd through the protocol dialed on the client URLs
// of the non-terminating members, and returns the open protocol for the pass
// to use and close (nil when there was nothing to dial or the dial failed)
// with the alarms the members raised. An answered member list replaces the
// listed and status views, and every listed member is probed on its own for
// its status and its alarms; a failed one records the error and probes the
// members the status knows the same way, so readiness still moves without
// quorum.
func (m *membership) refresh(ctx context.Context, dial DialFunc, identity Identity) (Protocol, []Alarm) {
	m.live = false
	m.liveErr = nil
	m.liveClusterID = 0
	m.endpoints = make([]string, 0, len(m.members))
	for _, member := range m.nonTerminating() {
		m.endpoints = append(m.endpoints, ClientURL(m.cluster, member.Name))
	}
	if len(m.endpoints) == 0 {
		return nil, nil
	}
	protocol, err := dial(ctx, m.endpoints, identity)
	if err != nil {
		m.liveErr = err
		return nil, nil
	}
	return protocol, m.observe(ctx, protocol, dial, identity)
}

// observe refreshes the views from the protocol dialed on the client URLs of
// the members: the member list and the probes of the listed members when
// etcd answers, or the probes of the members the status knows when it does
// not. It returns the alarms the members raised: none when the list did not
// answer, since nothing is remediated without a quorum.
func (m *membership) observe(ctx context.Context, protocol Protocol, dial DialFunc, identity Identity) []Alarm {
	timeout := protocolTimeout
	if len(m.status) == 0 && m.formingTimeout > 0 {
		timeout = m.formingTimeout
	}
	protocolCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	listed, clusterID, err := protocol.Members(protocolCtx)
	var alarms []Alarm
	if err != nil {
		// No list to report: the members keep the names and IDs the last
		// pass observed, and each known member is probed on its own because
		// a Status RPC needs no quorum — a cluster that lost its quorum
		// still says which of its members answer.
		m.liveErr = err
		known := statusMembers(m.cluster, m.status, listedFromStatusOptions)
		probed, _ := probeMembers(ctx, dial, identity, known)
		m.listed = probed
		m.projectStatus()
		return nil
	}
	m.live = true
	m.liveClusterID = clusterID
	m.listed, alarms = probeMembers(ctx, dial, identity, listed)
	m.projectStatus()
	return alarms
}

// statusMemberOptions says what a projection of the status needs from the
// listed view, each difference between the projections made explicit.
type statusMemberOptions struct {
	skipWithoutID bool // leave out an entry with no member ID
	parseID       bool // read the member ID into Member.ID
	clientURL     bool // fill the client URL dialed for a member
	nilWhenEmpty  bool // answer nil rather than an empty slice for no entries
}

// listedFromStatusOptions projects the status into the listed view: every
// entry, its member ID parsed, and the client URL dialed for it.
var listedFromStatusOptions = statusMemberOptions{parseID: true, clientURL: true, nilWhenEmpty: true}

// bootstrapMemberOptions lists the members a Pod bootstrapping from the
// status needs: every entry etcd knows by a member ID, without parsing it or
// a client URL.
var bootstrapMemberOptions = statusMemberOptions{skipWithoutID: true}

// statusMembers turns what the status last recorded into the listed view.
func statusMembers(cluster *etcdv1alpha1.EtcdCluster, entries []etcdv1alpha1.EtcdClusterMember,
	opts statusMemberOptions) []Member {
	if len(entries) == 0 {
		if opts.nilWhenEmpty {
			return nil
		}
		return make([]Member, 0)
	}
	members := make([]Member, 0, len(entries))
	for _, entry := range entries {
		if opts.skipWithoutID && entry.MemberID == "" {
			continue
		}
		member := Member{
			Name: entry.Name, PeerURL: PeerURL(cluster, entry.Name),
			Learner: entry.State == etcdv1alpha1.EtcdMemberLearner, Ready: entry.Ready,
		}
		if opts.parseID {
			member.ID, _ = strconv.ParseUint(entry.MemberID, 10, 64) // a malformed ID only reads as not listed
		}
		if opts.clientURL {
			member.ClientURL = ClientURL(cluster, entry.Name)
		}
		members = append(members, member)
	}
	return members
}

// statusFromListed reports what etcd lists as the members of the status,
// named by the EtcdMember whose peer URL matches.
func statusFromListed(cluster *etcdv1alpha1.EtcdCluster, members []*etcdv1alpha1.EtcdMember,
	listed []Member) []etcdv1alpha1.EtcdClusterMember {
	if len(listed) == 0 {
		return nil
	}
	names := make(map[string]string, len(members))
	for _, member := range members {
		names[PeerURL(cluster, member.Name)] = member.Name
	}
	status := make([]etcdv1alpha1.EtcdClusterMember, 0, len(listed))
	for _, member := range listed {
		status = append(status, etcdv1alpha1.EtcdClusterMember{
			Name:     listedName(names, member),
			MemberID: strconv.FormatUint(member.ID, 10),
			State:    stateOf(member.Learner),
			Ready:    member.Ready,
		})
	}
	slices.SortFunc(status, func(a, b etcdv1alpha1.EtcdClusterMember) int { return strings.Compare(a.Name, b.Name) })
	return status
}

// stateOf returns the member state of an etcd member.
func stateOf(learner bool) etcdv1alpha1.EtcdMemberState {
	if learner {
		return etcdv1alpha1.EtcdMemberLearner
	}
	return etcdv1alpha1.EtcdMemberVoter
}

// listedName returns what a member etcd lists is called in the status: the
// name of its EtcdMember by its peer URL, else the name etcd knows it by,
// else the host label of its peer URL.
func listedName(names map[string]string, member Member) string {
	if named, ok := names[member.PeerURL]; ok {
		return named
	}
	if member.Name != "" {
		return member.Name
	}
	host, _, _ := strings.Cut(strings.TrimPrefix(member.PeerURL, "https://"), ":")
	name, _, _ := strings.Cut(host, ".")
	return name
}

// isManualMember reports whether a user wrote the member by hand: it has no
// controller owner, so no EtcdCluster owns it.
func isManualMember(member *etcdv1alpha1.EtcdMember) bool {
	return metav1.GetControllerOf(member) == nil
}

// clusterOwnerOf returns the controller owner reference of the member when it
// names an EtcdCluster, and nil when the member has no controller owner or
// another controller owns it.
func clusterOwnerOf(member *etcdv1alpha1.EtcdMember) *metav1.OwnerReference {
	owner := metav1.GetControllerOf(member)
	if owner == nil || owner.Kind != "EtcdCluster" || owner.APIVersion != etcdv1alpha1.GroupVersion.String() {
		return nil
	}
	return owner
}

// foreignOwner returns the controller owner reference of the member when it
// is not the EtcdCluster, and nil when it is nobody's or its EtcdCluster's.
func foreignOwner(member *etcdv1alpha1.EtcdMember, cluster *etcdv1alpha1.EtcdCluster) *metav1.OwnerReference {
	owner := metav1.GetControllerOf(member)
	if owner == nil || (clusterOwnerOf(member) != nil && owner.Name == cluster.Name) {
		return nil
	}
	return owner
}
