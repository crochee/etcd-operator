package etcd

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	certstate "github.com/crochee/etcd-operator/certificate"
)

// pass is the state of one reconcile of one EtcdCluster: what it read, what
// live etcd answered and the status it is building.
type pass struct {
	r       *EtcdClusterReconciler
	cluster *etcdv1alpha1.EtcdCluster
	status  *etcdv1alpha1.EtcdClusterStatus
	members []*etcdv1alpha1.EtcdMember
	now     time.Time

	secrets map[string]*corev1.Secret
	// template is the Pod template the EtcdCluster needs now, rendered from
	// its spec: the one its spec.podTemplate carries and its members follow.
	template    *corev1.PodTemplateSpec
	trustBundle map[string]string
	identity    Identity
	// block is why the members cannot move to the template the cluster
	// renders now, nil when they can.
	block *upgradeBlock

	protocol      Protocol
	endpoints     []string
	listed        []Member
	live          bool
	liveErr       error
	liveClusterID uint64
	alarms        []Alarm
	pods          map[string]*corev1.Pod
}

// run drives one unpaused pass over the cluster. The order of the steps is
// the protocol's: certificates and objects first, then live etcd state, then
// member-level repairs and alarms, then the readiness gate, then the
// strategic changes one at a time.
func (p *pass) run(ctx context.Context) (ctrl.Result, error) {
	if p.cluster.Spec.Paused {
		return p.observeOnly(ctx)
	}
	if p.cluster.Spec.Replicas > 0 && p.cluster.Status.RetainedDataClaim != "" {
		message, err := p.retainedClaimUnavailable(ctx)
		if err != nil {
			return p.r.stopped(ctx, p.cluster, *p.status, p.block, err)
		}
		if message != "" {
			if acceptsEmptyCluster(p.cluster) {
				return p.acceptEmptyCluster(ctx)
			}
			return p.r.report(ctx, p.cluster, *p.status, p.block, failed(
				etcdv1alpha1.ReasonEtcdRetainedDataUnavailable, "%s", message))
		}
	}
	if s, err := p.prepare(ctx); err != nil || s != nil {
		if err != nil {
			return p.r.stopped(ctx, p.cluster, *p.status, p.block, err)
		}
		return p.r.report(ctx, p.cluster, *p.status, p.block, *s)
	}
	defer func() {
		if p.protocol != nil {
			// The client lives for the pass; a closing failure leaves
			// nothing a retry fixes, and the next pass opens its own.
			_ = p.protocol.Close()
		}
	}()
	if err := p.loadTrustBundle(ctx); err != nil {
		return p.r.stopped(ctx, p.cluster, *p.status, p.block, err)
	}
	p.refresh(ctx)
	if p.cluster.Spec.Replicas > 0 && p.cluster.Status.RetainedDataClaim != "" {
		if message := p.retainedClusterIDMismatch(); message != "" {
			if acceptsEmptyCluster(p.cluster) {
				return p.acceptEmptyCluster(ctx)
			}
			return p.r.report(ctx, p.cluster, *p.status, p.block, failed(
				etcdv1alpha1.ReasonEtcdRetainedDataUnavailable, "%s", message))
		}
	}

	// No member yet: the first one is the seed and forms the cluster alone,
	// unless the cluster is scaled to zero.
	if len(p.members) == 0 {
		if p.cluster.Spec.Replicas == 0 {
			return p.finish(ctx, p.scaledToZeroStage(), nil)
		}
		if p.block != nil {
			return p.finish(ctx, progressing(etcdv1alpha1.ReasonVersionIncompatible,
				"not scaling to %d members: %s", p.cluster.Spec.Replicas, p.block.message()), nil)
		}
		if retained, ok := retainedMemberName(p.cluster); ok {
			member, err := p.createMember(ctx, retained)
			if err != nil {
				return ctrl.Result{}, err
			}
			p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberCreated, actionMember,
				"created %s to resume on its retained data claim %s", member.Name, p.status.RetainedDataClaim)
			return p.finish(ctx, progressing(etcdv1alpha1.ReasonEtcdMemberNotReady,
				"%s is resuming on its retained data claim %s; no member answers yet",
				member.Name, p.status.RetainedDataClaim), nil)
		}
		member, err := p.createMember(ctx, MemberName(p.cluster, 0))
		if err != nil {
			return ctrl.Result{}, err
		}
		p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberCreated, actionMember,
			"created %s, the seed: it forms the cluster", member.Name)
		s := progressing(etcdv1alpha1.ReasonEtcdMemberNotReady,
			"%s is forming the cluster; no member answers yet", member.Name)
		if p.cluster.Spec.Snapshot != nil && p.status.ClusterID == "" {
			s = p.snapshotStage(member.Name)
		}
		return p.finish(ctx, s, nil)
	}
	if done, s, err := p.ensureMemberTemplates(ctx); done {
		return p.finish(ctx, s, err)
	}
	if err := p.loadPods(ctx); err != nil {
		return p.r.stopped(ctx, p.cluster, *p.status, p.block, err)
	}
	// Terminating members are taken out of etcd only once the Pods of the
	// other members exist: a refusal to remove (quorum would break, or etcd
	// does not answer) must not stop the pass before those Pods are recreated,
	// because they are what restores quorum. ensureClaims, ensureMemberTemplates
	// and ensurePods skip terminating members.
	if done, s, err := p.reconcileTerminating(ctx); done {
		return p.finish(ctx, s, err)
	}
	if !p.live || len(p.listed) == 0 {
		if done, s, err := p.neverReadyWithoutLiveEtcd(ctx); done || err != nil {
			return p.finish(ctx, s, err)
		}
	}
	if !p.live {
		return p.finish(ctx, p.unreachableStage(), nil)
	}
	if done, s, err := p.protocolActions(ctx); done {
		return p.finish(ctx, s, err)
	}
	return p.finish(ctx, readyStage("all %d members are Ready voters, and authentication is on", len(p.listed)), nil)
}

// prepare runs the PKI and object convergence of an unpaused pass and
// returns a stage when the pass must stop before etcd is reachable (certs
// pending, a permanent failure), or nil when the Secrets are ready.
func (p *pass) prepare(ctx context.Context) (*stage, error) {
	cluster := p.cluster
	state, err := p.r.etcdCARotationState(ctx, cluster, p.now)
	if err != nil {
		return nil, fmt.Errorf("deciding the CA rotation of EtcdCluster %s/%s: %w", cluster.Namespace, cluster.Name, err)
	}
	applyEtcdCARotation(p.status, cluster, state)
	if state.clearAnnotation {
		if err := p.r.clearEtcdRotateCAAnnotation(ctx, cluster); err != nil {
			return nil, err
		}
	}
	if err := p.r.ensureCARotationSigner(ctx, cluster, state); err != nil {
		return nil, err
	}
	if err := p.r.ensureObjects(ctx, cluster, state.rotating); err != nil {
		return nil, err
	}
	active, activeChain, hasActive, err := p.r.activeCA(ctx, cluster, state)
	if err != nil {
		return nil, err
	}
	existingOwn, _, err := p.r.existingOwnCA(ctx, cluster)
	if err != nil {
		return nil, err
	}
	ownStaged := false
	var unsigned []string
	if hasActive {
		if activeCert, err := certstate.FirstCertificate(active); err == nil {
			ownStaged = certstate.Contains(existingOwn, activeCert)
		}
		unsigned, err = p.r.etcdLeavesNotIssuedBy(ctx, cluster, active)
		if err != nil {
			return nil, err
		}
	}
	leavesReady := !hasActive || len(unsigned) == 0
	keepOld := state.keepOld
	if !selfCA(cluster) {
		keepOld = hasActive && !leavesReady
	}
	var fallback []byte
	if admin, err := p.r.pkiGetSecret(ctx, cluster.Namespace, cluster.Name+adminSuffix); err != nil {
		return nil, err
	} else if admin != nil {
		fallback = admin.Data["ca.crt"]
	}
	var triggerNames []string
	if state.triggerRoot {
		triggerNames = append(triggerNames, cluster.Name+caSuffix)
	}
	if selfCA(cluster) {
		triggerNames = append(triggerNames, state.triggerLeaves...)
	} else if hasActive && ownStaged && etcdReady(cluster) {
		triggerNames = append(triggerNames, unsigned...)
	}
	clientCAs, err := p.r.clientCAs(ctx, cluster)
	if err != nil {
		return nil, err
	}
	// Trust old+new is written and rolled before any leaf is issued under the
	// new CA.
	if len(activeChain) > 0 || len(fallback) > 0 {
		trustBundle, err := p.r.ensureTrustBundle(ctx, cluster, clientCAs, activeChain, keepOld, fallback)
		if err != nil {
			return nil, err
		}
		p.trustBundle = trustBundle
	}
	if err := p.r.triggerEtcdCARotation(ctx, cluster, triggerNames); err != nil {
		return nil, err
	}
	secrets, s := p.r.issued(ctx, cluster, p.status, state.rotating)
	if secrets == nil {
		return &s, nil
	}
	p.secrets = secrets
	p.status.AdminSecret = cluster.Name + adminSuffix
	if p.status.Version == "" {
		p.status.Version = cluster.Spec.Version
	}
	return nil, nil
}

// observeOnly is a paused pass: it refreshes what live etcd says into the
// status and changes nothing else.
func (p *pass) observeOnly(ctx context.Context) (ctrl.Result, error) {
	secrets, ok, err := p.r.readSecrets(ctx, p.cluster)
	if err != nil {
		return ctrl.Result{}, err
	}
	if ok {
		p.secrets = secrets
		p.status.AdminSecret = p.cluster.Name + adminSuffix
	}
	if p.status.Version == "" {
		p.status.Version = p.cluster.Spec.Version
	}
	if err := p.loadTrustBundle(ctx); err != nil {
		return ctrl.Result{}, err
	}
	p.refresh(ctx)
	if err := p.syncMembers(ctx, true); err != nil {
		return ctrl.Result{}, err
	}
	s := progressing(etcdv1alpha1.ReasonEtcdMemberNotReady, "EtcdCluster is paused; %d of %d members answer the etcd protocol",
		readyCount(p.status.Members), len(p.status.Members))
	if p.live && len(p.listed) > 0 {
		all := true
		for _, member := range p.listed {
			if !memberReady(member) {
				all = false
			}
		}
		if all && len(p.listed) == len(p.members) {
			s = readyStage("EtcdCluster is paused; all %d members are Ready voters", len(p.listed))
		}
	}
	return p.r.report(ctx, p.cluster, *p.status, p.block, s)
}

// memberPodHash returns what a Pod of member built from template is annotated
// with: the template with what the etcd protocol requires overlaid, the peer,
// server and admin Secrets and the trust bundle.
func (p *pass) memberPodHash(ctx context.Context, member *etcdv1alpha1.EtcdMember,
	template *corev1.PodTemplateSpec) (string, error) {
	built, err := effectiveMemberTemplate(p.cluster, member, template)
	if err != nil {
		return "", err
	}
	secrets, ok, err := readMemberSecrets(ctx, p.r.PKI, p.cluster, member)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", fmt.Errorf("the certificates of EtcdMember %s are not issued yet", member.Name)
	}
	return podHash(built, secrets, p.trustBundle), nil
}

// memberHash returns what a Pod built from the template in the spec of member
// is annotated with.
func (p *pass) memberHash(ctx context.Context, member *etcdv1alpha1.EtcdMember) (string, error) {
	return p.memberPodHash(ctx, member, member.Spec.PodTemplate)
}

// loadTrustBundle reads the trust bundle ConfigMap the members mount.
func (p *pass) loadTrustBundle(ctx context.Context) error {
	bundle, err := readTrustBundle(ctx, p.r.Client, p.cluster)
	if err != nil {
		return err
	}
	p.trustBundle = bundle
	return nil
}

// refresh queries live etcd: the member list with each member's status, the
// cluster ID, and the alarms. A cluster with no member yet, or without its
// certificates, has nothing to query.
func (p *pass) refresh(ctx context.Context) {
	if p.secrets == nil {
		return
	}
	endpoints := make([]string, 0, len(p.members))
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() {
			continue
		}
		endpoints = append(endpoints, ClientURL(p.cluster, member.Name))
	}
	p.endpoints = endpoints
	if len(endpoints) == 0 {
		return
	}
	admin := p.secrets[p.cluster.Name+adminSuffix]
	p.identity = Identity{CA: admin.Data["ca.crt"], Certificate: admin.Data["tls.crt"], Key: admin.Data["tls.key"]}
	protocol, err := p.r.Dial(ctx, endpoints, p.identity)
	if err != nil {
		p.liveErr = err
		return
	}
	p.protocol = protocol
	protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
	defer cancel()
	listed, clusterID, err := protocol.Members(protocolCtx)
	if err != nil {
		// No list to report: the members keep the names and IDs the last
		// pass observed, and each known member is probed on its own because
		// a Status RPC needs no quorum — a cluster that lost its quorum
		// still says which of its members answer. The pass reports
		// Unavailable and changes nothing of the cluster.
		p.liveErr = err
		known := make([]Member, len(p.status.Members))
		for i, member := range p.status.Members {
			id, _ := strconv.ParseUint(member.MemberID, 10, 64) // a malformed ID only reads as not listed
			known[i] = Member{ID: id, Name: member.Name, ClientURL: ClientURL(p.cluster, member.Name)}
		}
		for i, probed := range protocol.MemberStatuses(protocolCtx, known) {
			p.status.Members[i].Ready = probed.Ready
		}
		return
	}
	p.live = true
	p.listed = listed
	p.liveClusterID = clusterID
	if clusterID != 0 && p.status.ClusterID == "" {
		p.status.ClusterID = strconv.FormatUint(clusterID, 10)
	}
	p.status.Version = observedVersion(p.cluster, listed)
	p.status.Members = statusMembers(p.cluster, p.members, listed)
	p.alarms = p.collectAlarms(ctx, listed)
}

// loadPods reads the Pods of the members of the cluster into p.pods: what
// the member controller started, and what a restart left behind.
func (p *pass) loadPods(ctx context.Context) error {
	p.pods = map[string]*corev1.Pod{}
	var pods corev1.PodList
	if err := p.r.Client.List(ctx, &pods, client.InNamespace(p.cluster.Namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: p.cluster.Name}); err != nil {
		return fmt.Errorf("listing the Pods of EtcdCluster %s: %w", p.cluster.Name, err)
	}
	for i := range pods.Items {
		p.pods[pods.Items[i].Name] = &pods.Items[i]
	}
	return nil
}

// collectAlarms lists the active alarms of the cluster: the cluster-wide
// connection is asked, and every listed member with a client URL is asked in
// turn, each alarm counted once.
func (p *pass) collectAlarms(ctx context.Context, listed []Member) []Alarm {
	seen := map[string]bool{}
	var alarms []Alarm
	add := func(found []Alarm) {
		for _, alarm := range found {
			key := fmt.Sprintf("%s/%d", alarm.Type, alarm.MemberID)
			if seen[key] {
				continue
			}
			seen[key] = true
			alarms = append(alarms, alarm)
		}
	}
	appendFrom := func(protocol Protocol) {
		protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
		defer cancel()
		found, err := protocol.Alarms(protocolCtx)
		if err == nil {
			add(found)
		}
	}
	if p.protocol != nil {
		appendFrom(p.protocol)
	}
	for _, member := range listed {
		if member.ClientURL == "" {
			continue
		}
		protocol, err := p.r.Dial(ctx, []string{member.ClientURL}, p.identity)
		if err != nil {
			continue
		}
		appendFrom(protocol)
		// Closing failure leaves nothing a retry fixes.
		_ = protocol.Close()
	}
	return alarms
}

// unreachableStage is the stage of a pass whose live refresh failed.
func (p *pass) unreachableStage() stage {
	if p.status.ClusterID == "" {
		name := "the seed"
		if len(p.members) > 0 {
			name = p.members[0].Name
		}
		if p.cluster.Spec.Snapshot != nil {
			return p.snapshotStage(name)
		}
		if p.liveErr != nil {
			return progressing(etcdv1alpha1.ReasonEtcdMemberNotReady, "%s is forming the cluster; etcd does not answer yet: %v", name, p.liveErr)
		}
		return progressing(etcdv1alpha1.ReasonEtcdMemberNotReady, "%s is forming the cluster; no member answers yet", name)
	}
	if p.liveErr != nil {
		return progressing(etcdv1alpha1.ReasonEtcdUnavailable, "no member answers the etcd protocol: %v", p.liveErr)
	}
	return progressing(etcdv1alpha1.ReasonEtcdUnavailable, "no member answers the etcd protocol")
}

// scaledToZeroStage is the stage of a cluster scaled to zero: no member runs,
// and the data claim of its last member, when one was retained, is named in
// status.retainedDataClaim.
func (p *pass) scaledToZeroStage() stage {
	message := "scaled to 0 members: no member runs"
	if p.status.RetainedDataClaim != "" {
		message = fmt.Sprintf("scaled to 0 members: no member runs; the data claim %s is retained", p.status.RetainedDataClaim)
	}
	return stage{phase: etcdv1alpha1.EtcdClusterPhasePending, reason: etcdv1alpha1.ReasonEtcdScaledToZero,
		message: message, requeue: settledRequeue}
}

// formingStage is the stage while nothing is listed yet: the seed is forming
// the cluster, or restoring its snapshot.
func (p *pass) formingStage() stage {
	name := p.members[0].Name
	if p.cluster.Spec.Snapshot != nil && p.status.ClusterID == "" {
		return p.snapshotStage(name)
	}
	return progressing(etcdv1alpha1.ReasonEtcdMemberNotReady, "%s is forming the cluster; no member answers yet", name)
}

// snapshotStage reports the restore of the seed's snapshot from the Pod's
// init container state.
func (p *pass) snapshotStage(name string) stage {
	if pod := p.pods[name]; pod != nil {
		for _, status := range pod.Status.InitContainerStatuses {
			if status.Name != "restore" {
				continue
			}
			if term := status.State.Terminated; term != nil && term.ExitCode != 0 {
				return failed(etcdv1alpha1.ReasonEtcdSnapshotRestoreFailed,
					"the snapshot restore of %s failed with exit code %d: %s", name, term.ExitCode, term.Message)
			}
		}
	}
	return progressing(etcdv1alpha1.ReasonEtcdSnapshotRestorePending,
		"%s is restoring the snapshot from s3://%s/%s", name, p.cluster.Spec.Snapshot.S3.Bucket, p.cluster.Spec.Snapshot.S3.Key)
}

// finish syncs the member statuses, ensures the PDB and writes the cluster
// status once.
func (p *pass) finish(ctx context.Context, s stage, err error) (ctrl.Result, error) {
	if err != nil {
		return p.r.stopped(ctx, p.cluster, *p.status, p.block, err)
	}
	if syncErr := p.syncMembers(ctx, false); syncErr != nil {
		var foreign *foreignError
		var fatal *permanentError
		switch {
		case errors.As(syncErr, &foreign):
			return p.r.report(ctx, p.cluster, *p.status, p.block, failed(etcdv1alpha1.ReasonEtcdObjectConflict, "%v", syncErr))
		case errors.As(syncErr, &fatal):
			return p.r.report(ctx, p.cluster, *p.status, p.block, failed(etcdv1alpha1.ReasonEtcdProvisioningFailed, "%v", syncErr))
		}
		return ctrl.Result{}, syncErr
	}
	if pdbErr := p.ensurePDB(ctx); pdbErr != nil {
		var foreign *foreignError
		var fatal *permanentError
		switch {
		case errors.As(pdbErr, &foreign):
			s = failed(etcdv1alpha1.ReasonEtcdObjectConflict, "%v", pdbErr)
		case errors.As(pdbErr, &fatal):
			s = failed(etcdv1alpha1.ReasonEtcdProvisioningFailed, "%v", pdbErr)
		default:
			return ctrl.Result{}, pdbErr
		}
	}
	wait, backupErr := p.reconcileBackup(ctx)
	if backupErr != nil {
		return ctrl.Result{}, fmt.Errorf("converging the backup schedule of EtcdCluster %s: %w", p.cluster.Name, backupErr)
	}
	if wait > 0 && (s.requeue <= 0 || wait < s.requeue) {
		s.requeue = wait
	}
	return p.r.report(ctx, p.cluster, *p.status, p.block, s)
}

// ensurePDB converges the PodDisruptionBudget of the voter Pods.
func (p *pass) ensurePDB(ctx context.Context) error {
	liveVoters := 0
	for _, member := range p.listed {
		if !member.Learner {
			liveVoters++
		}
	}
	if !p.live {
		for _, member := range p.status.Members {
			if member.State == etcdv1alpha1.EtcdMemberVoter {
				liveVoters++
			}
		}
	}
	desired, err := PDB(p.cluster, liveVoters, int(p.cluster.Spec.Replicas), p.r.Scheme)
	if err != nil {
		return &permanentError{err: err}
	}
	_, err = converge(ctx, p.r.Client, p.r.directReader(), &policyv1.PodDisruptionBudget{}, desired,
		adoptObject(p.cluster, etcdv1alpha1.EtcdClusterLabel, "PodDisruptionBudget",
			replaceField(func(pdb *policyv1.PodDisruptionBudget) *policyv1.PodDisruptionBudgetSpec { return &pdb.Spec })))
	return err
}

// moveLeader transfers leadership away from victim, best-effort, before the
// member is removed or restarted: a failed transfer is left to the Raft
// election that follows.
func (p *pass) moveLeader(ctx context.Context, listed []Member, victim Member) {
	if !victim.Leader || victim.ClientURL == "" {
		return
	}
	target, ok := leaderCandidate(listed, victim.ID)
	if !ok {
		return
	}
	protocol, err := p.r.Dial(ctx, []string{victim.ClientURL}, p.identity)
	if err != nil {
		ctrl.LoggerFrom(ctx).V(1).Info("could not dial the leader to move leadership", "member", victim.Name, "error", err)
		return
	}
	defer func() {
		// Closing failure leaves nothing a retry fixes.
		_ = protocol.Close()
	}()
	protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
	defer cancel()
	if err := protocol.MoveLeader(protocolCtx, target.ID); err != nil {
		ctrl.LoggerFrom(ctx).V(1).Info("moving leadership failed; an election follows", "from", victim.Name, "to", target.Name, "error", err)
	}
}
