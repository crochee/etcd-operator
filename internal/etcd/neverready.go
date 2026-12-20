package etcd

import (
	"context"
	"fmt"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The never-ready guard: a member whose Pod does not come up on the Pod
// template it was just given — a bad etcd flag, typically — must not enter
// the recreate ladder, and must never be replaced for it: recreating the Pod
// cannot fix the template, and replacing the member would delete its data.
// The member's readiness is remembered as the template hash it last answered
// under (EtcdMemberReadyTemplateHashAnnotation).

// memberPodTemplateHash returns the hash of the Pod template in the spec of
// the member as the member controller renders it: the template with what the
// etcd protocol requires overlaid, without the Secrets and the trust bundle
// its Pod mounts — a renewed certificate is not a template change. The second
// result is false when the member has no template in its spec or the template
// cannot be rendered: no Pod comes up on it.
func memberPodTemplateHash(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember) (string, bool) {
	if member.Spec.PodTemplate == nil {
		return "", false
	}
	built, err := memberTemplate(cluster, member, member.Spec.PodTemplate)
	if err != nil {
		return "", false
	}
	return TemplateHash(built, nil, nil), true
}

// neverReadyOnTemplate reports whether the member has not answered the etcd
// protocol once since the Pod template in its spec was last set: the
// annotation names the template hash the member last answered under, and a
// member whose annotation names another hash, or none, never came up on the
// template it was given.
func neverReadyOnTemplate(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember) bool {
	if member.Spec.PodTemplate == nil {
		return false
	}
	hash, ok := memberPodTemplateHash(cluster, member)
	if !ok {
		// A template that cannot be rendered starts no Pod: the member never
		// comes up on it.
		return true
	}
	return member.Annotations[etcdv1alpha1.EtcdMemberReadyTemplateHashAnnotation] != hash
}

// recordReadyTemplate writes on the member the hash of the Pod template it
// answered the etcd protocol under, when the annotation does not name it yet.
// A member still answering from a Pod built from an earlier template — the
// roll handed it a new template and its Pod has not restarted on it yet — is
// left alone: the template it is Ready on is not the one its spec names.
func (p *pass) recordReadyTemplate(ctx context.Context, member *etcdv1alpha1.EtcdMember) error {
	hash, ok := memberPodTemplateHash(p.cluster, member)
	if !ok {
		return nil
	}
	if member.Annotations[etcdv1alpha1.EtcdMemberReadyTemplateHashAnnotation] == hash {
		return nil
	}
	pod := p.pods[member.Name]
	if pod == nil || !pod.DeletionTimestamp.IsZero() {
		return nil
	}
	// The hash the Pod carries names the template, the Secrets and the trust
	// bundle it was built from: only a Pod at the hash of the member's
	// template now answers under that template.
	if full, err := p.memberHash(ctx, member); err != nil ||
		pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] != full {
		// The Secrets are not issued yet or the Pod is still the old one: this
		// pass observed nothing that makes the member Ready on its template.
		return nil
	}
	base := member.DeepCopy()
	if member.Annotations == nil {
		member.Annotations = map[string]string{}
	}
	member.Annotations[etcdv1alpha1.EtcdMemberReadyTemplateHashAnnotation] = hash
	if err := p.r.Client.Patch(ctx, member, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("recording the template EtcdMember %s last answered on: %w", member.Name, err)
	}
	return nil
}

// rollNeverReady restarts a member that has not answered once on the Pod
// template in its spec on a template that can still get it up, when the
// cluster asks for another one: a member the operator manages takes the
// template the cluster renders now when the version gate lets it roll there,
// and a member whose user changed its template keeps its own and has its Pod
// restarted on it. The roll waits for the readiness gate, which a member that
// does not answer holds, so the hand-over happens here instead. It reports
// false when the member carries the template the cluster asks for and its Pod
// is built from it: there is nothing to roll.
func (p *pass) rollNeverReady(ctx context.Context, member *etcdv1alpha1.EtcdMember) (bool, stage, error) {
	if !isManualMember(member) {
		if apiequality.Semantic.DeepEqual(member.Spec.PodTemplate, p.template) {
			return false, stage{}, nil
		}
		if !upgradeCompatible(templateVersion(p.template, p.cluster.Spec.Version),
			templateVersion(member.Spec.PodTemplate, p.cluster.Spec.Version)) {
			return false, stage{}, nil
		}
		if err := p.patchMemberTemplate(ctx, member, p.template); err != nil {
			return true, stage{}, err
		}
		hash, err := p.memberHash(ctx, member)
		if err != nil {
			return true, stage{}, err
		}
		if pod := p.pods[member.Name]; pod != nil && pod.DeletionTimestamp.IsZero() &&
			pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] != hash {
			if err := p.authorizeRestart(ctx, member, hash); err != nil {
				return true, stage{}, err
			}
		}
		return true, progressing(etcdv1alpha1.ReasonEtcdMemberRolling,
			"%s has not come up on the Pod template it was given; it takes the template the cluster renders now", member.Name), nil
	}
	// A manual member keeps the template its user gave it: when the user
	// changed it, its Pod is restarted on that template.
	hash, err := p.memberHash(ctx, member)
	if err != nil {
		return true, stage{}, err
	}
	pod := p.pods[member.Name]
	if pod == nil || !pod.DeletionTimestamp.IsZero() ||
		pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] == hash {
		return false, stage{}, nil
	}
	if err := p.authorizeRestart(ctx, member, hash); err != nil {
		return true, stage{}, err
	}
	return true, progressing(etcdv1alpha1.ReasonEtcdMemberRolling,
		"%s has not come up on the Pod template it was given; its Pod is restarted on the template it has now", member.Name), nil
}

// neverReadyMemberCheck runs the never-ready guard for one member that is not
// Ready on the Pod template in its spec: it hands the member another template
// when the cluster asks for one, and past the ready timeout reports
// MemberNeverReady instead of recreating or replacing it.
func (p *pass) neverReadyMemberCheck(ctx context.Context, member *etcdv1alpha1.EtcdMember) (bool, stage, error) {
	if done, s, err := p.rollNeverReady(ctx, member); done || err != nil {
		return done, s, err
	}
	if p.now.Sub(unreadySince(member, p.now)) < p.r.memberReadyTimeout() {
		return false, stage{}, nil
	}
	return true, failed(etcdv1alpha1.ReasonEtcdMemberNeverReady,
		"%s has not been Ready once on the Pod template it was given; it is neither recreated nor replaced", member.Name), nil
}

// neverReadyWithoutLiveEtcd runs the never-ready guard when live etcd does
// not answer or lists nothing yet: past the ready timeout a member that never
// answered on its current template reports MemberNeverReady instead of being
// left forming or unavailable forever.
func (p *pass) neverReadyWithoutLiveEtcd(ctx context.Context) (bool, stage, error) {
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() || foreignOwner(member, p.cluster) != nil {
			continue
		}
		if !neverReadyOnTemplate(p.cluster, member) {
			continue
		}
		if done, s, err := p.neverReadyMemberCheck(ctx, member); done || err != nil {
			return done, s, err
		}
	}
	return false, stage{}, nil
}
