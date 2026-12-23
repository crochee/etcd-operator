package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EtcdClusterLabel marks the objects the operator creates for an EtcdCluster,
// the EtcdMembers of it and the EtcdSnapshots of its members; its value is
// the name of the EtcdCluster. An EtcdMember names its cluster by this label
// alone: the operator lists the members of a cluster by it.
const EtcdClusterLabel = "etcd.crochee.io/cluster"

// EtcdMemberLabel marks the Pod and the claim of an EtcdMember, and the
// EtcdSnapshots taken from it; its value is the name of the EtcdMember.
const EtcdMemberLabel = "etcd.crochee.io/member"

// EtcdMemberRoleLabel marks the part a member Pod takes in the consensus, for
// the PodDisruptionBudget to select the voter Pods: EtcdRoleVoter or
// EtcdRoleLearner.
const EtcdMemberRoleLabel = "etcd.crochee.io/role"

const (
	// EtcdRoleVoter is the role value of a Pod whose member is a voter.
	EtcdRoleVoter = "voter"
	// EtcdRoleLearner is the role value of a Pod whose member is a learner.
	EtcdRoleLearner = "learner"
)

// EtcdRetainedDataLabel marks the data claim of the last member of an
// EtcdCluster scaled to zero: its value is "true", the claim is owned by the
// EtcdCluster instead of the EtcdMember, and the member controller skips it
// when it cleans up the member. It is the claim the operator keeps so that
// scaling to zero does not lose the data.
const EtcdRetainedDataLabel = "etcd.crochee.io/retained-data"

// EtcdClusterAcceptEmptyAnnotation is the user's explicit acceptance of an
// empty cluster when the retained data claim is gone or no longer holds the
// latched etcd cluster: set it to "true" and the operator discards the
// unusable retained data, seeds a new empty cluster and latches its new
// cluster ID.
const EtcdClusterAcceptEmptyAnnotation = "etcd.crochee.io/accept-empty-cluster"

// EtcdTrustedCAConfigMapSuffix is what follows the name of an EtcdCluster in
// the name of the ConfigMap holding the CA bundle its members mount, under
// ca.crt, and its own CA under EtcdOwnCAKey.
const EtcdTrustedCAConfigMapSuffix = "-trusted-ca"

// EtcdOwnCAKey is the key of the trusted CA ConfigMap holding the part of the
// bundle that is the EtcdCluster's own CA: the CA certificates its members
// and clients present are checked against, before any trusted client CA.
const EtcdOwnCAKey = "own.crt"

// EtcdClientCALabel marks a Secret in the namespace of an EtcdCluster whose
// ca.crt key holds a PEM certificate authority the members also trust for
// client certificates: a consumer outside the operator declares its CA this
// way, without the operator managing its users or roles.
const EtcdClientCALabel = "etcd.crochee.io/client-ca"

// EtcdClientCAKey is the key of a labelled client CA Secret holding the PEM.
const EtcdClientCAKey = "ca.crt"

// EtcdMemberRemovedAnnotation marks an EtcdMember the EtcdCluster controller
// has taken out of the etcd configuration, or whose EtcdCluster is going
// away: the member controller deletes its Pod and claims and releases its
// finalizer.
const EtcdMemberRemovedAnnotation = "etcd.crochee.io/removed-from-etcd"

// EtcdRestartAnnotation is the one token the two controllers coordinate
// with, on the EtcdMember and on its Pod: the EtcdCluster controller writes
// it on one member at a time — the Pod hash it wants the member's Pod to be
// built from (a roll, a renewed certificate) or recreate-<n> (a recreate) —
// and the member controller stamps it on the Pod it starts. A Pod whose token
// is not the one its member carries is deleted and started again from the
// member's spec.
const EtcdRestartAnnotation = "etcd.crochee.io/restart"

// EtcdMemberReadyTemplateHashAnnotation is the hash of the Pod template the
// member was last observed answering the etcd protocol under, as its member
// spec named it then. A member whose annotation names another hash, or none,
// has not been Ready once since its template last changed: its Pod does not
// come up on the template it was given, so the operator neither recreates nor
// replaces the member.
const EtcdMemberReadyTemplateHashAnnotation = "etcd.crochee.io/ready-template-hash"

// EtcdPodTemplateHashAnnotation is on every member Pod: it identifies what the
// Pod was made of when it started, the Pod template the operator rendered
// from the spec of its EtcdCluster together with the certificate data of
// every Secret the Pod mounts. A Pod whose annotation differs from what the
// current template and Secrets hash to is out of date.
const EtcdPodTemplateHashAnnotation = "etcd.crochee.io/pod-template-hash"

// EtcdAdminUser is the common name of the certificate the operator
// administers an EtcdCluster with. Once the EtcdCluster authenticates its
// clients, the common name of a certificate is the etcd user it identifies,
// so this is the etcd user that holds the root role: the one that never locks
// the operator out.
const EtcdAdminUser = "etcd-admin"

// MaxEtcdClusterNameLength is the most characters the name of an EtcdCluster
// may have. Its members are named <etcdcluster>-<ordinal>, and that is the
// hostname of the member's Pod, at most 63 characters.
const MaxEtcdClusterNameLength = 53

// EtcdProtectedArgs are the etcd flags the operator must own: the member's
// identity, its data directory, its listening and advertised addresses, its
// initial cluster and its TLS settings. A Pod template whose etcd container
// sets any of them is refused rather than silently overridden or dropped.
// Every other flag passes through.
var EtcdProtectedArgs = []string{
	"--name",
	"--data-dir",
	"--listen-peer-urls",
	"--listen-client-urls",
	"--initial-advertise-peer-urls",
	"--advertise-client-urls",
	"--initial-cluster",
	"--initial-cluster-token",
	"--initial-cluster-state",
	"--cert-file",
	"--key-file",
	"--trusted-ca-file",
	"--peer-cert-file",
	"--peer-key-file",
	"--peer-trusted-ca-file",
	"--client-cert-auth",
	"--peer-client-cert-auth",
}

// EtcdClusterFinalizer holds the deletion of an EtcdCluster until none of its
// EtcdMembers is left. While another finalizer holds the object, the operator
// keeps the etcd cluster serving: a consumer that needs the cluster alive
// holds a finalizer on it, and the operator tears down only once its own
// finalizer is the last one left.
const EtcdClusterFinalizer = "etcd.crochee.io/etcd-cluster"

// EtcdMemberFinalizer holds the deletion of an EtcdMember until the member is
// out of the configuration of its etcd cluster, or the etcd cluster itself is
// going away: an etcd member that vanishes with its Pod still in the
// configuration is a ghost the rest of the cluster has to count for quorum.
const EtcdMemberFinalizer = "etcd.crochee.io/etcd-member"

// ConditionReady is the condition that says whether the etcd cluster is up
// with every member. It is the standard Ready condition of the cluster and
// of its members.
const ConditionReady = "Ready"

// The conditions an EtcdCluster reports, besides Ready.
const (
	// ConditionQuorumAtRisk: fewer members are ready than the etcd cluster
	// needs to keep a majority of its voters.
	ConditionQuorumAtRisk = "QuorumAtRisk"

	// ConditionUpgradeBlocked: the Pod template the cluster renders asks for
	// an etcd version its members cannot be rolled to: a downgrade, or more
	// than one minor version above the version a member runs. The members
	// keep the template and the Pods they have, and no member is added or
	// joined, until the desired version is compatible again.
	ConditionUpgradeBlocked = "UpgradeBlocked"
)

// EtcdClusterPhase is the phase of an EtcdCluster's lifecycle.
// +kubebuilder:validation:Enum=Pending;Provisioning;Ready;Failed
type EtcdClusterPhase string

const (
	// EtcdClusterPhasePending: the EtcdCluster exists but the operator has not acted on it yet.
	EtcdClusterPhasePending EtcdClusterPhase = "Pending"
	// EtcdClusterPhaseProvisioning: the operator is bringing the etcd cluster up.
	EtcdClusterPhaseProvisioning EtcdClusterPhase = "Provisioning"
	// EtcdClusterPhaseReady: every member is Ready and the etcd cluster authenticates its clients.
	EtcdClusterPhaseReady EtcdClusterPhase = "Ready"
	// EtcdClusterPhaseFailed: a step of provisioning hit a failure that only a user can fix; Ready says which.
	EtcdClusterPhaseFailed EtcdClusterPhase = "Failed"
)

// EtcdMemberState is the part a member takes in the consensus of its etcd
// cluster: a learner receives what the cluster agrees on but takes no part in
// agreeing, a voter does both.
// +kubebuilder:validation:Enum=Learner;Voter
type EtcdMemberState string

const (
	// EtcdMemberLearner: the member is catching up; it counts for neither quorum nor leadership.
	EtcdMemberLearner EtcdMemberState = "Learner"
	// EtcdMemberVoter: the member has a vote.
	EtcdMemberVoter EtcdMemberState = "Voter"
)

// EtcdMemberPhase is the phase of an EtcdMember's lifecycle. It is written
// before the action it announces, so that a pass that crashes mid-way finds
// the intent on the next one.
// +kubebuilder:validation:Enum=Pending;Provisioning;Ready;Recreating;Replacing;Terminating
type EtcdMemberPhase string

const (
	// EtcdMemberPhasePending: the member exists but its claim is not there yet.
	EtcdMemberPhasePending EtcdMemberPhase = "Pending"
	// EtcdMemberPhaseProvisioning: the claim is there, the member is added to etcd and its Pod runs.
	EtcdMemberPhaseProvisioning EtcdMemberPhase = "Provisioning"
	// EtcdMemberPhaseReady: the member answers the etcd protocol as a voter.
	EtcdMemberPhaseReady EtcdMemberPhase = "Ready"
	// EtcdMemberPhaseRecreating: the member's Pod is being recreated on the same identity.
	EtcdMemberPhaseRecreating EtcdMemberPhase = "Recreating"
	// EtcdMemberPhaseReplacing: the member is being removed from etcd to be replaced by a new
	// member at the same ordinal.
	EtcdMemberPhaseReplacing EtcdMemberPhase = "Replacing"
	// EtcdMemberPhaseTerminating: the member has a deletion timestamp.
	EtcdMemberPhaseTerminating EtcdMemberPhase = "Terminating"
)

// Reasons of the conditions of an EtcdCluster. They are part of the API:
// alerts and tests key off them, so a reason changes only when its meaning does.
const (
	// ReasonEtcdMembersReady: every member is a Ready voter and the etcd
	// cluster authenticates its clients. Ready says so.
	ReasonEtcdMembersReady = "MembersReady"

	// Reasons Ready is False while the operator is still working on it; each
	// names the step it waits for.
	//
	// ReasonEtcdCertificatesPending: cert-manager has not issued every
	// certificate of the EtcdCluster yet; the message names the ones it
	// waits for.
	ReasonEtcdCertificatesPending = "CertificatesPending"
	// ReasonEtcdMemberNotReady: a member does not answer yet, the first one
	// while it forms the cluster included; the message names it.
	ReasonEtcdMemberNotReady = "MemberNotReady"
	// ReasonEtcdMemberJoining: a member is being added as a learner or
	// promoted to a voter; the message names it and the step.
	ReasonEtcdMemberJoining = "MemberJoining"
	// ReasonEtcdMemberRolling: a member is being restarted so that its Pod
	// runs the template and the certificates the operator renders now, one
	// member at a time; the message names it.
	ReasonEtcdMemberRolling = "MemberRolling"
	// ReasonEtcdReplacingMember: a member is being removed from etcd and
	// replaced at the same ordinal after a data loss, a corrupt store, or too
	// many recreates.
	ReasonEtcdReplacingMember = "ReplacingMember"
	// ReasonEtcdAlarm: an etcd alarm is active and the operator is remediating
	// it; the message names the alarm.
	ReasonEtcdAlarm = "Alarm"
	// ReasonEtcdAuthNotEnabled: the etcd cluster does not authenticate its
	// clients yet; the message says why the operator has not turned it on.
	ReasonEtcdAuthNotEnabled = "AuthNotEnabled"
	// ReasonEtcdUnavailable: no member answers the operator on the etcd
	// protocol; the message says what the last one replied.
	ReasonEtcdUnavailable = "Unavailable"
	// ReasonEtcdSnapshotRestorePending: the seed member is restoring the
	// configured snapshot before the cluster forms.
	ReasonEtcdSnapshotRestorePending = "SnapshotRestorePending"
	// ReasonEtcdScaledToZero: spec.replicas is 0 and no member runs; the
	// cluster is stopped on purpose. status.retainedDataClaim names the
	// data claim kept for scaling back up, when one is retained.
	ReasonEtcdScaledToZero = "ScaledToZero"

	// Reasons Ready is False and no retry of the operator's moves it on.
	//
	// ReasonEtcdIssuerMissing: the Issuer that spec.ca.issuerRef names does
	// not exist in the namespace of the EtcdCluster.
	ReasonEtcdIssuerMissing = "IssuerMissing"
	// ReasonEtcdCertificatesFailed: cert-manager failed to issue a
	// certificate of the EtcdCluster; the message names it and says why.
	ReasonEtcdCertificatesFailed = "CertificatesFailed"
	// ReasonEtcdObjectConflict: an object named like one the operator creates
	// for the EtcdCluster exists, but the operator did not create it for the
	// EtcdCluster. The operator neither adopts nor overwrites it; the message
	// says what is in the way.
	ReasonEtcdObjectConflict = "ObjectConflict"
	// ReasonEtcdProvisioningFailed: a write the operator needs was refused
	// for good, or the manifests cannot be built from the spec; the message
	// names what and why.
	ReasonEtcdProvisioningFailed = "ProvisioningFailed"
	// ReasonEtcdProtectedFlag: the Pod template's etcd container sets a flag
	// in EtcdProtectedArgs that the operator owns; the message names the
	// flag. The members, Pods and claims are left as they are.
	ReasonEtcdProtectedFlag = "ProtectedFlag"
	// ReasonEtcdSnapshotRestoreFailed: the seed member failed to restore the
	// configured snapshot; the message names the Pod and the failure.
	ReasonEtcdSnapshotRestoreFailed = "SnapshotRestoreFailed"
	// ReasonEtcdMemberNeverReady: a member has not answered the etcd
	// protocol once since the Pod template in its spec was last set: its Pod
	// does not come up on the template it was given, so the operator neither
	// recreates nor replaces it. The message names the member; fixing the
	// template moves it on.
	ReasonEtcdMemberNeverReady = "MemberNeverReady"

	// ReasonEtcdRetainedDataUnavailable: the data claim retained from the
	// last member scaled to zero is gone or being deleted, or the member
	// resuming it reports a different etcd cluster ID than the one latched
	// in status.clusterID. The operator refuses to resume the cluster and
	// leaves it as it is until the user accepts an empty cluster with
	// EtcdClusterAcceptEmptyAnnotation.
	ReasonEtcdRetainedDataUnavailable = "RetainedDataUnavailable"

	// Reasons of QuorumAtRisk.
	//
	// ReasonEtcdQuorumAtRisk: fewer voters are ready than a majority of them.
	ReasonEtcdQuorumAtRisk = "QuorumAtRisk"
	// ReasonEtcdQuorumWouldBreak: a removal or a restart the operator was
	// about to make would leave fewer voters answering than a majority of
	// the remaining voters; it is refused, and the message says what. Ready
	// is False with this reason then too: what is needed is the etcd
	// cluster's own health coming back.
	ReasonEtcdQuorumWouldBreak = "QuorumWouldBreak"
	// ReasonEtcdQuorumIntact: a majority of the voters is ready.
	ReasonEtcdQuorumIntact = "QuorumIntact"

	// Reasons of UpgradeBlocked.
	//
	// ReasonVersionIncompatible: the Pod template the cluster renders asks
	// for an etcd version a member cannot be rolled to: a downgrade, or more
	// than one minor version above the version the member runs.
	ReasonVersionIncompatible = "VersionIncompatible"
	// ReasonVersionsCompatible: the etcd version of the Pod template the
	// cluster renders is the version its members run, or one minor above.
	ReasonVersionsCompatible = "VersionsCompatible"
)

// Reasons of the Ready condition of an EtcdMember.
const (
	// ReasonMemberReady: the member answers the etcd protocol and is a voter.
	ReasonMemberReady = "MemberReady"
	// ReasonMemberMembershipPending: etcd does not list the member yet, so
	// its Pod has not been started: the EtcdCluster adds it as a learner.
	ReasonMemberMembershipPending = "MembershipPending"
	// ReasonMemberNotReady: the member's Pod does not answer the etcd
	// protocol, or it is still a learner.
	ReasonMemberNotReady = "MemberNotReady"
	// ReasonMemberDataLost: the claim the member keeps its data on is gone,
	// or on its way out; an empty data directory must never start with the
	// member's identity, so the EtcdCluster removes the member from etcd and
	// replaces it with a new one at the same ordinal.
	ReasonMemberDataLost = "DataLost"
	// ReasonMemberClusterMissing: the EtcdCluster the member names does not exist.
	ReasonMemberClusterMissing = "EtcdClusterMissing"
	// ReasonMemberClusterNotReady: the EtcdCluster has no Pod template or no
	// certificates yet, so there is nothing to start the member's Pod with.
	ReasonMemberClusterNotReady = "EtcdClusterNotReady"
)

// EtcdIssuerRef names an Issuer of cert-manager.io in the namespace of the
// EtcdCluster. There is no ClusterIssuer here: the key of the CA stays in the
// one namespace, and so does everything signed by it.
type EtcdIssuerRef struct {
	// Name is the name of the Issuer, in the namespace of the EtcdCluster.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
}

// EtcdCASpec says who signs the certificates of an EtcdCluster.
type EtcdCASpec struct {
	// IssuerRef names the Issuer that signs them. Left out, the operator
	// builds a CA of the EtcdCluster's own: a selfsigned Issuer, the root
	// certificate and the CA Issuer signing with it, all in the namespace of
	// the EtcdCluster. Either way cannot change once the EtcdCluster is
	// created: every member was started trusting the CA it began with.
	// +optional
	IssuerRef *EtcdIssuerRef `json:"issuerRef,omitempty"`

	// RotateBefore is how long before the CA of a self-CA EtcdCluster expires
	// the operator starts rotating it. The CA is issued for ten years, so the
	// default of a year leaves a year for the rotation to complete. A
	// rotation also starts when the EtcdCluster carries the
	// etcd.crochee.io/rotate-ca annotation. It has no effect on an EtcdCluster
	// that names an IssuerRef: that CA is rotated with its Issuer.
	// +kubebuilder:default="8760h"
	// +kubebuilder:validation:Format=duration
	// +optional
	RotateBefore *metav1.Duration `json:"rotateBefore,omitempty"`
}

// EtcdClaimTemplate is a claim every member keeps: one claim per template
// per member, named <name>-<member>. The template named data is the claim
// etcd keeps its data on: the operator mounts it at the data directory.
type EtcdClaimTemplate struct {
	// Name is the name of the template, the name its volume carries in the
	// Pod, and the prefix of the claim of every member.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=47
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Spec is the claim the members ask for.
	Spec corev1.PersistentVolumeClaimSpec `json:"spec"`
}

// EtcdS3Snapshot names one snapshot object in an S3-compatible bucket. It is
// the bootstrap restore input of EtcdCluster.spec.snapshot.s3, read once by the
// seed member at bootstrap, and the runtime destination of an EtcdSnapshot or
// a backup schedule, written once per snapshot: no List permission is needed.
type EtcdS3Snapshot struct {
	// Bucket is the bucket holding the snapshot object.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	Bucket string `json:"bucket"`

	// Key is the key of the snapshot object in the bucket, as etcdctl
	// snapshot save wrote it.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	Key string `json:"key"`

	// Endpoint is the URL of an S3-compatible service. Left out, AWS S3 in
	// the region is used.
	// +kubebuilder:validation:Pattern=`^https://.*$`
	// +kubebuilder:validation:MaxLength=2048
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// Region is the AWS region of the bucket, and the region the request is
	// signed for.
	// +kubebuilder:default="us-east-1"
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Region string `json:"region,omitempty"`

	// CredentialsSecret names a Secret in the namespace of the EtcdCluster
	// holding accessKeyID and secretAccessKey, and optionally sessionToken,
	// under those keys.
	CredentialsSecret corev1.LocalObjectReference `json:"credentialsSecret"`

	// CACertSecret names a Secret in the namespace of the EtcdCluster holding
	// ca.crt under that key, the CA the snapshot endpoint is verified with
	// when it is not signed by a public root.
	// +optional
	CACertSecret *corev1.LocalObjectReference `json:"caCertSecret,omitempty"`
}

// EtcdClusterSnapshotSpec says from what snapshot a new EtcdCluster is
// bootstrapped. It is read at bootstrap only: the seed member restores it
// before the cluster forms, and the rest of the members join as learners.
// EtcdSnapshotSpec is the spec of an EtcdSnapshot, a snapshot taken from a
// member of a running cluster.
type EtcdClusterSnapshotSpec struct {
	// S3 is the snapshot object the seed member restores.
	S3 EtcdS3Snapshot `json:"s3"`
}

// EtcdClusterBackupSpec declares the backup schedule of an EtcdCluster: every
// interval the operator takes one EtcdSnapshot per member, and per member it
// keeps the newest retention scheduled snapshots. every, retention and
// destination are set together or all left out.
// +kubebuilder:validation:XValidation:rule="has(self.every) && has(self.retention) && has(self.destination)",message="every, retention and destination must be set together"
// +kubebuilder:validation:XValidation:rule="!has(self.every) || duration(self.every) >= duration('1m')",fieldPath=.every,message="every must be at least 1m"
type EtcdClusterBackupSpec struct {
	// Every is how often the operator takes a snapshot of every member.
	// +kubebuilder:validation:Format=duration
	// +optional
	Every *metav1.Duration `json:"every,omitempty"`

	// Retention is how many scheduled snapshots the operator keeps per
	// member. Older scheduled snapshots are marked for pruning and deleted;
	// snapshots a user created by hand are never pruned.
	// +kubebuilder:validation:Minimum=1
	// +optional
	Retention *int32 `json:"retention,omitempty"`

	// Destination is where the scheduled snapshots are written: exactly one
	// of s3 or pvc, the same shape as EtcdSnapshot.spec.destination.
	// +optional
	Destination *EtcdSnapshotDestination `json:"destination,omitempty"`
}

// EtcdClusterSpec defines the desired state of an EtcdCluster.
// The first rule judges a spec without replicas too, because the API server
// checks every default, the default of replicas included, against the rules.
// +kubebuilder:validation:XValidation:rule="!has(self.replicas) || self.replicas == 0 || self.replicas % 2 == 1",fieldPath=.replicas,message="replicas must be 0 or an odd number: 0, 1, 3, 5 or 7"
// +kubebuilder:validation:XValidation:rule="(has(oldSelf.ca) && has(oldSelf.ca.issuerRef)) == (has(self.ca) && has(self.ca.issuerRef))",fieldPath=.ca,message="ca.issuerRef cannot be added or removed once the EtcdCluster is created"
// +kubebuilder:validation:XValidation:rule="!has(self.ca) || !has(self.ca.issuerRef) || (has(oldSelf.ca) && has(oldSelf.ca.issuerRef) && oldSelf.ca.issuerRef == self.ca.issuerRef)",fieldPath=.ca,message="ca.issuerRef cannot be changed once the EtcdCluster is created"
// +kubebuilder:validation:XValidation:rule="!has(self.ca) || !has(self.ca.rotateBefore) || duration(self.ca.rotateBefore) > duration('0s')",message="ca.rotateBefore must be positive"
// +kubebuilder:validation:XValidation:rule="self.volumeClaimTemplates.exists(x, x.name == 'data')",fieldPath=.volumeClaimTemplates,message="volumeClaimTemplates must hold a template named data: the claim etcd keeps its data on"
// +kubebuilder:validation:XValidation:rule="self.volumeClaimTemplates.all(x, self.volumeClaimTemplates.exists_one(y, y.name == x.name))",fieldPath=.volumeClaimTemplates,message="volumeClaimTemplates must have distinct names"
// +kubebuilder:validation:XValidation:rule="has(oldSelf.volumeClaimTemplates) && oldSelf.volumeClaimTemplates == self.volumeClaimTemplates",fieldPath=.volumeClaimTemplates,message="volumeClaimTemplates cannot be changed once the EtcdCluster is created"
// +kubebuilder:validation:XValidation:rule="has(oldSelf.snapshot) == has(self.snapshot) && (!has(self.snapshot) || oldSelf.snapshot == self.snapshot)",fieldPath=.snapshot,message="snapshot cannot be added, removed or changed once the EtcdCluster is created"
type EtcdClusterSpec struct {
	// Repository is the image repository of etcd every member runs, such as
	// registry.k8s.io/etcd. The image of the etcd container is
	// <repository>:<version>: it replaces whatever image the template names.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=200
	Repository string `json:"repository"`

	// Version is the etcd version every member runs, as the tag of its image:
	// 3.7.0, or 3.7.0-0 the way Kubernetes names its own. Changing it rolls
	// the members one at a time.
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^[0-9]+\.[0-9]+\.[0-9]+(-[0-9]+)?$`
	Version string `json:"version"`

	// Replicas is the number of members of the etcd cluster. It must be 0 or
	// odd for etcd to keep quorum. Growing it adds members one at a time,
	// each as a learner promoted once it has caught up; shrinking it removes
	// the highest ordinal that keeps quorum, one at a time. Zero stops the
	// cluster: no member runs, and the data claim of the last member is kept
	// and named by status.retainedDataClaim. It sizes the members the
	// operator creates: an EtcdMember a user created by hand does not count
	// against it and is never removed to scale down.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=7
	// +optional
	Replicas int32 `json:"replicas"`

	// VolumeClaimTemplates are the claims every member keeps its data on: one
	// claim per template per member, named <name>-<member>. The one named
	// data is mounted in the etcd container at its data directory. It cannot
	// change once the EtcdCluster is created.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=8
	VolumeClaimTemplates []EtcdClaimTemplate `json:"volumeClaimTemplates"`

	// CA says who signs the certificates of the EtcdCluster. Left out, the
	// operator builds a CA of the EtcdCluster's own.
	// +optional
	CA *EtcdCASpec `json:"ca,omitempty"`

	// Paused suppresses every change the operator would make to the cluster;
	// the status keeps being refreshed from what etcd reports.
	// +optional
	Paused bool `json:"paused,omitempty"`

	// Snapshot bootstraps a new EtcdCluster from one snapshot in S3-compatible
	// storage. It applies once at bootstrap, to the seed member, and cannot
	// change afterwards.
	// +optional
	Snapshot *EtcdClusterSnapshotSpec `json:"snapshot,omitempty"`

	// Backup declares the backup schedule of the cluster: every, retention
	// and destination are all set together or all left out. Left out, the
	// operator takes no scheduled snapshots.
	// +optional
	Backup *EtcdClusterBackupSpec `json:"backup,omitempty"`

	// PodTemplate is the Pod every member is built from, the user's input:
	// it has to hold a container named etcd. The operator overlays what the
	// etcd protocol requires: the image of the etcd container
	// (<repository>:<version>), its command, the certificate volumes and
	// mounts and the claims of spec.volumeClaimTemplates; the flags in the
	// etcd container's args are merged over the operator's (same-named user
	// flags win, other user flags follow, EtcdProtectedArgs are refused). The
	// rest (resources, probes, affinity, other volumes and containers) is the
	// user's. Each EtcdMember hands the template in its own spec to its Pod.
	PodTemplate *corev1.PodTemplateSpec `json:"podTemplate"`
}

// EtcdClusterMember reports one member of the etcd cluster as the protocol
// lists it.
type EtcdClusterMember struct {
	// Name is the name of the member's EtcdMember and Pod: <etcdcluster>-<ordinal>.
	Name string `json:"name"`

	// MemberID is the ID etcd gave the member, as its decimal string. It is
	// the member's identity for good, and it survives the Pod.
	// +kubebuilder:validation:Pattern=`^[0-9]+$`
	// +optional
	MemberID string `json:"memberID,omitempty"`

	// State is the part the member takes in the consensus.
	// +optional
	State EtcdMemberState `json:"state,omitempty"`

	// Ready reports whether the member answers the etcd protocol.
	// +optional
	Ready bool `json:"ready,omitempty"`
}

// EtcdCAStatus reports the Issuer that signs the certificates of an
// EtcdCluster: the one spec.ca.issuerRef names, or the CA Issuer the operator
// built.
type EtcdCAStatus struct {
	IssuerRef EtcdIssuerRef `json:"issuerRef"`

	// Rotation reports the rotation of the CA of a self-CA EtcdCluster.
	// +optional
	Rotation *CARotationStatus `json:"rotation,omitempty"`
}

// EtcdMaintenanceStatus reports the progress of an etcd alarm remediation,
// so that a pass that picks it up again does not redo a step already done.
type EtcdMaintenanceStatus struct {
	// Alarm is the alarm being remediated: NOSPACE or CORRUPT.
	// +optional
	Alarm string `json:"alarm,omitempty"`

	// CompactedRevision is the revision the NOSPACE compaction reached; it is
	// absent until the compaction succeeded.
	// +optional
	CompactedRevision int64 `json:"compactedRevision,omitempty"`

	// Defragmented lists the members defragmented for the current alarm, by
	// name.
	// +listType=set
	// +optional
	Defragmented []string `json:"defragmented,omitempty"`
}

// EtcdClusterStatus defines the observed state of an EtcdCluster.
// The operator is its only writer.
type EtcdClusterStatus struct {
	// ObservedGeneration is the metadata.generation the status was computed from.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Phase is the phase of the EtcdCluster's lifecycle.
	// +optional
	Phase EtcdClusterPhase `json:"phase,omitempty"`

	// Endpoints is where clients reach the members of the etcd cluster: one
	// client URL per EtcdMember that is not terminating, sorted by member
	// name.
	// +listType=set
	// +optional
	Endpoints []string `json:"endpoints,omitempty"`

	// Version is the etcd version the cluster runs, as the leader reports
	// it; spec.version until a member reports.
	// +optional
	Version string `json:"version,omitempty"`

	// AdminSecret is the name of the Secret in the namespace of the
	// EtcdCluster holding the admin client certificate (tls.crt, tls.key) and
	// the CA bundle (ca.crt) a client reaches the cluster with: the
	// credential of the etcd-admin user, which holds the root role.
	// +optional
	AdminSecret string `json:"adminSecret,omitempty"`

	// ClusterID is the etcd cluster ID, as a decimal string, latched from the
	// first answer of a member and never cleared. While it is absent the
	// cluster has not formed; a snapshot bootstrap restore is only ever
	// rendered before it is set.
	// +kubebuilder:validation:Pattern=`^[0-9]+$`
	// +optional
	ClusterID string `json:"clusterID,omitempty"`

	// CA reports the Issuer that signs the certificates of the EtcdCluster.
	// +optional
	CA *EtcdCAStatus `json:"ca,omitempty"`

	// Members reports each member of the etcd cluster, by name.
	// +listType=map
	// +listMapKey=name
	// +optional
	Members []EtcdClusterMember `json:"members,omitempty"`

	// RetainedDataClaim is the name of the data claim, data-<member>, the
	// operator kept from the last member of an EtcdCluster scaled to zero:
	// the claim is owned by the EtcdCluster and marked with
	// EtcdRetainedDataLabel. The member is named by what follows data-.
	// Absent while nothing is retained.
	// +optional
	RetainedDataClaim string `json:"retainedDataClaim,omitempty"`

	// Maintenance reports the progress of the alarm remediation under way.
	// +optional
	Maintenance *EtcdMaintenanceStatus `json:"maintenance,omitempty"`

	// Conditions report the EtcdCluster: Ready says whether the etcd cluster
	// is up with every member; QuorumAtRisk says whether fewer voters are
	// ready than a majority; UpgradeBlocked says whether the etcd version of
	// the Pod template the cluster renders is one its members cannot be
	// rolled to.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:resource:scope=Namespaced,shortName=ec;etcd
// The members are named <etcdcluster>-<ordinal>, and that is the hostname of
// the member's Pod, at most 63 characters; a longer name is refused here
// rather than by the kubelet scheduling the member.
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 53",message="name must be at most 53 characters: the names of its members, <name>-<ordinal>, are Pod hostnames of at most 63"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=".status.version"
// +kubebuilder:printcolumn:name="Endpoints",type=string,JSONPath=".status.endpoints"
// +kubebuilder:printcolumn:name="Admin Secret",type=string,JSONPath=".status.adminSecret"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// EtcdCluster is an etcd cluster of its own: as many members as spec.replicas,
// each an EtcdMember with a Pod and a claim of its own, brought up from
// nothing by the operator and kept apart from every other consumer.
type EtcdCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   EtcdClusterSpec   `json:"spec,omitempty"`
	Status EtcdClusterStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// EtcdClusterList contains a list of EtcdCluster objects.
type EtcdClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EtcdCluster `json:"items"`
}

// EtcdMemberSpec defines the desired state of an EtcdMember. The operator
// creates the EtcdMembers of an EtcdCluster and is their only writer: users
// do not edit them. A user may create an EtcdMember by hand for an
// EtcdCluster (the label etcd.crochee.io/cluster names it, no owner
// reference to the cluster): it joins the cluster like any member, keeps the
// template its own spec carries and is not sized by spec.replicas.
type EtcdMemberSpec struct {
	// PodTemplate is the Pod template the member hands to its Pod: the
	// template its Pod was started from. On a member the operator creates it
	// is the operator's field, not a user input: it starts as the template of
	// the EtcdCluster and follows it when the member is rolled, so a member
	// keeps the template it runs until then. On a member a user created by
	// hand it is the user's template, initialised from the cluster's when
	// left out and never rewritten by the operator; editing it restarts the
	// Pod from the new template. A member starts no Pod from any other
	// template than the one its spec carries.
	// +optional
	PodTemplate *corev1.PodTemplateSpec `json:"podTemplate,omitempty"`
}

// EtcdMemberStatus defines the observed state of an EtcdMember.
// The operator is its only writer.
type EtcdMemberStatus struct {
	// ObservedGeneration is the metadata.generation the status was computed from.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Phase is the phase of the member's lifecycle.
	// +optional
	Phase EtcdMemberPhase `json:"phase,omitempty"`

	// RecreateCount is how many times the operator restarted the member's Pod
	// without it reaching Ready. At three, the cluster removes the member
	// from etcd and replaces it at the same ordinal. It is written before
	// the Pod delete and reset when the member becomes Ready.
	// +optional
	RecreateCount int32 `json:"recreateCount,omitempty"`

	// MemberID is the ID etcd gave the member, as its decimal string: absent
	// until etcd lists the member.
	// +kubebuilder:validation:Pattern=`^[0-9]+$`
	// +optional
	MemberID string `json:"memberID,omitempty"`

	// State is the part the member takes in the consensus: absent until etcd
	// lists the member.
	// +optional
	State EtcdMemberState `json:"state,omitempty"`

	// Ready reports whether the member answers the etcd protocol. It is
	// stored even when false: the columns of kubectl read it.
	// +optional
	Ready bool `json:"ready"`

	// PeerURL is where the other members reach this one.
	// +optional
	PeerURL string `json:"peerURL,omitempty"`

	// ReadyTemplateHash is the hash of the Pod template the member was last
	// observed answering the etcd protocol under, as its spec named it then.
	// A member whose readyTemplateHash names another hash, or none, has not
	// been Ready once since the Pod template in its spec was last set: its Pod
	// does not come up on the template it was given, so the operator neither
	// recreates nor replaces it, and the EtcdCluster reports MemberNeverReady.
	// +optional
	ReadyTemplateHash string `json:"readyTemplateHash,omitempty"`

	// Conditions report the member: Ready says whether it answers the etcd
	// protocol as a voter.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:resource:scope=Namespaced,shortName=em
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=".metadata.labels.etcd\\.crochee\\.io/cluster"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=".status.state"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.ready"
// +kubebuilder:printcolumn:name="Member ID",type=string,JSONPath=".status.memberID"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// EtcdMember is one member of an EtcdCluster: it owns the Pod the member runs
// in and the claim it keeps its data on, and it belongs to the cluster its
// label etcd.crochee.io/cluster names. The operator creates the members of
// an EtcdCluster, named <etcdcluster>-<ordinal>, and adds each to the etcd
// cluster by the protocol; deleting one forces its replacement at the same
// ordinal. A member a user creates by hand is added the same way, keeps the
// Pod template its spec carries, and is never removed to scale down.
type EtcdMember struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   EtcdMemberSpec   `json:"spec,omitempty"`
	Status EtcdMemberStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// EtcdMemberList contains a list of EtcdMember objects.
type EtcdMemberList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EtcdMember `json:"items"`
}
