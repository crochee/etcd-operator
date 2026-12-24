package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EtcdSnapshotScheduledLabel marks an EtcdSnapshot the EtcdCluster controller
// created for the backup schedule of an EtcdCluster, with the value "true".
// Retention counts the scheduled snapshots of a member only: a snapshot a
// user created by hand is never pruned.
const EtcdSnapshotScheduledLabel = "etcd.crochee.io/scheduled"

// EtcdSnapshotLabel marks the objects the operator renders for an
// EtcdSnapshot — its Job, the Pod of that Job and its claim: its value is the
// snapshot's name, or the derived Job name when the name is too long for a
// label value. The EtcdSnapshot itself is named by metadata.name.
const EtcdSnapshotLabel = "etcd.crochee.io/snapshot"

// EtcdSnapshotFinalizer holds the deletion of an EtcdSnapshot until the data
// it names is dealt with: an EtcdSnapshot deleted with the prune annotation
// loses its S3 object or its claim first, and one deleted without it only
// releases, so that deleting a snapshot by mistake never loses a backup.
const EtcdSnapshotFinalizer = "etcd.crochee.io/snapshot-data"

// EtcdSnapshotPruneAnnotation asks for the data of an EtcdSnapshot to go when
// the EtcdSnapshot does: with the value "true" the operator deletes the S3
// object or the claim before it releases the finalizer. Without the
// annotation, deleting an EtcdSnapshot leaves the snapshot where it is.
const EtcdSnapshotPruneAnnotation = "etcd.crochee.io/prune"

// EtcdSnapshotPhase is the phase of an EtcdSnapshot's lifecycle.
// +kubebuilder:validation:Enum=Pending;Running;Succeeded;Failed
type EtcdSnapshotPhase string

const (
	// EtcdSnapshotPhasePending: the snapshot has not started: it waits for its
	// member to be Ready, or for the snapshots of its cluster created earlier
	// to finish.
	EtcdSnapshotPhasePending EtcdSnapshotPhase = "Pending"
	// EtcdSnapshotPhaseRunning: the Job that takes the snapshot is running.
	EtcdSnapshotPhaseRunning EtcdSnapshotPhase = "Running"
	// EtcdSnapshotPhaseSucceeded: the snapshot is at its destination.
	EtcdSnapshotPhaseSucceeded EtcdSnapshotPhase = "Succeeded"
	// EtcdSnapshotPhaseFailed: the snapshot failed for good, and status.reason
	// says why. It is terminal: the operator never retries it, a new
	// EtcdSnapshot does.
	EtcdSnapshotPhaseFailed EtcdSnapshotPhase = "Failed"
)

// Reasons of an EtcdSnapshot that is Pending. They are part of the API:
// alerts and tests key off them, so a reason changes only when its meaning does.
const (
	// ReasonSnapshotMemberNotReady: the member the snapshot is taken from does
	// not answer the etcd protocol yet; the message names it.
	ReasonSnapshotMemberNotReady = "MemberNotReady"
	// ReasonSnapshotAnotherRunning: a snapshot of the same cluster created
	// earlier is still Pending or Running: one snapshot at a time reads a
	// cluster; the message names the one in the way.
	ReasonSnapshotAnotherRunning = "AnotherSnapshotRunning"
)

// Reasons of an EtcdSnapshot that failed for good.
const (
	// ReasonSnapshotMemberUnavailable: the member does not exist, is being
	// removed, or is no longer in the etcd cluster, so there is nothing to
	// take a snapshot from; the message says which.
	ReasonSnapshotMemberUnavailable = "MemberUnavailable"
	// ReasonSnapshotAgentImageMissing: the operator was started without the
	// image the Job that takes the snapshot runs.
	ReasonSnapshotAgentImageMissing = "AgentImageMissing"
	// ReasonSnapshotForeignObject: a Job or claim named after the snapshot
	// already exists and belongs to something else, so the snapshot cannot
	// take its name without fighting another owner.
	ReasonSnapshotForeignObject = "ForeignObject"
	// ReasonSnapshotJobFailed: the Job that takes the snapshot failed; the
	// message carries the Job's failure condition.
	ReasonSnapshotJobFailed = "JobFailed"
	// ReasonSnapshotInvalidResult: the Job that takes the snapshot succeeded
	// but the termination message of its Pod is not a snapshot result.
	ReasonSnapshotInvalidResult = "InvalidResult"
)

// EtcdSnapshotPVC is the claim a snapshot kept in the cluster is written to:
// the operator creates one claim per snapshot, named <snapshot>-data, labelled
// with the cluster, the member and the snapshot, and deliberately without an
// owner reference so the snapshot data outlives the deletion of the
// EtcdSnapshot.
type EtcdSnapshotPVC struct {
	// Size is how much room the claim has. A snapshot is taken from a member
	// of a running cluster, so it is as large as the data directory of that
	// member, and it never shrinks.
	Size resource.Quantity `json:"size"`

	// StorageClassName is the storage class of the claim. Left out, the
	// default storage class of the cluster is used.
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`
}

// EtcdSnapshotDestination is where a snapshot is written: exactly one of s3
// or pvc. A destination with both or neither is refused.
// +kubebuilder:validation:XValidation:rule="has(self.s3) != has(self.pvc)",message="destination must hold exactly one of s3 or pvc"
type EtcdSnapshotDestination struct {
	// S3 is the object the snapshot is written to, in S3-compatible storage.
	// It is the shape an EtcdCluster is bootstrapped from, and what the
	// snapshot agent signs its request with.
	// +optional
	S3 *EtcdS3Snapshot `json:"s3,omitempty"`

	// PVC is the claim the operator creates for the snapshot, when the
	// cluster has no S3-compatible storage to write to.
	// +optional
	PVC *EtcdSnapshotPVC `json:"pvc,omitempty"`
}

// EtcdSnapshotSpec defines the desired state of an EtcdSnapshot: one
// snapshot of one member, written to one destination. Nothing here can change
// once the EtcdSnapshot is created: a snapshot is taken once, from the member
// it names, to the destination it names.
// +kubebuilder:validation:XValidation:rule="oldSelf.cluster == self.cluster",fieldPath=.cluster,message="cluster cannot be changed once the EtcdSnapshot is created"
// +kubebuilder:validation:XValidation:rule="oldSelf.member == self.member",fieldPath=.member,message="member cannot be changed once the EtcdSnapshot is created"
// +kubebuilder:validation:XValidation:rule="oldSelf.destination == self.destination",fieldPath=.destination,message="destination cannot be changed once the EtcdSnapshot is created"
type EtcdSnapshotSpec struct {
	// Cluster is the name of the EtcdCluster the member belongs to.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=53
	Cluster string `json:"cluster"`

	// Member is the name of the EtcdMember the snapshot is taken from:
	// <cluster>-<ordinal>, or the name of a member a user created by hand.
	// The snapshot is read from that member's own client URL, so it is a
	// snapshot of what that member holds.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Member string `json:"member"`

	// Destination is where the snapshot is written: exactly one of s3 or pvc.
	Destination EtcdSnapshotDestination `json:"destination"`
}

// EtcdSnapshotStatus defines the observed state of an EtcdSnapshot.
// The operator is its only writer.
type EtcdSnapshotStatus struct {
	// Phase is the phase of the EtcdSnapshot's lifecycle.
	// +optional
	Phase EtcdSnapshotPhase `json:"phase,omitempty"`

	// Reason is why the snapshot is in its phase; it is absent once a
	// snapshot has succeeded.
	// +optional
	Reason string `json:"reason,omitempty"`

	// Message says in words what reason says in one.
	// +optional
	Message string `json:"message,omitempty"`

	// JobName is the name of the Job that takes the snapshot.
	// +optional
	JobName string `json:"jobName,omitempty"`

	// Location is where the snapshot is kept, once it is there:
	// s3://<bucket>/<key>, or pvc://<claim>/snapshot.db. It outlives the
	// EtcdSnapshot: deleting one does not delete the data.
	// +optional
	Location string `json:"location,omitempty"`

	// SizeBytes is the size of the snapshot in bytes, as the agent that took
	// it reported it.
	// +optional
	SizeBytes int64 `json:"sizeBytes,omitempty"`

	// Revision is the etcd revision the snapshot was taken at, so that a
	// restore knows which point in time it holds.
	// +optional
	Revision int64 `json:"revision,omitempty"`

	// StartedAt is when the Job that takes the snapshot started.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// CompletedAt is when the snapshot succeeded or failed for good.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:selectablefield:JSONPath=".spec.cluster"
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=".spec.cluster"
// +kubebuilder:printcolumn:name="Member",type=string,JSONPath=".spec.member"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Size",type=integer,JSONPath=".status.sizeBytes"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// EtcdSnapshot is one snapshot of one member of an EtcdCluster: the operator
// runs a Job that reads the snapshot from the member and writes it to the
// destination the spec names, and reports where it is, how large and at which
// revision. A user creates one by hand before a dangerous change; the
// EtcdCluster controller creates one per member on the schedule of
// spec.backup. Deleting an EtcdSnapshot leaves the data alone unless it
// carries the prune annotation.
type EtcdSnapshot struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   EtcdSnapshotSpec   `json:"spec,omitempty"`
	Status EtcdSnapshotStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// EtcdSnapshotList contains a list of EtcdSnapshot objects.
type EtcdSnapshotList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EtcdSnapshot `json:"items"`
}
