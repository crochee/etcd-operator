package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RotateCAAnnotation is the one-shot annotation that starts a rotation of the
// CA of a self-CA EtcdCluster: the operator takes it off once the rotation it
// started is recorded in the status.
const RotateCAAnnotation = "etcd.crochee.io/rotate-ca"

// ConditionCARotated reports the rotation of the CA of a self-CA
// EtcdCluster: True while no rotation is under way and once a rotation
// completed, False while one is in Overlap or Waiting.
const ConditionCARotated = "CARotated"

// Reasons of the CARotated condition.
const (
	// ReasonCARotated: the CA is the one every trust point holds, and no
	// rotation is under way.
	ReasonCARotated = "Rotated"
	// ReasonCAOverlap: the new CA is being issued and every trust point is
	// being brought to hold the old CA and the new one.
	ReasonCAOverlap = "Overlap"
	// ReasonCAWaiting: every trust point holds the old CA and the new one,
	// and the rotation waits for what has to be re-issued before the old CA
	// is retired.
	ReasonCAWaiting = "Waiting"
)

// CARotationPhase is the phase a CA rotation is in.
// +kubebuilder:validation:Enum=Overlap;Waiting;Complete
type CARotationPhase string

const (
	// CARotationPhaseOverlap: the new CA is issued signed by the old one,
	// every trust point holds old and new, and every leaf is re-issued.
	CARotationPhaseOverlap CARotationPhase = "Overlap"
	// CARotationPhaseWaiting: the rotation waits for what still has to be
	// issued under the new CA — every member running the new certificates
	// and the old-and-new trust bundle — before the old CA is retired.
	CARotationPhaseWaiting CARotationPhase = "Waiting"
	// CARotationPhaseComplete: every trust point holds the new CA alone and
	// the old root is retired.
	CARotationPhaseComplete CARotationPhase = "Complete"
)

// CARotationStatus reports a CA rotation: the phase it is in and when it
// started.
type CARotationStatus struct {
	// Phase is the phase of the rotation.
	// +optional
	Phase CARotationPhase `json:"phase,omitempty"`

	// StartedAt is when the rotation started.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
}
