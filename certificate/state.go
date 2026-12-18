// Package certificate reports what cert-manager says of a Certificate, in the
// three states an operator acts on: issued, pending, failed.
package certificate

import (
	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
)

// State is what cert-manager says of a Certificate.
type State int

const (
	// Pending: cert-manager has not issued the Certificate yet, or is issuing
	// or renewing it. Its Ready condition is False with a reason from the
	// renewal policy — a Secret not there yet ("Issuing certificate as Secret
	// does not exist", DoesNotExist), Expired, Renewing —, which is what a
	// first issuance looks like.
	Pending State = iota
	// Issued: the Ready condition of the Certificate is True.
	Issued
	// Failed: the last CertificateRequest failed; cert-manager retries it.
	// The Ready condition reads the same as a first issuance, so only the
	// Issuing condition tells it apart: False with the reason of the request.
	Failed
)

// String names the state for a message.
func (s State) String() string {
	switch s {
	case Issued:
		return "Issued"
	case Failed:
		return "Failed"
	default:
		return "Pending"
	}
}

// StateOf returns what cert-manager says of certificate, and when it failed,
// the message of its Issuing condition.
func StateOf(certificate *certmanagerv1.Certificate) (State, string) {
	for _, condition := range certificate.Status.Conditions {
		if condition.Type == certmanagerv1.CertificateConditionReady && condition.Status == cmmeta.ConditionTrue {
			return Issued, ""
		}
	}
	for _, condition := range certificate.Status.Conditions {
		if condition.Type == certmanagerv1.CertificateConditionIssuing && condition.Status == cmmeta.ConditionFalse &&
			condition.Reason != certmanagerv1.CertificateRequestReasonIssued {
			return Failed, condition.Message
		}
	}
	return Pending, ""
}
