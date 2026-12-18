package certificate

import (
	"testing"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
)

// The states cert-manager puts a Certificate through, with the reasons it
// puts on cert-manager 1.21: the Ready condition comes from the renewal
// policy, so a first issuance and a failed request both read "Issuing
// certificate as Secret does not exist" (Ready False, DoesNotExist); only the
// Issuing condition tells them apart.
func TestStateOf(t *testing.T) {
	ready := func(status cmmeta.ConditionStatus, reason, message string) certmanagerv1.CertificateCondition {
		return certmanagerv1.CertificateCondition{Type: certmanagerv1.CertificateConditionReady, Status: status, Reason: reason, Message: message}
	}
	issuing := func(status cmmeta.ConditionStatus, reason, message string) certmanagerv1.CertificateCondition {
		return certmanagerv1.CertificateCondition{Type: certmanagerv1.CertificateConditionIssuing, Status: status, Reason: reason, Message: message}
	}
	issued := ready(cmmeta.ConditionTrue, "Ready", "Certificate is up to date and has not expired")
	noSecret := ready(cmmeta.ConditionFalse, "DoesNotExist", "Issuing certificate as Secret does not exist")
	failedRequest := issuing(cmmeta.ConditionFalse, "Failed", "The certificate request has failed to complete and will be retried: issuer said no")

	cases := map[string]struct {
		conditions []certmanagerv1.CertificateCondition
		want       State
		message    string
	}{
		"cert-manager has not looked at it yet": {nil, Pending, ""},
		"issued":                                {[]certmanagerv1.CertificateCondition{issued, issuing(cmmeta.ConditionFalse, "Issued", "The certificate has been successfully issued")}, Issued, ""},
		"the Secret is not there yet":           {[]certmanagerv1.CertificateCondition{noSecret}, Pending, ""},
		"an issuance in flight":                 {[]certmanagerv1.CertificateCondition{ready(cmmeta.ConditionFalse, "Expired", "Certificate has expired or is not yet valid"), issuing(cmmeta.ConditionTrue, "Issuing", "Issuing certificate")}, Pending, ""},
		"the last request failed":               {[]certmanagerv1.CertificateCondition{noSecret, failedRequest}, Failed, "The certificate request has failed to complete and will be retried: issuer said no"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			certificate := &certmanagerv1.Certificate{}
			certificate.Status.Conditions = c.conditions
			state, message := StateOf(certificate)
			if state != c.want || message != c.message {
				t.Errorf("StateOf is (%v, %q), want (%v, %q)", state, message, c.want, c.message)
			}
		})
	}
}
