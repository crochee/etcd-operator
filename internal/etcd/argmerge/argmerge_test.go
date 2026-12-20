package argmerge

import "testing"

func TestFirstProtected(t *testing.T) {
	operator := []string{
		"--name", "op", "--data-dir", "/var/lib/etcd", "--client-cert-auth",
		"--listen-client-urls", "https://0.0.0.0:2379",
	}
	protected := []string{"--name", "--data-dir", "--listen-client-urls"}

	for name, tc := range map[string]struct {
		args     []string
		wantFlag string
		wantOK   bool
	}{
		"no user args":                {args: nil},
		"only unprotected user flags": {args: []string{"--logger", "zap", "--quota-backend-bytes=1024"}},
		"a protected flag with =":     {args: []string{"--data-dir=/tmp"}, wantFlag: "--data-dir", wantOK: true},
		"a protected flag and value":  {args: []string{"--data-dir", "/tmp"}, wantFlag: "--data-dir", wantOK: true},
		"a protected flag, one dash":  {args: []string{"-name", "other"}, wantFlag: "--name", wantOK: true},
		"the operator's own flags":    {args: operator},
		"the operator's own flags merged with a user flag": {
			args: Merge(operator, []string{"--logger", "zap"}),
		},
		"the operator's own flags with a changed protected value": {
			args:     Merge(operator, []string{"--data-dir", "/tmp"}),
			wantFlag: "--data-dir",
			wantOK:   true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			flag, ok := FirstProtected(operator, tc.args, protected)
			if flag != tc.wantFlag || ok != tc.wantOK {
				t.Errorf("FirstProtected(%v) = %q, %v; want %q, %v",
					tc.args, flag, ok, tc.wantFlag, tc.wantOK)
			}
		})
	}
}
