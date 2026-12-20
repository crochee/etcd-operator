package argmerge

import (
	"slices"
	"testing"
)

// The merge works on flag groups: a token starting with -- starts a group, a
// following token starting no flag is its value, --flag=value is a group on
// its own and a boolean flag without a value is a group on its own.
func TestMergeLaysUserFlagsOverOperatorFlags(t *testing.T) {
	operator := []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "2147483648"}
	cases := []struct {
		name string
		user []string
		want []string
	}{
		{
			name: "no user args keep the operator's",
			want: operator,
		},
		{
			name: "user-only flags follow the operator's in the user's order",
			user: []string{"--logger", "zap", "--feature-gates=A=true", "--experimental-x"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "2147483648",
				"--logger", "zap", "--feature-gates=A=true", "--experimental-x"},
		},
		{
			name: "a same-named --flag value replaces the operator's group in place",
			user: []string{"--quota-backend-bytes", "1024", "--logger", "zap"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "1024", "--logger", "zap"},
		},
		{
			name: "a same-named --flag=value replaces the operator's group in place",
			user: []string{"--quota-backend-bytes=1024"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes=1024"},
		},
		{
			name: "a valueless flag does not take the next flag as its value",
			user: []string{"--experimental-x", "--logger", "zap"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "2147483648",
				"--experimental-x", "--logger", "zap"},
		},
		{
			name: "a repeated user flag resolves to the last, as etcd parses them",
			user: []string{"--quota-backend-bytes", "1", "--quota-backend-bytes=2"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes=2"},
		},
		{
			name: "a single-dash user flag replaces the operator's flag of the same name",
			user: []string{"-quota-backend-bytes", "1024"},
			want: []string{"--name", "op", "--client-cert-auth", "-quota-backend-bytes", "1024"},
		},
		{
			name: "a repeated user-only flag collapses to its last occurrence",
			user: []string{"--logger", "zap", "--feature-gates=A=true", "--logger", "json"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "2147483648",
				"--feature-gates=A=true", "--logger", "json"},
		},
		{
			name: "a token starting no flag is kept in the user's order",
			user: []string{"stray", "--x", "1"},
			want: []string{"--name", "op", "--client-cert-auth", "--quota-backend-bytes", "2147483648", "stray", "--x", "1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := Merge(operator, tc.user)
			if !slices.Equal(got, tc.want) {
				t.Errorf("Merge\n got %v\nwant %v", got, tc.want)
			}
			if again := Merge(operator, got); !slices.Equal(again, got) {
				t.Errorf("merging an already merged list should change nothing\nonce %v\n twice %v", got, again)
			}
		})
	}
}

// Merging the operator's arguments over an already merged list leaves it
// alone for any shape of user arguments.
func TestMergeIsIdempotent(t *testing.T) {
	operator := []string{
		"--name", "op", "--data-dir", "/var/lib/etcd", "--client-cert-auth",
		"--listen-client-urls", "https://0.0.0.0:2379", "--quota-backend-bytes", "2147483648",
	}
	for _, user := range [][]string{
		{"--quota-backend-bytes", "1024", "--feature-gates=A=true"},
		{"--quota-backend-bytes=1024", "--auto-compaction-retention=10m"},
		{"--logger", "zap", "--logger", "json"},
		{"-quota-backend-bytes", "1024", "-logger", "zap"},
		{"--logger", "zap", "--feature-gates=A=true", "--logger", "json"},
		{"stray", "--experimental-x"},
		{"--experimental-x", "stray", "--quota-backend-bytes", "1"},
		{"--listen-metrics-urls"},
		{"--quota-backend-bytes", "1", "--quota-backend-bytes", "2"},
	} {
		once := Merge(operator, user)
		if twice := Merge(operator, once); !slices.Equal(twice, once) {
			t.Errorf("merging %v over the operator's args should be idempotent\nonce %v\n twice %v", user, once, twice)
		}
	}
}

// The user's value takes the place of the operator's last occurrence of that
// name: etcd reads the last one, and merging the result again finds the same
// groups.
func TestMergeReplacesOnlyTheLastOperatorOccurrence(t *testing.T) {
	operator := []string{"--name", "first", "--logger", "zap", "--name", "second"}
	got := Merge(operator, []string{"--name", "user"})
	want := []string{"--name", "first", "--logger", "zap", "--name", "user"}
	if !slices.Equal(got, want) {
		t.Errorf("Merge\n got %v\nwant %v", got, want)
	}
	if again := Merge(operator, got); !slices.Equal(again, got) {
		t.Errorf("merging an already merged list should change nothing\nonce %v\n twice %v", got, again)
	}
}

// Flag names match across one and two leading dashes, however short: a name
// of one character is a name. A lone dash and a double dash start no flag.
func TestMergeMatchesNamesAcrossDashes(t *testing.T) {
	for _, tc := range []struct {
		name           string
		operator, user []string
		want           []string
	}{
		{
			name:     "a one-character operator flag the user overrides",
			operator: []string{"-a", "x"},
			user:     []string{"--a", "y"},
			want:     []string{"--a", "y"},
		},
		{
			name:     "a two-character operator flag the user overrides",
			operator: []string{"-ab", "x"},
			user:     []string{"--ab", "y"},
			want:     []string{"--ab", "y"},
		},
		{
			name:     "a lone dash is a stray token",
			operator: []string{"--name", "op"},
			user:     []string{"-"},
			want:     []string{"--name", "op", "-"},
		},
		{
			name:     "a double dash is a stray token",
			operator: []string{"--name", "op"},
			user:     []string{"--"},
			want:     []string{"--name", "op", "--"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := Merge(tc.operator, tc.user)
			if !slices.Equal(got, tc.want) {
				t.Errorf("Merge\n got %v\nwant %v", got, tc.want)
			}
			if again := Merge(tc.operator, got); !slices.Equal(again, got) {
				t.Errorf("merging an already merged list should change nothing\nonce %v\n twice %v", got, again)
			}
		})
	}
}
