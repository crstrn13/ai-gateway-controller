package contract

import (
	"strings"
	"testing"
)

func TestPublishedImageInputs(t *testing.T) {
	ref, sha := "registry/extproc@sha256:"+strings.Repeat("a", 64), strings.Repeat("b", 40)
	for _, tc := range []struct {
		mode, ref, sha, platform, local string
		valid                           bool
	}{
		{"source", "extproc:dev", "", "linux/amd64", "/local/ai", true},
		{"source", ref, "", "linux/amd64", "", false},
		{"published", ref, sha, "linux/amd64", "", true},
		{"published", ref, sha, "linux/arm64", "", true},
		{"published", "extproc:latest", sha, "linux/amd64", "", false},
		{"published", ref, "abc", "linux/amd64", "", false},
		{"published", ref, sha, "linux/ppc64le", "", false},
		{"published", ref, sha, "linux/amd64", "/local/ai", false},
		{"unknown", ref, sha, "linux/amd64", "", false},
	} {
		if got := ValidateExtProcImage(tc.mode, tc.ref, tc.sha, tc.platform, tc.local); (got == nil) != tc.valid {
			t.Errorf("%+v: %v", tc, got)
		}
	}
}

func TestPublishedImageIdentity(t *testing.T) {
	ref, sha := "registry/extproc@sha256:"+strings.Repeat("a", 64), strings.Repeat("b", 40)
	i := ImageIdentity{ID: "sha256:config", OS: "linux", Architecture: "amd64", RepoDigests: []string{"unrelated", ref}}
	i.Config.Labels = map[string]string{"org.opencontainers.image.source": "https://github.com/opendatahub-io/praxis-extproc", "org.opencontainers.image.revision": sha, "git.commit": sha}
	if !i.PublishedExtProcMatches(ref, sha, "linux/amd64") {
		t.Fatal("valid identity rejected")
	}
	if i.PublishedExtProcMatches(ref, sha, "linux/arm64") {
		t.Fatal("wrong architecture accepted")
	}
	i.Config.Labels["git.commit"] = "other"
	if i.PublishedExtProcMatches(ref, sha, "linux/amd64") {
		t.Fatal("mismatched commit accepted")
	}
	i.Config.Labels["git.commit"] = sha
	i.RepoDigests = []string{"unrelated"}
	if i.PublishedExtProcMatches(ref, sha, "linux/amd64") {
		t.Fatal("wrong digest accepted")
	}
}
