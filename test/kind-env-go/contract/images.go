package contract

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

var immutableImage = regexp.MustCompile(`^[^\s@]+@sha256:[0-9a-f]{64}$`)
var sourceCommit = regexp.MustCompile(`^[0-9a-f]{40}$`)

// ValidateExtProcImage rejects ambiguous published artifacts before provisioning.
func ValidateExtProcImage(mode, image, commit, platform, localAI string) error {
	switch mode {
	case "source":
		if image == "" || strings.Contains(image, "@") {
			return fmt.Errorf("source EXTPROC_IMAGE must be a Docker tag")
		}
	case "published":
		if !immutableImage.MatchString(image) || !sourceCommit.MatchString(commit) ||
			(platform != "linux/amd64" && platform != "linux/arm64") || localAI != "" {
			return fmt.Errorf("published ExtProc requires an immutable sha256 reference, full expected source SHA, linux/amd64 or linux/arm64, and no local AI override")
		}
	default:
		return fmt.Errorf("unknown EXTPROC_IMAGE_MODE %q", mode)
	}
	return nil
}

type ImageIdentity struct {
	ID           string   `json:"Id"`
	OS           string   `json:"Os"`
	Architecture string   `json:"Architecture"`
	RepoDigests  []string `json:"RepoDigests"`
	Config       struct {
		Labels map[string]string `json:"Labels"`
	} `json:"Config"`
}

func (i ImageIdentity) PublishedExtProcMatches(reference, commit, platform string) bool {
	return i.ID != "" && i.OS+"/"+i.Architecture == platform &&
		i.Config.Labels["org.opencontainers.image.source"] == "https://github.com/opendatahub-io/praxis-extproc" &&
		i.Config.Labels["org.opencontainers.image.revision"] == commit &&
		i.Config.Labels["git.commit"] == commit && slices.Contains(i.RepoDigests, reference)
}
