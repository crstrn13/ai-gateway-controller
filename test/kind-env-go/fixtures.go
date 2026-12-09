//go:build e2e

package kindenv

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/praxis-proxy/dockyard/funcs"
	"sigs.k8s.io/e2e-framework/pkg/env"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
)

// recorderManifest uses the same image built and loaded by the platform.
func recorderManifest(name string) env.Func {
	return func(ctx context.Context, c *envconf.Config) (context.Context, error) {
		data, err := os.ReadFile(filepath.Join("manifests", name))
		if err != nil {
			return ctx, err
		}
		data = []byte(strings.ReplaceAll(string(data), "provider-recorder:issue28-kind", platformImagesFromEnv().providerRecorder))
		return funcs.ApplyYAMLBytes(data)(ctx, c)
	}
}
