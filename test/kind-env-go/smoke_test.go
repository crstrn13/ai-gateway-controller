//go:build e2e

package kindenv

import (
	"context"
	"testing"
	"time"

	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/praxis-proxy/dockyard/funcs"
)

// TestPlatformSmoke provides a small selector for checking cluster access and
// Istio control-plane readiness after native provisioning.
func TestPlatformSmoke(t *testing.T) {
	f := features.New("kind-env platform is provisioned and istiod is Available").
		Assess("istiod Deployment becomes Available", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			return funcs.DeploymentBecomesAvailableWithin(3*time.Minute, "istio-system", "istiod")(ctx, t, c)
		}).
		Feature()
	testenv.Test(t, f)
}
