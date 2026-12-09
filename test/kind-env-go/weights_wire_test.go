//go:build e2e

package kindenv

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/opendatahub-io/ai-gateway-controller/pkg/envelope"
	"github.com/opendatahub-io/ai-gateway-controller/test/kind-env-go/contract"
	"github.com/praxis-proxy/dockyard/funcs"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
)

func waitWireWeights(ctx context.Context, c *envconf.Config, weights map[string]int) (envelope.Envelope, error) {
	var wire envelope.Envelope
	lastDigest := ""
	err := funcs.Retry(ctx, 3*time.Minute, time.Second, "configured weights serving", func(ctx context.Context) error {
		if err := waitDeploymentRolledOut(ctx, c, tenantNamespace, extDeployment, 10*time.Second); err != nil {
			return err
		}
		if err := modelRouteReady(ctx, c); err != nil {
			return err
		}
		raw, err := overlayContent(ctx, c)
		if err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(raw), &wire); err != nil {
			return err
		}
		if !contract.WeightsMatch(wire, weights) {
			return fmt.Errorf("wire weights do not match configured vector")
		}
		state, err := readOverlayState(ctx, c)
		if err != nil {
			return err
		}
		if state.declared == "" || state.declared != state.recomputed || state.declared != state.mounted || state.declared != state.accepted || state.declared != state.serving {
			return fmt.Errorf("configured revision not yet serving")
		}
		digest, err := envelope.ComputeDigestFromWire([]byte(raw))
		if err != nil || digest != state.declared {
			return fmt.Errorf("published weights changed during the readiness check")
		}
		if lastDigest != digest {
			lastDigest = digest
			return fmt.Errorf("waiting for stable serving weights")
		}
		return nil
	})
	return wire, err
}
