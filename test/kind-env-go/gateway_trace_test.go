//go:build e2e

package kindenv

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/praxis-proxy/dockyard/funcs"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/yaml"
)

type gatewayTrace struct{ SessionHash, Cluster, UpstreamHost, Route, Status, Flags string }

// Only synthetic correlation/session identifiers and routing outcomes are logged.
// The formatter deliberately excludes authorization and provider credentials.
func gatewayTraceFixture(ctx context.Context, t *testing.T, c *envconf.Config) func(*testing.T, string) gatewayTrace {
	t.Helper()
	var original corev1.ConfigMap
	if err := c.Client().Resources().Get(ctx, "istio", "istio-system", &original); err != nil {
		t.Fatal(err)
	}
	mesh := original.Data["mesh"]
	if mesh == "" {
		t.Fatal("Istio mesh config is absent")
	}
	setMesh := func(ctx context.Context, value string) error {
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var live corev1.ConfigMap
			if err := c.Client().Resources().Get(ctx, "istio", "istio-system", &live); err != nil {
				return err
			}
			live.Data["mesh"] = value
			return c.Client().Resources().Update(ctx, &live)
		}); err != nil {
			return err
		}
		for _, dep := range []struct{ ns, name string }{{"istio-system", "istiod"}, {apiNamespace, "maas-default-gateway-istio"}} {
			if _, err := funcs.RestartDeployment(dep.ns, dep.name)(ctx, c); err != nil {
				return err
			}
			if err := waitDeploymentRolledOut(ctx, c, dep.ns, dep.name, 2*time.Minute); err != nil {
				return err
			}
		}
		return nil
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		if err := setMesh(cleanup, mesh); err != nil {
			t.Errorf("restore gateway trace fixture: %v", err)
		}
	})
	var config map[string]any
	if err := yaml.Unmarshal([]byte(mesh), &config); err != nil {
		t.Fatal(err)
	}
	config["accessLogFile"] = "/dev/stdout"
	config["accessLogEncoding"] = "JSON"
	config["accessLogFormat"] = `{"dockyard_id":"%REQ(X-IPP-DIAGNOSTIC-ID)%","session":"%REQ(X-SESSION-ID)%","cluster":"%UPSTREAM_CLUSTER%","upstream_host":"%UPSTREAM_HOST%","route":"%ROUTE_NAME%","status":"%RESPONSE_CODE%","flags":"%RESPONSE_FLAGS%"}`
	updated, err := yaml.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := setMesh(ctx, string(updated)); err != nil {
		t.Fatal(err)
	}
	if err := funcs.Retry(ctx, time.Minute, time.Second, "gateway trace formatter active", func(ctx context.Context) error {
		dump, err := funcs.ExecInDeployment(ctx, c, apiNamespace, "maas-default-gateway-istio", "pilot-agent", "request", "GET", "config_dump")
		if err != nil {
			return err
		}
		if !strings.Contains(dump, "dockyard_id") || !strings.Contains(dump, "X-IPP-DIAGNOSTIC-ID") {
			return fmt.Errorf("gateway trace formatter not yet installed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return func(t *testing.T, id string) gatewayTrace {
		t.Helper()
		var result gatewayTrace
		if err := funcs.Retry(ctx, 30*time.Second, time.Second, "one correlated gateway trace", func(ctx context.Context) error {
			logs, err := funcs.DeploymentLogs(ctx, c, apiNamespace, "maas-default-gateway-istio", "istio-proxy", 0)
			if err != nil {
				return err
			}
			count := 0
			for _, line := range strings.Split(logs, "\n") {
				var event map[string]any
				if json.Unmarshal([]byte(line), &event) != nil || event["dockyard_id"] != id {
					continue
				}
				field := func(name string) string {
					if event[name] == nil {
						return ""
					}
					return fmt.Sprint(event[name])
				}
				count++
				result = gatewayTrace{Cluster: field("cluster"), UpstreamHost: field("upstream_host"), Route: field("route"), Status: field("status"), Flags: field("flags")}
				if session := field("session"); session != "" && session != "-" {
					result.SessionHash = fmt.Sprintf("%x", sha256.Sum256([]byte(session)))
				}
			}
			if count != 1 {
				return fmt.Errorf("correlated gateway traces=%d, want 1", count)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return result
	}
}
