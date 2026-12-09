//go:build e2e

package kindenv

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/e2e-framework/klient/k8s"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
)

func deleteFixture(ctx context.Context, t *testing.T, c *envconf.Config, obj k8s.Object) {
	t.Helper()
	if err := c.Client().Resources().Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("delete fixture %s/%s: %v", obj.GetNamespace(), obj.GetName(), err)
	}
}

func cleanupProviderFixture(ctx context.Context, t *testing.T, c *envconf.Config, provider, secret, backendSecret string) bool {
	t.Helper()
	var source corev1.Secret
	err := c.Client().Resources().Get(ctx, secret, tenantNamespace, &source)
	if err == nil {
		t.Logf("waiting for %s routing/credential drain before fixture deletion (up to 8 minutes)", provider)
		if err := waitRuntimeProviderAbsent(ctx, c, provider, secret); err != nil {
			t.Errorf("drain %s: %v", provider, err)
			return false
		}
	} else if !apierrors.IsNotFound(err) {
		t.Errorf("read fixture Secret: %v", err)
		return false
	}
	if err := deleteExternalProvider(ctx, c, provider); err != nil {
		t.Errorf("finalize %s: %v", provider, err)
		return false
	}
	for ns, name := range map[string]string{tenantNamespace: secret, apiNamespace: backendSecret} {
		deleteFixture(ctx, t, c, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}})
	}
	return true
}
