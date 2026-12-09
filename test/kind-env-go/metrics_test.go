//go:build e2e

package kindenv

import (
	"context"
	"testing"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
)

// Metrics are authenticated in current ExtProc. Use a bounded service-account
// token authorized only for GET /metrics; never weaken the server's auth setting.
func metricsReaderToken(ctx context.Context, t *testing.T, c *envconf.Config) string {
	t.Helper()
	client, err := kubernetes.NewForConfig(c.Client().RESTConfig())
	if err != nil {
		t.Fatal(err)
	}
	// The tenant-local workload needs delegated TokenReview/SubjectAccessReview
	// permission to authenticate this probe. Keep the compatibility binding owned
	// by the test and remove it afterwards; Secret API access remains denied.
	var subjects []rbacv1.Subject
	for _, processor := range []struct{ ns, name string }{{tenantNamespace, extDeployment}, {apiNamespace, preAuthDeploy}} {
		dep, err := client.AppsV1().Deployments(processor.ns).Get(ctx, processor.name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if dep.Spec.Template.Spec.ServiceAccountName == "" {
			t.Fatal("metrics processor has no explicit service account")
		}
		subjects = append(subjects, rbacv1.Subject{Kind: "ServiceAccount", Namespace: processor.ns, Name: dep.Spec.Template.Spec.ServiceAccountName})
	}
	delegation, err := client.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "dockyard-metrics-delegation-"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "system:auth-delegator"},
		Subjects:   subjects,
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := client.RbacV1().ClusterRoleBindings().Delete(cleanup, delegation.Name, metav1.DeleteOptions{}); err != nil {
			t.Errorf("delete metrics delegation: %v", err)
		}
	})
	sa, err := client.CoreV1().ServiceAccounts(tenantNamespace).Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{GenerateName: "dockyard-metrics-"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := client.CoreV1().ServiceAccounts(tenantNamespace).Delete(cleanup, sa.Name, metav1.DeleteOptions{}); err != nil {
			t.Errorf("delete metrics SA: %v", err)
		}
	})
	binding, err := client.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{GenerateName: "dockyard-metrics-"}, RoleRef: rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "payload-processing-metrics-reader"}, Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: tenantNamespace, Name: sa.Name}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := client.RbacV1().ClusterRoleBindings().Delete(cleanup, binding.Name, metav1.DeleteOptions{}); err != nil {
			t.Errorf("delete metrics binding: %v", err)
		}
	})
	ttl := int64(3600)
	token, err := client.CoreV1().ServiceAccounts(tenantNamespace).CreateToken(ctx, sa.Name, &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: &ttl}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return token.Status.Token
}
