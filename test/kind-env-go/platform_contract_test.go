//go:build e2e

package kindenv

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/praxis-proxy/dockyard/funcs"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

func TestPlatformContracts(t *testing.T) {
	testenv.Test(t, features.New("platform structure and exact runtime images").Assess("ExtProc-only topology and source-built identity", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		r := c.Client().Resources()
		if err := funcs.Retry(ctx, 2*time.Minute, time.Second, "model route accepted and resolved", func(ctx context.Context) error { return modelRouteReady(ctx, c) }); err != nil {
			t.Fatal(err)
		}
		for _, kind := range []string{"Deployment", "Service", "ConfigMap"} {
			list := &unstructured.UnstructuredList{}
			version := "v1"
			group := ""
			if kind == "Deployment" {
				group = "apps"
			}
			list.SetGroupVersionKind(schema.GroupVersionKind{Group: group, Version: version, Kind: kind + "List"})
			if err := r.List(ctx, list); err != nil {
				t.Fatal(err)
			}
			for _, item := range list.Items {
				if item.GetName() == "praxis" || item.GetName() == "praxis-config" {
					t.Errorf("obsolete standalone Praxis %s remains in %s", kind, item.GetNamespace())
				}
			}
		}
		for _, deployment := range []struct{ ns, name string }{{apiNamespace, preAuthDeploy}, {tenantNamespace, extDeployment}} {
			if err := waitDeploymentRolledOut(ctx, c, deployment.ns, deployment.name, 2*time.Minute); err != nil {
				t.Fatal(err)
			}
		}
		var cm corev1.ConfigMap
		if err := r.Get(ctx, "payload-processing-external-model-plugins", tenantNamespace, &cm); err != nil {
			t.Fatal(err)
		}
		config := cm.Data["extproc.yaml"]
		route, credential := strings.Index(config, "intelligent_route"), strings.Index(config, "credential_inject")
		if route < 0 || credential <= route {
			t.Fatal("post-auth routing/credential filters missing or out of order")
		}
		fqdn := extDeployment + "." + tenantNamespace + ".svc.cluster.local"
		dr := &unstructured.Unstructured{}
		dr.SetAPIVersion("networking.istio.io/v1beta1")
		dr.SetKind("DestinationRule")
		if err := r.Get(ctx, extDeployment, apiNamespace, dr); err != nil {
			t.Fatal(err)
		}
		host, _, _ := unstructured.NestedString(dr.Object, "spec", "host")
		if host != fqdn {
			t.Fatalf("cross-namespace ExtProc TLS host=%q want=%q", host, fqdn)
		}
		ef := &unstructured.Unstructured{}
		ef.SetAPIVersion("networking.istio.io/v1alpha3")
		ef.SetKind("EnvoyFilter")
		if err := r.Get(ctx, "payload-processing-external-model-filters", apiNamespace, ef); err != nil {
			t.Fatal(err)
		}
		patches, _, _ := unstructured.NestedSlice(ef.Object, "spec", "configPatches")
		found := false
		for _, patch := range patches {
			m, _ := patch.(map[string]any)
			if m["applyTo"] != "CLUSTER" {
				continue
			}
			value, _, _ := unstructured.NestedMap(m, "patch", "value")
			if value["name"] != "payload-processing-external-model-extproc" {
				continue
			}
			raw, _ := json.Marshal(value["load_assignment"])
			if strings.Contains(string(raw), fqdn) {
				found = true
			}
		}
		if !found {
			t.Fatal("Envoy ExtProc cluster does not target the tenant service")
		}
		images := platformImagesFromEnv()
		for _, item := range []struct{ ns, name, image string }{{"opendatahub", "ai-gateway-controller", images.aiController}, {apiNamespace, "maas-controller", images.maasController}, {apiNamespace, "payload-pre-processing", images.extproc}, {tenantNamespace, extDeployment, images.extproc}, {apiNamespace, "maas-api", images.maasAPI}} {
			t.Run(item.name, func(t *testing.T) { verifyRuntimeImage(ctx, t, c, item.ns, item.name, item.image) })
		}
		for _, name := range []string{"maas-api", "maas-api-tenant-b", "maas-api-transition"} {
			t.Run(name+"-pull-contract", func(t *testing.T) {
				if err := waitDeploymentRolledOut(ctx, c, apiNamespace, name, 3*time.Minute); err != nil {
					t.Fatal(err)
				}
				var deployment appsv1.Deployment
				if err := r.Get(ctx, name, apiNamespace, &deployment); err != nil {
					t.Fatal(err)
				}
				found := false
				for _, container := range deployment.Spec.Template.Spec.Containers {
					if container.Name == "maas-api" {
						found = true
						if container.ImagePullPolicy != corev1.PullAlways {
							t.Error("controller-managed MaaS API must always pull from the run registry")
						}
					}
				}
				if !found {
					t.Fatal("MaaS API container is missing")
				}
				verifyRuntimeImage(ctx, t, c, apiNamespace, name, images.maasAPI)
			})
		}
		t.Run("shared-maas-api-target", func(t *testing.T) {
			var service corev1.Service
			if err := r.Get(ctx, maasAPIService, apiNamespace, &service); err != nil {
				t.Fatal(err)
			}
			if len(service.Spec.Selector) == 0 {
				t.Fatal("shared MaaS API Service has no selector")
			}
			var pods corev1.PodList
			if err := r.WithNamespace(apiNamespace).List(ctx, &pods, resources.WithLabelSelector(labels.SelectorFromSet(service.Spec.Selector).String())); err != nil {
				t.Fatal(err)
			}
			count := 0
			for _, pod := range pods.Items {
				if pod.DeletionTimestamp != nil {
					continue
				}
				count++
				ready := false
				for _, condition := range pod.Status.Conditions {
					if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
						ready = true
					}
				}
				if !ready {
					t.Error("shared MaaS API target is not ready")
				}
			}
			if count != 1 {
				t.Errorf("shared MaaS API Service targets %d pods, want exactly one", count)
			}
		})
		for _, name := range []string{"katan-a", "katan-b", "katan-a-tenant-b", "katan-b-tenant-b", "katan-transition"} {
			t.Run(name, func(t *testing.T) { verifyRuntimeImage(ctx, t, c, apiNamespace, name, images.katan) })
		}
		return ctx
	}).Feature())
}

func verifyRuntimeImage(ctx context.Context, t *testing.T, c *envconf.Config, ns, name, image string) {
	t.Helper()
	expected, err := localImageConfigDigest(ctx, image)
	if err != nil {
		t.Fatalf("inspect locally built image %s: %v", image, err)
	}
	var dep appsv1.Deployment
	if err := c.Client().Resources().Get(ctx, name, ns, &dep); err != nil {
		t.Fatal(err)
	}
	var pods corev1.PodList
	if err := c.Client().Resources().WithNamespace(ns).List(ctx, &pods, resources.WithLabelSelector(labels.SelectorFromSet(dep.Spec.Selector.MatchLabels).String())); err != nil {
		t.Fatal(err)
	}
	// The default tenant retains a broad historical Deployment selector. Follow
	// ReplicaSet ownership so another tenant's matching pod cannot satisfy this check.
	var sets appsv1.ReplicaSetList
	if err := c.Client().Resources().WithNamespace(ns).List(ctx, &sets); err != nil {
		t.Fatal(err)
	}
	owned := map[types.UID]bool{}
	for _, set := range sets.Items {
		if metav1.IsControlledBy(&set, &dep) && set.Annotations["deployment.kubernetes.io/revision"] == dep.Annotations["deployment.kubernetes.io/revision"] {
			owned[set.UID] = true
		}
	}
	count := 0
	for _, pod := range pods.Items {
		owner := metav1.GetControllerOf(&pod)
		if owner == nil || !owned[owner.UID] {
			continue
		}
		if pod.DeletionTimestamp != nil {
			continue
		}
		ready := false
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
				ready = true
			}
		}
		if !ready {
			continue
		}
		count++
		verified := false
		for _, container := range pod.Status.ContainerStatuses {
			if container.Name != dep.Spec.Template.Spec.Containers[0].Name {
				continue
			}
			runtimeID := strings.TrimPrefix(container.ImageID, "containerd://")
			raw, err := exec.CommandContext(ctx, "docker", "exec", pod.Spec.NodeName, "crictl", "inspecti", dep.Spec.Template.Spec.Containers[0].Image).Output()
			if err != nil {
				t.Fatalf("inspect runtime image for %s/%s: %v", ns, pod.Name, err)
			}
			var record struct {
				Status struct {
					ID          string   `json:"id"`
					RepoDigests []string `json:"repoDigests"`
				} `json:"status"`
			}
			if err := json.Unmarshal(raw, &record); err != nil {
				t.Fatal(err)
			}
			if record.Status.ID != runtimeID && !slices.Contains(record.Status.RepoDigests, runtimeID) {
				t.Fatalf("%s/%s pod image does not belong to the inspected runtime image", ns, name)
			}
			if record.Status.ID != expected {
				t.Fatalf("%s/%s image content differs from local build: runtime=%s local=%s", ns, name, record.Status.ID, expected)
			}
			verified = true
		}
		if !verified {
			t.Fatalf("%s/%s has no status for its product container", ns, pod.Name)
		}
	}
	if dep.Spec.Replicas == nil || count != int(*dep.Spec.Replicas) {
		t.Fatalf("ready image-verified pods=%d differs from desired replicas", count)
	}
	t.Logf("%s/%s image verified: %s", ns, name, expected)
}

// Docker's containerd image store reports an OCI index as .Id, whereas CRI
// reports the selected platform's config digest. Hash the actual exported config
// so both stores are compared by the same immutable content identity.
func localImageConfigDigest(ctx context.Context, image string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", "image", "save", image)
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	defer func() { _ = pipe.Close(); _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	reader := tar.NewReader(pipe)
	files := map[string][]byte{}
	for {
		header, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", err
		}
		if header.Typeflag != tar.TypeReg || header.Size > 1024*1024 {
			continue
		}
		data, err := io.ReadAll(reader)
		if err != nil {
			return "", err
		}
		files[strings.TrimPrefix(header.Name, "./")] = data
	}
	if err := cmd.Wait(); err != nil {
		return "", err
	}
	var manifests []struct{ Config string }
	if err := json.Unmarshal(files["manifest.json"], &manifests); err != nil {
		return "", err
	}
	if len(manifests) != 1 || len(files[manifests[0].Config]) == 0 {
		return "", fmt.Errorf("expected one exported image configuration")
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(files[manifests[0].Config])), nil
}
