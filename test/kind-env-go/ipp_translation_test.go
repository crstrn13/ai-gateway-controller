//go:build e2e

package kindenv

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/e2e-framework/klient/k8s"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	inferencev1alpha1 "github.com/opendatahub-io/ai-gateway-controller/api/inference/v1alpha1"
	"github.com/opendatahub-io/ai-gateway-controller/test/kind-env-go/migration"
	"github.com/praxis-proxy/dockyard/funcs"
)

// These are the exact known-good IPP fingerprints from the Python qualification.
// Keep them as fixtures: parsing and re-serializing YAML would weaken that check.
//
//go:embed testdata/ipp-migration/*.yaml
var ippMigrationFixtures embed.FS

const (
	ippMigrationAnnotation = "maas.opendatahub.io/payload-processing-migration"
	ippRiskAnnotation      = "maas.opendatahub.io/api-translation-migration-risk"
	ippRetryAnnotation     = "maas.opendatahub.io/api-translation-migration-retry"
	ippPluginsConfigMap    = "payload-processing-plugins"
	ippControllerNamespace = "opendatahub"
	ippControllerName      = "ai-gateway-controller"
)

type ippMigrationScenario struct {
	name, family, fixture, binding string
	blocked, restart               bool
}

// TestIPPTranslationMigration ports the translation compatibility gate. It pauses
// the Praxis controller while MaaS owns the cleanup decision. Do not run this
// test concurrently with any other qualification using the same cluster.
func TestIPPTranslationMigration(t *testing.T) {
	testIPPTranslationMigration(t, []ippMigrationScenario{
		// MaaS preserves request translation for every recognized IPP baseline,
		// including pure-default. Anthropic Messages is supported; Azure still
		// requires a compatibility decision even on OpenAI wire.
		{"pure-default-anthropic", "anthropic", "processing-default.yaml", "", false, false},
		{"azure-openai-wire", "azure", "processing-default.yaml", "apiFormat=openai-chat, provider=azure", true, false},
		{"response-enabled-azure", "azure", "processing-response.yaml", "apiFormat=openai-chat, provider=azure", true, false},
		{"response-enabled-anthropic", "anthropic", "processing-response.yaml", "", false, false},
	}, true)
}

// Keep restart qualification independently selectable: a restart regression must
// not prevent the supported/unsupported provider and explicit-false checks running.
func TestIPPTranslationMigrationRestart(t *testing.T) {
	testIPPTranslationMigration(t, []ippMigrationScenario{
		{"response-enabled-azure-restart", "azure", "processing-response.yaml", "apiFormat=openai-chat, provider=azure", true, true},
	}, false)
}

func testIPPTranslationMigration(t *testing.T, scenarios []ippMigrationScenario, explicitFalse bool) {
	t.Helper()
	assessment := "supported handoff, blocked migration, retry and explicit-false override"
	if !explicitFalse {
		assessment = "persisted intent and retry survive MaaS controller restart"
	}
	f := features.New("IPP translation migration preserves intent and gates incompatible providers").
		Assess(assessment, func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			s, err := snapshotIPPMigration(ctx, c)
			if err != nil {
				t.Fatalf("migration preconditions: %v", err)
			}
			// Register before the first mutation. Cleanup gets its own deadline even
			// when an assessment fails or the framework cancels its context.
			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
				defer cancel()
				s.restore(cleanupCtx, t)
			})
			must := func(label string, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("%s: %v", label, err)
				}
			}
			must("omit translation intent", s.setTranslation(ctx, nil))
			must("create mixed Anthropic binding", s.bindProvider(ctx, "anthropic"))
			must("wait for migration provider Ready", funcs.Retry(ctx, 2*time.Minute, time.Second, "migration provider Ready", func(ctx context.Context) error {
				var p inferencev1alpha1.ExternalProvider
				if err := s.resources().Get(ctx, s.provider.Name, tenantNamespace, &p); err != nil {
					return err
				}
				for _, condition := range p.Status.Conditions {
					if p.Status.Phase == "Ready" && condition.Type == "Ready" && condition.Status == metav1.ConditionTrue {
						return nil
					}
				}
				return fmt.Errorf("provider not Ready")
			}))
			must("pause Praxis controller", s.scaleController(ctx, new(int32)))

			for _, scenario := range scenarios {
				t.Logf("migration scenario: %s", scenario.name)
				must("bind "+scenario.family, s.bindProvider(ctx, scenario.family))
				must("omit translation intent", s.setTranslation(ctx, nil))
				data := ippMigrationData(t, scenario.fixture)
				must("install legacy IPP fingerprint", s.installLegacyConfig(ctx, data))
				must("trigger migration", s.trigger(ctx, false))
				if !scenario.blocked {
					must("supported Anthropic cleanup preserves translation", s.waitCleanup(ctx, boolPointer(true)))
					continue
				}
				must("block unsafe handoff", s.waitBlocked(ctx, boolPointer(true), scenario.binding, data))
				if scenario.restart {
					_, err := funcs.RestartDeployment(gatewayNamespace, "maas-controller")(ctx, c)
					must("restart MaaS controller", err)
					must("wait for MaaS restart", waitDeploymentRolledOut(ctx, c, gatewayNamespace, "maas-controller", 3*time.Minute))
					must("wait for restarted MaaS watches", waitMaaSTenantReconciliation(ctx, c))
					must("persisted intent and IPP fingerprint survive restart", s.waitBlocked(ctx, boolPointer(true), scenario.binding, data))
				}
				must("restore safe OpenAI bindings", updateDemoModelRefs(ctx, c, s.model.Spec.ExternalProviderRefs))
				// The retry must follow two stable API-server reads, not just a
				// successful PATCH: MaaS uses these refs for its cleanup decision.
				must("observe restored bindings before retry", s.waitOriginalRefs(ctx))
				must("explicitly retry migration", s.trigger(ctx, true))
				must("safe cleanup preserves intent and Praxis deployments", s.waitCleanup(ctx, boolPointer(true)))
			}
			if !explicitFalse {
				return ctx
			}

			must("restore mixed Anthropic binding", s.bindProvider(ctx, "anthropic"))
			must("explicitly disable translation", s.setTranslation(ctx, boolPointer(false)))
			must("install response translation fingerprint", s.installLegacyConfig(ctx, ippMigrationData(t, "processing-response.yaml")))
			must("trigger explicit-false migration", s.trigger(ctx, false))
			must("honor explicit-false cleanup", s.waitCleanup(ctx, boolPointer(false)))
			must("surface accepted compatibility loss", s.waitWarning(ctx, false))
			must("resume Praxis controller", s.scaleController(ctx, s.controller.Spec.Replicas))
			must("claim cleanup and retain warning", s.waitWarning(ctx, true))
			// MaaS periodically reconciles every 20s. Observe continuously across
			// that interval; an eventual check could miss the warning disappearing.
			deadline := time.NewTimer(23 * time.Second)
			defer deadline.Stop()
			poll := time.NewTicker(time.Second)
			defer poll.Stop()
			for {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-deadline.C:
					must("steady warning survives periodic reconcile", s.checkWarning(ctx, true))
					return ctx
				case <-poll.C:
					must("steady warning remains visible", s.checkWarning(ctx, true))
				}
			}
		}).Feature()
	testenv.Test(t, f)
}

func boolPointer(value bool) *bool { return &value }

func ippMigrationData(t *testing.T, processing string) map[string]string {
	t.Helper()
	read := func(name string) string {
		data, err := ippMigrationFixtures.ReadFile("testdata/ipp-migration/" + name)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	return map[string]string{
		"custom-pre-processing-ipp-config.yaml": read("preprocessing.yaml"),
		"custom-ipp-config.yaml":                read(processing),
	}
}

type ippMigrationState struct {
	c              *envconf.Config
	mtc            *unstructured.Unstructured
	model          inferencev1alpha1.ExternalModel
	configMap      corev1.ConfigMap
	controller     appsv1.Deployment
	deploymentUIDs map[types.NamespacedName]types.UID
	provider       *inferencev1alpha1.ExternalProvider
}

func (s *ippMigrationState) resources() *resources.Resources { return s.c.Client().Resources() }

func (s *ippMigrationState) tenant(ctx context.Context) (*unstructured.Unstructured, error) {
	mtc := &unstructured.Unstructured{}
	mtc.SetGroupVersionKind(maasTenantConfigGVKTest)
	err := s.resources().Get(ctx, tenantConfigName, tenantNamespace, mtc)
	return mtc, err
}

func snapshotIPPMigration(ctx context.Context, c *envconf.Config) (*ippMigrationState, error) {
	s := &ippMigrationState{c: c, deploymentUIDs: map[types.NamespacedName]types.UID{}}
	var err error
	if s.mtc, err = s.tenant(ctx); err != nil {
		return nil, err
	}
	if s.mtc.GetAnnotations()[payloadTypeAnno] != "praxis" || s.mtc.GetAnnotations()[payloadStatusAnno] != "steady" {
		return nil, fmt.Errorf("tenant must be praxis/steady")
	}
	if err := s.resources().Get(ctx, externalModelName, tenantNamespace, &s.model); err != nil {
		return nil, err
	}
	if err := s.resources().Get(ctx, ippPluginsConfigMap, gatewayNamespace, &s.configMap); err != nil {
		return nil, err
	}
	if _, ok := s.configMap.Data["extproc.yaml"]; !ok {
		return nil, fmt.Errorf("baseline ConfigMap lacks extproc.yaml")
	}
	for _, key := range []string{"custom-ipp-config.yaml", "custom-pre-processing-ipp-config.yaml"} {
		if _, ok := s.configMap.Data[key]; ok {
			return nil, fmt.Errorf("baseline ConfigMap contains legacy key %s", key)
		}
	}
	if err := s.resources().Get(ctx, ippControllerName, ippControllerNamespace, &s.controller); err != nil {
		return nil, err
	}
	if s.controller.Spec.Replicas != nil && *s.controller.Spec.Replicas == 0 {
		return nil, fmt.Errorf("Praxis controller must be running before migration")
	}
	for _, key := range []types.NamespacedName{
		{Namespace: gatewayNamespace, Name: "payload-processing"},
		{Namespace: tenantNamespace, Name: extDeployment},
	} {
		var dep appsv1.Deployment
		if err := s.resources().Get(ctx, key.Name, key.Namespace, &dep); err != nil {
			return nil, err
		}
		s.deploymentUIDs[key] = dep.UID
	}
	if _, err := s.openAIRef(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *ippMigrationState) mutateTenant(ctx context.Context, mutate func(*unstructured.Unstructured) error) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		mtc, err := s.tenant(ctx)
		if err != nil {
			return err
		}
		if err := mutate(mtc); err != nil {
			return err
		}
		return s.resources().Update(ctx, mtc)
	})
}

func (s *ippMigrationState) setTranslation(ctx context.Context, enabled *bool) error {
	return s.mutateTenant(ctx, func(mtc *unstructured.Unstructured) error {
		if enabled == nil {
			unstructured.RemoveNestedField(mtc.Object, "spec", "apiTranslation")
			return nil
		}
		return unstructured.SetNestedField(mtc.Object, *enabled, "spec", "apiTranslation", "enabled")
	})
}

func (s *ippMigrationState) trigger(ctx context.Context, explicitRetry bool) error {
	return s.mutateTenant(ctx, func(mtc *unstructured.Unstructured) error {
		anns := mtc.GetAnnotations()
		if anns == nil {
			anns = map[string]string{}
		}
		delete(anns, ippMigrationAnnotation)
		delete(anns, payloadStatusAnno)
		if explicitRetry {
			anns[ippRetryAnnotation] = time.Now().UTC().Format(time.RFC3339Nano)
		}
		mtc.SetAnnotations(anns)
		return nil
	})
}

func (s *ippMigrationState) openAIRef() (inferencev1alpha1.ExternalProviderRef, error) {
	for _, ref := range s.model.DeepCopy().Spec.ExternalProviderRefs {
		if ref.APIFormat == "openai-chat" && (ref.Weight == nil || *ref.Weight > 0) {
			weight := 1
			ref.Weight = &weight
			return ref, nil
		}
	}
	return inferencev1alpha1.ExternalProviderRef{}, fmt.Errorf("baseline model lacks an active OpenAI binding")
}

func (s *ippMigrationState) bindProvider(ctx context.Context, family string) error {
	if s.provider == nil {
		p := &inferencev1alpha1.ExternalProvider{
			ObjectMeta: metav1.ObjectMeta{GenerateName: "ipp-migration-", Namespace: tenantNamespace},
			Spec: inferencev1alpha1.ExternalProviderSpec{
				Provider: family, Endpoint: "provider-a-ext.maas-system.svc.cluster.local",
				Auth:   inferencev1alpha1.AuthConfig{Type: "apikey", SecretRef: inferencev1alpha1.NameReference{Name: "provider-credentials"}},
				Config: map[string]string{"tls.caCertificates": providerCAPath},
			},
		}
		if err := s.resources().Create(ctx, p); err != nil {
			return err
		}
		s.provider = p
	} else if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var p inferencev1alpha1.ExternalProvider
		if err := s.resources().Get(ctx, s.provider.Name, tenantNamespace, &p); err != nil {
			return err
		}
		p.Spec.Provider = family
		return s.resources().Update(ctx, &p)
	}); err != nil {
		return err
	}
	openai, err := s.openAIRef()
	if err != nil {
		return err
	}
	refs := []inferencev1alpha1.ExternalProviderRef{openai,
		translationRef(s.provider.Name, "claude-migration-test", "messages", "/v1/messages", 1)}
	if family == "azure" {
		openai.Ref = inferencev1alpha1.ExternalProviderReference{Name: s.provider.Name}
		refs = []inferencev1alpha1.ExternalProviderRef{openai}
	}
	return updateDemoModelRefs(ctx, s.c, refs)
}

func (s *ippMigrationState) installLegacyConfig(ctx context.Context, data map[string]string) error {
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ippPluginsConfigMap, Namespace: gatewayNamespace}}
	if err := s.resources().Delete(ctx, cm); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err := funcs.Retry(ctx, time.Minute, time.Second, "old ConfigMap deleted", func(ctx context.Context) error {
		err := s.resources().Get(ctx, cm.Name, cm.Namespace, &corev1.ConfigMap{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		return fmt.Errorf("ConfigMap still present")
	}); err != nil {
		return err
	}
	cm.Annotations = map[string]string{"opendatahub.io/managed": "false"}
	cm.Data = data
	return s.resources().Create(ctx, cm)
}

func translationIntentMatches(mtc *unstructured.Unstructured, enabled *bool) bool {
	got, found, err := unstructured.NestedBool(mtc.Object, "spec", "apiTranslation", "enabled")
	return err == nil && ((enabled == nil && !found) || (enabled != nil && found && got == *enabled))
}

func hasMigrationCondition(mtc *unstructured.Unstructured, typ, status, reason string, messages ...string) bool {
	conditions, _, _ := unstructured.NestedSlice(mtc.Object, "status", "conditions")
	for _, value := range conditions {
		condition, ok := value.(map[string]any)
		if !ok || condition["type"] != typ || condition["status"] != status || (reason != "" && condition["reason"] != reason) {
			continue
		}
		message, _ := condition["message"].(string)
		if !slices.ContainsFunc(messages, func(part string) bool { return !strings.Contains(message, part) }) {
			return true
		}
	}
	return false
}

func (s *ippMigrationState) waitBlocked(ctx context.Context, enabled *bool, binding string, data map[string]string) error {
	return funcs.Retry(ctx, 3*time.Minute, time.Second, "unsafe IPP handoff blocked", func(ctx context.Context) error {
		mtc, err := s.tenant(ctx)
		if err != nil {
			return err
		}
		if mtc.GetAnnotations()[ippMigrationAnnotation] != "blocked" || !translationIntentMatches(mtc, enabled) ||
			!hasMigrationCondition(mtc, "Ready", "False", "DeploymentsNotReady", "active ExternalModel provider bindings", "cannot preserve OpenAI Chat Completions", binding) {
			return fmt.Errorf("migration=%q status=%q: blocked marker, translation intent or compatibility condition for %s not observed",
				mtc.GetAnnotations()[ippMigrationAnnotation], mtc.GetAnnotations()[payloadStatusAnno], binding)
		}
		var cm corev1.ConfigMap
		if err := s.resources().Get(ctx, ippPluginsConfigMap, gatewayNamespace, &cm); err != nil {
			return err
		}
		if !maps.Equal(cm.Data, data) {
			return fmt.Errorf("blocked migration changed the exact IPP fingerprint")
		}
		return nil
	})
}

func (s *ippMigrationState) waitOriginalRefs(ctx context.Context) error {
	var generation int64 = -1
	stable := 0
	return funcs.Retry(ctx, time.Minute, time.Second, "two stable restored model reads", func(ctx context.Context) error {
		var model inferencev1alpha1.ExternalModel
		if err := s.resources().Get(ctx, s.model.Name, s.model.Namespace, &model); err != nil {
			stable = 0
			return err
		}
		if !reflect.DeepEqual(model.Spec.ExternalProviderRefs, s.model.Spec.ExternalProviderRefs) {
			stable = 0
			return fmt.Errorf("model refs differ from snapshot")
		}
		if model.Generation != generation {
			stable = 0
		}
		generation = model.Generation
		stable++
		if stable < 2 {
			return fmt.Errorf("only one stable read")
		}
		return nil
	})
}

func (s *ippMigrationState) waitCleanup(ctx context.Context, enabled *bool) error {
	return funcs.Retry(ctx, 6*time.Minute, time.Second, "safe IPP cleanup handoff", func(ctx context.Context) error {
		mtc, err := s.tenant(ctx)
		if err != nil {
			return err
		}
		status := mtc.GetAnnotations()[payloadStatusAnno]
		if (status != "cleanup-complete" && status != "steady") || !translationIntentMatches(mtc, enabled) {
			return fmt.Errorf("handoff status=%q or translation intent differs", status)
		}
		if err := s.resources().Get(ctx, ippPluginsConfigMap, gatewayNamespace, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
			if err != nil {
				return err
			}
			return fmt.Errorf("legacy ConfigMap still present")
		}
		for key, uid := range s.deploymentUIDs {
			var dep appsv1.Deployment
			if err := s.resources().Get(ctx, key.Name, key.Namespace, &dep); err != nil {
				return err
			}
			if dep.UID != uid {
				return fmt.Errorf("Praxis deployment %s was replaced during IPP cleanup", key)
			}
		}
		return nil
	})
}

func (s *ippMigrationState) checkWarning(ctx context.Context, steady bool) error {
	mtc, err := s.tenant(ctx)
	if err != nil {
		return err
	}
	if !translationIntentMatches(mtc, boolPointer(false)) || mtc.GetAnnotations()[ippRiskAnnotation] != "explicit-false" ||
		!hasMigrationCondition(mtc, "Degraded", "True", "", "explicit spec.apiTranslation.enabled=false accepts this compatibility loss") ||
		(steady && mtc.GetAnnotations()[payloadStatusAnno] != "steady") {
		return fmt.Errorf("explicit-false intent, risk marker, Degraded warning or handoff status missing")
	}
	return nil
}

func (s *ippMigrationState) waitWarning(ctx context.Context, steady bool) error {
	return funcs.Retry(ctx, 3*time.Minute, time.Second, "explicit-false compatibility warning", func(ctx context.Context) error {
		return s.checkWarning(ctx, steady)
	})
}

func (s *ippMigrationState) scaleController(ctx context.Context, replicas *int32) error {
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var dep appsv1.Deployment
		if err := s.resources().Get(ctx, ippControllerName, ippControllerNamespace, &dep); err != nil {
			return err
		}
		dep.Spec.Replicas = replicas
		return s.resources().Update(ctx, &dep)
	}); err != nil {
		return err
	}
	want := int32(1)
	if replicas != nil {
		want = *replicas
	}
	return funcs.Retry(ctx, 3*time.Minute, time.Second, "Praxis controller pods scaled", func(ctx context.Context) error {
		var pods corev1.PodList
		if err := s.resources().WithNamespace(ippControllerNamespace).List(ctx, &pods,
			resources.WithLabelSelector(labels.Set(s.controller.Spec.Selector.MatchLabels).String())); err != nil {
			return err
		}
		var running, ready int32
		for _, pod := range pods.Items {
			if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
				continue
			}
			running++
			for _, condition := range pod.Status.Conditions {
				if pod.DeletionTimestamp == nil && condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
					ready++
				}
			}
		}
		if running != want || ready != want {
			return fmt.Errorf("running=%d ready=%d want=%d", running, ready, want)
		}
		return nil
	})
}

// Pod readiness is a health probe, not an informer/leader-election barrier. If
// the explicit retry is sent before the restarted controller's initial LIST,
// it arrives as initial state instead of a change event and can sit behind other
// tenants' work in controller-runtime's low-priority queue. A completed tenant
// reconcile proves the replacement process has synced its watches and started
// workers. Query only the new pod after its Deployment has fully rolled out.
func waitMaaSTenantReconciliation(ctx context.Context, c *envconf.Config) error {
	clientset, err := kubernetes.NewForConfig(c.Client().RESTConfig())
	if err != nil {
		return err
	}
	var dep appsv1.Deployment
	if err := c.Client().Resources().Get(ctx, "maas-controller", gatewayNamespace, &dep); err != nil {
		return err
	}
	selector, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
	if err != nil {
		return err
	}
	return funcs.Retry(ctx, 3*time.Minute, time.Second, "restarted MaaS tenant workers active", func(ctx context.Context) error {
		pods, err := clientset.CoreV1().Pods(gatewayNamespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
		if err != nil {
			return err
		}
		for _, pod := range pods.Items {
			if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
				continue
			}
			// Native and bridge provisioning both expose insecure metrics on 8080.
			// Use the API-server pod proxy rather than opening a local listener.
			metrics, err := clientset.CoreV1().Pods(gatewayNamespace).
				ProxyGet("http", pod.Name, "8080", "metrics", nil).DoRaw(ctx)
			if err != nil {
				return err
			}
			for line := range strings.Lines(string(metrics)) {
				if !strings.HasPrefix(line, "controller_runtime_reconcile_total{") ||
					!strings.Contains(line, `controller="maastenantconfig"`) {
					continue
				}
				fields := strings.Fields(line)
				if len(fields) == 2 {
					count, err := strconv.ParseFloat(fields[1], 64)
					if err == nil && count > 0 {
						return nil
					}
				}
			}
		}
		return fmt.Errorf("replacement controller has not completed a tenant reconcile")
	})
}

func (s *ippMigrationState) restoreConfigMap(ctx context.Context) error {
	original, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&s.configMap)
	if err != nil {
		return err
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var live corev1.ConfigMap
		err := s.resources().Get(ctx, ippPluginsConfigMap, gatewayNamespace, &live)
		if apierrors.IsNotFound(err) {
			copy := s.configMap.DeepCopy()
			copy.ObjectMeta = metav1.ObjectMeta{Name: s.configMap.Name, Namespace: s.configMap.Namespace,
				Labels: maps.Clone(s.configMap.Labels), Annotations: maps.Clone(s.configMap.Annotations)}
			return s.resources().Create(ctx, copy)
		}
		if err != nil {
			return err
		}
		current, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&live)
		if err != nil {
			return err
		}
		patch := migration.ConfigMapRestorePatch(current, original)
		if len(patch) == 0 {
			return nil
		}
		patch = append([]migration.JSONPatchOp{{Op: "test", Path: "/metadata/resourceVersion", Value: live.ResourceVersion}}, patch...)
		data, err := json.Marshal(patch)
		if err != nil {
			return err
		}
		return s.resources().Patch(ctx, &live, k8s.Patch{PatchType: types.JSONPatchType, Data: data})
	})
}

func (s *ippMigrationState) restore(ctx context.Context, t *testing.T) {
	t.Helper()
	check := func(label string, err error) bool {
		t.Helper()
		if err != nil {
			t.Errorf("migration cleanup %s: %v", label, err)
			return false
		}
		return true
	}
	check("restore model refs", updateDemoModelRefs(ctx, s.c, s.model.Spec.ExternalProviderRefs))
	check("restore tenant intent and annotations", s.mutateTenant(ctx, func(mtc *unstructured.Unstructured) error {
		translation, found, err := unstructured.NestedFieldCopy(s.mtc.Object, "spec", "apiTranslation")
		if err != nil {
			return err
		}
		if found {
			if err := unstructured.SetNestedField(mtc.Object, translation, "spec", "apiTranslation"); err != nil {
				return err
			}
		} else {
			unstructured.RemoveNestedField(mtc.Object, "spec", "apiTranslation")
		}
		anns := mtc.GetAnnotations()
		if anns == nil {
			anns = map[string]string{}
		}
		for _, key := range []string{ippMigrationAnnotation, payloadStatusAnno, ippRiskAnnotation, ippRetryAnnotation} {
			if value, ok := s.mtc.GetAnnotations()[key]; ok {
				anns[key] = value
			} else {
				delete(anns, key)
			}
		}
		mtc.SetAnnotations(anns)
		return nil
	}))
	// Restore the Praxis data before resuming its controller so legacy keys cannot
	// be consumed as a new migration. Every cleanup step still runs after failures.
	check("restore ConfigMap", s.restoreConfigMap(ctx))
	resumed := check("restore controller replicas", s.scaleController(ctx, s.controller.Spec.Replicas))
	if s.provider != nil && resumed {
		err := s.resources().Delete(ctx, s.provider)
		if !apierrors.IsNotFound(err) && check("delete temporary provider", err) {
			check("wait for temporary provider deletion", funcs.Retry(ctx, time.Minute, time.Second, "migration provider deleted", func(ctx context.Context) error {
				err := s.resources().Get(ctx, s.provider.Name, tenantNamespace, &inferencev1alpha1.ExternalProvider{})
				if apierrors.IsNotFound(err) {
					return nil
				}
				if err != nil {
					return err
				}
				return fmt.Errorf("temporary provider still present")
			}))
		}
	}
	check("verify restored model refs", s.waitOriginalRefs(ctx))
	// A controller can recreate this ConfigMap on resume. Restore its exact data
	// and metadata once more, then read it back rather than trusting a PATCH result.
	check("restore reconciled ConfigMap", s.restoreConfigMap(ctx))
	if resumed {
		check("settle restored ExtProc deployment", waitDeploymentRolledOut(ctx, s.c, tenantNamespace, extDeployment, 2*time.Minute))
	}
	var cm corev1.ConfigMap
	if check("read restored ConfigMap", s.resources().Get(ctx, ippPluginsConfigMap, gatewayNamespace, &cm)) &&
		(!maps.Equal(cm.Data, s.configMap.Data) || !maps.Equal(cm.Labels, s.configMap.Labels) || !maps.Equal(cm.Annotations, s.configMap.Annotations)) {
		t.Error("migration cleanup: ConfigMap data or metadata differs from snapshot")
	}
	mtc, err := s.tenant(ctx)
	if check("read restored tenant", err) {
		for _, key := range []string{ippMigrationAnnotation, payloadStatusAnno, ippRiskAnnotation, ippRetryAnnotation} {
			if mtc.GetAnnotations()[key] != s.mtc.GetAnnotations()[key] {
				t.Errorf("migration cleanup: annotation %s differs from snapshot", key)
			}
		}
		want, wantFound, wantErr := unstructured.NestedFieldCopy(s.mtc.Object, "spec", "apiTranslation")
		got, gotFound, gotErr := unstructured.NestedFieldCopy(mtc.Object, "spec", "apiTranslation")
		if wantErr != nil || gotErr != nil || wantFound != gotFound || !reflect.DeepEqual(got, want) {
			t.Error("migration cleanup: translation intent differs from snapshot")
		}
	}
}
