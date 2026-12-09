//go:build e2e

package kindenv

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/praxis-proxy/dockyard/config"
	klog "k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/e2e-framework/klient/conf"
	"sigs.k8s.io/e2e-framework/pkg/env"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
)

var testenv = config.NewEnvironmentFromFlags()

func TestMain(m *testing.M) {
	log.SetLogger(klog.NewKlogr())
	keep := flag.Bool("keep-cluster", false, "retain the qualification cluster and registry")
	// Accepted for compatibility with commands used during the migration.
	flag.Bool("native-provision", true, "use native Dockyard provisioning (always enabled)")
	cfg, err := envconf.NewFromFlags()
	if err != nil {
		panic(err)
	}
	root, err := filepath.Abs(".")
	if err != nil {
		panic(err)
	}
	platform := NewMaaSPlatform(root, testenv.GetClusterName())
	if testenv.ShouldInstallDeps() && platform.cluster == "" {
		panic("provisioning requires a named Kind cluster (--cluster-name)")
	}
	var setup []env.Func
	created, cleanupFailed := false, false
	if testenv.ShouldInstallDeps() {
		setup = append(setup, platform.validateSources)
	}
	if testenv.ShouldCreateCluster() {
		setup = append(setup, func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			ctx, err := testenv.CreateClusterFunc()(ctx, c)
			created = err == nil
			return ctx, err
		})
	} else if cfg.KubeconfigFile() == "" {
		cfg.WithKubeconfigFile(conf.ResolveKubeConfigFile())
	}
	testenv.SetEnvironment(env.NewWithConfig(cfg))
	setup = append(setup, platform.AddTypesToScheme())
	if testenv.ShouldInstallDeps() {
		setup = append(setup, platform.InstallDeps(&testenv)...)
	} else {
		setup = append(setup, func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			return ctx, publishKindGatewayAddresses(ctx, c)
		})
	}
	if !*keep && testenv.ShouldDestroyCluster() {
		testenv.Finish(func(ctx context.Context, c *envconf.Config) (context.Context, error) {
			if !created {
				return ctx, nil
			}
			for _, step := range []env.Func{testenv.DestroyClusterFunc(), platform.Teardown} {
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Minute)
				_, err := step(cleanup, c)
				cancel()
				if err != nil {
					cleanupFailed = true
					fmt.Fprintf(os.Stderr, "qualification cleanup failed: %v\n", err)
				}
			}
			return ctx, nil
		})
	}
	testenv.Setup(setup...)
	code := testenv.Run(m)
	if cleanupFailed {
		code = 1
	}
	os.Exit(code)
}
