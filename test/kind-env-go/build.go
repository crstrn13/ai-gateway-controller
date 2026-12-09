//go:build e2e

package kindenv

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/opendatahub-io/ai-gateway-controller/test/kind-env-go/contract"
	"github.com/praxis-proxy/dockyard/funcs"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
)

func commandOutput(ctx context.Context, name string, args ...string) ([]byte, error) {
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("%s failed: %w\n%s", name, err, out)
	}
	return out, nil
}

func (p *MaaSPlatform) validateSources(ctx context.Context, _ *envconf.Config) (context.Context, error) {
	mode := cmp.Or(os.Getenv("EXTPROC_IMAGE_MODE"), "source")
	commit := cmp.Or(os.Getenv("EXPECTED_EXTPROC_SOURCE_SHA"), os.Getenv("EXPECTED_EXTPROC_MAIN_SHA"))
	platform := cmp.Or(os.Getenv("EXPECTED_EXTPROC_PLATFORM"), "linux/amd64")
	if err := contract.ValidateExtProcImage(mode, p.images.extproc, commit, platform, os.Getenv("PRAXIS_AI_REPO")); err != nil {
		return ctx, err
	}
	if strings.Contains(p.images.katan, "@") {
		return ctx, fmt.Errorf("KATAN_KIND_IMAGE must be a plain Docker tag")
	}
	if os.Getenv("BUILD_KATAN") == "true" && strings.Contains(os.Getenv("KATAN_IMAGE"), "@") {
		return ctx, fmt.Errorf("KATAN_IMAGE must be a tag when BUILD_KATAN=true")
	}
	sources := map[string]string{"controller": p.aigcRoot, "MaaS": p.maasControllerRepo, "KServe": p.kserveRepo, "ExtProc": p.extprocRepo}
	if local := os.Getenv("PRAXIS_AI_REPO"); local != "" {
		sources["Praxis AI"] = local
	}
	if os.Getenv("BUILD_KATAN") == "true" {
		sources["Katan"] = os.Getenv("LLM_KATAN_REPO")
	}
	for label, dir := range sources {
		if dir == "" {
			return ctx, fmt.Errorf("%s source checkout is required", label)
		}
		head, err := commandOutput(ctx, "git", "-C", dir, "rev-parse", "HEAD")
		if err != nil {
			return ctx, err
		}
		status, err := commandOutput(ctx, "git", "-C", dir, "status", "--porcelain")
		if err != nil {
			return ctx, err
		}
		fingerprint, err := sourceFingerprint(ctx, dir)
		if err != nil {
			return ctx, err
		}
		fmt.Printf("source %s commit=%s dirty=%t source-sha256=%s\n", label, strings.TrimSpace(string(head)), len(status) > 0, fingerprint)
		if label == "ExtProc" {
			if commit != "" && strings.TrimSpace(string(head)) != commit {
				return ctx, fmt.Errorf("ExtProc source HEAD differs from EXPECTED_EXTPROC_SOURCE_SHA")
			}
			if mode == "published" && len(status) > 0 {
				return ctx, fmt.Errorf("published ExtProc provenance checkout must be clean")
			}
		}
	}
	return ctx, nil
}

func (p *MaaSPlatform) buildExtProc(ctx context.Context, c *envconf.Config) (context.Context, error) {
	if os.Getenv("EXTPROC_IMAGE_MODE") == "published" {
		platform := cmp.Or(os.Getenv("EXPECTED_EXTPROC_PLATFORM"), "linux/amd64")
		if _, err := commandOutput(ctx, "docker", "pull", "--platform", platform, p.images.extproc); err != nil {
			return ctx, err
		}
		raw, err := commandOutput(ctx, "docker", "image", "inspect", p.images.extproc)
		if err != nil {
			return ctx, err
		}
		var records []contract.ImageIdentity
		if err := json.Unmarshal(raw, &records); err != nil {
			return ctx, err
		}
		commit := cmp.Or(os.Getenv("EXPECTED_EXTPROC_SOURCE_SHA"), os.Getenv("EXPECTED_EXTPROC_MAIN_SHA"))
		if len(records) != 1 || !records[0].PublishedExtProcMatches(p.images.extproc, commit, platform) {
			return ctx, fmt.Errorf("published ExtProc image does not match expected digest, platform and source labels")
		}
		fmt.Printf("published ExtProc reference=%s image-id=%s commit=%s platform=%s\n", p.images.extproc, records[0].ID, commit, platform)
		return ctx, nil
	}
	if local := os.Getenv("PRAXIS_AI_REPO"); local != "" {
		return p.buildExtProcWithLocalAI(ctx, c, local)
	}
	return funcs.BuildImageFrom(p.extprocRepo, filepath.Join(p.extprocRepo, "Containerfile"), p.images.extproc)(ctx, c)
}

func (p *MaaSPlatform) loadExtProc(ctx context.Context, c *envconf.Config) (context.Context, error) {
	if os.Getenv("EXTPROC_IMAGE_MODE") != "published" {
		return funcs.LoadImage(p.cluster, p.images.extproc, true)(ctx, c)
	}
	nodes, err := commandOutput(ctx, "kind", "get", "nodes", "--name", p.cluster)
	if err != nil {
		return ctx, err
	}
	for _, node := range strings.Fields(string(nodes)) {
		if _, err := commandOutput(ctx, "docker", "exec", node, "crictl", "pull", p.images.extproc); err != nil {
			return ctx, err
		}
	}
	return ctx, nil
}

func (p *MaaSPlatform) prepareKatan(ctx context.Context, c *envconf.Config) (context.Context, error) {
	if os.Getenv("BUILD_KATAN") == "true" {
		repo := os.Getenv("LLM_KATAN_REPO")
		return funcs.BuildImageFrom(repo, filepath.Join(repo, "Containerfile"), p.images.katan)(ctx, c)
	}
	pull := cmp.Or(os.Getenv("KATAN_IMAGE"), katanPullImage)
	return funcs.EnvFuncs(funcs.PullImage(pull), funcs.TagImage(pull, p.images.katan))(ctx, c)
}

func copyBuildSource(source, destination string) error {
	return filepath.WalkDir(source, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && path != source {
			switch d.Name() {
			case ".git", "target", "evidence", "node_modules":
				return filepath.SkipDir
			}
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		target := filepath.Join(destination, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0755)
		}
		if d.Type()&os.ModeSymlink != 0 {
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(link, target)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode().Perm())
	})
}

func replaceBuildInput(path string, replacements [][2]string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	text := string(raw)
	for _, pair := range replacements {
		if strings.Count(text, pair[0]) != 1 {
			return fmt.Errorf("local AI build input changed in %s: expected exactly one %q", filepath.Base(path), pair[0])
		}
		text = strings.Replace(text, pair[0], pair[1], 1)
	}
	return os.WriteFile(path, []byte(text), 0600)
}

func (p *MaaSPlatform) buildExtProcWithLocalAI(ctx context.Context, c *envconf.Config, ai string) (context.Context, error) {
	dir, err := os.MkdirTemp("", "dockyard-local-ai-")
	if err != nil {
		return ctx, err
	}
	defer os.RemoveAll(dir)
	ext := filepath.Join(dir, "praxis-extproc")
	if err := copyBuildSource(p.extprocRepo, ext); err != nil {
		return ctx, err
	}
	if err := copyBuildSource(ai, filepath.Join(dir, "praxis-ai")); err != nil {
		return ctx, err
	}
	cargo := filepath.Join(ext, "Cargo.toml")
	if err := replaceBuildInput(cargo, [][2]string{
		{`praxis-ai-apis = { git = "https://github.com/praxis-proxy/ai.git", tag = "v0.9.0", default-features = false, optional = true }`, `praxis-ai-apis = { path = "../praxis-ai/apis", default-features = false, optional = true }`},
		{`praxis-ai-filters = { git = "https://github.com/praxis-proxy/ai.git", tag = "v0.9.0", default-features = false }`, `praxis-ai-filters = { path = "../praxis-ai/filters", default-features = false }`},
	}); err != nil {
		return ctx, err
	}
	recipe := filepath.Join(ext, "Containerfile")
	if err := replaceBuildInput(recipe, [][2]string{
		{"COPY Cargo.toml Cargo.lock ./", "COPY praxis-extproc/Cargo.toml praxis-extproc/Cargo.lock praxis-extproc/"},
		{"COPY proto proto", "COPY praxis-extproc/proto praxis-extproc/proto"},
		{"COPY src src", "COPY praxis-extproc/src praxis-extproc/src"},
		{"COPY xtask xtask", "COPY praxis-extproc/xtask praxis-extproc/xtask\nCOPY praxis-ai praxis-ai\nWORKDIR /src/praxis-extproc"},
	}); err != nil {
		return ctx, err
	}
	for _, pkg := range []string{"praxis-ai-filters", "praxis-ai-apis"} {
		if _, err := commandOutput(ctx, "cargo", "update", "--manifest-path", cargo, "--offline", "-p", pkg); err != nil {
			return ctx, err
		}
	}
	return funcs.BuildImageFrom(dir, recipe, p.images.extproc)(ctx, c)
}

// Include untracked nonignored source files as well as tracked edits, without
// emitting their contents. Build caches and credentials excluded by Git stay out.
func sourceFingerprint(ctx context.Context, dir string) (string, error) {
	paths, err := commandOutput(ctx, "git", "-C", dir, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	if err != nil {
		return "", err
	}
	hash := sha256.New()
	for _, path := range strings.Split(string(paths), "\x00") {
		if path == "" {
			continue
		}
		_, _ = io.WriteString(hash, path+"\x00")
		data, err := os.ReadFile(filepath.Join(dir, path))
		if os.IsNotExist(err) {
			_, _ = io.WriteString(hash, "deleted\x00")
			continue
		}
		if err != nil {
			return "", err
		}
		_, _ = hash.Write(data)
		_, _ = hash.Write([]byte{0})
	}
	return fmt.Sprintf("%x", hash.Sum(nil)), nil
}
