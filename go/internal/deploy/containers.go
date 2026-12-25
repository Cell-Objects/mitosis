package deploy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

type containerDecl struct {
	className    string
	image        string
	instanceType *string
	maxInstances *uint64
	runtime      *string
}

func isInstanceType(name string) bool {
	switch name {
	case "lite", "dev", "basic", "standard", "standard-1", "standard-2", "standard-3", "standard-4":
		return true
	}
	return false
}

func readContainers(config map[string]any, doClasses, sqliteClasses []string) ([]containerDecl, error) {
	value, found := config["containers"]
	if !found {
		return nil, nil
	}
	entries, ok := value.([]any)
	if !ok {
		return nil, errors.New("config `containers` must be an array")
	}
	var declared []containerDecl
	for index, value := range entries {
		at := fmt.Sprintf("config `containers[%d]", index)
		entry, ok := value.(map[string]any)
		if !ok {
			return nil, errors.New(at + "` must be an object")
		}
		if unsupported := unknownKeys(entry, "class_name", "image", "name", "instance_type", "max_instances", "runtime"); len(unsupported) > 0 {
			return nil, fmt.Errorf("%s` declares `%s`, which cellobjects does not model", at, unsupported[0])
		}
		var decl containerDecl
		if decl.className, _ = textMember(entry, "class_name"); decl.className == "" {
			return nil, errors.New(at + ".class_name` must be a string")
		}
		if !slices.Contains(doClasses, decl.className) {
			return nil, fmt.Errorf("%s.class_name` %s is not a Durable Object "+
				"class of this Worker; declare it in `durable_objects.bindings`", at, quoted(decl.className))
		}
		if !slices.Contains(sqliteClasses, decl.className) {
			return nil, fmt.Errorf("%s.class_name` %s must be SQLite-backed; "+
				"add it to `migrations[].new_sqlite_classes`", at, quoted(decl.className))
		}
		if slices.ContainsFunc(declared, func(other containerDecl) bool { return other.className == decl.className }) {
			return nil, fmt.Errorf("config `containers` names class %s twice", quoted(decl.className))
		}
		if decl.image, _ = textMember(entry, "image"); decl.image == "" {
			return nil, errors.New(at + ".image` must be a string")
		}
		if name, found := entry["name"]; found {
			if _, ok := name.(string); !ok {
				return nil, errors.New(at + ".name` must be a string")
			}
		}
		if value, found := entry["instance_type"]; found {
			name, ok := value.(string)
			if !ok {
				return nil, errors.New(at + ".instance_type` must be a string")
			}
			if !isInstanceType(name) {
				return nil, fmt.Errorf("%s.instance_type` %s is not an instance type", at, quoted(name))
			}
			decl.instanceType = new(name)
		}
		if value, found := entry["max_instances"]; found {
			count, ok := asUint(value)
			if !ok {
				return nil, errors.New(at + ".max_instances` must be a non-negative integer")
			}
			decl.maxInstances = new(count)
		}
		if value, found := entry["runtime"]; found {
			runtime, _ := value.(string)
			if runtime == "" {
				return nil, errors.New(at + ".runtime` must be a non-empty string, " +
					"the name of an OCI runtime the node's daemon has, such as `runsc`")
			}
			decl.runtime = new(runtime)
		}
		declared = append(declared, decl)
	}
	return declared, nil
}

type Command struct {
	Dir  string
	Name string
	Args []string
}

type Output struct {
	Stdout, Stderr []byte
	Success        bool
}

type Runner interface {
	Run(ctx context.Context, command Command) (Output, error)
}

type processRunner struct{}

func (processRunner) Run(ctx context.Context, command Command) (Output, error) {
	cmd := exec.CommandContext(ctx, command.Name, command.Args...)
	cmd.Dir = command.Dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		return Output{}, ctx.Err()
	}
	var exited *exec.ExitError
	if err != nil && !errors.As(err, &exited) {
		return Output{}, err
	}
	return Output{Stdout: stdout.Bytes(), Stderr: stderr.Bytes(), Success: err == nil}, nil
}

const imagePrefix = "cellobjects-image:"

func imageReference(key string) string { return imagePrefix + key }

func imageKey(image string) string {
	for strings.HasPrefix(image, imagePrefix) {
		image = image[len(imagePrefix):]
	}
	return "deploy/images/" + image + ".tar"
}

func (d Deployer) engineCLI() string {
	if name, set := d.env("CELLOBJECTS_DOCKER"); set {
		return name
	}
	return "docker"
}

func (d Deployer) runEngine(ctx context.Context, what string, args ...string) (string, error) {
	output, err := d.runner().Run(ctx, Command{Name: d.engineCLI(), Args: args})
	if err != nil {
		return "", fmt.Errorf("%s: run `%s`; is a Docker or Podman CLI on PATH?: %w", what, d.engineCLI(), oserror.Rust(err))
	}
	if !output.Success {
		return "", fmt.Errorf("%s failed:\n%s", what, trimEnd(lossyText(output.Stderr)))
	}
	return strings.TrimSpace(lossyText(output.Stdout)), nil
}

func (d Deployer) inspectImage(ctx context.Context, image string, args []string) outcome.Read[string] {
	output, err := d.runner().Run(ctx, Command{Name: d.engineCLI(), Args: args})
	if err != nil {
		return outcome.Failed[string]{Err: fmt.Errorf("inspect container image: %w", err)}
	}
	if output.Success {
		return outcome.Found[string]{Value: strings.TrimSpace(string(output.Stdout))}
	}
	diagnostic := strings.TrimSpace(lossyText(output.Stderr))
	words := strings.ToLower(diagnostic)
	if strings.Contains(words, "no such image") || strings.Contains(words, "no such object") || strings.Contains(words, "image not known") {
		return outcome.Absent[string]{}
	}
	return outcome.Failed[string]{Err: fmt.Errorf("inspect container image failed:\n%s", diagnostic)}
}

func (d Deployer) resolveImage(ctx context.Context, root, image string, platform *string) (string, error) {
	var platformArgs []string
	if platform != nil {
		platformArgs = []string{"--platform", *platform}
	}
	inspect := []string{"image", "inspect", "--format", "{{.Id}}", image}
	const inspecting = "inspect container image"
	var id string
	var err error
	info, found, err := outcome.Get(outcome.File(os.Lstat(joinPath(root, image))))
	if err != nil {
		return "", err
	}
	if found && info.Mode().IsRegular() {
		path := joinPath(root, image)
		directory := parentPath(path)
		if directory == "" {
			directory = root
		}
		args := slices.Concat([]string{"build", "-q"}, platformArgs, []string{"-f", path, directory})
		if id, err = d.runEngine(ctx, "build container image", args...); err != nil {
			return "", err
		}
	} else {
		held := false
		if platform == nil {
			_, held, err = outcome.Get(d.inspectImage(ctx, image, inspect))
			if err != nil {
				return "", err
			}
		}
		if !held {
			args := slices.Concat([]string{"pull"}, platformArgs, []string{image})
			if _, err = d.runEngine(ctx, "pull container image", args...); err != nil {
				return "", err
			}
		}
		if id, err = d.runEngine(ctx, inspecting, inspect...); err != nil {
			return "", err
		}
	}
	content, err := d.runEngine(ctx, inspecting, "image", "inspect", "--format",
		"{{json .RootFS.Layers}}{{json .Config}}", id)
	if err != nil {
		return "", err
	}
	reference := imageReference(hexDigest([]byte(content)))
	_, err = d.runEngine(ctx, "tag container image", "tag", id, reference)
	return reference, err
}

const fenceDockerfile = "FROM alpine:3.20\nRUN apk add --no-cache nftables\n"

func (d Deployer) resolveFenceImage(ctx context.Context, platform *string) (string, error) {
	directory, err := os.MkdirTemp("", "cellobjects-fence-")
	if err != nil {
		return "", fmt.Errorf("fence image build context: %w", oserror.Rust(err))
	}
	defer removeTemporary(ctx, directory)
	if err := os.WriteFile(joinPath(directory, "Dockerfile"), []byte(fenceDockerfile), 0o644); err != nil {
		return "", fmt.Errorf("write fence Dockerfile: %w", oserror.Rust(err))
	}
	reference, err := d.resolveImage(ctx, directory, "Dockerfile", platform)
	if err != nil {
		return "", fmt.Errorf("build the cellobjects-fence image: %w", err)
	}
	return reference, nil
}

func (d Deployer) saveImage(ctx context.Context, image string) ([]byte, error) {
	output, err := d.runner().Run(ctx, Command{Name: d.engineCLI(), Args: []string{"save", image}})
	if err != nil {
		return nil, fmt.Errorf("save container image: %w", oserror.Rust(err))
	}
	if !output.Success {
		return nil, errors.New("save container image failed:\n" + trimEnd(lossyText(output.Stderr)))
	}
	return output.Stdout, nil
}

func hexDigest(body []byte) string {
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:])
}
