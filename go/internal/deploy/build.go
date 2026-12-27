package deploy

import (
	"context"
	"io"
	"log/slog"
	"os"
	"slices"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/fleetjson"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/protocol"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/config"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/shown"
	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const mainModuleName = "index.js"

type Deployer struct {
	LookupEnv func(name string) (string, bool) `optional:"the process's environment"`
	Runner    Runner                           `optional:"the programs of this machine (esbuild)"`
	Stderr    io.Writer                        `optional:"the process's standard error"`

	python *pythonRuntime `optional:"made when the first Python Worker is built"`
}

func (d Deployer) env(name string) (string, bool) {
	return config.Raw(d.source(), name)
}

func (d Deployer) source() config.Source {
	if d.LookupEnv != nil {
		return d.LookupEnv
	}
	return os.LookupEnv
}

func (d Deployer) runner() Runner {
	if d.Runner != nil {
		return d.Runner
	}
	return processRunner{}
}

func (d Deployer) warn(line string) {
	stderr := d.Stderr
	if stderr == nil {
		stderr = os.Stderr
	}
	_, _ = io.WriteString(stderr, shown.Line(line)+"\n")
}

type Built struct {
	ScriptName   string
	Version      string
	Prefix       string
	Manifest     protocol.Manifest
	Modules      []protocol.Module
	Assets       *BuiltAssets
	BundledIn    time.Duration
	Images       []string
	FenceImage   *string
	UploadImages bool
	Place        Place
}

func (d Deployer) Build(ctx context.Context, options Options) (*Built, error) {
	project, root, err := d.read(options)
	if err != nil {
		return nil, err
	}
	if err := protocol.ValidateRequiredFeatures(requiredFeatures(project, false)); err != nil {
		if trace.CLI.On() {
			trace.CLI.Event(ctx, "deploy.refused", slog.String("reason", "not run by this build"), trace.Err(err))
		}
		return nil, err
	}
	return d.assemble(ctx, project, root, options)
}

func (d Deployer) read(options Options) (project *project, root string, err error) {
	var given *string
	if path, ok := options.Config.Get(); ok {
		given = &path
	}
	configPath, err := ResolveConfig(given)
	if err != nil {
		return nil, "", err
	}
	root = parentPath(configPath)
	if root == "" {
		root = "."
	}
	project, err = readProject(configPath, root, options.Vars, d.warn)
	return project, root, err
}

func (d Deployer) assemble(ctx context.Context, project *project, root string, options Options) (*Built, error) {
	specs, images, fence, err := d.resolveContainers(ctx, project, root, options.LocalImages)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	var assets *BuiltAssets
	if project.assets != nil {
		if assets, err = d.buildAssets(*project.assets); err != nil {
			return nil, err
		}
	}
	modules, wasm, err := d.buildModules(ctx, project, root)
	if err != nil {
		return nil, err
	}
	bundledIn := time.Since(started)

	metadata, err := fleetjson.Marshal(project.metadata)
	if err != nil {
		return nil, err
	}
	var index []byte
	if assets != nil {
		index = assets.Index
		if index == nil {
			index = []byte{}
		}
	}
	version := protocol.DeploymentVersion(modules, metadata, index)
	manifest := protocol.Manifest{
		SchemaVersion:    1,
		Version:          version,
		ScriptName:       project.scriptName,
		DoClasses:        project.doClasses,
		SqliteClasses:    project.sqliteClasses,
		Crons:            project.crons,
		QueueConsumers:   project.queueConsumers,
		Containers:       specs,
		FenceImage:       fence,
		RequiredFeatures: requiredFeatures(project, wasm > 0),
		RawMetadata:      metadata,
	}
	if project.entry != nil {
		manifest.MainModule = option.Some(mainModuleName)
	}
	for i, module := range modules {
		kind := option.None[protocol.ModuleKind]()
		if i >= len(modules)-wasm {
			kind = option.Some(protocol.ModuleKindWasm)
		}
		manifest.Modules = append(manifest.Modules, protocol.ModuleRef{
			Name: module.Name, Bytes: uint64(len(module.Body)), Sha256: hexDigest(module.Body), Kind: kind,
		})
	}
	if assets != nil {
		manifest.SchemaVersion = 2
		manifest.Assets = option.Some(protocol.AssetManifestRef{
			Index: "assets.json", Sha256: hexDigest(assets.Index), FileCount: assets.FileCount, TotalBytes: assets.TotalBytes,
		})
	}
	return &Built{
		ScriptName:   project.scriptName,
		Version:      version,
		Prefix:       "deploy/" + project.scriptName + "/" + version,
		Manifest:     manifest,
		Modules:      modules,
		Assets:       assets,
		BundledIn:    bundledIn,
		Images:       images,
		FenceImage:   fence,
		UploadImages: !options.LocalImages,
		Place:        options.Place,
	}, nil
}

func (d Deployer) resolveContainers(ctx context.Context, project *project, root string, local bool) (
	specs []protocol.ContainerSpec, images []string, fence *string, err error,
) {
	if len(project.containers) == 0 {
		return nil, nil, fence, nil
	}
	var platform *string
	if !local {
		name, set := d.env("CELLOBJECTS_CONTAINER_PLATFORM")
		if !set {
			name = "linux/amd64"
		}
		platform = &name
	}
	for _, decl := range project.containers {
		image, err := d.resolveImage(ctx, root, decl.image, platform)
		if err != nil {
			return nil, nil, fence, err
		}
		images = append(images, image)
		specs = append(specs, protocol.ContainerSpec{
			ClassName: decl.className, Image: image,
			InstanceType: decl.instanceType, MaxInstances: decl.maxInstances, Runtime: decl.runtime,
		})
	}
	if project.metadata["containers"], err = encodedList(specs); err != nil {
		return nil, nil, fence, err
	}
	reference, err := d.resolveFenceImage(ctx, platform)
	if err != nil {
		return nil, nil, fence, err
	}
	return specs, images, &reference, nil
}

func (d Deployer) buildModules(ctx context.Context, project *project, root string) (modules []protocol.Module, wasm int, err error) {
	if project.entry == nil {
		return nil, 0, nil
	}
	entry := *project.entry
	var output bundleOutput
	if project.python != nil {
		compat := *project.python
		var descriptor map[string]any
		if output, descriptor, err = d.buildPython(ctx, root, entry, compat); err == nil {
			project.metadata["python_runtime"] = descriptor
		}
	} else if project.noBundle {
		output, err = readUnbundled(root, entry)
	} else {
		output, err = d.runEsbuild(ctx, root, entry, project.bundle)
	}
	if err != nil {
		return nil, 0, err
	}
	main := protocol.Module{Name: mainModuleName, Body: output.bundle}
	return append([]protocol.Module{main}, output.wasm...), len(output.wasm), nil
}

func requiredFeatures(project *project, hasWasm bool) []string {
	flags, _ := project.metadata["compatibility_flags"].([]any)
	var features []string
	for _, feature := range []struct {
		used bool
		name string
	}{
		{project.assets != nil, protocol.FeatureAssetsV1},
		{len(project.crons) > 0, protocol.FeatureCronV1},
		{len(project.containers) > 0, protocol.FeatureContainersV1},
		{slices.Contains(project.doClasses, D1Class), protocol.FeatureD1V1},
		{project.hasWorkflows, protocol.FeatureWorkflowsV1},
		{project.hasKV, protocol.FeatureKVV1},
		{project.hasQueues, protocol.FeatureQueuesV1},
		{project.hasR2, protocol.FeatureR2V1},
		{declares(project.metadata, protocol.BindingR2RemoteBucket), protocol.FeatureR2RemoteBucketsV1},
		{declares(project.metadata, protocol.BindingD1Opener), protocol.FeatureD1OpenV1},
		{declares(project.metadata, protocol.BindingR2RemoteOpener), protocol.FeatureR2RemoteOpenV1},
		{slices.Contains(flags, any("sqlite_vec")), protocol.FeatureSqliteVecV1},
		{hasWasm, protocol.FeatureWasmV1},
		{project.python != nil, protocol.FeaturePythonWorkersV1},
		{needsAppLimits(project.metadata), protocol.FeatureAppLimitsV1},
		{needsAppAlarm(project.metadata), protocol.FeatureAppLimitsAlarmV1},
		{project.serviceProps, protocol.FeatureServicePropsV1},
	} {
		if feature.used {
			features = append(features, feature.name)
		}
	}
	return features
}
