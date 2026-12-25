package bucket

import (
	"context"
	"fmt"
	"strings"
)

type Spec struct {
	Backend Backend
	Name    string
	Prefix  string
}

func ParseSpec(spec string) Spec {
	out := Spec{Backend: BackendS3}
	rest := spec
	for _, scheme := range []struct {
		text    string
		backend Backend
	}{{"gs://", BackendGCS}, {"az://", BackendAzure}, {"s3://", BackendS3}} {
		if len(spec) >= len(scheme.text) && strings.EqualFold(spec[:len(scheme.text)], scheme.text) {
			out.Backend, rest = scheme.backend, spec[len(scheme.text):]
			break
		}
	}
	name, prefix, _ := strings.Cut(rest, "/")
	out.Name = name
	for _, part := range strings.Split(prefix, "/") {
		if part != "" {
			out.Prefix += part + "/"
		}
	}
	return out
}

type OpenOptions struct {
	URL                 string
	Endpoint            string
	Region              string
	Credentials         *StaticCredentials `optional:"the environment's or the machine's credentials"`
	App                 string
	NoProxy             bool
	Dial                DialFunc `optional:"a plain connection: the node's own buckets go wherever the operator says"`
	Remote, NoRedirects bool
	Env                 Environment `optional:"the process's environment"`
	AzureEnv            AzureEnv
	Timeouts            Timeouts
	Store               StoreOptions
}

func Open(ctx context.Context, o OpenOptions) (*Store, error) {
	if strings.HasPrefix(o.URL, "dev://") {
		return nil, configError("dev:// storage is internal to `cellobjects dev` and is not a fleet bucket")
	}
	spec := ParseSpec(o.URL)
	if err := ValidatePrefix(spec.Prefix); err != nil {
		return nil, err
	}
	if spec.Backend != BackendS3 {
		scheme := spec.Backend.Scheme()
		article := "a"
		if spec.Backend == BackendAzure {
			article = "an"
		}
		if o.NoProxy {
			return nil, configError("%s %s:// bucket cannot ignore the proxy settings", article, scheme)
		}
		if o.Dial != nil || o.Remote || o.NoRedirects {
			return nil, configError("%s %s:// bucket cannot be an application's own R2 bucket", article, scheme)
		}
		if o.Endpoint != "" {
			return nil, configError("%s %s:// bucket takes no S3 endpoint; unset --endpoint / S3_ENDPOINT",
				article, scheme)
		}
		if o.Credentials != nil {
			instead := "Google Application Default Credentials"
			if spec.Backend == BackendAzure {
				instead = "an Azure storage account key, a managed identity, or a workload identity"
			}
			return nil, configError("%s %s:// bucket cannot use S3 static credentials; it authenticates with %s",
				article, scheme, instead)
		}
	}
	var (
		b   Bucket
		err error
	)
	switch spec.Backend {
	case BackendS3:
		b, err = OpenS3(S3Options{
			Bucket: spec.Name, Endpoint: o.Endpoint, Region: o.Region, Credentials: o.Credentials,
			App: o.App, NoProxy: o.NoProxy, Dial: o.Dial, Remote: o.Remote, NoRedirects: o.NoRedirects,
			Env: o.Env, Timeouts: o.Timeouts,
		})
	case BackendGCS:
		b, err = OpenGCS(ctx, GCSOptions{Bucket: spec.Name, App: o.App, Env: o.Env, Timeouts: o.Timeouts})
	case BackendAzure:
		b, err = OpenAzure(AzureOptions{Container: spec.Name, App: o.App, Env: o.AzureEnv, Timeouts: o.Timeouts})
	case BackendLocal, BackendMemory:
		fallthrough
	default:
		err = configError("no backend for %q", o.URL)
	}
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", o.URL, err)
	}
	options := o.Store
	options.Prefix = spec.Prefix
	if options.Timeouts == (Timeouts{}) {
		options.Timeouts = o.Timeouts
	}
	store, err := NewStore(b, options)
	if err != nil {
		_ = b.Close()
		return nil, err
	}
	return store, nil
}

func OpenDev(database string) (*Store, error) {
	local, err := OpenLocal(database)
	if err != nil {
		return nil, err
	}
	return NewStore(local, StoreOptions{})
}
