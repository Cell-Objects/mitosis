package protocol

import (
	"context"
	"fmt"
	"log/slog"
	"slices"

	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

const (
	FeatureAssetsV1          = "assets-v1"
	FeatureContainersV1      = "containers-v1"
	FeatureCronV1            = "cron-v1"
	FeatureD1V1              = "d1-v1"
	FeatureD1OpenV1          = "d1-open-v1"
	FeatureKVV1              = "kv-v1"
	FeatureQueuesV1          = "queues-v1"
	FeatureSqliteVecV1       = "sqlite-vec-v1"
	FeatureR2V1              = "r2-v1"
	FeatureR2RemoteBucketsV1 = "r2-remote-buckets-v1"
	FeatureR2RemoteOpenV1    = "r2-remote-open-v1"
	FeatureWasmV1            = "wasm-v1"
	FeatureWorkflowsV1       = "workflows-v1"
	FeaturePythonWorkersV1   = "python-workers-v1"
	FeatureAppLimitsV1       = "app-limits-v1"
	FeatureAppLimitsAlarmV1  = "app-limits-alarm-v1"
	FeatureServicePropsV1    = "service-props-v1"
)

func SupportedDeploymentFeatures() []string {
	return []string{
		FeatureAssetsV1,
		FeatureCronV1,
		FeatureD1V1,
		FeatureD1OpenV1,
		FeatureKVV1,
		FeatureQueuesV1,
		FeatureSqliteVecV1,
		FeatureR2V1,
		FeatureR2RemoteBucketsV1,
		FeatureR2RemoteOpenV1,
		FeatureWasmV1,
		FeatureWorkflowsV1,
		FeatureAppLimitsV1,
		FeatureAppLimitsAlarmV1,
		FeatureServicePropsV1,
	}
}

func NotRunHere() []string {
	return []string{FeatureContainersV1, FeaturePythonWorkersV1}
}

func contains(list []string, item string) bool { return slices.Contains(list, item) }

func ValidateRequiredFeatures(required []string) error {
	supported := SupportedDeploymentFeatures()
	for _, feature := range required {
		if !contains(supported, feature) {
			err := UnsupportedFeature(feature)
			if trace.Fleet.On() {
				traceRefusal("fleet.protocol.validate_required_features", err, slog.String("feature", feature),
					slog.Any("required", required), slog.Any("supported", supported))
			}
			return err
		}
	}
	return nil
}

func traceRefusal(ev string, err error, attrs ...slog.Attr) {
	if err == nil {
		return
	}
	trace.Fleet.Event(context.Background(), ev, append(attrs, trace.Outcome("refused"), trace.Err(err))...)
}

func UnsupportedFeature(feature string) error {
	return fmt.Errorf("deployment requires feature %s this cellobjects build does not support; upgrade cellobjects", debug(feature))
}
