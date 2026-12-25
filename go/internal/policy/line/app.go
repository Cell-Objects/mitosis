package line

import "time"

type AppLimits struct {
	Wait          time.Duration
	Background    time.Duration
	UploadSilence time.Duration
	Alarm         time.Duration
}

type AppKey struct {
	Name     string
	Setting  string
	Min, Max uint64

	field   func(*AppLimits) *time.Duration
	ceiling func(*Rules) *time.Duration
}

var appKeys = []struct {
	name, setting string
	field         func(*AppLimits) *time.Duration
}{
	{"wait_ms", "CELLOBJECTS_LINE_CALLER_WAITS_S", func(a *AppLimits) *time.Duration { return &a.Wait }},
	{"background_ms", "CELLOBJECTS_LINE_NOBODY_WAITS_S", func(a *AppLimits) *time.Duration { return &a.Background }},
	{"upload_silence_ms", "CELLOBJECTS_LINE_VISITOR_SILENT_UPLOAD_S", func(a *AppLimits) *time.Duration { return &a.UploadSilence }},
	{"alarm_ms", "CELLOBJECTS_ALARM_RUN_S", func(a *AppLimits) *time.Duration { return &a.Alarm }},
}

func AppKeys() []AppKey {
	keys := make([]AppKey, 0, len(appKeys))
	for _, k := range appKeys {
		for _, s := range table {
			if s.name == k.setting {
				ms := uint64(s.unit / time.Millisecond)
				keys = append(keys, AppKey{Name: k.name, Setting: k.setting, Min: s.min * ms, Max: s.max * ms, field: k.field, ceiling: s.into})
			}
		}
	}
	return keys
}

func (k AppKey) Set(a *AppLimits, ms uint64) { *k.field(a) = time.Duration(ms) * time.Millisecond }

type Lowered struct {
	Key, Setting   string
	Asked, Allowed time.Duration
}

func Lower(app, node time.Duration) time.Duration {
	switch {
	case app == 0:
		return node
	case node == 0:
		return app
	}
	return min(app, node)
}

func (r Rules) ForApp(asked AppLimits) (applied AppLimits, lowered []Lowered) {
	applied = asked
	for _, key := range AppKeys() {
		value, ceiling := key.field(&applied), *key.ceiling(&r)
		if *value == 0 {
			continue
		}
		if counts := Lower(*value, ceiling); counts != *value {
			lowered = append(lowered, Lowered{Key: key.Name, Setting: key.Setting, Asked: *value, Allowed: counts})
			*value = counts
		}
	}
	return applied, lowered
}
