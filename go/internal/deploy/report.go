package deploy

import (
	"compress/gzip"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode/utf8"
)

type countingWriter int

func (c *countingWriter) Write(p []byte) (int, error) {
	*c += countingWriter(len(p))
	return len(p), nil
}

func (b *Built) Report(out io.Writer, programVersion string) {
	line := func(format string, args ...any) { _, _ = fmt.Fprintf(out, format+"\n", args...) }
	total := 0
	var compressed countingWriter
	encoder := gzip.NewWriter(&compressed)
	for _, module := range b.Modules {
		total += len(module.Body)
		_, _ = encoder.Write(module.Body)
	}
	_ = encoder.Close()
	line(" cellobjects %s", programVersion)
	line("%s", strings.Repeat("─", 47))
	line("Total Upload: %s / gzip: %s", kib(uint64(total)), kib(uint64(compressed)))
	if b.Assets != nil {
		line("Static Assets: %d files / %s (%d unique bodies)", b.Assets.FileCount, kib(b.Assets.TotalBytes), len(b.Assets.Blobs))
	}
	if len(b.Images) > 0 {
		line("Containers: %d image(s)", len(b.Images))
	}
	bindings := b.reportBindings()
	if len(bindings) == 0 {
		line("Your Worker has no bindings.")
	} else {
		width := len("Binding")
		for _, binding := range bindings {
			width = max(width, len(binding.name))
		}
		width += 6
		line("Your Worker has access to the following bindings:")
		for _, binding := range slices.Insert(bindings, 0, reportBinding{"Binding", "Resource"}) {
			line("%s%s%s", binding.name, strings.Repeat(" ", width-utf8.RuneCountInString(binding.name)), binding.resource)
		}
	}
	line("Bundled %s (%.2f sec)", b.ScriptName, b.BundledIn.Seconds())
}

func kib(size uint64) string { return fmt.Sprintf("%.2f KiB", float64(size)/1024) }

type reportBinding struct{ name, resource string }

func (b *Built) reportBindings() []reportBinding {
	metadata, err := parseJSON(b.Manifest.RawMetadata)
	if err != nil {
		return nil
	}
	declared, _ := member(metadata, "bindings")
	bindings, _ := declared.([]any)
	var shown []reportBinding
	for _, binding := range bindings {
		name, named := textMember(binding, "name")
		kind, _ := textMember(binding, "type")
		if !named {
			continue
		}
		row := func(label, key string) (string, string, bool) {
			resource, ok := textMember(binding, key)
			return label, resource, ok
		}
		var label, resource string
		ok := true
		switch kind {
		case "assets":
			label, resource = "Assets", "Static Assets"
		case "durable_object_namespace":
			label, resource, ok = row("", "class_name")
			label, resource = resource, "Durable Object"
			if slices.Contains(b.Manifest.SqliteClasses, label) {
				resource = "Durable Object (SQLite)"
			}
		case "service":
			label, resource, ok = row("Service", "service")
			if entrypoint, set := textMember(binding, "entrypoint"); set {
				resource += "#" + entrypoint
			}
		case "d1":
			label, resource, ok = row("D1", "database_name")
		case "workflow":
			label, resource, ok = row("Workflow", "workflow_name")
		case "kv":
			label, resource, ok = row("KV", "id")
		case "queue":
			label, resource, ok = row("Queue", "queue")
		case "r2_bucket":
			label, resource, ok = row("R2", "bucket_name")
		case "r2_remote_bucket":
			label, resource, ok = row("R2, own bucket", "bucket")
		case "worker_loader":
			label, resource = "Worker Loader", "Dynamic Workers"
		case "plain_text":
			if strings.HasPrefix(name, r2CredentialPrefix) {
				continue
			}
			label, resource = "Text", "Environment Variable"
		default:
			continue
		}
		if ok {
			shown = append(shown, reportBinding{fmt.Sprintf("env.%s (%s)", name, label), resource})
		}
	}
	return shown
}
