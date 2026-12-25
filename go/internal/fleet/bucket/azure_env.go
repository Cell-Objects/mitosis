package bucket

import (
	"os"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/rustdebug"
)

type azureKey int

const (
	azureAccountName azureKey = iota
	azureAccessKey
	azureClientID
	azureObjectID
	azureMsiResourceID
	azureAuthorityID
	azureAuthorityHost
	azureFederatedTokenFile
	azureUseEmulator
	azureRefused
)

var azureAliases = map[string]azureKey{
	"azure_storage_account_key":       azureAccessKey,
	"azure_storage_access_key":        azureAccessKey,
	"azure_storage_master_key":        azureAccessKey,
	"azure_storage_account_name":      azureAccountName,
	"azure_storage_client_id":         azureClientID,
	"azure_client_id":                 azureClientID,
	"azure_storage_client_secret":     azureRefused,
	"azure_client_secret":             azureRefused,
	"azure_storage_tenant_id":         azureAuthorityID,
	"azure_storage_authority_id":      azureAuthorityID,
	"azure_tenant_id":                 azureAuthorityID,
	"azure_authority_id":              azureAuthorityID,
	"azure_storage_authority_host":    azureAuthorityHost,
	"azure_authority_host":            azureAuthorityHost,
	"azure_storage_sas_key":           azureRefused,
	"azure_storage_sas_token":         azureRefused,
	"azure_storage_token":             azureRefused,
	"azure_storage_use_emulator":      azureUseEmulator,
	"azure_storage_endpoint":          azureRefused,
	"azure_endpoint":                  azureRefused,
	"azure_msi_endpoint":              azureRefused,
	"azure_identity_endpoint":         azureRefused,
	"azure_object_id":                 azureObjectID,
	"azure_msi_resource_id":           azureMsiResourceID,
	"azure_federated_token_file":      azureFederatedTokenFile,
	"azure_use_fabric_endpoint":       azureRefused,
	"azure_use_azure_cli":             azureRefused,
	"azure_skip_signature":            azureRefused,
	"azure_container_name":            azureRefused,
	"azure_disable_tagging":           azureRefused,
	"azure_fabric_token_service_url":  azureRefused,
	"azure_fabric_workload_host":      azureRefused,
	"azure_fabric_session_token":      azureRefused,
	"azure_fabric_cluster_identifier": azureRefused,
}

var azureClientKeys = []string{
	"allow_http", "allow_invalid_certificates", "connect_timeout", "default_content_type",
	"http1_only", "http2_only", "http2_keep_alive_interval", "http2_keep_alive_timeout",
	"http2_keep_alive_while_idle", "http2_max_frame_size", "pool_idle_timeout",
	"pool_max_idle_per_host", "proxy_url", "proxy_ca_certificate", "proxy_excludes",
	"randomize_addresses", "timeout", "user_agent",
}

func parseAzureKey(name string) (azureKey, bool) {
	lower := strings.ToLower(name)
	if key, ok := azureAliases[lower]; ok {
		return key, true
	}
	if rest, ok := strings.CutPrefix(lower, "azure_"); ok {
		if slices.Contains(azureClientKeys, rest) {
			return azureRefused, true
		}
	}
	return 0, false
}

const azurePublicAuthority = "https://login.microsoftonline.com"

type AzureEnv [][2]string

func AzureEnvFromProcess() AzureEnv {
	var env AzureEnv
	for _, pair := range os.Environ() {
		name, value, ok := strings.Cut(pair, "=")
		if ok && strings.HasPrefix(name, "AZURE_") && value != "" {
			env = append(env, [2]string{name, value})
		}
	}
	return env
}

type azureConfig struct {
	account      string
	accessKey    string
	clientID     string
	objectID     string
	msiResource  string
	tenantID     string
	tokenFile    string
	workload     bool
	useEmulator  bool
	emulatorName string
}

func azureConfigFor(env AzureEnv) (azureConfig, error) {
	var config azureConfig
	var emulator string
	seen := make(map[azureKey]string)
	var order []azureKey
	for _, pair := range env {
		name, value := pair[0], pair[1]
		if value == "" {
			continue
		}
		key, ok := parseAzureKey(name)
		if !ok {
			continue
		}
		if key == azureRefused {
			return config, configError("an az:// bucket does not accept %s; cellobjects authenticates with "+
				"an Azure storage account key, a managed identity, or a workload identity on the public Azure "+
				"cloud, and it refuses every other Azure setting", name)
		}
		if key == azureAuthorityHost {
			if value != azurePublicAuthority && value != azurePublicAuthority+"/" {
				return config, configError("an az:// bucket accepts %s only for the public Azure authority "+
					"%s; sovereign and custom authority hosts are not supported", name, azurePublicAuthority)
			}
		}
		if first, dup := seen[key]; dup {
			return config, configError("an az:// bucket does not accept both %s and %s; they are aliases "+
				"for the same Azure setting", first, name)
		}
		seen[key] = name
		order = append(order, key)
		switch key {
		case azureAccountName:
			config.account = value
		case azureAccessKey:
			config.accessKey = value
		case azureClientID:
			config.clientID = value
		case azureObjectID:
			config.objectID = value
		case azureMsiResourceID:
			config.msiResource = value
		case azureAuthorityID:
			config.tenantID = value
		case azureFederatedTokenFile:
			config.tokenFile = value
		case azureUseEmulator:
			config.emulatorName, emulator = name, value
		case azureAuthorityHost:
		case azureRefused:
		}
	}
	has := func(key azureKey) bool { _, ok := seen[key]; return ok }
	workload := has(azureAuthorityID) || has(azureAuthorityHost) || has(azureFederatedTokenFile)
	managed := has(azureObjectID) || has(azureMsiResourceID)
	if has(azureAccessKey) && (has(azureClientID) || workload || managed) || workload && managed {
		return config, configError("an az:// bucket does not accept mixed Azure credential families; " +
			"select exactly one storage account key, workload identity, or managed identity")
	}
	var selectors []string
	for _, key := range order {
		if key == azureClientID || key == azureObjectID || key == azureMsiResourceID {
			selectors = append(selectors, seen[key])
		}
	}
	if !workload && len(selectors) > 1 {
		return config, configError("an az:// bucket accepts one managed-identity selector, but %s name "+
			"different identities; set exactly one of AZURE_CLIENT_ID, AZURE_OBJECT_ID, or "+
			"AZURE_MSI_RESOURCE_ID", strings.Join(selectors, " and "))
	}
	if workload && !(has(azureClientID) && has(azureAuthorityID) && has(azureFederatedTokenFile)) {
		return config, configError("an Azure workload identity requires AZURE_CLIENT_ID, AZURE_TENANT_ID, " +
			"and AZURE_FEDERATED_TOKEN_FILE")
	}
	config.workload = workload
	if config.emulatorName != "" {
		lower := []byte(emulator)
		for i, c := range lower {
			lower[i] = asciiLower(c)
		}
		switch lowered := string(lower); lowered {
		case "true", "1":
			config.useEmulator = true
		case "false", "0":
		default:
			return config, configError("%s accepts true or false, not %s", config.emulatorName, rustdebug.String(lowered))
		}
	}
	if !config.useEmulator && !has(azureAccountName) {
		return config, configError("an az:// bucket names a container, so the storage account must come " +
			"from AZURE_STORAGE_ACCOUNT_NAME")
	}
	return config, nil
}
