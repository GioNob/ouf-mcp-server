package main

import (
	"errors"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// The file binding selects the installer contract. A broken or empty binding
// must never fall back to a credential inherited from the environment.
func databaseConfig() (dsn string, installer bool, err error) {
	direct, hasDirect := os.LookupEnv("MCP_DATABASE_URL")
	path, hasFile := os.LookupEnv("MCP_DATABASE_URL_FILE")
	if hasDirect == hasFile {
		return "", false, errors.New("configure exactly one MCP database binding")
	}
	if hasFile {
		for _, name := range []string{"MCP_WORKLOAD_TOKEN", "MCP_OIDC_CLIENT_SECRET", "MCP_FINGERPRINT_KEY", "PGPASSWORD"} {
			if _, present := os.LookupEnv(name); present {
				return "", true, errors.New("direct credentials forbidden with MCP_DATABASE_URL_FILE")
			}
		}
		direct, err = privateValue(path)
		if err != nil {
			return "", true, errors.New("MCP_DATABASE_URL_FILE unreadable or empty")
		}
	}
	if strings.TrimSpace(direct) == "" {
		return "", false, errors.New("empty MCP database binding")
	}
	return direct, hasFile, nil
}

func privateValue(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.New("invalid private file")
	}
	raw, err := os.ReadFile(path)
	value := strings.TrimSpace(string(raw))
	if err != nil || value == "" {
		return "", errors.New("unreadable or empty private file")
	}
	return value, nil
}

func fingerprintKey() ([]byte, error) {
	key := os.Getenv("MCP_FINGERPRINT_KEY")
	if path := os.Getenv("MCP_FINGERPRINT_KEY_FILE"); path != "" {
		var err error
		key, err = privateValue(path)
		if err != nil {
			return nil, errors.New("MCP fingerprint key file cannot be read")
		}
	}
	if len(key) < 32 {
		return nil, errors.New("MCP fingerprint key must contain at least 32 bytes")
	}
	return []byte(key), nil
}

func validPort(raw string) bool {
	n, err := strconv.ParseUint(raw, 10, 16)
	return err == nil && n > 0
}

// The binary has no host inventory. Require host-independent names even on a
// single host. The installer must still check routing, alias scope and SANs.
func installEndpoint(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || strings.ContainsAny(raw, "?#") ||
		strings.HasSuffix(u.Host, ":") || (u.Port() != "" && !validPort(u.Port())) {
		return false
	}
	host := u.Hostname()
	return net.ParseIP(host) != nil || strings.Contains(strings.TrimSuffix(host, "."), ".")
}

func validateInstallRuntime(command, addr string) error {
	endpoints := []string{"MCP_OIDC_TOKEN_ENDPOINT"}
	switch command {
	case "server":
		host, port, err := net.SplitHostPort(addr)
		if err != nil || strings.TrimSpace(host) == "" || !validPort(port) {
			return errors.New("explicit --http host and port required")
		}
		if strings.TrimSpace(os.Getenv("MCP_FINGERPRINT_KEY_FILE")) == "" {
			return errors.New("MCP_FINGERPRINT_KEY_FILE required")
		}
		endpoints = append(endpoints, "MCP_GATEWAY_ENDPOINT", "MCP_AUTHORIZATION_BUNDLE_ENDPOINT")
	case "maintenance-worker":
		endpoints = append(endpoints, "MCP_GATEWAY_RECOVERY_ENDPOINT")
	default:
		return errors.New("unknown runtime command")
	}
	for _, name := range endpoints {
		if !installEndpoint(os.Getenv(name)) {
			return errors.New("invalid installer endpoint " + name)
		}
	}
	if strings.TrimSpace(os.Getenv("MCP_OIDC_CLIENT_ID")) == "" {
		return errors.New("MCP_OIDC_CLIENT_ID required")
	}
	if _, err := privateValue(os.Getenv("MCP_OIDC_CLIENT_SECRET_FILE")); err != nil {
		return errors.New("MCP_OIDC_CLIENT_SECRET_FILE unreadable or empty")
	}
	return nil
}
