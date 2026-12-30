package main

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"os"
	"time"

	httpadapter "github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
)

func mainListenerTLS() (*tls.Config, error) {
	ca, cert, key := os.Getenv("MCP_SERVER_CA_FILE"), os.Getenv("MCP_SERVER_CERT_FILE"), os.Getenv("MCP_SERVER_KEY_FILE")
	name := os.Getenv("MCP_SERVER_CLIENT_NAME")
	if ca == "" && cert == "" && key == "" && name == "" {
		return nil, nil
	}
	if ca == "" || cert == "" || key == "" || name == "" {
		return nil, errors.New("MCP_SERVER_CA_FILE, MCP_SERVER_CERT_FILE, MCP_SERVER_KEY_FILE and MCP_SERVER_CLIENT_NAME must be configured together")
	}
	cfg, err := listenerTLS(ca, cert, key, func(cfg *tls.Config) {
		cfg.MinVersion = tls.VersionTLS13
		// The internal CA signs every service. Only the Gateway may call this listener.
		cfg.VerifyConnection = func(state tls.ConnectionState) error {
			return state.PeerCertificates[0].VerifyHostname(name)
		}
	})
	if err != nil {
		return nil, errors.New("invalid MCP server TLS CA, certificate or key")
	}
	return cfg, nil
}

func listenerTLS(ca, cert, key string, restrict func(*tls.Config)) (*tls.Config, error) {
	load := func(*tls.ClientHelloInfo) (*tls.Config, error) {
		cfg, err := httpadapter.BatchMutualTLS(ca, cert, key)
		if err != nil {
			return nil, err
		}
		cfg.ClientAuth, cfg.ClientCAs, cfg.RootCAs = tls.RequireAndVerifyClientCert, cfg.RootCAs, nil
		cfg.SessionTicketsDisabled = true
		if restrict != nil {
			restrict(cfg)
		}
		return cfg, nil
	}
	cfg, err := load(nil)
	if err != nil {
		return nil, err
	}
	cfg.GetConfigForClient = load
	return cfg, nil
}

func tlsFilesReady(cfg *tls.Config) bool {
	if cfg == nil {
		return true
	}
	_, err := cfg.GetConfigForClient(nil)
	return err == nil
}

func listenMain(ctx context.Context, srv *http.Server, probes http.Handler) error {
	public, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		return err
	}
	var local net.Listener
	if srv.TLSConfig != nil {
		local, err = net.Listen("tcp4", "127.0.0.1:8081")
		if err != nil {
			public.Close()
			return err
		}
	}
	return serveListeners(ctx, srv, public, local, probes)
}

func serveListeners(ctx context.Context, srv *http.Server, public, local net.Listener, probes http.Handler) error {
	stopped := make(chan error, 2)
	var health *http.Server
	if local != nil {
		health = &http.Server{Handler: probes, ReadHeaderTimeout: 2 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
		go func() { stopped <- health.Serve(local) }()
	}
	go func() {
		if srv.TLSConfig != nil {
			stopped <- srv.ServeTLS(public, "", "")
		} else {
			stopped <- srv.Serve(public)
		}
	}()

	var err error
	select {
	case <-ctx.Done():
	case err = <-stopped:
	}
	// Serve returns as soon as the listener closes. Keep the store alive
	// until active requests have finished or the drain deadline expires.
	grace := 5 * time.Second
	if srv.TLSConfig != nil && srv.WriteTimeout > grace {
		grace = srv.WriteTimeout
	}
	drain, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	if health == nil {
		return errors.Join(err, srv.Shutdown(drain))
	}
	// Stop admitting work immediately, even with a scrape in progress.
	healthDone := make(chan error, 1)
	go func() { healthDone <- health.Shutdown(drain) }()
	return errors.Join(err, srv.Shutdown(drain), <-healthDone)
}
