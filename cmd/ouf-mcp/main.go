package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/hostfiles"
	httpadapter "github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
	pg "github.com/GioNob/ouf-mcp-server/internal/adapter/postgres"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/kernel"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/observability"
	"github.com/GioNob/ouf-mcp-server/internal/operational"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/probe"
	"github.com/GioNob/ouf-mcp-server/internal/recovery"
	"github.com/GioNob/ouf-mcp-server/internal/reprocessing"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if len(os.Args) < 2 {
		logger.Error("missing command", "allowed", "server, maintenance-worker, migrate")
		os.Exit(2)
	}
	databaseURL := os.Getenv("MCP_DATABASE_URL")
	if databaseURL == "" {
		logger.Error("MCP_DATABASE_URL is required")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "server":
		flags := flag.NewFlagSet("server", flag.ExitOnError)
		addr := flags.String("http", ":8080", "HTTP listen address")
		_ = flags.Parse(os.Args[2:])
		runServer(ctx, logger, databaseURL, *addr)
	case "maintenance-worker":
		flags := flag.NewFlagSet("maintenance-worker", flag.ExitOnError)
		once := flags.Bool("once", false, "run one maintenance cycle")
		interval := flags.Duration("interval", 30*time.Second, "maintenance interval")
		_ = flags.Parse(os.Args[2:])
		runMaintenance(ctx, logger, databaseURL, *interval, *once)
	case "migrate-semantic-reprocessing":
		if err := runSemanticReprocessingMigration(ctx, databaseURL); err != nil {
			logger.Error("semantic migration not proven", "code", "MCP_REPROCESSING_MIGRATION_UNPROVEN")
			os.Exit(1)
		}
		logger.Info("semantic migration applied with no committed role membership")
	case "migrate":
		runMigrate(ctx, logger, databaseURL)
	default:
		logger.Error("unsupported command", "command", os.Args[1])
		os.Exit(2)
	}
}

func openStore(ctx context.Context, logger *slog.Logger, databaseURL string) *pg.Store {
	store, err := pg.Open(ctx, databaseURL)
	if err != nil {
		logger.Error("database connection failed", "error", err)
		os.Exit(1)
	}
	return store
}

func runMigrate(ctx context.Context, logger *slog.Logger, databaseURL string) {
	store := openStore(ctx, logger, databaseURL)
	defer store.Close()
	if err := pg.Migrate(ctx, store.Pool()); err != nil {
		logger.Error("database migration failed", "error", err)
		os.Exit(1)
	}
	logger.Info("database migrations applied")
}

// This administrative mode is selected only by the separately authenticated
// infrastructure installer. It never runs during server startup.
func runSemanticReprocessingMigration(ctx context.Context, databaseURL string) error {
	oid, e := strconv.ParseUint(os.Getenv("MCP_MIGRATION_DATABASE_OID"), 10, 32)
	if e != nil || oid == 0 {
		return pg.ErrReprocessingMigrationUnproven
	}
	store, e := pg.Open(ctx, databaseURL)
	if e != nil {
		return pg.ErrReprocessingMigrationUnproven
	}
	defer store.Close()
	return pg.MigrateSemanticReprocessing(ctx, store.Pool(), os.Getenv("MCP_MIGRATION_APPLICATION_ROLE"), uint32(oid), os.Getenv("MCP_MIGRATION_RETENTION_FUNCTION_SHA256"))
}

func positiveIntEnv(name string, fallback int) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > 10000 {
		return 0, errors.New(name + " must be between 1 and 10000")
	}
	return n, nil
}

func positiveDurationEnv(name string, fallback time.Duration) (time.Duration, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value <= 0 {
		return 0, errors.New(name + " must be a positive duration")
	}
	return value, nil
}

func workloadTokenSource() (httpadapter.TokenSource, error) {
	return configuredWorkload("MCP_OIDC_BASE_SCOPES", httpadapter.BundleScope)
}
func configuredWorkload(setting, required string) (httpadapter.TokenSource, error) {
	endpoint := os.Getenv("MCP_OIDC_TOKEN_ENDPOINT")
	clientID := os.Getenv("MCP_OIDC_CLIENT_ID")
	secretFile := os.Getenv("MCP_OIDC_CLIENT_SECRET_FILE")
	if endpoint != "" || clientID != "" || secretFile != "" {
		if endpoint == "" || clientID == "" || secretFile == "" {
			return nil, errors.New("MCP_OIDC_TOKEN_ENDPOINT, MCP_OIDC_CLIENT_ID and MCP_OIDC_CLIENT_SECRET_FILE must be configured together")
		}
		if secret, err := os.ReadFile(secretFile); err != nil || len(bytes.TrimSpace(secret)) == 0 {
			return nil, errors.New("MCP_OIDC_CLIENT_SECRET_FILE must be readable and non-empty")
		}
		return httpadapter.NewWorkloadTokenSource(endpoint, clientID, secretFile, required+" "+os.Getenv(setting))
	}
	if token := os.Getenv("MCP_WORKLOAD_TOKEN"); token != "" {
		return httpadapter.StaticTokenSource(token), nil
	}
	return nil, errors.New("workload identity is not configured")
}

func serverGateway(source httpadapter.TokenSource) (*httpadapter.GatewayClient, error) {
	g, err := httpadapter.NewGatewayWithTokenSource(os.Getenv("MCP_GATEWAY_ENDPOINT"), source)
	exchange := manifest.CodelistEnabled()
	if err == nil && exchange {
		err = g.EnableCodelistGateway(os.Getenv("MCP_CODELIST_GATEWAY_ENDPOINT"))
	}
	if err == nil && manifest.RowModelV2Enabled() && (analysis.FileUnitBatchEnabled() || exchange) {
		endpoint, ca, cert, key := os.Getenv("MCP_GATEWAY_PRIVATE_ENDPOINT"), os.Getenv("MCP_GATEWAY_PRIVATE_CA_FILE"), os.Getenv("MCP_GATEWAY_PRIVATE_CERT_FILE"), os.Getenv("MCP_GATEWAY_PRIVATE_KEY_FILE")
		audience := os.Getenv("MCP_CSV_GATEWAY_AUDIENCE")
		if audience == "" {
			audience = "ouf-api-gateway"
		}
		if endpoint != "" || ca != "" || cert != "" || key != "" {
			err = g.EnableCSVPrivate(endpoint, ca, cert, key, audience)
		} else if exchange || os.Getenv("MCP_ANALYSIS_BATCH_GATEWAY_ENDPOINT") != "" {
			err = g.EnableCSVPrivate(os.Getenv("MCP_ANALYSIS_BATCH_GATEWAY_ENDPOINT"), os.Getenv("MCP_ANALYSIS_BATCH_GATEWAY_CA_FILE"), os.Getenv("MCP_ANALYSIS_BATCH_WORKLOAD_CERT_FILE"), os.Getenv("MCP_ANALYSIS_BATCH_WORKLOAD_KEY_FILE"), audience)
		}
	}
	return g, err
}

func fingerprintKey() ([]byte, error) {
	if path := os.Getenv("MCP_FINGERPRINT_KEY_FILE"); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, errors.New("MCP fingerprint key file cannot be read")
		}
		key := []byte(strings.TrimSpace(string(raw)))
		if len(key) < 32 {
			return nil, errors.New("MCP fingerprint key must contain at least 32 bytes")
		}
		return key, nil
	}
	key := []byte(os.Getenv("MCP_FINGERPRINT_KEY"))
	if len(key) < 32 {
		return nil, errors.New("MCP fingerprint key must contain at least 32 bytes")
	}
	return key, nil
}

func runMaintenance(ctx context.Context, logger *slog.Logger, databaseURL string, interval time.Duration, once bool) {
	if interval <= 0 {
		logger.Error("maintenance interval must be positive")
		os.Exit(2)
	}
	batch, err := positiveIntEnv("MCP_MAINTENANCE_BATCH", 50)
	if err != nil {
		logger.Error("invalid maintenance configuration", "error", err)
		os.Exit(2)
	}
	store, err := pg.NewStore(ctx, databaseURL)
	if err != nil {
		logger.Error("invalid MCP_DATABASE_URL")
		os.Exit(2)
	}
	defer store.Close()
	if once {
		if err := store.Ready(ctx); err != nil {
			logger.Error("database schema is not ready", "error", err)
			os.Exit(1)
		}
	}
	tokenSource, err := configuredWorkload("MCP_OIDC_RECOVERY_SCOPES", httpadapter.RecoveryScope)
	if err != nil {
		logger.Error("workload identity initialization failed", "error", err)
		os.Exit(1)
	}
	recoveryClient, err := httpadapter.NewRecoveryWithTokenSource(os.Getenv("MCP_GATEWAY_RECOVERY_ENDPOINT"), tokenSource)
	if err != nil {
		logger.Error("recovery client initialization failed", "error", err)
		os.Exit(1)
	}
	maxUnknownHold := 24 * time.Hour
	if raw := os.Getenv("MCP_MAX_UNKNOWN_HOLD"); raw != "" {
		maxUnknownHold, err = time.ParseDuration(raw)
		if err != nil || maxUnknownHold <= 0 {
			logger.Error("MCP_MAX_UNKNOWN_HOLD must be a positive duration", "error", err)
			os.Exit(2)
		}
	}
	if !once {
		if err := probe.CheckDataDir(); err != nil {
			logger.Error(err.Error())
			os.Exit(2)
		}
		waitForSchema(ctx, store.Ready, probe.Journal{Path: probe.DataDir + "/maintenance-postgres.json"})
		if ctx.Err() != nil {
			return
		}
	}
	worker := recovery.Service{Store: store, Owner: recoveryClient, Audit: store, WorkerID: "maintenance-" + os.Getenv("HOSTNAME"), Lease: 30 * time.Second, AdmissionGrace: 2 * time.Minute, MaxUnknownHold: maxUnknownHold, Batch: batch}
	failures := 0
	for {
		cycleCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		result, cycleErr := store.Maintain(cycleCtx, time.Now())
		var recovered recovery.Result
		var debt pg.DebtCacheReconciliationResult
		if cycleErr == nil {
			recovered, cycleErr = worker.RunOnce(cycleCtx, time.Now())
			// A refused or delayed owner receipt cannot starve independent debt repair.
			repairCtx, stopRepair := context.WithTimeout(ctx, 5*time.Second)
			var repairErr error
			debt, repairErr = store.ReconcileDebtCaches(repairCtx, batch)
			stopRepair()
			cycleErr = errors.Join(cycleErr, repairErr)
		}
		cancel()
		delay := interval
		if cycleErr != nil {
			failures++
			delay = max(interval, probe.Delay(failures, cycleErr))
			if failures == 1 {
				logger.Warn("maintenance checkpoint unavailable")
			}
		} else {
			if failures > 0 {
				logger.Info("maintenance resumed")
			}
			failures = 0
			logger.Info("maintenance cycle completed", "orphansMarkedUnknown", result.OrphansMarkedUnknown, "expiredSessionsDeleted", result.ExpiredSessionsDeleted, "recoveryClaimed", recovered.Claimed, "reconciled", recovered.Reconciled, "stillUnknown", recovered.StillUnknown, "unresolved", recovered.Unresolved, "debtCachesChecked", debt.Checked, "debtCachesRepaired", debt.Repaired, "debtCacheDelta", debt.Delta)
		}
		if once {
			if cycleErr != nil {
				os.Exit(1)
			}
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// The local listener never receives the application mux.
func registerProbes(mux *http.ServeMux, metrics http.Handler, ready func() bool, cfg *tls.Config) *http.ServeMux {
	probes := http.NewServeMux()
	for _, m := range []*http.ServeMux{mux, probes} {
		m.Handle("GET /metrics", metrics)
		m.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
		m.HandleFunc("GET /health/ready", func(w http.ResponseWriter, _ *http.Request) {
			if !ready() || !tlsFilesReady(cfg) {
				http.Error(w, "not ready", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
	}
	return probes
}

func runServer(ctx context.Context, logger *slog.Logger, databaseURL, addr string) {
	serverTLS, err := mainListenerTLS()
	if err != nil {
		logger.Error(err.Error())
		os.Exit(2)
	}
	store, err := pg.NewStore(ctx, databaseURL)
	if err != nil {
		logger.Error("invalid MCP_DATABASE_URL")
		os.Exit(2)
	}
	defer store.Close()
	snapshot, err := manifest.Load()
	if err != nil {
		logger.Error("manifest load failed", "error", err)
		os.Exit(1)
	}
	payload, err := snapshot.CanonicalPayload()
	if err != nil {
		logger.Error("manifest serialization failed", "error", err)
		os.Exit(1)
	}
	checksum, err := snapshot.Checksum()
	if err != nil {
		logger.Error("manifest checksum failed", "error", err)
		os.Exit(1)
	}
	tokenSource, err := workloadTokenSource()
	if err != nil {
		logger.Error("workload identity initialization failed", "error", err)
		os.Exit(1)
	}
	bundleClient, err := httpadapter.NewPolicyBundleWithTokenSource(os.Getenv("MCP_AUTHORIZATION_BUNDLE_ENDPOINT"), tokenSource)
	if err != nil {
		logger.Error("authorization policy bundle client initialization failed", "error", err)
		os.Exit(1)
	}
	maxStaleness, err := positiveDurationEnv("MCP_AUTHORIZATION_MAX_STALENESS", 300*time.Second)
	if err != nil {
		logger.Error("invalid policy max staleness", "error", err)
		os.Exit(2)
	}
	authCache, err := authorization.NewCacheWithMaxStaleness(bundleClient, maxStaleness)
	if err != nil {
		logger.Error("invalid policy max staleness", "error", err)
		os.Exit(2)
	}
	refreshInterval, err := positiveDurationEnv("MCP_AUTHORIZATION_BUNDLE_REFRESH", 30*time.Second)
	if err != nil || refreshInterval >= maxStaleness {
		logger.Error("invalid authorization bundle refresh configuration", "error", err)
		os.Exit(2)
	}
	if err := probe.CheckDataDir(); err != nil {
		logger.Error(err.Error())
		os.Exit(2)
	}
	var database dependency
	database.journal.Path = probe.DataDir + "/postgres.json"
	authCache.Journal = probe.Journal{Path: probe.DataDir + "/iam.json", Shared: store, Available: database.ready.Load}
	go authCache.Keep(ctx, refreshInterval, func(err error, loaded bool) {
		// Readiness and one gauge per dependency report the ongoing outage.
		// Never log the body of an IAM failure.
		if !authCache.OutageOpen() {
			logger.Warn("authorization policy bundle refresh failed; retaining last known good bundle", "cached", loaded)
		}
	})
	gatewayClient, err := serverGateway(tokenSource)
	if err != nil {
		logger.Error("Gateway client initialization failed", "error", err)
		os.Exit(1)
	}
	fingerprintKey, err := fingerprintKey()
	if err != nil {
		logger.Error("fingerprint key initialization failed", "error", err)
		os.Exit(1)
	}
	routedGateway := operational.RoutingGateway{Remote: gatewayClient}
	service := &orchestration.Service{RequireDelegation: true, Auth: authCache, Admission: store, Gateway: routedGateway, Audit: store, FingerprintKey: fingerprintKey}
	mandates, err := configureBatchMandates(ctx, logger, store, checksum)
	if err != nil {
		logger.Error("batch mandate installation failed", "error", err)
		os.Exit(1)
	}
	authorities := new(analysis.BatchDecisionAuthorities)
	service.ObserveBatchDecision = authorities.Observe
	tableAuthorities := new(analysis.BatchDecisionAuthorities)
	service.ObserveTableReview = tableAuthorities.Observe
	service.HasTableReviewProof = tableAuthorities.HasProof
	if err := configureReprocessing(service, checksum); err != nil {
		logger.Error("invalid semantic reprocessing configuration")
		os.Exit(1)
	}
	aggregator := &operational.Aggregator{Caller: service, Self: store, ManifestChecksum: checksum}
	var handler http.Handler
	switch os.Getenv("MCP_MANAGED_UPLOAD_ENABLED") {
	case "picker":
		if os.Getenv("MCP_HOST_FILE_ORIGINS") != "" {
			logger.Error("host origins must be unset for the first-party file picker")
			os.Exit(1)
		}
		handler, err = kernel.NewGovernedHTTPHandlerWithFilePicker(logger, service, os.Getenv("MCP_MANAGED_FILE_PICKER_URL"))
	case "true":
		if os.Getenv("MCP_HOST_FILE_ORIGINS") != "" {
			logger.Error("legacy host origin configuration must be unset")
			os.Exit(1)
		}
		handler, err = kernel.NewGovernedHTTPHandlerWithHostFiles(logger, service, hostfiles.New())
	case "probe":
		if os.Getenv("MCP_HOST_FILE_ORIGINS") != "" {
			logger.Error("host origins must be unset during the attachment origin probe")
			os.Exit(1)
		}
		handler, err = kernel.NewGovernedHTTPHandlerWithHostOriginProbe(logger, service)
	case "":
		handler, err = kernel.NewGovernedHTTPHandler(logger, service)
	default:
		logger.Error("invalid managed upload mode")
		os.Exit(1)
	}
	if err != nil {
		logger.Error("kernel initialization failed", "error", err)
		os.Exit(1)
	}
	migrated := false
	startWorkers := make(chan struct{})
	go database.watch(ctx, func(attempt context.Context) error {
		if err := store.Ready(attempt); err != nil {
			return err
		}
		if !migrated {
			if err := store.EnsureManifest(attempt, checksum, snapshot.Version, "mcp-manifest-v1", payload); err != nil {
				return err
			}
			migrated = true
			close(startWorkers)
		}
		return nil
	}, 2)
	afterInit := func(run func()) {
		go func() {
			select {
			case <-ctx.Done():
			case <-startWorkers:
				run()
			}
		}()
	}
	worker := analysis.BatchWorker{Store: store, Service: service, Manifest: snapshot}
	if mandates != nil {
		worker.Mandates = mandates
		links := new(analysis.BatchDecisionAuthorities)
		next := handler
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(analysis.WithBatchMandateGateway(analysis.WithCSVLinks(r.Context(), links), mandates)))
		})
		afterInit(func() { worker.Run(ctx, logger) })
		afterInit(func() { worker.RunTableReviewEffects(analysis.WithCSVLinks(ctx, links), logger, tableAuthorities) })
	}
	afterInit(func() { worker.RunDecisionEffects(ctx, logger, authorities) })
	metrics := observability.NewRegistry()
	mux := http.NewServeMux()
	mux.Handle("/mcp", metrics.Instrument("mcp", handler))
	mux.Handle(kernel.TableReviewOwnerPath, metrics.Instrument("table_review", handler))
	ownerAPI := operational.NewOwnerAPI(store, aggregator)
	ownerAPI.WithAuthorization(authCache).WithOperationalDelegation(os.Getenv("MCP_OIDC_CLIENT_ID")).WithIncidentCursors(store).WithPublicationBookmarks(store)
	mux.Handle("/api/internal/v1/mcp/operations/status", metrics.Instrument("operations_status", ownerAPI))
	mux.Handle("/api/internal/v1/mcp/operations/summary", metrics.Instrument("operations_summary", ownerAPI))
	mux.Handle("/api/internal/v1/mcp/operations/incidents", metrics.Instrument("operations_incidents", ownerAPI))
	metricsHandler := metrics.Handler(func() string {
		stat := store.Pool().Stat()
		indicator := func(open bool) int {
			if open {
				return 1
			}
			return 0
		}
		alerts := fmt.Sprintf("# TYPE ouf_mcp_dependency_outage gauge\nouf_mcp_dependency_outage{dependency=\"postgres\"} %d\nouf_mcp_dependency_outage{dependency=\"iam\"} %d\n", indicator(database.outage.Open()), indicator(authCache.OutageOpen()))
		return alerts + fmt.Sprintf("# TYPE ouf_mcp_db_pool_connections gauge\nouf_mcp_db_pool_connections{state=\"acquired\"} %d\nouf_mcp_db_pool_connections{state=\"idle\"} %d\nouf_mcp_db_pool_connections{state=\"total\"} %d\n# TYPE ouf_mcp_db_pool_empty_acquire_total counter\nouf_mcp_db_pool_empty_acquire_total %d\n# TYPE ouf_mcp_db_pool_acquire_seconds_total counter\nouf_mcp_db_pool_acquire_seconds_total %.6f\n", stat.AcquiredConns(), stat.IdleConns(), stat.TotalConns(), stat.EmptyAcquireCount(), stat.AcquireDuration().Seconds())
	})
	probes := registerProbes(mux, metricsHandler, func() bool {
		return database.ready.Load() && authCache.Ready()
	}, serverTLS)
	// Include preview, mandate checks and receipt reconciliation around
	// the pin, practice read, assessment and proposal.
	const responseBudget = 4*analysis.PracticeTimeout + analysis.AssessmentTimeout + analysis.BatchLease + 15*time.Second
	srv := &http.Server{Addr: addr, TLSConfig: serverTLS, Handler: barrier(mux, once(func() bool { return database.ready.Load() && authCache.Loaded() })), ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: responseBudget, IdleTimeout: 30 * time.Second}
	logger.Info("OUF MCP server listening", "address", addr, "protocol", kernel.ProtocolVersion, "manifestChecksum", checksum)
	if err := listenMain(ctx, srv, probes); err != nil {
		logger.Error("HTTP server failed", "error", err)
		os.Exit(1)
	}
}

// This deployment-only input does not add a tool argument or trust an agent's
// self-asserted approval. Disabled unless all four pinned inputs are supplied.
func configureReprocessing(service *orchestration.Service, manifest string) error {
	profileFile, profileHash, permitFile, policyFile := os.Getenv("MCP_REPROCESSING_KEY_PROFILE_FILE"), os.Getenv("MCP_REPROCESSING_KEY_PROFILE_SHA256"), os.Getenv("MCP_REPROCESSING_PERMIT_FILE"), os.Getenv("MCP_REPROCESSING_EXISTING_POLICY_FILE")
	if profileFile == "" && profileHash == "" && permitFile == "" && policyFile == "" {
		return nil
	}
	if profileFile == "" || profileHash == "" || permitFile == "" || policyFile == "" {
		return reprocessing.ErrPermit
	}
	profile, err := reprocessing.ReadDeploymentFile(profileFile)
	if err != nil {
		return err
	}
	envelope, err := reprocessing.ReadDeploymentFile(permitFile)
	if err != nil {
		return err
	}
	policy, err := reprocessing.ReadDeploymentFile(policyFile)
	if err != nil {
		return err
	}
	verified, err := reprocessing.VerifyDeployment(profile, policy, envelope, profileHash, manifest, time.Now())
	// Expiry blocks only matching new work, not unrelated MCP capabilities.
	// Retained expired metadata also survives a catalog upgrade; the guard
	// below keeps strict current-manifest verification for every operation.
	if err != nil && !errors.Is(err, reprocessing.ErrExpired) {
		return err
	}
	service.Reprocessing = verified
	service.ReprocessingGuard = func() error {
		currentProfile, e := reprocessing.ReadDeploymentFile(profileFile)
		if e != nil {
			return e
		}
		currentEnvelope, e := reprocessing.ReadDeploymentFile(permitFile)
		if e != nil {
			return e
		}
		currentPolicy, e := reprocessing.ReadDeploymentFile(policyFile)
		if e != nil {
			return e
		}
		current, e := reprocessing.Verify(currentProfile, currentPolicy, currentEnvelope, profileHash, manifest, time.Now())
		if e != nil {
			return e
		}
		if current.Hash() != verified.Hash() {
			return reprocessing.ErrPermit
		}
		return nil
	}
	return nil
}
