// Package cf_grpc provides Caerus Framework gRPC transport components.
//
// The framework owns dial / listen / reconnect lifecycle. Product apps own
// generated protobuf stubs and service implementations. See README.
package cf_grpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cf "github.com/caerus-framework/caerus-framework"
	cf_configuration "github.com/caerus-framework/caerus-framework-configuration"
	cf_logs "github.com/caerus-framework/caerus-framework-logs"
	cf_observability "github.com/caerus-framework/caerus-framework-observability"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

const (
	// ClientComponentName is the default framework name for a gRPC client.
	ClientComponentName = "grpc-client"
	// ClientComponentStage is the data plane (outbound store-like peer).
	ClientComponentStage = cf.Stage("data")
	// defaultClientReconnectInterval is how often Run retries a DegradedMode
	// dial that left the client with no connection.
	defaultClientReconnectInterval = 5 * time.Minute
)

// ClientConfig is file/env settings for one gRPC client instance.
// No field flag tags: multiple clients share a process flag namespace; use
// per-source EnvPrefix and the --<source-name> path override instead.
type ClientConfig struct {
	Target              string   `json:"target,omitempty" yaml:"target,omitempty" env:"TARGET"`
	Insecure            *bool    `json:"insecure,omitempty" yaml:"insecure,omitempty" env:"INSECURE"`
	ConnectTimeoutSec   *float64 `json:"connect_timeout_sec,omitempty" yaml:"connect_timeout_sec,omitempty" env:"CONNECT_TIMEOUT_SEC"`
	KeepaliveTimeSec    *float64 `json:"keepalive_time_sec,omitempty" yaml:"keepalive_time_sec,omitempty" env:"KEEPALIVE_TIME_SEC"`
	KeepaliveTimeoutSec *float64 `json:"keepalive_timeout_sec,omitempty" yaml:"keepalive_timeout_sec,omitempty" env:"KEEPALIVE_TIMEOUT_SEC"`
	DegradedMode        *bool    `json:"degraded_mode,omitempty" yaml:"degraded_mode,omitempty" env:"DEGRADED_MODE"`
	HealthWhenDegraded  string   `json:"health_when_degraded,omitempty" yaml:"health_when_degraded,omitempty" env:"HEALTH_WHEN_DEGRADED"`
	// ReconnectIntervalSec is how often Run retries a dial after DegradedMode
	// left the client with no connection. Default is 300 (five minutes).
	ReconnectIntervalSec  *float64 `json:"reconnect_interval_sec,omitempty" yaml:"reconnect_interval_sec,omitempty" env:"RECONNECT_INTERVAL_SEC"`
	TLSCAFile             string   `json:"tls_ca_file,omitempty" yaml:"tls_ca_file,omitempty" env:"TLS_CA_FILE"`
	TLSCertFile           string   `json:"tls_cert_file,omitempty" yaml:"tls_cert_file,omitempty" env:"TLS_CERT_FILE"`
	TLSKeyFile            string   `json:"tls_key_file,omitempty" yaml:"tls_key_file,omitempty" env:"TLS_KEY_FILE"`
	TLSServerName         string   `json:"tls_server_name,omitempty" yaml:"tls_server_name,omitempty" env:"TLS_SERVER_NAME"`
	TLSInsecureSkipVerify *bool    `json:"tls_insecure_skip_verify,omitempty" yaml:"tls_insecure_skip_verify,omitempty" env:"TLS_INSECURE_SKIP_VERIFY"`
}

// ClientOption configures a Client at construction time.
type ClientOption func(*clientOptions)

type clientOptions struct {
	loaded                *ClientConfig
	configSource          string
	configPath            string
	srcEnvPrefix          string
	srcFormat             cf_configuration.Format
	srcFormatSet          bool
	target                string
	insecure              bool
	connectTimeout        time.Duration
	keepaliveTime         time.Duration
	keepaliveTimeout      time.Duration
	degradedMode          bool
	healthWhenDegraded    string
	reconnectInterval     time.Duration
	tlsCAFile             string
	tlsCertFile           string
	tlsKeyFile            string
	tlsServerName         string
	tlsInsecureSkipVerify bool
	logger                *slog.Logger
	loggerSet             bool
	name                  string
}

// WithClientConfig applies a static configuration snapshot.
func WithClientConfig(cfg ClientConfig) ClientOption {
	return func(o *clientOptions) { o.loaded = &cfg }
}

// WithClientConfigSource binds the client to a self-registered configuration source.
func WithClientConfigSource(name, path string, opts ...SourceOption) ClientOption {
	return func(o *clientOptions) {
		so := sourceOptions{envPrefix: defaultSourceEnvPrefix(name)}
		for _, opt := range opts {
			opt(&so)
		}
		o.configSource = name
		o.configPath = path
		o.srcEnvPrefix = so.envPrefix
		o.srcFormat = so.format
		o.srcFormatSet = so.formatSet
	}
}

// WithTarget sets the dial target (host:port or dns:///name:port).
func WithTarget(target string) ClientOption {
	return func(o *clientOptions) { o.target = target }
}

// WithInsecure uses plaintext credentials (default true for laptop / go run).
// Path A (mesh) also uses true (sidecar encrypts). Path B (app TLS) is false.
// Cannot be combined with TLS files.
func WithInsecure(enabled bool) ClientOption {
	return func(o *clientOptions) { o.insecure = enabled }
}

// WithClientTLS configures PEM paths for TLS (and optional mTLS).
// CA verifies the server; cert+key are a pair for client authentication.
// Sets insecure to false (secure dial).
func WithClientTLS(caFile, certFile, keyFile string) ClientOption {
	return func(o *clientOptions) {
		o.tlsCAFile = caFile
		o.tlsCertFile = certFile
		o.tlsKeyFile = keyFile
		o.insecure = false
	}
}

// WithTLSServerName sets the TLS ServerName (SNI / cert hostname check).
func WithTLSServerName(name string) ClientOption {
	return func(o *clientOptions) { o.tlsServerName = name }
}

// WithTLSInsecureSkipVerify skips server certificate verification (lab only).
// Init and reload log at error and expose grpc_client_tls_insecure_skip_verify=1.
func WithTLSInsecureSkipVerify(skip bool) ClientOption {
	return func(o *clientOptions) { o.tlsInsecureSkipVerify = skip }
}

// WithConnectTimeout sets how long Init waits for connectivity.Ready.
func WithConnectTimeout(d time.Duration) ClientOption {
	return func(o *clientOptions) { o.connectTimeout = d }
}

// WithClientName sets a custom component name for multiple clients in one process.
func WithClientName(name string) ClientOption {
	return func(o *clientOptions) { o.name = name }
}

// WithClientLogger sets an explicit logger; skips the framework logs subscription.
func WithClientLogger(logger *slog.Logger) ClientOption {
	return func(o *clientOptions) {
		o.logger = logger
		o.loggerSet = true
	}
}

// WithClientDegradedMode allows Init to succeed when the dial/ready wait fails.
func WithClientDegradedMode(enabled bool) ClientOption {
	return func(o *clientOptions) { o.degradedMode = enabled }
}

// WithReconnectInterval sets how often Run retries a dial after DegradedMode
// left the client with no connection. The default is five minutes. A
// non-positive duration is ignored and the default is kept.
//
// This interval is only for the nil-connection case. An existing
// ClientConn that later drops is reconnected by the gRPC library itself.
func WithReconnectInterval(d time.Duration) ClientOption {
	return func(o *clientOptions) {
		if d > 0 {
			o.reconnectInterval = d
		}
	}
}

// Client is one outbound gRPC connection peer.
type Client struct {
	mu sync.Mutex

	// reloadMu serializes the code paths that replace the connection (config
	// reload and the degraded-mode retry in Run). Both wait for the new
	// connection to become Ready, which is slow, so they must not run under mu:
	// every RPC through Conn() and Health() take mu and would stall behind the
	// wait. reloadMu is never taken by a reader; mu is held only for local work
	// and the final pointer swap.
	reloadMu sync.Mutex

	configSource string
	configPath   string
	srcEnvPrefix string
	srcFormat    cf_configuration.Format
	srcFormatSet bool

	target                string
	insecure              bool
	connectTimeout        time.Duration
	keepaliveTime         time.Duration
	keepaliveTimeout      time.Duration
	degradedMode          bool
	healthWhenDegraded    string
	reconnectInterval     time.Duration
	tlsCAFile             string
	tlsCertFile           string
	tlsKeyFile            string
	tlsServerName         string
	tlsInsecureSkipVerify bool

	name      string
	logger    *slog.Logger
	loggerSet bool
	logsSub   *cf_logs.Subscription
	fw        *cf.CaerusFramework

	conn   *grpc.ClientConn
	facade *liveConn

	initialized         bool
	liveConnected       atomic.Bool
	degradedUnreachable atomic.Bool
	degradedModeUses    atomic.Uint64
	reconnects          atomic.Uint64
	connectFailures     atomic.Uint64
	tlsSkipVerifyOn     atomic.Bool

	calls *callStats
}

// NewClient creates an inert gRPC client component. Dial happens at Init.
func NewClient(opts ...ClientOption) *Client {
	o := clientOptions{
		insecure:           true,
		connectTimeout:     5 * time.Second,
		keepaliveTime:      10 * time.Second,
		keepaliveTimeout:   time.Second,
		healthWhenDegraded: "not_ready",
		logger:             slog.Default(),
	}
	for _, opt := range opts {
		opt(&o)
	}
	c := &Client{
		configSource:          o.configSource,
		configPath:            o.configPath,
		srcEnvPrefix:          o.srcEnvPrefix,
		srcFormat:             o.srcFormat,
		srcFormatSet:          o.srcFormatSet,
		target:                o.target,
		insecure:              o.insecure,
		connectTimeout:        o.connectTimeout,
		keepaliveTime:         o.keepaliveTime,
		keepaliveTimeout:      o.keepaliveTimeout,
		degradedMode:          o.degradedMode,
		healthWhenDegraded:    normalizeHealthWhenDegraded(o.healthWhenDegraded),
		reconnectInterval:     o.reconnectInterval,
		tlsCAFile:             o.tlsCAFile,
		tlsCertFile:           o.tlsCertFile,
		tlsKeyFile:            o.tlsKeyFile,
		tlsServerName:         o.tlsServerName,
		tlsInsecureSkipVerify: o.tlsInsecureSkipVerify,
		name:                  o.name,
		logger:                o.logger,
		loggerSet:             o.loggerSet,
	}
	c.facade = &liveConn{c: c}
	c.calls = newCallStats()
	if o.loaded != nil {
		c.applyClientConfig(*o.loaded)
	}
	if c.reconnectInterval <= 0 {
		c.reconnectInterval = defaultClientReconnectInterval
	}
	return c
}

// Name implements cf.CaerusComponent.
func (c *Client) Name() string {
	if c.name != "" {
		return c.name
	}
	return ClientComponentName
}

// GetInitOrderStage implements cf.CaerusComponent.
func (c *Client) GetInitOrderStage() cf.Stage { return ClientComponentStage }

// GetDependencies implements cf.Dependencies.
func (c *Client) GetDependencies() []string {
	deps := []string{cf_logs.ComponentName}
	if c.configSource != "" {
		deps = append(deps, cf_configuration.ComponentName)
	}
	return deps
}

// RegisterConfigSources implements cf.ConfigSourceRegistrar.
func (c *Client) RegisterConfigSources(conf any) error {
	configuration, ok := conf.(*cf_configuration.Configuration)
	if !ok {
		return fmt.Errorf("cf_grpc: RegisterConfigSources: expected configuration component, got %T", conf)
	}
	if c.configSource == "" {
		return nil
	}
	return cf_configuration.AddSource(configuration, cf_configuration.Source[ClientConfig]{
		Name:      c.configSource,
		Path:      c.configPath,
		Format:    resolveSourceFormat(c.configPath, c.srcFormat, c.srcFormatSet),
		Owner:     c.Name(),
		EnvPrefix: c.srcEnvPrefix,
		Validate:  validateClientConfig,
	})
}

// Init dials the target and waits for Ready (or continues under DegradedMode).
func (c *Client) Init(ctx context.Context, fw *cf.CaerusFramework) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.initialized {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.fw = fw
	if !c.loggerSet {
		if logs, ok := cf.Get[*cf_logs.Logs](fw); ok {
			c.logsSub = logs.OnReconfigureFor(c.Name(), func(l *slog.Logger) { c.logger = l })
		}
	}
	if c.configSource != "" {
		if err := c.applyClientConfigFromSource(); err != nil {
			c.unsubscribeLogs()
			return err
		}
	}
	if strings.TrimSpace(c.target) == "" {
		c.unsubscribeLogs()
		return errors.New("cf_grpc: client target is required")
	}
	c.screamTLSInsecureLocked()

	conn, err := c.dialLocked()
	if err != nil {
		if !c.degradedMode {
			c.unsubscribeLogs()
			return err
		}
		c.connectFailures.Add(1)
		c.degradedModeUses.Add(1)
		c.degradedUnreachable.Store(true)
		c.liveConnected.Store(false)
		c.initialized = true
		c.logger.Error("cf_grpc: DegradedMode — dial failed; Init continues with nil conn",
			"err", err,
			"target", c.target,
			"health_when_degraded", c.healthWhenDegraded,
			"retry_interval", c.reconnectInterval.String(),
		)
		return nil
	}
	if err := c.waitReadyLocked(ctx, conn); err != nil {
		_ = conn.Close()
		if !c.degradedMode {
			c.unsubscribeLogs()
			return err
		}
		c.connectFailures.Add(1)
		c.degradedModeUses.Add(1)
		c.degradedUnreachable.Store(true)
		c.liveConnected.Store(false)
		c.initialized = true
		c.logger.Error("cf_grpc: DegradedMode — connect timeout; Init continues with nil conn",
			"err", err,
			"target", c.target,
			"health_when_degraded", c.healthWhenDegraded,
			"retry_interval", c.reconnectInterval.String(),
		)
		return nil
	}
	c.conn = conn
	c.liveConnected.Store(true)
	c.degradedUnreachable.Store(false)
	c.initialized = true
	c.logger.Info("cf_grpc: client initialized", "target", c.target)
	return nil
}

// Run retries a DegradedMode dial that left the client with no connection.
// The first retry waits reconnectInterval (default five minutes), then each
// later failure waits that long again. A client that already has a connection
// just waits until ctx is canceled: the gRPC library reconnects that
// connection on its own. Jobs never call Run, so a one-shot process does not
// keep dialing.
func (c *Client) Run(ctx context.Context) error {
	announced := false
	for {
		if ctx.Err() != nil {
			return nil
		}
		if !c.shouldRetryDial() {
			<-ctx.Done()
			return nil
		}
		interval := c.currentReconnectInterval()
		if !announced {
			announced = true
			c.logger.Info("cf_grpc: DegradedMode — no connection; Run retries the dial",
				"interval", interval.String(),
				"target", c.dialTarget(),
			)
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		c.tryReconnect(ctx)
	}
}

func (c *Client) shouldRetryDial() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.initialized && c.degradedMode && c.conn == nil && c.reconnectInterval > 0
}

func (c *Client) currentReconnectInterval() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reconnectInterval <= 0 {
		return defaultClientReconnectInterval
	}
	return c.reconnectInterval
}

func (c *Client) dialTarget() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.target
}

// tryReconnect dials once. Callers must not hold c.mu. A failed attempt
// leaves the previous connection (often nil) in place.
//
// The wait for Ready runs without c.mu, so RPCs and Health keep answering
// ("not connected") instead of queueing behind the wait.
func (c *Client) tryReconnect(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()

	c.mu.Lock()
	if !c.initialized || !c.degradedMode || c.conn != nil {
		c.mu.Unlock()
		return
	}
	spec := c.dialSpecLocked()
	c.mu.Unlock()

	conn, err := spec.dial()
	if err != nil {
		c.connectFailures.Add(1)
		c.logger.Error("cf_grpc: DegradedMode reconnect dial failed", "err", err, "target", spec.target)
		return
	}
	if err := spec.waitReady(ctx, conn); err != nil {
		_ = conn.Close()
		c.connectFailures.Add(1)
		c.logger.Error("cf_grpc: DegradedMode reconnect failed", "err", err, "target", spec.target)
		return
	}
	if ctx.Err() != nil {
		_ = conn.Close()
		return
	}
	c.mu.Lock()
	if !c.initialized || c.conn != nil {
		c.mu.Unlock()
		_ = conn.Close()
		return
	}
	c.conn = conn
	c.liveConnected.Store(true)
	c.degradedUnreachable.Store(false)
	c.reconnects.Add(1)
	c.mu.Unlock()
	c.logger.Info("cf_grpc: client reconnected", "target", spec.target)
}

// Conn returns a stable grpc.ClientConnInterface that always forwards to the
// current underlying connection. Build typed stubs from this once at Init.
func (c *Client) Conn() grpc.ClientConnInterface {
	return c.facade
}

// UnderlyingConn returns the current *grpc.ClientConn, or nil.
// Prefer Conn() for stubs so reload stays live.
func (c *Client) UnderlyingConn() *grpc.ClientConn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn
}

// OnConfigReload implements cf.ConfigReloader. Failed redial keeps last-good.
//
// Locking: mu is held only to read the current settings and to commit the new
// ones together with the connection pointer. Waiting for the new connection to
// become Ready can take up to connect_timeout_sec, so it runs without mu; RPCs
// through Conn() and Health() keep using the previous connection in the
// meantime. The candidate settings are not written until that wait succeeds, so
// a rejected reload cannot leave insecure, TLS or DegradedMode behind for the
// next retry.
func (c *Client) OnConfigReload(source string, cfg any) {
	if source != c.configSource {
		return
	}
	loaded, ok := cfg.(*ClientConfig)
	if !ok {
		c.logger.Error("cf_grpc: client config reload rejected", "source", source, "type", fmt.Sprintf("%T", cfg))
		return
	}
	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()

	c.mu.Lock()
	if !c.initialized {
		c.mu.Unlock()
		return
	}
	next := c.runtimeSettingsLocked().applied(*loaded)
	c.mu.Unlock()
	if strings.TrimSpace(next.spec.target) == "" {
		c.logger.Error("cf_grpc: client reload ignored; empty target", "source", source)
		return
	}

	conn, err := next.spec.dial()
	if err != nil {
		c.connectFailures.Add(1)
		c.logger.Error("cf_grpc: client reload dial failed; keeping last-good", "err", err, "target", next.spec.target)
		return
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), next.spec.connectTimeout)
	err = next.spec.waitReady(waitCtx, conn)
	cancel()
	if err != nil {
		_ = conn.Close()
		c.connectFailures.Add(1)
		c.logger.Error("cf_grpc: client reload ready wait failed; keeping last-good", "err", err, "target", next.spec.target)
		return
	}

	c.mu.Lock()
	if !c.initialized {
		c.mu.Unlock()
		_ = conn.Close() // shut down while we were waiting; nothing to swap into
		return
	}
	c.commitRuntimeSettingsLocked(next)
	c.screamTLSInsecureLocked()
	old := c.conn
	c.conn = conn
	c.liveConnected.Store(true)
	c.degradedUnreachable.Store(false)
	c.reconnects.Add(1)
	c.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	c.logger.Info("cf_grpc: client reloaded", "source", source, "target", next.spec.target)
}

// Health implements cf.HealthProvider.
func (c *Client) Health(ctx context.Context) error {
	_ = ctx
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.initialized {
		return errors.New("cf_grpc: client not initialized")
	}
	if c.conn != nil && c.conn.GetState() == connectivity.Ready {
		return nil
	}
	if c.degradedMode && c.healthWhenDegraded == "ready" {
		return nil
	}
	if c.conn == nil {
		return errors.New("cf_grpc: client not connected")
	}
	return fmt.Errorf("cf_grpc: client connectivity %s", c.conn.GetState())
}

// Metrics implements cf_observability.MetricsProvider.
func (c *Client) Metrics() []cf_observability.Metric {
	c.mu.Lock()
	initialized := c.initialized
	c.mu.Unlock()
	if !initialized {
		return nil
	}
	connected := 0.0
	if c.liveConnected.Load() {
		connected = 1
	}
	degraded := 0.0
	if c.degradedUnreachable.Load() {
		degraded = 1
	}
	skipVerify := 0.0
	if c.tlsSkipVerifyOn.Load() {
		skipVerify = 1
	}
	out := []cf_observability.Metric{
		{Name: "grpc_client_connected", Help: "1 when the client has a Ready connection.", Value: connected, Labels: map[string]string{"component": c.Name()}},
		{Name: "grpc_client_degraded_unreachable", Help: "1 when running without a Ready connection under DegradedMode.", Value: degraded, Labels: map[string]string{"component": c.Name()}},
		{Name: "grpc_client_degraded_mode_uses_total", Help: "Times Init continued after a failed connect because DegradedMode was enabled.", Value: float64(c.degradedModeUses.Load()), Labels: map[string]string{"component": c.Name()}},
		{Name: "grpc_client_reconnects_total", Help: "Successful client reconnects after a DegradedMode retry or a config reload.", Value: float64(c.reconnects.Load()), Labels: map[string]string{"component": c.Name()}},
		{Name: "grpc_client_connect_failures_total", Help: "Failed dial or ready-wait attempts.", Value: float64(c.connectFailures.Load()), Labels: map[string]string{"component": c.Name()}},
		{Name: "grpc_client_tls_insecure_skip_verify", Help: "1 when tls_insecure_skip_verify is on (lab only; RPCs are MITM-able).", Value: skipVerify, Labels: map[string]string{"component": c.Name()}},
	}
	return append(out, c.calls.metrics(c.Name())...)
}

// Shutdown closes the underlying connection and unsubscribes from logs.
func (c *Client) Shutdown(ctx context.Context) error {
	_ = ctx
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.liveConnected.Store(false)
	c.initialized = false
	c.unsubscribeLogs()
	c.mu.Unlock()
	// Closed outside mu so a slow close never blocks readers.
	if conn != nil {
		_ = conn.Close()
	}
	return nil
}

func (c *Client) unsubscribeLogs() {
	if c.logsSub != nil {
		c.logsSub.Unsubscribe()
		c.logsSub = nil
	}
}

// screamTLSInsecureLocked logs at error when skip-verify is on. Callers must
// hold c.mu. Same bar as DegradedMode: operators must see this on day-one
// dashboards, not only in a README footnote.
func (c *Client) screamTLSInsecureLocked() {
	c.tlsSkipVerifyOn.Store(c.tlsInsecureSkipVerify)
	if !c.tlsInsecureSkipVerify {
		return
	}
	c.logger.Error("cf_grpc: tls_insecure_skip_verify is on — server cert is not verified; RPCs are MITM-able. Lab only. Never production Path B (app TLS).",
		"component", c.Name(),
	)
}

func (c *Client) applyClientConfigFromSource() error {
	configuration, ok := cf.Get[*cf_configuration.Configuration](c.fw)
	if !ok {
		return errors.New("cf_grpc: configuration component not registered")
	}
	cfg, ok := cf_configuration.Get[ClientConfig](configuration, c.configSource)
	if !ok {
		return fmt.Errorf("cf_grpc: configuration source %q not found", c.configSource)
	}
	c.applyClientConfig(cfg)
	return nil
}

func (c *Client) applyClientConfig(cfg ClientConfig) {
	c.commitRuntimeSettingsLocked(c.runtimeSettingsLocked().applied(cfg))
}

// runtimeSettings is every setting a reload can change. A reload overlays the
// incoming config onto a copy and dials from that copy. The copy is committed
// only together with the connection it produced, so a rejected reload changes
// nothing.
type runtimeSettings struct {
	spec               dialSpec
	degradedMode       bool
	healthWhenDegraded string
	reconnectInterval  time.Duration
}

// runtimeSettingsLocked snapshots the committed settings. Callers hold c.mu,
// or call it from New before the client is shared.
func (c *Client) runtimeSettingsLocked() runtimeSettings {
	return runtimeSettings{
		spec:               c.dialSpecLocked(),
		degradedMode:       c.degradedMode,
		healthWhenDegraded: c.healthWhenDegraded,
		reconnectInterval:  c.reconnectInterval,
	}
}

// commitRuntimeSettingsLocked writes s. Callers hold c.mu for writing.
func (c *Client) commitRuntimeSettingsLocked(s runtimeSettings) {
	c.target = s.spec.target
	c.insecure = s.spec.insecure
	c.connectTimeout = s.spec.connectTimeout
	c.keepaliveTime = s.spec.keepaliveTime
	c.keepaliveTimeout = s.spec.keepaliveTimeout
	c.tlsCAFile = s.spec.tlsCAFile
	c.tlsCertFile = s.spec.tlsCertFile
	c.tlsKeyFile = s.spec.tlsKeyFile
	c.tlsServerName = s.spec.tlsServerName
	c.tlsInsecureSkipVerify = s.spec.tlsInsecureSkipVerify
	c.degradedMode = s.degradedMode
	c.healthWhenDegraded = s.healthWhenDegraded
	c.reconnectInterval = s.reconnectInterval
}

// applied returns s with cfg overlaid. s is not changed. Same rules as before:
// an empty string keeps the current value, cert and key move together, and TLS
// files without an explicit insecure switch force a secure dial.
func (s runtimeSettings) applied(cfg ClientConfig) runtimeSettings {
	if cfg.Target != "" {
		s.spec.target = cfg.Target
	}
	if cfg.Insecure != nil {
		s.spec.insecure = *cfg.Insecure
	}
	if cfg.ConnectTimeoutSec != nil {
		s.spec.connectTimeout = time.Duration(*cfg.ConnectTimeoutSec * float64(time.Second))
	}
	if cfg.KeepaliveTimeSec != nil {
		s.spec.keepaliveTime = time.Duration(*cfg.KeepaliveTimeSec * float64(time.Second))
	}
	if cfg.KeepaliveTimeoutSec != nil {
		s.spec.keepaliveTimeout = time.Duration(*cfg.KeepaliveTimeoutSec * float64(time.Second))
	}
	if cfg.DegradedMode != nil {
		s.degradedMode = *cfg.DegradedMode
	}
	if cfg.HealthWhenDegraded != "" {
		s.healthWhenDegraded = normalizeHealthWhenDegraded(cfg.HealthWhenDegraded)
	}
	if cfg.ReconnectIntervalSec != nil {
		s.reconnectInterval = time.Duration(*cfg.ReconnectIntervalSec * float64(time.Second))
	}
	if cfg.TLSCAFile != "" {
		s.spec.tlsCAFile = cfg.TLSCAFile
	}
	if cfg.TLSCertFile != "" || cfg.TLSKeyFile != "" {
		s.spec.tlsCertFile = cfg.TLSCertFile
		s.spec.tlsKeyFile = cfg.TLSKeyFile
	}
	if cfg.TLSServerName != "" {
		s.spec.tlsServerName = cfg.TLSServerName
	}
	if cfg.TLSInsecureSkipVerify != nil {
		s.spec.tlsInsecureSkipVerify = *cfg.TLSInsecureSkipVerify
	}
	hasTLSFiles := s.spec.tlsCAFile != "" || s.spec.tlsCertFile != "" || s.spec.tlsKeyFile != ""
	if hasTLSFiles && cfg.Insecure == nil {
		s.spec.insecure = false
	}
	return s
}

// dialSpec is a snapshot of every setting a dial reads. It is taken under
// c.mu so the dial and the wait for Ready can run without the lock.
type dialSpec struct {
	target                string
	insecure              bool
	connectTimeout        time.Duration
	keepaliveTime         time.Duration
	keepaliveTimeout      time.Duration
	tlsCAFile             string
	tlsCertFile           string
	tlsKeyFile            string
	tlsServerName         string
	tlsInsecureSkipVerify bool
}

// dialSpecLocked snapshots the dial settings. Callers must hold c.mu.
func (c *Client) dialSpecLocked() dialSpec {
	return dialSpec{
		target:                c.target,
		insecure:              c.insecure,
		connectTimeout:        c.connectTimeout,
		keepaliveTime:         c.keepaliveTime,
		keepaliveTimeout:      c.keepaliveTimeout,
		tlsCAFile:             c.tlsCAFile,
		tlsCertFile:           c.tlsCertFile,
		tlsKeyFile:            c.tlsKeyFile,
		tlsServerName:         c.tlsServerName,
		tlsInsecureSkipVerify: c.tlsInsecureSkipVerify,
	}
}

// dialLocked is used by Init, which holds c.mu for the whole startup.
func (c *Client) dialLocked() (*grpc.ClientConn, error) {
	return c.dialSpecLocked().dial()
}

// waitReadyLocked is used by Init, which holds c.mu for the whole startup.
func (c *Client) waitReadyLocked(ctx context.Context, conn *grpc.ClientConn) error {
	return c.dialSpecLocked().waitReady(ctx, conn)
}

// dial builds the client connection. It does not wait for Ready; it reads TLS
// files when TLS is on. No lock is needed.
func (s dialSpec) dial() (*grpc.ClientConn, error) {
	creds, err := s.transportCredentials()
	if err != nil {
		return nil, err
	}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                s.keepaliveTime,
			Timeout:             s.keepaliveTimeout,
			PermitWithoutStream: true,
		}),
	}
	conn, err := grpc.NewClient(s.target, opts...)
	if err != nil {
		return nil, fmt.Errorf("cf_grpc: dial %s: %w", s.target, err)
	}
	return conn, nil
}

func (s dialSpec) transportCredentials() (credentials.TransportCredentials, error) {
	hasTLSFiles := s.tlsCAFile != "" || s.tlsCertFile != "" || s.tlsKeyFile != ""
	if s.insecure {
		if hasTLSFiles {
			return nil, errors.New("cf_grpc: insecure true cannot be combined with TLS files; set insecure: false")
		}
		return insecure.NewCredentials(), nil
	}
	cfg, err := buildClientTLSConfig(s.tlsCAFile, s.tlsCertFile, s.tlsKeyFile, s.tlsServerName, s.tlsInsecureSkipVerify)
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(cfg), nil
}

// waitReady blocks until conn is Ready, ctx ends, or connectTimeout passes.
// Do not call it with c.mu held outside Init.
func (s dialSpec) waitReady(ctx context.Context, conn *grpc.ClientConn) error {
	timeout := s.connectTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn.Connect()
	for {
		state := conn.GetState()
		if state == connectivity.Ready {
			return nil
		}
		if state == connectivity.Shutdown {
			return errors.New("cf_grpc: connection shut down while waiting for Ready")
		}
		if !conn.WaitForStateChange(waitCtx, state) {
			return fmt.Errorf("cf_grpc: timed out waiting for Ready on %s (last state %s)", s.target, state)
		}
	}
}

func validateClientConfig(cfg *ClientConfig) error {
	for name, value := range map[string]*float64{
		"connect_timeout_sec":    cfg.ConnectTimeoutSec,
		"keepalive_time_sec":     cfg.KeepaliveTimeSec,
		"keepalive_timeout_sec":  cfg.KeepaliveTimeoutSec,
		"reconnect_interval_sec": cfg.ReconnectIntervalSec,
	} {
		if value != nil {
			if err := validateSeconds(name, *value, true); err != nil {
				return err
			}
		}
	}
	switch strings.ToLower(strings.TrimSpace(cfg.HealthWhenDegraded)) {
	case "", "ready", "not_ready":
	default:
		return fmt.Errorf("cf_grpc: health_when_degraded must be ready or not_ready, got %q", cfg.HealthWhenDegraded)
	}
	if (cfg.TLSCertFile == "") != (cfg.TLSKeyFile == "") {
		return errors.New("cf_grpc: tls_cert_file and tls_key_file must be set together")
	}
	hasTLSFiles := cfg.TLSCAFile != "" || cfg.TLSCertFile != "" || cfg.TLSKeyFile != ""
	if cfg.Insecure != nil && *cfg.Insecure && hasTLSFiles {
		return errors.New("cf_grpc: insecure true cannot be combined with TLS files")
	}
	return nil
}

func normalizeHealthWhenDegraded(policy string) string {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "ready":
		return "ready"
	default:
		return "not_ready"
	}
}

func validateSeconds(name string, value float64, positive bool) error {
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || (positive && value == 0) {
		if positive {
			return fmt.Errorf("cf_grpc: %s must be positive and finite", name)
		}
		return fmt.Errorf("cf_grpc: %s must be non-negative and finite", name)
	}
	return nil
}

// liveConn forwards RPCs to the Client's current underlying connection.
type liveConn struct {
	c *Client
}

func (l *liveConn) Invoke(ctx context.Context, method string, args any, reply any, opts ...grpc.CallOption) error {
	start := time.Now()
	conn := l.c.UnderlyingConn()
	if conn == nil {
		err := status.Error(codes.Unavailable, "cf_grpc: client not connected")
		l.c.calls.observe(method, status.Code(err), time.Since(start), true)
		return err
	}
	err := conn.Invoke(ctx, method, args, reply, opts...)
	l.c.calls.observe(method, status.Code(err), time.Since(start), true)
	return err
}

func (l *liveConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	conn := l.c.UnderlyingConn()
	if conn == nil {
		err := status.Error(codes.Unavailable, "cf_grpc: client not connected")
		l.c.calls.observe(method, status.Code(err), 0, false)
		return nil, err
	}
	stream, err := conn.NewStream(ctx, desc, method, opts...)
	l.c.calls.observe(method, status.Code(err), 0, false)
	return stream, err
}

var _ cf.CaerusComponent = (*Client)(nil)
var _ cf.Dependencies = (*Client)(nil)
var _ cf.HealthProvider = (*Client)(nil)
var _ cf_observability.MetricsProvider = (*Client)(nil)
var _ cf.ConfigReloader = (*Client)(nil)
var _ cf.ConfigSourceRegistrar = (*Client)(nil)
var _ cf.Runnable = (*Client)(nil)
var _ grpc.ClientConnInterface = (*liveConn)(nil)
