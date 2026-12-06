package cf_grpc

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cf "github.com/caerus-framework/caerus-framework"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

// These tests pin down the locking contract of connection replacement: waiting
// for a new connection to become Ready is slow (up to connect_timeout_sec) and
// must never run under the mutex that UnderlyingConn(), and therefore every RPC
// through Conn(), plus Health(), Metrics() and Shutdown() take. Each test makes
// the wait slow on purpose with a gated server and then requires the readers to
// stay fast. Against an implementation that holds the mutex across the wait the
// within() guard fails instead of the test hanging.
//
// OnConfigReload is called directly with a ClientConfig, so the tests do not
// depend on the file watcher.

const (
	// readerBudget is how long a reader may take while the wait is in flight.
	// It is far below the wait (seconds) and far above a mutex handoff.
	readerBudget = time.Second
	// reloadSource is the config source name the tests give the client.
	reloadSource = "peer"
)

// within runs fn and fails the test if it does not finish inside d. The
// goroutine is left to finish on its own so a failure is reported, not a hang.
func within(t *testing.T, d time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not finish within %v: a reader is blocked behind a slow connection wait", what, d)
	}
}

// gateListener hands out accepted connections only after release is closed.
// The TCP handshake still completes, so a client sees an open socket whose
// HTTP/2 handshake is stalled: it stays CONNECTING, never Ready, until release.
type gateListener struct {
	net.Listener
	accepted chan struct{} // receives once a client socket has arrived
	release  chan struct{}
	closed   chan struct{}
	once     sync.Once
}

func newGateListener(inner net.Listener) *gateListener {
	return &gateListener{
		Listener: inner,
		accepted: make(chan struct{}, 16),
		release:  make(chan struct{}),
		closed:   make(chan struct{}),
	}
}

func (g *gateListener) Accept() (net.Conn, error) {
	conn, err := g.Listener.Accept()
	if err != nil {
		return nil, err
	}
	select {
	case g.accepted <- struct{}{}:
	default:
	}
	select {
	case <-g.release:
		return conn, nil
	case <-g.closed:
		_ = conn.Close()
		return nil, net.ErrClosed
	}
}

func (g *gateListener) Close() error {
	g.once.Do(func() { close(g.closed) })
	return g.Listener.Close()
}

// open lets stalled and future connections through.
func (g *gateListener) open() {
	select {
	case <-g.release:
	default:
		close(g.release)
	}
}

type testPeer struct {
	target string
	gate   *gateListener // nil for an ungated peer
	srv    *grpc.Server
}

// startPeer serves the standard health service. A gated peer accepts sockets
// but does not speak until gate.open().
func startPeer(t *testing.T, gated bool) *testPeer {
	t.Helper()
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &testPeer{target: ln.Addr().String()}
	var serve net.Listener = ln
	if gated {
		p.gate = newGateListener(ln)
		serve = p.gate
	}
	p.srv = grpc.NewServer()
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(p.srv, hs)
	go func() { _ = p.srv.Serve(serve) }()
	t.Cleanup(func() {
		if p.gate != nil {
			p.gate.open()
		}
		p.srv.Stop()
	})
	return p
}

// closedTarget returns a local address nothing listens on.
func closedTarget(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func awaitAccepted(t *testing.T, p *testPeer) {
	t.Helper()
	select {
	case <-p.gate.accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("client never reached the gated peer: reload did not start its dial")
	}
}

func newReloadClient(t *testing.T, target string, extra ...ClientOption) *Client {
	t.Helper()
	opts := []ClientOption{
		WithTarget(target),
		WithConnectTimeout(5 * time.Second),
		WithClientLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	}
	opts = append(opts, extra...)
	cli := NewClient(opts...)
	if err := cli.Init(context.Background(), cf.New()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(func() { _ = cli.Shutdown(context.Background()) })
	// Let OnConfigReload accept calls for this source without a config component.
	cli.configSource = reloadSource
	return cli
}

func reloadTo(target string, connectTimeoutSec float64) *ClientConfig {
	return &ClientConfig{Target: target, ConnectTimeoutSec: &connectTimeoutSec}
}

// check performs a health RPC through the stable facade.
func check(cli *Client) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := healthpb.NewHealthClient(cli.Conn()).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		return err
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		return status.Errorf(codes.Unknown, "status %v", resp.GetStatus())
	}
	return nil
}

func runAsync(fn func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	return done
}

func awaitDone(t *testing.T, done <-chan struct{}, d time.Duration, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not finish within %v", what, d)
	}
}

// TestReloadWaitDoesNotBlockReaders is the core regression: while a reload
// waits for the new peer to become Ready, RPCs, Health and Metrics keep using
// the previous connection.
func TestReloadWaitDoesNotBlockReaders(t *testing.T) {
	a := startPeer(t, false)
	b := startPeer(t, true)
	cli := newReloadClient(t, a.target)
	oldConn := cli.UnderlyingConn()
	if oldConn == nil {
		t.Fatal("no connection after Init")
	}

	reloaded := runAsync(func() { cli.OnConfigReload(reloadSource, reloadTo(b.target, 10)) })
	awaitAccepted(t, b)

	within(t, readerBudget, "UnderlyingConn", func() {
		if got := cli.UnderlyingConn(); got != oldConn {
			t.Errorf("UnderlyingConn changed before the new connection was Ready")
		}
	})
	within(t, readerBudget, "Health", func() {
		if err := cli.Health(context.Background()); err != nil {
			t.Errorf("Health: %v", err)
		}
	})
	within(t, readerBudget, "Metrics", func() {
		if len(cli.Metrics()) == 0 {
			t.Errorf("Metrics empty while initialized")
		}
	})
	within(t, readerBudget, "RPC through Conn()", func() {
		if err := check(cli); err != nil {
			t.Errorf("RPC during reload wait: %v", err)
		}
	})

	b.gate.open()
	awaitDone(t, reloaded, 10*time.Second, "OnConfigReload")

	if got := cli.UnderlyingConn(); got == nil || got == oldConn {
		t.Fatalf("connection was not swapped after the new peer became Ready")
	}
	if err := check(cli); err != nil {
		t.Fatalf("RPC after reload: %v", err)
	}
	if got := cli.reconnects.Load(); got != 1 {
		t.Fatalf("reconnects = %d, want 1", got)
	}
}

// TestReloadReadyTimeoutKeepsLastGood pins the failure path: a peer that never
// becomes Ready leaves the old connection and the old target in place, and the
// readers stay fast during the wait.
func TestReloadReadyTimeoutKeepsLastGood(t *testing.T) {
	a := startPeer(t, false)
	b := startPeer(t, true) // never opened: the wait must time out
	cli := newReloadClient(t, a.target)
	oldConn := cli.UnderlyingConn()

	reloaded := runAsync(func() { cli.OnConfigReload(reloadSource, reloadTo(b.target, 0.5)) })
	awaitAccepted(t, b)
	within(t, readerBudget, "RPC through Conn()", func() {
		if err := check(cli); err != nil {
			t.Errorf("RPC during reload wait: %v", err)
		}
	})
	awaitDone(t, reloaded, 10*time.Second, "OnConfigReload")

	if got := cli.UnderlyingConn(); got != oldConn {
		t.Fatal("failed reload replaced the last-good connection")
	}
	if got := cli.dialTarget(); got != a.target {
		t.Fatalf("target = %q after failed reload, want last-good %q", got, a.target)
	}
	if got := cli.connectFailures.Load(); got != 1 {
		t.Fatalf("connectFailures = %d, want 1", got)
	}
	if got := cli.reconnects.Load(); got != 0 {
		t.Fatalf("reconnects = %d, want 0", got)
	}
	if err := check(cli); err != nil {
		t.Fatalf("RPC after failed reload: %v", err)
	}
}

// TestShutdownDuringReloadWaitDoesNotBlockOrResurrect covers both halves of the
// swap guard: Shutdown must not queue behind the wait, and a reload that
// finishes after Shutdown must not install a connection into a stopped client.
func TestShutdownDuringReloadWaitDoesNotBlockOrResurrect(t *testing.T) {
	a := startPeer(t, false)
	b := startPeer(t, true)
	cli := newReloadClient(t, a.target)

	reloaded := runAsync(func() { cli.OnConfigReload(reloadSource, reloadTo(b.target, 10)) })
	awaitAccepted(t, b)

	within(t, readerBudget, "Shutdown", func() {
		if err := cli.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})

	b.gate.open()
	awaitDone(t, reloaded, 10*time.Second, "OnConfigReload")

	if cli.UnderlyingConn() != nil {
		t.Fatal("reload installed a connection after Shutdown")
	}
	if err := cli.Health(context.Background()); err == nil {
		t.Fatal("Health reports ok on a shut down client")
	}
	if got := cli.reconnects.Load(); got != 0 {
		t.Fatalf("reconnects = %d after Shutdown, want 0", got)
	}
}

// TestDegradedReconnectWaitDoesNotBlockReaders is the same contract for the
// retry that Run performs when DegradedMode left the client with no connection.
func TestDegradedReconnectWaitDoesNotBlockReaders(t *testing.T) {
	b := startPeer(t, true)
	cli := newReloadClient(t, closedTarget(t),
		WithClientDegradedMode(true),
		WithConnectTimeout(200*time.Millisecond),
	)
	if cli.UnderlyingConn() != nil {
		t.Fatal("Init reached Ready against a closed port")
	}
	// Point the retry at the gated peer and give its wait room to be slow.
	cli.mu.Lock()
	cli.target = b.target
	cli.connectTimeout = 10 * time.Second
	cli.mu.Unlock()

	retried := runAsync(func() { cli.tryReconnect(context.Background()) })
	awaitAccepted(t, b)

	within(t, readerBudget, "UnderlyingConn", func() {
		if cli.UnderlyingConn() != nil {
			t.Errorf("connection appeared before the peer was Ready")
		}
	})
	within(t, readerBudget, "Health", func() {
		if err := cli.Health(context.Background()); err == nil {
			t.Errorf("Health ok without a connection")
		}
	})
	within(t, readerBudget, "RPC through Conn()", func() {
		err := check(cli)
		if status.Code(err) != codes.Unavailable {
			t.Errorf("RPC without a connection: code %v, want Unavailable (err %v)", status.Code(err), err)
		}
	})

	b.gate.open()
	awaitDone(t, retried, 10*time.Second, "tryReconnect")

	if cli.UnderlyingConn() == nil {
		t.Fatal("tryReconnect did not install the connection")
	}
	if err := cli.Health(context.Background()); err != nil {
		t.Fatalf("Health after reconnect: %v", err)
	}
	if err := check(cli); err != nil {
		t.Fatalf("RPC after reconnect: %v", err)
	}
}

// TestConcurrentReloadsAndReaders hammers swap against readers. Its value is
// under -race: every field the readers touch must be guarded across reloads.
func TestConcurrentReloadsAndReaders(t *testing.T) {
	a := startPeer(t, false)
	b := startPeer(t, false)
	cli := newReloadClient(t, a.target)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var healthFailures atomic.Int64
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = cli.UnderlyingConn()
				if err := cli.Health(context.Background()); err != nil {
					healthFailures.Add(1)
				}
				_ = cli.Metrics()
				// A call that straddles a swap may fail on the closed old
				// connection; that is the documented trade-off, so ignore it.
				_ = check(cli)
			}
		}()
	}

	targets := []string{b.target, a.target}
	for i := 0; i < 8; i++ {
		cli.OnConfigReload(reloadSource, reloadTo(targets[i%2], 5))
	}
	close(stop)
	wg.Wait()

	if got := cli.reconnects.Load(); got != 8 {
		t.Fatalf("reconnects = %d, want 8", got)
	}
	if got := healthFailures.Load(); got != 0 {
		t.Fatalf("Health failed %d times during reloads; the swap must only expose a Ready connection", got)
	}
	if err := check(cli); err != nil {
		t.Fatalf("RPC after reload storm: %v", err)
	}
}

// committedSettings is every field a reload can change.
type committedSettings struct {
	target                 string
	insecure               bool
	skipVerify             bool
	degraded               bool
	health                 string
	connect                time.Duration
	reconnect              time.Duration
	keepaliveTime          time.Duration
	keepaliveTimeout       time.Duration
	tlsCA, tlsCert, tlsKey string
	tlsServerName          string
}

func (c *Client) committedSettings() committedSettings {
	c.mu.Lock()
	defer c.mu.Unlock()
	return committedSettings{
		target: c.target, insecure: c.insecure, skipVerify: c.tlsInsecureSkipVerify,
		degraded: c.degradedMode, health: c.healthWhenDegraded,
		connect: c.connectTimeout, reconnect: c.reconnectInterval,
		keepaliveTime: c.keepaliveTime, keepaliveTimeout: c.keepaliveTimeout,
		tlsCA: c.tlsCAFile, tlsCert: c.tlsCertFile, tlsKey: c.tlsKeyFile,
		tlsServerName: c.tlsServerName,
	}
}

func skipVerifyGauge(t *testing.T, cli *Client) float64 {
	t.Helper()
	for _, m := range cli.Metrics() {
		if m.Name == "grpc_client_tls_insecure_skip_verify" {
			return m.Value
		}
	}
	t.Fatal("grpc_client_tls_insecure_skip_verify missing")
	return 0
}

// A reload that never becomes Ready is rejected, and a rejected reload must
// change nothing. The old code applied insecure, TLS, DegradedMode and the
// timeouts before dialing and only put the target back, so the next retry
// would have dialed with settings the operator never got.
func TestRejectedReloadChangesNothing(t *testing.T) {
	a := startPeer(t, false)
	cli := newReloadClient(t, a.target)
	before := cli.committedSettings()
	oldConn := cli.UnderlyingConn()

	insecure, skip, degraded := false, true, true
	timeout, interval := 0.4, 1.0
	cli.OnConfigReload(reloadSource, &ClientConfig{
		Target:                closedTarget(t),
		Insecure:              &insecure,
		TLSInsecureSkipVerify: &skip,
		DegradedMode:          &degraded,
		HealthWhenDegraded:    "ready",
		ConnectTimeoutSec:     &timeout,
		ReconnectIntervalSec:  &interval,
		TLSCAFile:             "/no/such/ca.pem",
		TLSServerName:         "not-the-peer",
	})

	if got := cli.committedSettings(); got != before {
		t.Fatalf("rejected reload changed settings:\n got %+v\nwant %+v", got, before)
	}
	if cli.UnderlyingConn() != oldConn {
		t.Fatal("rejected reload replaced the connection")
	}
	if got := skipVerifyGauge(t, cli); got != 0 {
		t.Fatalf("skip-verify gauge = %v after a rejected reload, want 0", got)
	}
	if got := cli.connectFailures.Load(); got != 1 {
		t.Fatalf("connectFailures = %d, want 1", got)
	}
	if err := check(cli); err != nil {
		t.Fatalf("RPC after rejected reload: %v", err)
	}
}

// Same contract for the other failure: the peer accepts nothing, so the wait
// for Ready times out. That path used to put only the target back.
func TestRejectedReloadAfterTimeoutChangesNothing(t *testing.T) {
	a := startPeer(t, false)
	cli := newReloadClient(t, a.target)
	before := cli.committedSettings()
	oldConn := cli.UnderlyingConn()

	degraded := true
	timeout := 0.4
	cli.OnConfigReload(reloadSource, &ClientConfig{
		Target:               closedTarget(t),
		DegradedMode:         &degraded,
		HealthWhenDegraded:   "ready",
		ConnectTimeoutSec:    &timeout,
		ReconnectIntervalSec: floatPtr(1),
	})

	if got := cli.committedSettings(); got != before {
		t.Fatalf("timed-out reload changed settings:\n got %+v\nwant %+v", got, before)
	}
	if cli.UnderlyingConn() != oldConn {
		t.Fatal("timed-out reload replaced the connection")
	}
}

func floatPtr(f float64) *float64 { return &f }

// A blank target is not a dial target. The reload is ignored and the other
// fields in the same payload are not applied either.
func TestBlankTargetReloadChangesNothing(t *testing.T) {
	a := startPeer(t, false)
	cli := newReloadClient(t, a.target)
	before := cli.committedSettings()

	degraded := true
	cli.OnConfigReload(reloadSource, &ClientConfig{Target: "   ", DegradedMode: &degraded, HealthWhenDegraded: "ready"})

	if got := cli.committedSettings(); got != before {
		t.Fatalf("blank-target reload changed settings:\n got %+v\nwant %+v", got, before)
	}
	if got := cli.connectFailures.Load(); got != 0 {
		t.Fatalf("connectFailures = %d, want 0", got)
	}
}

// The same settings are committed when the reload succeeds, together with the
// connection that was dialed from them.
func TestAcceptedReloadCommitsSettings(t *testing.T) {
	a := startPeer(t, false)
	b := startPeer(t, false)
	cli := newReloadClient(t, a.target)
	oldConn := cli.UnderlyingConn()

	degraded := true
	timeout, interval := 4.0, 2.0
	cli.OnConfigReload(reloadSource, &ClientConfig{
		Target:               b.target,
		DegradedMode:         &degraded,
		HealthWhenDegraded:   "ready",
		ConnectTimeoutSec:    &timeout,
		ReconnectIntervalSec: &interval,
	})

	got := cli.committedSettings()
	if got.target != b.target || !got.degraded || got.health != "ready" || got.connect != 4*time.Second || got.reconnect != 2*time.Second {
		t.Fatalf("accepted reload did not commit settings: %+v", got)
	}
	if !got.insecure || got.skipVerify {
		t.Fatalf("accepted reload changed TLS settings it was not given: %+v", got)
	}
	if conn := cli.UnderlyingConn(); conn == nil || conn == oldConn {
		t.Fatal("accepted reload did not install the new connection")
	}
	if err := check(cli); err != nil {
		t.Fatalf("RPC after accepted reload: %v", err)
	}
}
