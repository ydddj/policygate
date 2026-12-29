package gateway

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLoadConfigDataplaneWatchInterval(t *testing.T) {
	t.Run("default 5s", func(t *testing.T) {
		t.Setenv("GATEWAY_DATAPLANE_WATCH_INTERVAL_SEC", "")
		cfg := LoadConfig()
		if cfg.DataplaneWatchInterval != 5*time.Second {
			t.Fatalf("got %v, want 5s", cfg.DataplaneWatchInterval)
		}
	})
	t.Run("zero disables watcher", func(t *testing.T) {
		t.Setenv("GATEWAY_DATAPLANE_WATCH_INTERVAL_SEC", "0")
		cfg := LoadConfig()
		if cfg.DataplaneWatchInterval != 0 {
			t.Fatalf("got %v, want 0", cfg.DataplaneWatchInterval)
		}
	})
	t.Run("positive override", func(t *testing.T) {
		t.Setenv("GATEWAY_DATAPLANE_WATCH_INTERVAL_SEC", "12")
		cfg := LoadConfig()
		if cfg.DataplaneWatchInterval != 12*time.Second {
			t.Fatalf("got %v, want 12s", cfg.DataplaneWatchInterval)
		}
	})
	t.Run("invalid falls back to default", func(t *testing.T) {
		for _, bad := range []string{"-3", "abc"} {
			t.Setenv("GATEWAY_DATAPLANE_WATCH_INTERVAL_SEC", bad)
			cfg := LoadConfig()
			if cfg.DataplaneWatchInterval != 5*time.Second {
				t.Fatalf("input %q: got %v, want 5s", bad, cfg.DataplaneWatchInterval)
			}
		}
	})
	t.Run("overflow falls back to default", func(t *testing.T) {
		maxSec := math.MaxInt64 / int64(time.Second)
		t.Setenv("GATEWAY_DATAPLANE_WATCH_INTERVAL_SEC", strconv.FormatInt(maxSec, 10))
		cfg := LoadConfig()
		if cfg.DataplaneWatchInterval != time.Duration(maxSec)*time.Second || cfg.DataplaneWatchInterval <= 0 {
			t.Fatalf("max valid bound: got %v, want positive %v", cfg.DataplaneWatchInterval, time.Duration(maxSec)*time.Second)
		}

		for _, overflow := range []string{
			strconv.FormatInt(maxSec+1, 10),
			"9223372037",
			"999999999999999999",
			"99999999999999999999999999",
		} {
			t.Setenv("GATEWAY_DATAPLANE_WATCH_INTERVAL_SEC", overflow)
			cfg := LoadConfig()
			if cfg.DataplaneWatchInterval != 5*time.Second {
				t.Fatalf("overflow input %q: got %v, want default 5s", overflow, cfg.DataplaneWatchInterval)
			}
		}
	})
}

func TestNextDataplaneWatchBackoff(t *testing.T) {
	base := 5 * time.Second
	want := []time.Duration{
		5 * time.Second,
		10 * time.Second,
		20 * time.Second,
		30 * time.Second,
		30 * time.Second,
	}
	for i, exp := range want {
		if got := nextDataplaneWatchBackoff(base, i+1); got != exp {
			t.Fatalf("failures=%d: got %v, want %v", i+1, got, exp)
		}
	}
}

func TestDataplaneWatcherRecoversDrift(t *testing.T) {
	dir := t.TempDir()
	actionsPath := filepath.Join(dir, "actions.log")
	hookPath := filepath.Join(dir, "hook.sh")
	writeTestFile(t, hookPath, `#!/bin/sh
echo "$1" >> "`+actionsPath+`"
if [ "$1" = "reconcile" ]; then
  touch "`+filepath.Join(dir, "reconciled")+`"
fi
`, 0o755)

	logs := NewLogBuffer(128)
	hook := NewDataplaneHook(hookPath, logs)
	hook.NetworkMode = "pbr_return"
	cfg := Config{
		SingBoxBin:             writeFakeSingBox(t, dir),
		ConfigPath:             filepath.Join(dir, "config.json"),
		BootstrapConfig:        "../../bootstrap-config.json",
		NetworkMode:            "pbr_return",
		ProxyEngine:            "tproxy",
		StabilityWindow:        20 * time.Millisecond,
		ProbeInterval:          10 * time.Millisecond,
		DataplaneWatchInterval: 25 * time.Millisecond,
	}
	sup := NewSupervisor(cfg, logs, hook)
	var ready atomic.Bool
	var readyProbes atomic.Int32
	ready.Store(true)
	sup.dataplaneReadyFn = func(_ context.Context, _ Config) bool {
		if _, err := os.Stat(filepath.Join(dir, "reconciled")); err == nil {
			ready.Store(true)
		}
		if ready.Load() {
			readyProbes.Add(1)
			return true
		}
		return false
	}

	if err := sup.Initialize(context.Background()); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	if err := sup.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer sup.Shutdown(context.Background())

	initialPID := sup.CurrentPID()
	if initialPID == 0 {
		t.Fatal("expected running sing-box PID")
	}

	sup.StartDataplaneWatcher()
	// Calling StartDataplaneWatcher twice must be idempotent.
	sup.StartDataplaneWatcher()

	waitUntil(t, func() bool { return readyProbes.Load() >= 2 })
	if _, err := os.Stat(actionsPath); err == nil {
		t.Fatalf("expected no reconcile while dataplane is ready")
	}

	// Simulate kernel flushing table 90 on carrier bounce.
	ready.Store(false)

	waitUntil(t, func() bool { return ready.Load() })
	probesAtRecovery := readyProbes.Load()
	waitUntil(t, func() bool { return readyProbes.Load() >= probesAtRecovery+3 })

	if gotPID := sup.CurrentPID(); gotPID != initialPID {
		t.Fatalf("reconcile must not restart sing-box: pid changed %d -> %d", initialPID, gotPID)
	}
	raw, err := os.ReadFile(actionsPath)
	if err != nil {
		t.Fatalf("read actions: %v", err)
	}
	if got := strings.Count(string(raw), "reconcile"); got != 1 {
		t.Fatalf("expected exactly 1 reconcile action after recovery, got %d (%q)", got, string(raw))
	}
}

func TestDataplaneWatcherStartIdempotent(t *testing.T) {
	dir := t.TempDir()
	hookPath := filepath.Join(dir, "hook.sh")
	writeTestFile(t, hookPath, "#!/bin/sh\nexit 0\n", 0o755)

	logs := NewLogBuffer(64)
	hook := NewDataplaneHook(hookPath, logs)
	hook.NetworkMode = "pbr_return"
	cfg := Config{
		SingBoxBin:             writeFakeSingBox(t, dir),
		ConfigPath:             filepath.Join(dir, "config.json"),
		BootstrapConfig:        "../../bootstrap-config.json",
		NetworkMode:            "pbr_return",
		ProxyEngine:            "tproxy",
		StabilityWindow:        20 * time.Millisecond,
		ProbeInterval:          10 * time.Millisecond,
		DataplaneWatchInterval: 10 * time.Millisecond,
	}
	sup := NewSupervisor(cfg, logs, hook)

	var probeCalls atomic.Int32
	releaseProbe := make(chan struct{})
	sup.dataplaneReadyFn = func(ctx context.Context, _ Config) bool {
		if probeCalls.Add(1) == 1 {
			select {
			case <-releaseProbe:
			case <-ctx.Done():
			}
		}
		return true
	}

	if err := sup.Initialize(context.Background()); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	if err := sup.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}

	var startWg sync.WaitGroup
	for i := 0; i < 4; i++ {
		startWg.Add(1)
		go func() {
			defer startWg.Done()
			sup.StartDataplaneWatcher()
		}()
	}
	startWg.Wait()

	waitUntil(t, func() bool { return probeCalls.Load() >= 1 })
	// Invoke again while the single watcher goroutine is blocked in dataplaneReadyFn.
	sup.StartDataplaneWatcher()
	time.Sleep(50 * time.Millisecond)
	if got := probeCalls.Load(); got != 1 {
		close(releaseProbe)
		sup.Shutdown(context.Background())
		t.Fatalf("expected exactly 1 watcher goroutine to enter probe while blocked, got %d concurrent calls", got)
	}

	close(releaseProbe)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	sup.Shutdown(shutdownCtx)
	cancel()

	watchDone := make(chan struct{})
	go func() {
		sup.watchWg.Wait()
		close(watchDone)
	}()
	select {
	case <-watchDone:
	case <-time.After(1 * time.Second):
		t.Fatal("dataplane watcher goroutine did not exit cleanly after Shutdown")
	}
}

func TestDataplaneWatcherFailureBackoffAndRecovery(t *testing.T) {
	dir := t.TempDir()
	failMarker := filepath.Join(dir, "fail_reconcile")
	writeTestFile(t, failMarker, "1\n", 0o600)
	attemptsPath := filepath.Join(dir, "attempts.log")
	hookPath := filepath.Join(dir, "hook.sh")
	writeTestFile(t, hookPath, `#!/bin/sh
if [ "$1" = "reconcile" ]; then
  echo "reconcile" >> "`+attemptsPath+`"
  if [ -f "`+failMarker+`" ]; then
    echo "Error: Nexthop has invalid gateway." >&2
    exit 2
  fi
  touch "`+filepath.Join(dir, "recovered")+`"
fi
`, 0o755)

	logs := NewLogBuffer(128)
	hook := NewDataplaneHook(hookPath, logs)
	hook.NetworkMode = "pbr_return"
	cfg := Config{
		SingBoxBin:             writeFakeSingBox(t, dir),
		ConfigPath:             filepath.Join(dir, "config.json"),
		BootstrapConfig:        "../../bootstrap-config.json",
		NetworkMode:            "pbr_return",
		ProxyEngine:            "tproxy",
		StabilityWindow:        20 * time.Millisecond,
		ProbeInterval:          10 * time.Millisecond,
		DataplaneWatchInterval: 30 * time.Millisecond,
	}
	sup := NewSupervisor(cfg, logs, hook)
	sup.dataplaneReadyFn = func(_ context.Context, _ Config) bool {
		_, err := os.Stat(filepath.Join(dir, "recovered"))
		return err == nil
	}

	if err := sup.Initialize(context.Background()); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	if err := sup.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer sup.Shutdown(context.Background())

	initialPID := sup.CurrentPID()
	sup.StartDataplaneWatcher()

	waitUntil(t, func() bool {
		raw, err := os.ReadFile(attemptsPath)
		return err == nil && strings.Count(string(raw), "reconcile") >= 2
	})
	if gotPID := sup.CurrentPID(); gotPID != initialPID {
		t.Fatalf("failed reconcile must not kill sing-box: pid %d -> %d", initialPID, gotPID)
	}

	// Simulate transit carrier coming back up; next reconcile succeeds.
	if err := os.Remove(failMarker); err != nil {
		t.Fatalf("remove fail marker: %v", err)
	}
	waitUntil(t, func() bool {
		_, err := os.Stat(filepath.Join(dir, "recovered"))
		return err == nil
	})
	if gotPID := sup.CurrentPID(); gotPID != initialPID {
		t.Fatalf("sing-box pid changed during recovery: %d -> %d", initialPID, gotPID)
	}
}

func TestDataplaneWatcherSkipsWhenPausedOrStopped(t *testing.T) {
	dir := t.TempDir()
	actionsPath := filepath.Join(dir, "actions.log")
	hookPath := filepath.Join(dir, "hook.sh")
	writeTestFile(t, hookPath, `#!/bin/sh
echo "$1" >> "`+actionsPath+`"
`, 0o755)

	logs := NewLogBuffer(64)
	hook := NewDataplaneHook(hookPath, logs)
	hook.NetworkMode = "pbr_return"
	cfg := Config{
		SingBoxBin:             writeFakeSingBox(t, dir),
		ConfigPath:             filepath.Join(dir, "config.json"),
		BootstrapConfig:        "../../bootstrap-config.json",
		NetworkMode:            "pbr_return",
		ProxyEngine:            "tproxy",
		DataplaneWatchInterval: 20 * time.Millisecond,
	}
	sup := NewSupervisor(cfg, logs, hook)
	sup.dataplaneReadyFn = func(_ context.Context, _ Config) bool { return false }

	if err := sup.Initialize(context.Background()); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	if err := sup.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer sup.Shutdown(context.Background())

	sup.setManagedPause(true)
	sup.StartDataplaneWatcher()
	time.Sleep(80 * time.Millisecond)

	if raw, err := os.ReadFile(actionsPath); err == nil && strings.Contains(string(raw), "reconcile") {
		t.Fatalf("reconcile must not run during managedPause, got: %q", string(raw))
	}

	// Simulate stopped state before lifting pause.
	sup.mu.Lock()
	sup.stopped = true
	sup.managedPause = false
	sup.mu.Unlock()
	time.Sleep(60 * time.Millisecond)

	if raw, err := os.ReadFile(actionsPath); err == nil && strings.Contains(string(raw), "reconcile") {
		t.Fatalf("reconcile must not run while stopped, got: %q", string(raw))
	}
}

func TestDataplaneWatcherShutdownRace(t *testing.T) {
	for iter := 0; iter < 5; iter++ {
		dir := t.TempDir()
		actionsPath := filepath.Join(dir, "actions.log")
		hookPath := filepath.Join(dir, "hook.sh")
		writeTestFile(t, hookPath, `#!/bin/sh
if [ "$1" = "reconcile" ]; then
  sleep 0.05
fi
echo "$1" >> "`+actionsPath+`"
`, 0o755)

		logs := NewLogBuffer(64)
		hook := NewDataplaneHook(hookPath, logs)
		hook.NetworkMode = "pbr_return"
		cfg := Config{
			SingBoxBin:             writeFakeSingBox(t, dir),
			ConfigPath:             filepath.Join(dir, "config.json"),
			BootstrapConfig:        "../../bootstrap-config.json",
			NetworkMode:            "pbr_return",
			ProxyEngine:            "tproxy",
			DataplaneWatchInterval: 10 * time.Millisecond,
		}
		sup := NewSupervisor(cfg, logs, hook)
		sup.dataplaneReadyFn = func(_ context.Context, _ Config) bool { return false }

		if err := sup.Initialize(context.Background()); err != nil {
			t.Fatalf("iter %d initialize: %v", iter, err)
		}
		if err := sup.Start(); err != nil {
			t.Fatalf("iter %d start: %v", iter, err)
		}

		sup.StartDataplaneWatcher()
		time.Sleep(25 * time.Millisecond)

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		sup.Shutdown(shutdownCtx)
		cancel()

		// Allow a brief settling window to catch any stray post-clear reconcile.
		time.Sleep(40 * time.Millisecond)

		raw, err := os.ReadFile(actionsPath)
		if err != nil {
			t.Fatalf("iter %d read actions: %v", iter, err)
		}
		lines := strings.Fields(string(raw))
		if len(lines) == 0 || lines[len(lines)-1] != "clear" {
			t.Fatalf("iter %d expected final action to be clear (no post-clear reconcile), got %v", iter, lines)
		}
	}
}

func TestDataplaneWatcherPostReconcileNotReadyBacksOff(t *testing.T) {
	dir := t.TempDir()
	attemptsPath := filepath.Join(dir, "attempts.log")
	hookPath := filepath.Join(dir, "hook.sh")
	// Simulate reconcile exiting 0 while kernel route remains linkdown.
	writeTestFile(t, hookPath, `#!/bin/sh
if [ "$1" = "reconcile" ]; then
  echo "reconcile" >> "`+attemptsPath+`"
fi
exit 0
`, 0o755)

	countReconciles := func() int {
		raw, err := os.ReadFile(attemptsPath)
		if err != nil {
			return 0
		}
		return strings.Count(string(raw), "reconcile")
	}

	logs := NewLogBuffer(128)
	hook := NewDataplaneHook(hookPath, logs)
	hook.NetworkMode = "pbr_return"
	cfg := Config{
		SingBoxBin:             writeFakeSingBox(t, dir),
		ConfigPath:             filepath.Join(dir, "config.json"),
		BootstrapConfig:        "../../bootstrap-config.json",
		NetworkMode:            "pbr_return",
		ProxyEngine:            "tproxy",
		StabilityWindow:        20 * time.Millisecond,
		ProbeInterval:          10 * time.Millisecond,
		DataplaneWatchInterval: 40 * time.Millisecond,
	}
	sup := NewSupervisor(cfg, logs, hook)
	var ready atomic.Bool
	var readyProbes atomic.Int32
	ready.Store(false)
	sup.dataplaneReadyFn = func(_ context.Context, _ Config) bool {
		if ready.Load() {
			readyProbes.Add(1)
			return true
		}
		return false
	}

	if err := sup.Initialize(context.Background()); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	if err := sup.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer sup.Shutdown(context.Background())

	initialPID := sup.CurrentPID()
	sup.StartDataplaneWatcher()

	// Wait deterministically (deadline-based) until 3 backed-off attempts are recorded
	// (40ms -> 80ms -> 160ms), avoiding any fixed wall-clock window flake under CI load.
	waitUntil(t, func() bool {
		for _, entry := range logs.Query("", "", 0) {
			if entry.Level == "warn" && strings.Contains(entry.Message, "attempt=3, retry_in=160ms") {
				return true
			}
		}
		return false
	})

	if attempts := countReconciles(); attempts < 3 {
		t.Fatalf("expected at least 3 reconcile attempts before attempt=3 backoff log, got %d", attempts)
	}

	entries := logs.Query("", "", 0)
	wantBackoffs := []string{
		"attempt=1, retry_in=40ms",
		"attempt=2, retry_in=80ms",
		"attempt=3, retry_in=160ms",
	}
	seenBackoff := make([]bool, len(wantBackoffs))
	sawNotReadyWarn := false
	for _, entry := range entries {
		if strings.Contains(entry.Message, "reconciled routes and rules") {
			t.Fatalf("must not log recovery success while post-reconcile probe is still false: %q", entry.Message)
		}
		if entry.Level == "warn" && strings.Contains(entry.Message, "still not ready after reconcile") {
			sawNotReadyWarn = true
		}
		for i, want := range wantBackoffs {
			if entry.Level == "warn" && strings.Contains(entry.Message, want) {
				seenBackoff[i] = true
			}
		}
	}
	if !sawNotReadyWarn {
		t.Fatalf("expected warn log indicating dataplane still not ready after reconcile")
	}
	for i, ok := range seenBackoff {
		if !ok {
			t.Fatalf("missing exponential backoff log %q", wantBackoffs[i])
		}
	}
	if gotPID := sup.CurrentPID(); gotPID != initialPID {
		t.Fatalf("sing-box pid changed during linkdown backoff: %d -> %d", initialPID, gotPID)
	}

	// Simulate link coming back up; wait for the watcher to observe ready state,
	// then verify zero further reconcile calls across 3 subsequent ready poll cycles.
	ready.Store(true)
	waitUntil(t, func() bool { return readyProbes.Load() >= 1 })
	attemptsAfterRecovery := countReconciles()
	probesAtSnapshot := readyProbes.Load()
	waitUntil(t, func() bool { return readyProbes.Load() >= probesAtSnapshot+3 })
	if after := countReconciles(); after != attemptsAfterRecovery {
		t.Fatalf("unexpected reconcile calls after link recovered: before=%d after=%d", attemptsAfterRecovery, after)
	}
}

func TestStartEmbeddedStartsAndStopsDataplaneWatcher(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("embedded dataplane watcher uses Linux ip readiness probes")
	}
	dir := t.TempDir()
	actionsPath := filepath.Join(dir, "actions.log")
	route90Path := filepath.Join(dir, "route90")
	reconciledPath := filepath.Join(dir, "reconciled")

	t.Setenv("GATEWAY_BUILTIN_DNS_ENABLED", "0")
	t.Setenv("GATEWAY_CTL_SOCKET", "")
	t.Setenv("GATEWAY_PBR_GW", "192.0.2.1")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	writeTestFile(t, filepath.Join(dir, "ip"), `#!/bin/sh
case "$*" in
  "-4 -N rule show")
    echo '1000: from all fwmark 0x1/0x1 lookup 100'
    echo '2000: from all fwmark 0x1000/0x1000 lookup 90' ;;
  "-4 route show table 100")
    echo 'local default dev lo scope host' ;;
  "-4 route show table 90")
    test -f "`+route90Path+`" && echo 'default via 192.0.2.1 dev transit0' ;;
  *)
    exit 1 ;;
esac
`, 0o755)

	hookPath := filepath.Join(dir, "hook.sh")
	writeTestFile(t, hookPath, `#!/bin/sh
echo "$1" >> "`+actionsPath+`"
case "$1" in
  apply)
    touch "`+route90Path+`" ;;
  reconcile)
    touch "`+route90Path+`" "`+reconciledPath+`" ;;
  clear)
    rm -f "`+route90Path+`" ;;
esac
`, 0o755)

	cfg := Config{
		SocketPath:             filepath.Join(dir, "gateway-ctl.sock"),
		SingBoxBin:             writeFakeSingBox(t, dir),
		DataplaneScript:        hookPath,
		ConfigPath:             filepath.Join(dir, "config.json"),
		BootstrapConfig:        "../../bootstrap-config.json",
		NetworkMode:            "pbr_return",
		ProxyEngine:            "tproxy",
		TransitIface:           "transit0",
		StabilityWindow:        20 * time.Millisecond,
		ProbeInterval:          10 * time.Millisecond,
		DataplaneWatchInterval: 20 * time.Millisecond,
	}

	srv, err := StartEmbedded(context.Background(), cfg)
	if err != nil {
		t.Fatalf("StartEmbedded: %v", err)
	}

	srv.supervisor.mu.Lock()
	started := srv.supervisor.dataplaneWatchStarted
	srv.supervisor.mu.Unlock()
	if !started {
		srv.StopEmbedded()
		t.Fatal("expected StartEmbedded to start dataplane watcher in pbr_return mode")
	}

	initialPID := srv.supervisor.CurrentPID()
	if initialPID == 0 {
		srv.StopEmbedded()
		t.Fatal("expected running sing-box PID in embedded mode")
	}

	// Simulate kernel dropping table 90 return route.
	if err := os.Remove(route90Path); err != nil {
		srv.StopEmbedded()
		t.Fatalf("remove route90 marker: %v", err)
	}
	waitUntil(t, func() bool {
		_, err := os.Stat(reconciledPath)
		return err == nil
	})
	if gotPID := srv.supervisor.CurrentPID(); gotPID != initialPID {
		srv.StopEmbedded()
		t.Fatalf("embedded reconcile must not restart sing-box: pid changed %d -> %d", initialPID, gotPID)
	}

	srv.StopEmbedded()

	watchDone := make(chan struct{})
	go func() {
		srv.supervisor.watchWg.Wait()
		close(watchDone)
	}()
	select {
	case <-watchDone:
	case <-time.After(1 * time.Second):
		t.Fatal("embedded dataplane watcher goroutine leaked after StopEmbedded")
	}

	raw, err := os.ReadFile(actionsPath)
	if err != nil {
		t.Fatalf("read actions: %v", err)
	}
	lines := strings.Fields(string(raw))
	if len(lines) < 3 || lines[0] != "apply" || lines[len(lines)-1] != "clear" {
		t.Fatalf("expected apply -> reconcile -> clear lifecycle, got %v", lines)
	}
	if !strings.Contains(string(raw), "reconcile") {
		t.Fatalf("expected reconcile action in embedded lifecycle, got %v", lines)
	}
}

func TestDataplaneWatcherDisabledOutsidePBRReturn(t *testing.T) {
	for _, mode := range []string{"side_router", "none", ""} {
		t.Run("mode="+mode, func(t *testing.T) {
			dir := t.TempDir()
			actionsPath := filepath.Join(dir, "actions.log")
			hookPath := filepath.Join(dir, "hook.sh")
			writeTestFile(t, hookPath, `#!/bin/sh
echo "$1" >> "`+actionsPath+`"
`, 0o755)

			logs := NewLogBuffer(32)
			hook := NewDataplaneHook(hookPath, logs)
			hook.NetworkMode = mode
			cfg := Config{
				SingBoxBin:             writeFakeSingBox(t, dir),
				ConfigPath:             filepath.Join(dir, "config.json"),
				BootstrapConfig:        "../../bootstrap-config.json",
				NetworkMode:            mode,
				ProxyEngine:            "tproxy",
				DataplaneWatchInterval: 20 * time.Millisecond,
			}
			sup := NewSupervisor(cfg, logs, hook)
			sup.dataplaneReadyFn = func(_ context.Context, _ Config) bool { return false }

			if err := sup.Initialize(context.Background()); err != nil {
				t.Fatalf("initialize: %v", err)
			}
			if err := sup.Start(); err != nil {
				t.Fatalf("start: %v", err)
			}
			defer sup.Shutdown(context.Background())

			sup.StartDataplaneWatcher()
			time.Sleep(70 * time.Millisecond)

			if raw, err := os.ReadFile(actionsPath); err == nil && strings.Contains(string(raw), "reconcile") {
				t.Fatalf("watcher must stay disabled for mode=%q, got %q", mode, string(raw))
			}
		})
	}
}
