package cmd

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"

	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/client"

	"github.com/musix/backhaul/internal/server"
	"github.com/musix/backhaul/internal/smux"
	dnsx "github.com/musix/backhaul/internal/transport/dns"
	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/proclimits"

	"github.com/BurntSushi/toml"
)

var (
	logger = utils.NewLogger("info")
)

// detectConfigType decides whether a config is a server or a client (or
// neither). A client is recognized by either the single remote_addr or the
// multi-endpoint remote_addrs list, so a config that only sets remote_addrs is
// still valid.
func detectConfigType(cfg *config.Config) string {
	switch {
	case cfg.Server.BindAddr != "":
		return "server"
	case cfg.Client.RemoteAddr != "" || len(cfg.Client.RemoteAddrs) > 0:
		return "client"
	// dnsmux has no bind_addr/remote_addr: the server is identified by the
	// domain it is authoritative for, the client by the domain it tunnels through
	// (dns_resolvers is optional: empty means auto-discover).
	case cfg.Server.Transport == config.DNSMUX && cfg.Server.DNSDomain != "":
		return "server"
	case cfg.Client.Transport == config.DNSMUX && cfg.Client.DNSDomain != "":
		return "client"
	default:
		return ""
	}
}

// maxStripeTotal is the largest number of legs one striped flow may have. The
// stripe header carries index, total and parity as single bytes (see
// utils.SendStripeHeader), so the wire ceiling is 255 - not the 256 total
// shards the Reed-Solomon library itself allows. A wider configuration cannot
// work: the sender's uint8 cast truncates the count (256 becomes 0) and the
// receiver rejects the mismatching header, so every flow fails. Reject it at
// startup, where the operator can see why.
const maxStripeTotal = 255

// validateStripeConfig checks mux_stripe and mux_stripe_parity for one role.
// Call it after applyDefaults, which has already normalized the legacy omitted
// and negative values; the checks below are the boundaries the wire imposes.
// Both roles share the rules because the two ends must be configured alike.
func validateStripeConfig(role string, factor, parity int) error {
	if factor < 1 || factor > maxStripeTotal {
		return fmt.Errorf("%s 'mux_stripe' must be between 1 and %d (it is %d): the stripe header carries the leg count in a single byte", role, maxStripeTotal, factor)
	}
	if parity < 0 {
		return fmt.Errorf("%s 'mux_stripe_parity' must not be negative (it is %d)", role, parity)
	}
	if parity == 0 {
		return nil
	}
	if factor < 2 {
		return fmt.Errorf("%s 'mux_stripe_parity' requires 'mux_stripe' >= 2 (it adds parity legs on top of striping)", role)
	}
	// Compare parity against the remaining headroom rather than summing it with
	// factor, so an enormous configured value cannot overflow the addition
	// before it is checked.
	if parity > maxStripeTotal-factor {
		return fmt.Errorf("%s 'mux_stripe' + 'mux_stripe_parity' must be <= %d (they are %d + %d): Reed-Solomon allows 256 total shards, but the stripe header carries the count in a single byte", role, maxStripeTotal, factor, parity)
	}
	return nil
}

// validateDNSMux checks the keys the dnsmux transport cannot run without. It
// does nothing for any other transport.
func validateDNSMux(cfg *config.Config, configType string) error {
	switch {
	case configType == "server" && cfg.Server.Transport == config.DNSMUX:
		if cfg.Server.DNSDomain == "" {
			return fmt.Errorf("server 'dns_domain' is required for the dnsmux transport")
		}
	case configType == "client" && cfg.Client.Transport == config.DNSMUX:
		if cfg.Client.DNSDomain == "" {
			return fmt.Errorf("client 'dns_domain' is required for the dnsmux transport")
		}
		if err := dnsx.ValidateRecordTypes(cfg.Client.DNSDomain, cfg.Client.DNSRecordTypes); err != nil {
			return fmt.Errorf("client 'dns_record_types': %w", err)
		}
	}
	return nil
}

// validateHalfClose rejects mux_half_close on anything that cannot carry it: it
// is a server-only key, meaningful only on wsmux/wssmux, and its FlowPlainHC
// flow kind is only read on mux_version >= 2. Call after applyDefaults.
func validateHalfClose(cfg *config.Config, configType string) error {
	if configType != "server" || !cfg.Server.MuxHalfClose {
		return nil
	}
	if t := cfg.Server.Transport; t != config.WSMUX && t != config.WSSMUX {
		return fmt.Errorf("server 'mux_half_close' is only supported on the wsmux/wssmux transports (transport is %q)", t)
	}
	if cfg.Server.MuxVersion < 2 {
		return fmt.Errorf("server 'mux_half_close' requires 'mux_version' >= 2 (the half-close flow kind is only read on mux_version 2)")
	}
	return nil
}

func Run(configPath string, ctx context.Context) {
	// BACKHAUL_CPUPROFILE=file records a CPU profile of the whole run, written when
	// the process is asked to stop: the way to see where a build spends its time
	// under a real load (go tool pprof -top file).
	if path := os.Getenv("BACKHAUL_CPUPROFILE"); path != "" {
		if f, err := os.Create(path); err == nil {
			if pprof.StartCPUProfile(f) == nil {
				defer func() { pprof.StopCPUProfile(); f.Close() }()
			} else {
				f.Close()
			}
		}
	}
	// Load and parse the configuration file
	cfg, err := loadConfig(configPath)
	if err != nil {
		logger.Fatalf("failed to load configuration: %v", err)
	}

	// Apply default values to the configuration
	applyDefaults(cfg)

	logger.Infof("%s", buildDescription())

	// Size the Go runtime by the container whenever cgroup limits are present
	// (or explicitly opted in via auto_limit = true / BACKHAUL_AUTO_LIMIT=1).
	// On bare-metal hosts without cgroup limits, Apply is a no-op; on small pods
	// (e.g. 0.1 vCPU / 200 MB), this prevents Go from burning CFS quota across
	// multiple threads and sets GOMEMLIMIT + replay/grant budgets automatically.
	limits := proclimits.Read()
	autoLimit := cfg.Server.AutoLimit || cfg.Client.AutoLimit || os.Getenv("BACKHAUL_AUTO_LIMIT") == "1"
	if autoLimit || limits.CPUs > 0 || limits.Memory > 0 {
		if autoLimit || limits.Memory > 0 {
			cfg.Server.AutoLimit = true
			cfg.Client.AutoLimit = true
		}
		procs, heap := proclimits.Apply(limits)
		if limits.CPUs > 0 || limits.Memory > 0 {
			logger.Infof("container limits: %.2f CPU core(s), %d MB memory (0 = none); the machine has %d core(s)", limits.CPUs, limits.Memory>>20, runtime.NumCPU())
		}
		if procs > 0 {
			logger.Infof("running on %d thread(s) to stay within the CPU limit", procs)
		}
		if heap > 0 {
			logger.Infof("keeping the heap under %d MB to stay within the memory limit", heap>>20)
		}
		// What flows may hold for replay follows the heap, however its limit was set;
		// BACKHAUL_REPLAY_MB, when set, says it outright.
		if total := handlers.ReplayBudgetFor(proclimits.HeapLimit()); total < handlers.ReplayBudgetTotal {
			handlers.DefaultReplayBudget.SetTotal(total)
			logger.Infof("replay buffers of all flows are held to %d MB to fit the heap limit", total>>20)
		}
		// So does what the streams of all sessions together may be granted to have in
		// flight: sessions are limited one by one, and sixteen of them are not.
		if hl := proclimits.HeapLimit(); hl > 0 {
			smux.SetGlobalGrantBudget(hl / 4)
			logger.Infof("receive windows of all streams together are held to %d MB to fit the heap limit", (hl/4)>>20)
		}
	}
	if v := os.Getenv("BACKHAUL_REPLAY_MB"); v != "" {
		if mb, err := strconv.Atoi(v); err == nil && mb > 0 {
			handlers.DefaultReplayBudget.SetTotal(mb << 20)
			logger.Infof("replay buffers of all flows are held to %d MB (BACKHAUL_REPLAY_MB)", mb)
		} else {
			logger.Warnf("BACKHAUL_REPLAY_MB=%q is not a number of megabytes: ignored", v)
		}
	}

	configType := detectConfigType(cfg)
	if configType == "" {
		logger.Fatalf("neither server nor client configuration is properly set.")
	}

	// Require an explicit token on the active side. There is no built-in
	// default: a tokenless deployment would otherwise authenticate peers with a
	// well-known value and act as an open relay. Both tunnel ends must share the
	// same token.
	if configType == "server" && cfg.Server.Token == "" {
		logger.Fatalf("server 'token' is required: set it in the [server] config (it must match the client's token)")
	}
	if configType == "client" && cfg.Client.Token == "" {
		logger.Fatalf("client 'token' is required: set it in the [client] config (it must match the server's token)")
	}

	if configType == "server" {
		switch cfg.Server.RawReplay {
		case "", "auto", "always", "off":
		default:
			logger.Fatalf("invalid server raw_replay %q: must be one of auto, always, off", cfg.Server.RawReplay)
		}
	}

	// mux_stripe and mux_stripe_parity share one set of bounds for both roles
	// (see validateStripeConfig); parity only does anything once striping is on,
	// because the plain, non-striped session path never looks at it.
	var stripeErr error
	switch configType {
	case "server":
		stripeErr = validateStripeConfig("server", cfg.Server.StripeFactor, cfg.Server.StripeParity)
	case "client":
		stripeErr = validateStripeConfig("client", cfg.Client.StripeFactor, cfg.Client.StripeParity)
	}
	if stripeErr != nil {
		logger.Fatalf("%v", stripeErr)
	}

	if err := validateHalfClose(cfg, configType); err != nil {
		logger.Fatalf("%v", err)
	}
	if err := validateDNSMux(cfg, configType); err != nil {
		logger.Fatalf("%v", err)
	}

	// Determine whether to run as a server or client
	switch configType {
	case "server":
		// Apply temporary TCP optimizations at startup
		if !cfg.Server.SkipOptz {
			ApplyTCPTuning()
		}

		srv := server.NewServer(&cfg.Server, ctx) // server
		go srv.Start()

		// Wait for shutdown signal
		<-ctx.Done()
		srv.Stop()
		logger.Println("shutting down server...")
	case "client":
		// Apply temporary TCP optimizations at startup
		if !cfg.Client.SkipOptz {
			ApplyTCPTuning()
		}

		clnt := client.NewClient(&cfg.Client, ctx) // client
		go clnt.Start()

		// Wait for shutdown signal
		<-ctx.Done()
		clnt.Stop()
		logger.Println("shutting down client...")

	default:
		logger.Fatalf("neither server nor client configuration is properly set.")

	}
}

// loadConfig loads and parses the TOML configuration file.
func loadConfig(configPath string) (*config.Config, error) {
	var cfg config.Config
	meta, err := toml.DecodeFile(configPath, &cfg)
	if err != nil {
		return &cfg, err
	}

	// max_conn_age/max_drain were replaced by cdn_max_age. Ignoring them would
	// silently turn rotation off for whoever set them, so refuse to start.
	for _, key := range []string{"max_conn_age", "max_drain"} {
		if meta.IsDefined("server", key) {
			return &cfg, fmt.Errorf("server.%s was removed; set server.cdn_max_age (seconds, the shortest max connection age of your CDNs) instead", key)
		}
	}

	// SEC: Secure by default. If the user omitted tls_verify from the
	// configuration, default it to true to prevent unintentional MITM.
	if !meta.IsDefined("client", "tls_verify") {
		cfg.Client.TLSVerify = true
	}

	// Standards-framed wsmux/wssmux legs are on unless the operator turned them
	// off: an omitted key is true, an explicit false is honored (legacy raw).
	if !meta.IsDefined("server", "mux_ws_framing") {
		cfg.Server.MuxWSFraming = true
	}
	if !meta.IsDefined("client", "mux_ws_framing") {
		cfg.Client.MuxWSFraming = true
	}

	// Token-derived handshake names are on unless turned off, like framing.
	if !meta.IsDefined("client", "mux_stealth_handshake") {
		cfg.Client.MuxStealthHandshake = true
	}

	return &cfg, nil
}
