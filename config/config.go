package config

// TransportType defines the type of transport.
type TransportType string

const (
	TCP    TransportType = "tcp"
	TCPMUX TransportType = "tcpmux"
	WS     TransportType = "ws"
	WSS    TransportType = "wss"
	WSMUX  TransportType = "wsmux"
	WSSMUX TransportType = "wssmux"
	UDP    TransportType = "udp"
	DNSMUX TransportType = "dnsmux"
)

// ServerConfig represents the configuration for the server.
type ServerConfig struct {
	BindAddr             string        `toml:"bind_addr"`
	Transport            TransportType `toml:"transport"`
	Token                string        `toml:"token"`
	Nodelay              bool          `toml:"nodelay"`
	Keepalive            int           `toml:"keepalive_period"`
	ChannelSize          int           `toml:"channel_size"`
	LogLevel             string        `toml:"log_level"`
	Ports                []string      `toml:"ports"`
	PPROF                bool          `toml:"pprof"`
	MuxSession           int           `toml:"mux_session"`
	MuxVersion           int           `toml:"mux_version"`
	MaxFrameSize         int           `toml:"mux_framesize"`
	MaxReceiveBuffer     int           `toml:"mux_recievebuffer"`
	MaxStreamBuffer      int           `toml:"mux_streambuffer"`
	MuxKeepaliveDisabled bool          `toml:"mux_keepalive_disabled"`
	StripeFactor         int           `toml:"mux_stripe"`
	StripeParity         int           `toml:"mux_stripe_parity"` // Reed-Solomon parity legs added on top of mux_stripe (0 disables FEC); tolerates that many pool legs dying mid-flow without losing the flow. Only meaningful with mux_stripe > 1.
	StripePorts          []string      `toml:"stripe_ports"`
	PromoteBytes         uint64        `toml:"promote_bytes"` // wsmux/wssmux: once a single plain flow has moved this many bytes, migrate it in-flight onto a striped group (mid-stream promotion). Requires mux_version = 2 on both ends. 0 (default) disables promotion. Helps a single long-running bulk flow; leave 0 for many-connection proxy workloads.
	Sniffer              bool          `toml:"sniffer"`
	WebPort              int           `toml:"web_port"`
	SnifferLog           string        `toml:"sniffer_log"`
	TLSCertFile          string        `toml:"tls_cert"`
	TLSKeyFile           string        `toml:"tls_key"`
	TLSCerts             []string      `toml:"tls_certs"` // optional: multiple cert files for SNI (multi-domain); pairs with tls_keys by index
	TLSKeys              []string      `toml:"tls_keys"`  // optional: key files matching tls_certs by index
	Heartbeat            int           `toml:"heartbeat"`
	MuxCon               int           `toml:"mux_con"`
	AcceptUDP            bool          `toml:"accept_udp"`
	UDPBuffer            int           `toml:"udp_buffer"` // wsmux/wssmux: how many datagrams to queue per UDP flow before dropping (default 2048). Raise it to absorb short bursts when a single flow briefly outruns the tunnel; it smooths bursts but does not raise a flow's steady-state throughput.
	Speedtest            bool          `toml:"speedtest"`  // wsmux/wssmux: expose a token-gated <path>/speedtest endpoint on the server that measures live tunnel throughput over the pool. Off by default; it generates load on demand, so enable it only when you want to test.
	SkipOptz             bool          `toml:"skip_optz"`
	MSS                  int           `toml:"mss"`
	SO_RCVBUF            int           `toml:"so_rcvbuf"`
	SO_SNDBUF            int           `toml:"so_sndbuf"`
	ProxyProtocol        bool          `toml:"proxy_protocol"`
	MuxWSFraming         bool          `toml:"mux_ws_framing"` // wsmux/wssmux: carry every mux leg as standards-framed RFC 6455 binary messages, negotiated with the backhaul-mux-v1 subprotocol. Enabled by default (a server rejects peers that do not offer it); set false on BOTH ends for the legacy raw mode. Ignored by other transports.
	MuxHalfClose         bool          `toml:"mux_half_close"` // wsmux/wssmux (mux_version >= 2): plain flows carry a request-EOF-then-reply-safe (directional EOF) envelope. STRICT: upgrades from clients that do not offer the halfclose-v1 capability are rejected. Default false. Promotable flows (promote_bytes) keep legacy full-close semantics. Ignored by other transports.
	Raw                  bool          `toml:"raw"`            // ws/wss server: after the flow-open message the tunnel connection carries plain bytes (or RAW3 enveloped raw bytes when cdn_max_age / resume_window is enabled), not WebSocket frames. Both server and client must set raw = true. Default false. Ignored by other transports.
	RawReplay            string        `toml:"raw_replay"`     // ws/wss raw = true: "auto" (default: start on RAW3 with replay, offload bulk flows >= 512 KiB/128 ms in-place to zero-copy splice(2)), "always" (keep RAW3 replay on all flows), or "off" (pure RAW2 zero-copy splice(2) with planned rotation).
	RawStripe            int           `toml:"raw_stripe"`     // ws/wss raw = true: 0/1 = disabled; >= 2 = zero-copy splice(2) chunked striping across up to raw_stripe raw legs on sustained bulk flows.
	RawSplitDir          bool          `toml:"raw_split_dir"`  // ws/wss raw = true: decouple upload & download onto separate half-duplex raw legs and bias client edge IP selection per direction.
	Path                 string        `toml:"path"`
	Fallback             string        `toml:"fallback"`
	TLSEngine            string        `toml:"tls_engine"`
	DNSDomain            string        `toml:"dns_domain"`    // dnsmux: tunnel domain this server is authoritative for (NS delegated to this host)
	DNSKey               string        `toml:"dns_key"`       // dnsmux: shared secret for the per-query MAC; falls back to token
	DNSListen            string        `toml:"dns_listen"`    // dnsmux: UDP+TCP listen address of the authoritative responder (default 0.0.0.0:53)
	ResumeWindow         int           `toml:"resume_window"` // seconds. wsmux/wssmux (with cdn_max_age) and ws/wss raw = true: how long a flow whose pool connection was cut WITHOUT warning waits to be resumed on another connection before it is dropped. Flows keep their unacknowledged data for this: a ring growing from 256 KiB to 16 MiB for flows that need it, within a 256 MiB process-wide budget. 0 (default) = 30 s; -1 = off (flows only survive the planned moves of cdn_max_age).
	CDNMaxAge            int           `toml:"cdn_max_age"`   // seconds. The shortest max connection age among the CDNs/LBs in front of the server (e.g. 300). Pool connections are rotated make-before-break ahead of it, and retired ones drained, both derived from this one number (see transport.RotationPlan). 0 (default) disables rotation. Replaces max_conn_age/max_drain.
	AutoLimit            bool          `toml:"auto_limit"`    // Opt-in container resource clamping: auto-scales GOMAXPROCS/GOMEMLIMIT from cgroup limits, caps tunnel socket buffers, scales replay/grant budgets, and enables smux dynamic rate-based stream window granting. Default false.
}

// ClientConfig represents the configuration for the client.
type ClientConfig struct {
	RemoteAddr           string        `toml:"remote_addr"`
	RemoteAddrs          []string      `toml:"remote_addrs"` // optional: multiple tunnel endpoints (e.g. same origin behind several CDNs/domains); the ws/wss/wsmux/wssmux pool spreads across them round-robin. Falls back to remote_addr when empty.
	EdgeIPs              []string      `toml:"edge_ips"`     // optional: edge IP to dial per remote_addrs entry (aligned by index); empty entries dial the domain directly.
	Transport            TransportType `toml:"transport"`
	Token                string        `toml:"token"`
	ConnectionPool       int           `toml:"connection_pool"`
	ConnectionPoolMax    int           `toml:"connection_pool_max"` // ws/wss client: ceiling on idle plus in-flight tunnel connections (connections serving a flow do not count). 0 = 4 x connection_pool, at least connection_pool + 16. Bounds a pile-up of unused connections (and the burst of handshakes that comes with it) when the server is not handing them out.
	MaxDialRate          float64       `toml:"max_dial_rate"`       // ws/wss client: max outbound tunnel handshakes per second (0 = auto browser-safe ceiling derived from endpoints).
	RetryInterval        int           `toml:"retry_interval"`
	Nodelay              bool          `toml:"nodelay"`
	Keepalive            int           `toml:"keepalive_period"`
	LogLevel             string        `toml:"log_level"`
	PPROF                bool          `toml:"pprof"`
	ResumeWindow         int           `toml:"resume_window"` // seconds. wsmux/wssmux and ws/wss raw = true: how long a flow waits to be resumed after its connection was cut without warning. 0 (default) = 30 s. Only used for flows the server opened with resume support (see server.resume_window).
	MuxSession           int           `toml:"mux_session"`
	MuxVersion           int           `toml:"mux_version"`
	MaxFrameSize         int           `toml:"mux_framesize"`
	MaxReceiveBuffer     int           `toml:"mux_recievebuffer"`
	MaxStreamBuffer      int           `toml:"mux_streambuffer"`
	MuxKeepaliveDisabled bool          `toml:"mux_keepalive_disabled"`
	StripeFactor         int           `toml:"mux_stripe"`
	StripeParity         int           `toml:"mux_stripe_parity"` // Reed-Solomon parity legs added on top of mux_stripe (0 disables FEC); tolerates that many pool legs dying mid-flow without losing the flow. Only meaningful with mux_stripe > 1.
	StripePorts          []string      `toml:"stripe_ports"`
	Sniffer              bool          `toml:"sniffer"`
	WebPort              int           `toml:"web_port"`
	SnifferLog           string        `toml:"sniffer_log"`
	DialTimeout          int           `toml:"dial_timeout"`
	AggressivePool       bool          `toml:"aggressive_pool"`
	EdgeIP               string        `toml:"edge_ip"`
	SkipOptz             bool          `toml:"skip_optz"`
	MSS                  int           `toml:"mss"`
	SO_RCVBUF            int           `toml:"so_rcvbuf"`
	SO_SNDBUF            int           `toml:"so_sndbuf"`
	MuxWSFraming         bool          `toml:"mux_ws_framing"`        // wsmux/wssmux: see the server option; must match it. Enabled by default; a server that does not confirm backhaul-mux-v1 is a hard error, never a silent fallback to raw. Ignored by other transports.
	MuxStealthHandshake  bool          `toml:"mux_stealth_handshake"` // wsmux/wssmux: derive the framing subprotocol and the half-close capability from the auth token instead of the project-named backhaul-mux-v1 / X-Backhaul-Cap, so no handshake string names the project. Enabled by default; servers accept both forms, so upgrade servers before clients, or set false to keep the legacy names. Ignored by other transports.
	Path                 string        `toml:"path"`
	DNSDomain            string        `toml:"dns_domain"`
	DNSKey               string        `toml:"dns_key"`
	DNSResolvers         []string      `toml:"dns_resolvers"`      // dnsmux: recursive resolvers to query (never the authoritative server directly); empty or "auto" = built-in list, tested at startup
	DNSRecordTypes       []string      `toml:"dns_record_types"`   // dnsmux: limit the RR types tried (default all); the best one is auto-selected
	DNSTimeoutMS         int           `toml:"dns_timeout_ms"`     // dnsmux: per-query timeout (default 2000)
	DNSResolverCIDRs     []string      `toml:"dns_resolver_cidrs"` // dnsmux: extra candidate resolvers as CIDRs/IPs to test at startup (rate-limited, max 4096 addresses)
	DNSResolverCache     string        `toml:"dns_resolver_cache"` // dnsmux: file caching the discovered best resolvers (reused for 30 minutes)
	DNSNoHedge           bool          `toml:"dns_no_hedge"`       // dnsmux: disable hedging (extra exchange when one stalls)
	DNSWorkers           int           `toml:"dns_workers"`        // dnsmux: DNS queries in flight per tunnel connection (default 16)
	TLSVerify            bool          `toml:"tls_verify"`         // wss/wssmux: verify the server's TLS certificate. Enabled by default; set to false for self-signed setups.
	TLSFragment          bool          `toml:"tls_fragment"`       // wss/wssmux: fragment the TLS ClientHello record across small TCP segments for DPI resistance. Default false.
	Raw                  bool          `toml:"raw"`                // ws/wss client: probe for and carry opt-in raw (splice) flows when server also sets raw = true. Default false (no /rawprobe connections are made).
	RawStripe            int           `toml:"raw_stripe"`         // ws/wss raw = true: 0/1 = disabled; >= 2 = allow zero-copy splice(2) chunked striping across raw legs.
	RawSplitDir          bool          `toml:"raw_split_dir"`      // ws/wss raw = true: allow half-duplex split-direction raw legs and bias edge IP selection per direction.
	AutoLimit            bool          `toml:"auto_limit"`         // Opt-in container resource clamping: auto-scales GOMAXPROCS/GOMEMLIMIT from cgroup limits, scales replay/grant budgets, and enables smux dynamic rate-based stream window granting. Default false.
}

// ProbeConfig configures the DNS reachability/capacity prober (Phase 1 of the
// DNS transport). It is deliberately separate from ServerConfig/ClientConfig and
// only read by the `-probe` subcommand, so it touches none of the existing
// transports. See internal/transport/dns and the design doc §8 step 1.
type ProbeConfig struct {
	// Role selects what this process does: "prober" (outside client, sends
	// queries through recursive resolvers) or "responder" (inside authoritative
	// server for Domain). Default "prober".
	Role string `toml:"role"`

	// Domain is the tunnel domain both sides own, e.g. "t.example.com". The
	// responder is authoritative for it; the prober encodes payload into QNAMEs
	// under it. Required.
	Domain string `toml:"domain"`

	// Key is a shared secret used only to derive a per-query MAC (HMAC-SHA256)
	// over the nonce+payload, so the token itself never appears on the wire and
	// only a matching peer's response is accepted. Required; must match on both
	// sides.
	Key string `toml:"key"`

	// Resolvers is the prober's candidate recursive resolvers ("ip:port", :53
	// assumed). The prober queries ONLY these plus the system resolver; it never
	// dials the authoritative server directly. Required for the prober role.
	Resolvers []string `toml:"resolvers"`

	// RecordTypes limits the probed RR families (e.g. ["TXT","NULL","A"]). Empty
	// means all built-in candidates: TXT, NULL, A, AAAA, CNAME, MX, SRV, PTR.
	RecordTypes []string `toml:"record_types"`

	// QueryBudget / ResponseBudget are the payload sizes (bytes) the prober asks
	// to carry each way, to measure real capacity rather than advertised limits.
	// 0 picks conservative defaults.
	QueryBudget    int `toml:"query_budget"`
	ResponseBudget int `toml:"response_budget"`

	// ResponseSizes sweeps several requested response payload sizes (bytes) per
	// profile to find the capacity ceiling. Empty falls back to ResponseBudget.
	ResponseSizes []int `toml:"response_sizes"`

	// Repeat runs each profile this many times so the report reflects stability
	// (success rate + RTT percentiles), not a single lucky/unlucky sample. 0→1.
	Repeat int `toml:"repeat"`

	// SoakDurationMin and SoakMaxInflight configure role="soak": a sustained
	// bidirectional path test over resolvers×record_types (transport forced TCP
	// outside), ramping the in-flight window per stream from 1 to SoakMaxInflight
	// across the run. Defaults: 20 min, 4.
	SoakDurationMin int `toml:"soak_duration_min"`
	SoakMaxInflight int `toml:"soak_max_inflight"`
	// SoakNoRamp runs all SoakMaxInflight workers from the start (fixed load) so
	// several runs can be compared at different concurrencies.
	SoakNoRamp bool `toml:"soak_no_ramp"`

	// EDNS selects the EDNS(0) mode to probe: "off", "on", or "both" (default).
	// EDNS is hop-by-hop, so advertising a size is not proof of MTU.
	EDNS string `toml:"edns"`

	// UseTCP also probes the client-to-resolver hop over TCP (in addition to
	// UDP). TCP success to the resolver does not prove TCP resolver->authoritative.
	UseTCP bool `toml:"use_tcp"`

	// Concurrency and PacingMS bound how fast profiles are probed. Conservative
	// defaults; a weak path is not helped by a flood.
	Concurrency int `toml:"concurrency"`
	PacingMS    int `toml:"pacing_ms"`

	// TimeoutMS is the per-query wait before a profile is recorded as failing at
	// stage "unknown" (no reply != query never arrived).
	TimeoutMS int `toml:"timeout_ms"`

	// ResponderListen is the inside responder's UDP+TCP listen address, e.g.
	// "0.0.0.0:53". Required for the responder role.
	ResponderListen string `toml:"responder_listen"`

	// ReportJSON, if set, writes the per-profile report to this file as JSON in
	// addition to the log.
	ReportJSON string `toml:"report_json"`
}

// Config represents the complete configuration, including both server and client settings.
type Config struct {
	Server   ServerConfig `toml:"server"`
	Client   ClientConfig `toml:"client"`
	DNSProbe ProbeConfig  `toml:"dns_probe"`
}
