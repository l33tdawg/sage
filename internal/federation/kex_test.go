package federation

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"

	sagep2p "github.com/l33tdawg/sage/internal/p2p"
	"github.com/l33tdawg/sage/internal/tlsca"
)

// kexRecorder collects the key-exchange group of every handshake a federation
// listener completes.
type kexRecorder struct {
	mu     sync.Mutex
	groups []tls.CurveID
}

func (r *kexRecorder) attach(cfg *tls.Config) {
	prev := cfg.VerifyConnection
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		r.mu.Lock()
		r.groups = append(r.groups, cs.CurveID)
		r.mu.Unlock()
		if prev != nil {
			return prev(cs)
		}
		return nil
	}
}

func (r *kexRecorder) requireOnly(t *testing.T, want tls.CurveID) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.groups) == 0 {
		t.Fatal("no federation handshake observed")
	}
	for _, g := range r.groups {
		if g != want {
			t.Fatalf("federation handshake negotiated %s, want %s", g, want)
		}
	}
}

// serveFederationTLS starts b's federation listener on loopback and returns
// its address plus a recorder of the groups it negotiates.
func serveFederationTLS(t *testing.T, b *testChain) (string, *kexRecorder) {
	t.Helper()
	tlsCfg, err := b.mgr.ServerTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	rec := &kexRecorder{}
	rec.attach(tlsCfg)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", tlsCfg)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: b.mgr.Router()}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return ln.Addr().String(), rec
}

// dialClassicalOnly connects to a federation listener as a peer that offers
// only X25519, presenting a's node certificate.
func dialClassicalOnly(t *testing.T, a *testChain, addr string) (*tls.Conn, error) {
	t.Helper()
	cert, err := tls.LoadX509KeyPair(
		filepath.Join(a.mgr.certsDir, tlsca.NodeCertFile),
		filepath.Join(a.mgr.certsDir, tlsca.NodeKeyFile),
	)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Dial("tcp", addr, &tls.Config{
		Certificates:       []tls.Certificate{cert},
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, // #nosec G402 -- test client; only the negotiated group is under test
		CurvePreferences:   []tls.CurveID{tls.X25519},
	})
}

// Two SAGE nodes negotiate the hybrid group over direct HTTPS with no
// configuration. This is the regression guard: a toolchain or config change
// that drops the link back to a classical group fails here.
func TestFederationKexIsHybridByDefault(t *testing.T) {
	a := newTestChain(t, "kex-a")
	b := newTestChain(t, "kex-b")
	federate(t, b, a, "https://unused.invalid", []string{"*"}, 4, 0)
	addr, rec := serveFederationTLS(t, b)
	federate(t, a, b, "https://"+addr, []string{"*"}, 4, 0)

	if _, err := a.mgr.PeerStatus(context.Background(), b.chainID); err != nil {
		t.Fatalf("PeerStatus: %v", err)
	}
	rec.requireOnly(t, tls.X25519MLKEM768)
}

// The same holds for the federation mTLS session carried inside a libp2p
// stream, on both the TCP and the QUIC transport.
func TestFederationKexIsHybridOverP2P(t *testing.T) {
	for _, tc := range []struct{ name, listen string }{
		{"tcp", "/ip4/127.0.0.1/tcp/0"},
		{"quic", "/ip4/127.0.0.1/udp/0/quic-v1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newTestChain(t, "kexp-a-"+tc.name)
			b := newTestChain(t, "kexp-b-"+tc.name)
			federate(t, a, b, "https://unused.invalid", []string{"*"}, 4, 0)
			federate(t, b, a, "https://unused.invalid", []string{"*"}, 4, 0)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			left, err := sagep2p.New(ctx, sagep2p.Config{
				IdentityKeyPath: filepath.Join(t.TempDir(), "left.key"),
				ListenAddrs:     []string{tc.listen},
				AcceptInbound:   true,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = left.Close() })
			right, err := sagep2p.New(ctx, sagep2p.Config{
				IdentityKeyPath: filepath.Join(t.TempDir(), "right.key"),
				ListenAddrs:     []string{tc.listen},
				AcceptInbound:   true,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = right.Close() })

			tlsCfg, err := b.mgr.ServerTLSConfig()
			if err != nil {
				t.Fatal(err)
			}
			rec := &kexRecorder{}
			rec.attach(tlsCfg)
			server := &http.Server{Handler: b.mgr.Router(), TLSConfig: tlsCfg}
			go func() { _ = server.ServeTLS(right.Listener(), "", "") }()
			t.Cleanup(func() { _ = server.Close() })

			target := right.Addrs()[0]
			a.mgr.SetPeerDialFunc(func(dialCtx context.Context, remoteChainID string) (net.Conn, bool, error) {
				if remoteChainID != b.chainID {
					return nil, false, nil
				}
				conn, dialErr := left.DialContext(dialCtx, target)
				return conn, true, dialErr
			})
			if _, err := a.mgr.PeerStatus(context.Background(), b.chainID); err != nil {
				t.Fatalf("PeerStatus over p2p: %v", err)
			}
			rec.requireOnly(t, tls.X25519MLKEM768)
		})
	}
}

// Without the opt-in a peer that offers only a classical group still gets in.
// This pins today's compatibility behaviour so the default cannot tighten by
// accident.
func TestFederationKexAcceptsClassicalPeerByDefault(t *testing.T) {
	a := newTestChain(t, "kexc-a")
	b := newTestChain(t, "kexc-b")
	federate(t, b, a, "https://unused.invalid", []string{"*"}, 4, 0)
	addr, _ := serveFederationTLS(t, b)

	conn, err := dialClassicalOnly(t, a, addr)
	if err != nil {
		t.Fatalf("classical-only peer refused by default: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if got := conn.ConnectionState().CurveID; got != tls.X25519 {
		t.Fatalf("negotiated %s, want %s", got, tls.X25519)
	}
}

// With SAGE_FED_REQUIRE_PQC the listener refuses a classical-only peer, and
// two SAGE nodes still connect.
func TestFederationKexRequirePQC(t *testing.T) {
	t.Setenv(requirePQCEnv, "1")
	a := newTestChain(t, "kexr-a")
	b := newTestChain(t, "kexr-b")
	federate(t, b, a, "https://unused.invalid", []string{"*"}, 4, 0)
	addr, rec := serveFederationTLS(t, b)
	federate(t, a, b, "https://"+addr, []string{"*"}, 4, 0)

	if conn, err := dialClassicalOnly(t, a, addr); err == nil {
		_ = conn.Close()
		t.Fatal("classical-only peer accepted with " + requirePQCEnv + " set")
	}
	if _, err := a.mgr.PeerStatus(context.Background(), b.chainID); err != nil {
		t.Fatalf("PeerStatus with %s set: %v", requirePQCEnv, err)
	}
	rec.requireOnly(t, tls.X25519MLKEM768)
}

func TestFederationCurvePreferences(t *testing.T) {
	for _, tc := range []struct {
		value  string
		strict bool
	}{
		{"", false},
		{"0", false},
		{"false", false},
		{"nonsense", false},
		{"1", true},
		{"true", true},
		{" TRUE ", true},
	} {
		t.Setenv(requirePQCEnv, tc.value)
		got := federationCurvePreferences()
		if !tc.strict {
			if got != nil {
				t.Fatalf("%q: got %v, want Go defaults (nil)", tc.value, got)
			}
			continue
		}
		if len(got) != 1 || got[0] != tls.X25519MLKEM768 {
			t.Fatalf("%q: got %v, want only %s", tc.value, got, tls.X25519MLKEM768)
		}
	}
}

// Every federation TLS config takes its groups from the one policy function,
// the JOIN clients included.
func TestFederationTLSConfigsCarryKexPolicy(t *testing.T) {
	t.Setenv(requirePQCEnv, "1")
	a := newTestChain(t, "kexw-a")

	server, err := a.mgr.ServerTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	bootstrap, err := a.mgr.joinBootstrapTLS()
	if err != nil {
		t.Fatal(err)
	}
	for name, cfg := range map[string]*tls.Config{"listener": server, "join bootstrap": bootstrap} {
		if len(cfg.CurvePreferences) != 1 || cfg.CurvePreferences[0] != tls.X25519MLKEM768 {
			t.Fatalf("%s config: CurvePreferences = %v", name, cfg.CurvePreferences)
		}
	}
}
