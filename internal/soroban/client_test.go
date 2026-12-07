package soroban

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/xdr"
)

func TestRPCClientRetryOnTransient429(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		switch n {
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte("rate limited"))
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("busy"))
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"sequence":8888}}`))
		}
	}))
	defer srv.Close()

	client := NewRPCClient(srv.URL)
	client.SetRetryConfig(3, 2*time.Millisecond)

	seq, err := client.GetLatestLedger(context.Background())
	if err != nil {
		t.Fatalf("expected recovery on 3rd attempt, got err: %v", err)
	}
	if seq != 8888 || hits.Load() != 3 {
		t.Fatalf("unexpected seq=%d hits=%d", seq, hits.Load())
	}
}

func TestRPCClientNonRetryable400(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("bad request"))
	}))
	defer srv.Close()

	client := NewRPCClient(srv.URL)
	client.SetRetryConfig(3, 2*time.Millisecond)

	_, err := client.GetLatestLedger(context.Background())
	if err == nil {
		t.Fatal("expected error for HTTP 400")
	}
	if hits.Load() != 1 {
		t.Fatalf("expected immediate failure without retries on HTTP 400, got %d hits", hits.Load())
	}
}

func TestRPCClientRetryExhaustion429(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte("still rate limited"))
	}))
	defer srv.Close()

	client := NewRPCClient(srv.URL)
	client.SetRetryConfig(3, 1*time.Millisecond)

	_, err := client.GetLatestLedger(context.Background())
	if err == nil {
		t.Fatal("expected error after exhausting retries")
	}
	if hits.Load() != 4 {
		t.Fatalf("expected 4 total attempts (1 initial + 3 retries), got %d", hits.Load())
	}
}

func TestDecodeChallengeScVal(t *testing.T) {
	sym := func(s string) xdr.ScVal {
		v := xdr.ScSymbol(s)
		return xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &v}
	}
	str := func(s string) xdr.ScVal {
		v := xdr.ScString(s)
		return xdr.ScVal{Type: xdr.ScValTypeScvString, Str: &v}
	}
	u64 := func(n uint64) xdr.ScVal { v := xdr.Uint64(n); return xdr.ScVal{Type: xdr.ScValTypeScvU64, U64: &v} }
	enum := func(s string) xdr.ScVal {
		vec := xdr.ScVec{sym(s)}
		pv := &vec
		return xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &pv}
	}
	build := func(resolver xdr.ScVal) xdr.ScVal {
		m := xdr.ScMap{
			{Key: sym("challenge_id"), Val: u64(2)},
			{Key: sym("cert_id"), Val: u64(1)},
			{Key: sym("challenger"), Val: str("GCHAL")},
			{Key: sym("evidence_hash"), Val: str("ab")},
			{Key: sym("evidence_uri"), Val: str("ipfs://e")},
			{Key: sym("opened_at"), Val: u64(100)},
			{Key: sym("status"), Val: enum("Rejected")},
			{Key: sym("resolver"), Val: resolver},
			{Key: sym("resolved_at"), Val: u64(200)},
		}
		pm := &m
		return xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &pm}
	}

	c, err := DecodeChallengeScVal(build(str("GSTEWARD")))
	if err != nil || c.ChallengeID != 2 || c.CertID != 1 || c.Status != "Rejected" || c.Resolver == nil || *c.Resolver != "GSTEWARD" || c.ResolvedAt != 200 {
		t.Fatalf("unexpected challenge: %+v (%v)", c, err)
	}
	open, err := DecodeChallengeScVal(build(xdr.ScVal{Type: xdr.ScValTypeScvVoid}))
	if err != nil || open.Resolver != nil {
		t.Fatalf("expected nil resolver for None: %+v (%v)", open, err)
	}
	if _, err := DecodeChallengeScVal(u64(1)); err == nil {
		t.Fatal("expected error for non-map value")
	}
}
