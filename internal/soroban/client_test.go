package soroban

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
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
