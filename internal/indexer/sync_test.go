package indexer

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/Labquorum/labquorum-indexer/internal/soroban"
	"github.com/Labquorum/labquorum-indexer/internal/store"
)

// fakeEventRPC mimics Stellar RPC getEvents: it scans at most `window` ledgers per request
// (0 = unbounded), pages with TOID cursors ("<ledger<<32>-<index>"), and rejects start
// ledgers outside [oldest, latest]. failOnCall makes that (1-based) getEvents call fail.
type fakeEventRPC struct {
	mu         sync.Mutex
	events     []soroban.RawEvent
	latest     uint64
	oldest     uint64
	window     uint64
	calls      int
	failOnCall int
	starts     []uint64
	cursors    map[string]fakeCursor
}

type fakeCursor struct {
	next     int    // index of the next event to return
	scanFrom uint64 // first ledger of the next scan window
}

func (f *fakeEventRPC) rpcError(w http.ResponseWriter, id int, code int, msg string) {
	_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": msg}})
}

func (f *fakeEventRPC) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var req struct {
		ID     int                     `json:"id"`
		Method string                  `json:"method"`
		Params soroban.GetEventsParams `json:"params"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	w.Header().Set("Content-Type", "application/json")
	reply := func(result any) {
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
	}
	switch req.Method {
	case "getHealth":
		reply(map[string]any{"status": "healthy", "latestLedger": f.latest, "oldestLedger": f.oldest})
		return
	case "getEvents":
	default:
		reply(map[string]any{"sequence": f.latest})
		return
	}

	f.calls++
	if f.calls == f.failOnCall {
		f.rpcError(w, req.ID, -32603, "rpc unavailable")
		return
	}
	if f.cursors == nil {
		f.cursors = map[string]fakeCursor{}
	}
	var pos fakeCursor
	if p := req.Params.Pagination; p != nil && p.Cursor != "" {
		pos = f.cursors[p.Cursor]
	} else {
		sl := req.Params.StartLedger
		if sl < f.oldest || sl > f.latest {
			f.rpcError(w, req.ID, -32600, fmt.Sprintf("startLedger must be within the ledger range: %d - %d", f.oldest, f.latest))
			return
		}
		f.starts = append(f.starts, sl)
		pos.scanFrom = sl
		for pos.next < len(f.events) && f.events[pos.next].Ledger < sl {
			pos.next++
		}
	}
	windowEnd := f.latest
	if f.window > 0 && pos.scanFrom+f.window-1 < windowEnd {
		windowEnd = pos.scanFrom + f.window - 1
	}
	limit := req.Params.Pagination.Limit
	end := pos.next
	for end < len(f.events) && end-pos.next < limit && f.events[end].Ledger <= windowEnd {
		end++
	}
	page := f.events[pos.next:end]
	var cursor string
	if len(page) == limit {
		lastLedger := page[len(page)-1].Ledger
		cursor = fmt.Sprintf("%019d-%010d", lastLedger<<32, end)
		f.cursors[cursor] = fakeCursor{next: end, scanFrom: lastLedger}
	} else {
		cursor = fmt.Sprintf("%019d-4294967295", windowEnd<<32)
		f.cursors[cursor] = fakeCursor{next: end, scanFrom: windowEnd + 1}
	}
	reply(map[string]any{"latestLedger": f.latest, "cursor": cursor, "events": page})
}

// reviewerEvents builds n reviewer_registered events, three per ledger starting at ledger 100.
func reviewerEvents(t *testing.T, n int) []soroban.RawEvent {
	t.Helper()
	val, _ := xdr.MarshalBase64(mapv(xdr.ScMapEntry{Key: sym("affiliation_hash"), Val: strv("aff")}))
	out := make([]soroban.RawEvent, 0, n)
	for i := 0; i < n; i++ {
		t0, _ := xdr.MarshalBase64(sym("reviewer_registered"))
		t1, _ := xdr.MarshalBase64(strv(fmt.Sprintf("GREV%04d", i)))
		t2, _ := xdr.MarshalBase64(sym("CS_SYS"))
		ledger := uint64(100 + i/3)
		out = append(out, soroban.RawEvent{
			Type:   "contract",
			Ledger: ledger,
			ID:     fmt.Sprintf("%019d-%010d", ledger, i),
			Topic:  []string{t0, t1, t2},
			Value:  val,
		})
	}
	return out
}

func newSyncIndexer(t *testing.T, rpcURL string, st store.Store) *Indexer {
	t.Helper()
	return New(soroban.NewRPCClient(rpcURL), st, []string{"CREG"}, 100, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestSyncPagesThroughAllEvents(t *testing.T) {
	rpc := &fakeEventRPC{events: reviewerEvents(t, 250), latest: 999}
	srv := httptest.NewServer(rpc)
	defer srv.Close()

	st := store.NewMemoryStore()
	idx := newSyncIndexer(t, srv.URL, st)
	ctx := context.Background()
	if err := idx.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	if got := idx.Metrics().Snapshot().EventsIndexed; got != 250 {
		t.Fatalf("expected 250 events applied once each, got %d", got)
	}
	revs, _ := st.ListReviewers(ctx, "", false)
	if len(revs) != 250 {
		t.Fatalf("expected 250 reviewers, got %d", len(revs))
	}
	if last, _ := st.GetLastLedger(ctx); last != 999 {
		t.Fatalf("expected checkpoint at latest ledger 999, got %d", last)
	}
	if rpc.calls != 3 {
		t.Fatalf("expected 3 getEvents pages, got %d", rpc.calls)
	}

	// Caught up: the next start ledger (1000) is ahead of the RPC's latest, which is not an error.
	if err := idx.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce when caught up: %v", err)
	}
	if last, _ := st.GetLastLedger(ctx); last != 999 {
		t.Fatalf("checkpoint moved while caught up: %d", last)
	}
}

func TestSyncFollowsCursorAcrossRPCScanWindows(t *testing.T) {
	// 30 events on ledgers 100..109, then a quiet stretch, then 30 more on ledgers 5100..5109.
	// With a 1000-ledger scan window the first request ends long before the second batch.
	evs := reviewerEvents(t, 60)
	for i := 30; i < 60; i++ {
		evs[i].Ledger += 4990
	}
	rpc := &fakeEventRPC{events: evs, latest: 6000, window: 1000}
	srv := httptest.NewServer(rpc)
	defer srv.Close()

	st := store.NewMemoryStore()
	idx := newSyncIndexer(t, srv.URL, st)
	ctx := context.Background()
	if err := idx.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	if got := idx.Metrics().Snapshot().EventsIndexed; got != 60 {
		t.Fatalf("expected events from every scan window (60), got %d", got)
	}
	if last, _ := st.GetLastLedger(ctx); last != 6000 {
		t.Fatalf("expected checkpoint 6000, got %d", last)
	}
}

func TestCursorLedger(t *testing.T) {
	if l, ok := cursorLedger("0026294047484149759-4294967295"); !ok || l != 6122059 {
		t.Fatalf("unexpected cursor ledger %d %v", l, ok)
	}
	for _, bad := range []string{"", "abc", "12345", "x-1"} {
		if _, ok := cursorLedger(bad); ok {
			t.Fatalf("expected %q to be rejected", bad)
		}
	}
}

func TestSyncResumesAtLedgerBoundaryAfterRPCFailure(t *testing.T) {
	rpc := &fakeEventRPC{events: reviewerEvents(t, 250), latest: 999, failOnCall: 3}
	srv := httptest.NewServer(rpc)
	defer srv.Close()

	st := store.NewMemoryStore()
	idx := newSyncIndexer(t, srv.URL, st)
	ctx := context.Background()

	if err := idx.SyncOnce(ctx); err == nil {
		t.Fatal("expected error from failing RPC page")
	}
	// Pages 1-2 held events 0..199 (ledgers 100..166). Ledger 166 (events 198-200) may be
	// incomplete, so only ledgers up to 165 (events 0..197) are applied and checkpointed.
	if last, _ := st.GetLastLedger(ctx); last != 165 {
		t.Fatalf("expected checkpoint 165 after failure, got %d", last)
	}
	if got := idx.Metrics().Snapshot().EventsIndexed; got != 198 {
		t.Fatalf("expected 198 events applied before failure, got %d", got)
	}

	if err := idx.SyncOnce(ctx); err != nil {
		t.Fatalf("second SyncOnce: %v", err)
	}
	if got := idx.Metrics().Snapshot().EventsIndexed; got != 250 {
		t.Fatalf("expected every event applied exactly once (250), got %d", got)
	}
	if rpc.starts[len(rpc.starts)-1] != 166 {
		t.Fatalf("expected resume from ledger 166, got starts %v", rpc.starts)
	}
	if last, _ := st.GetLastLedger(ctx); last != 999 {
		t.Fatalf("expected checkpoint 999 after recovery, got %d", last)
	}
}

func TestSyncCapsPagesPerRunAndContinues(t *testing.T) {
	n := eventsPageSize*maxPagesPerSync + 30
	rpc := &fakeEventRPC{events: reviewerEvents(t, n), latest: 99_999}
	srv := httptest.NewServer(rpc)
	defer srv.Close()

	st := store.NewMemoryStore()
	idx := newSyncIndexer(t, srv.URL, st)
	ctx := context.Background()

	if err := idx.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	first := idx.Metrics().Snapshot().EventsIndexed
	if first == 0 || first >= int64(n) {
		t.Fatalf("expected a partial first run, applied %d of %d", first, n)
	}
	if err := idx.SyncOnce(ctx); err != nil {
		t.Fatalf("second SyncOnce: %v", err)
	}
	if got := idx.Metrics().Snapshot().EventsIndexed; got != int64(n) {
		t.Fatalf("expected all %d events applied exactly once, got %d", n, got)
	}
	if last, _ := st.GetLastLedger(ctx); last != 99_999 {
		t.Fatalf("expected final checkpoint 99999, got %d", last)
	}
}

func TestSyncSkipsLedgersOutsideRPCRetention(t *testing.T) {
	// Events start at ledger 100, but the RPC only retains ledgers from 120 onward.
	rpc := &fakeEventRPC{events: reviewerEvents(t, 90), latest: 500, oldest: 120}
	srv := httptest.NewServer(rpc)
	defer srv.Close()

	st := store.NewMemoryStore()
	idx := newSyncIndexer(t, srv.URL, st) // START_LEDGER = 100
	ctx := context.Background()
	if err := idx.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce should recover from an aged-out start ledger: %v", err)
	}
	// Ledgers 120..129 hold events 60..89.
	if got := idx.Metrics().Snapshot().EventsIndexed; got != 30 {
		t.Fatalf("expected the 30 retained events, got %d", got)
	}
	if last, _ := st.GetLastLedger(ctx); last != 500 {
		t.Fatalf("expected checkpoint 500, got %d", last)
	}
}
