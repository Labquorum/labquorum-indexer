package indexer

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/Labquorum/labquorum-indexer/internal/models"
	"github.com/Labquorum/labquorum-indexer/internal/soroban"
	"github.com/Labquorum/labquorum-indexer/internal/store"
)

func sym(s string) xdr.ScVal {
	v := xdr.ScSymbol(s)
	return xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &v}
}

func u64v(n uint64) xdr.ScVal {
	v := xdr.Uint64(n)
	return xdr.ScVal{Type: xdr.ScValTypeScvU64, U64: &v}
}

func u32v(n uint32) xdr.ScVal {
	v := xdr.Uint32(n)
	return xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &v}
}

func i128v(lo uint64) xdr.ScVal {
	v := xdr.Int128Parts{Hi: 0, Lo: xdr.Uint64(lo)}
	return xdr.ScVal{Type: xdr.ScValTypeScvI128, I128: &v}
}

func strv(s string) xdr.ScVal {
	v := xdr.ScString(s)
	return xdr.ScVal{Type: xdr.ScValTypeScvString, Str: &v}
}

func bytesv(b []byte) xdr.ScVal {
	v := xdr.ScBytes(b)
	return xdr.ScVal{Type: xdr.ScValTypeScvBytes, Bytes: &v}
}

func boolv(b bool) xdr.ScVal {
	return xdr.ScVal{Type: xdr.ScValTypeScvBool, B: &b}
}

func mapv(entries ...xdr.ScMapEntry) xdr.ScVal {
	m := xdr.ScMap(entries)
	pm := &m
	return xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &pm}
}

func TestIndexerLifecycleEvents(t *testing.T) {
	st := store.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	idx := New(soroban.NewRPCClient("http://localhost"), st, nil, 0, time.Second, logger)
	ctx := context.Background()

	hash := make([]byte, 32)
	hash[0] = 0xab

	err := idx.ApplyDecodedEvent(ctx, 100, []xdr.ScVal{
		sym("bounty_created"),
		u64v(1),
		strv("GSPONSOR123"),
	}, mapv(
		xdr.ScMapEntry{Key: sym("domain"), Val: sym("CS_SYS")},
		xdr.ScMapEntry{Key: sym("artifact_hash"), Val: bytesv(hash)},
		xdr.ScMapEntry{Key: sym("reward_amount"), Val: i128v(100_0000000)},
		xdr.ScMapEntry{Key: sym("reviewer_pool"), Val: i128v(20_0000000)},
		xdr.ScMapEntry{Key: sym("required_quorum"), Val: u32v(2)},
		xdr.ScMapEntry{Key: sym("claim_deadline"), Val: u64v(2000000)},
	))
	if err != nil {
		t.Fatalf("bounty_created: %v", err)
	}

	err = idx.ApplyDecodedEvent(ctx, 101, []xdr.ScVal{
		sym("bounty_claimed"),
		u64v(1),
		strv("GCLAIMANT456"),
	}, mapv(
		xdr.ScMapEntry{Key: sym("bond_amount"), Val: i128v(10_0000000)},
		xdr.ScMapEntry{Key: sym("claim_expires_at"), Val: u64v(1500000)},
	))
	if err != nil {
		t.Fatalf("bounty_claimed: %v", err)
	}

	err = idx.ApplyDecodedEvent(ctx, 102, []xdr.ScVal{
		sym("verdict_cast"),
		u64v(1),
		strv("GREV1"),
	}, mapv(
		xdr.ScMapEntry{Key: sym("verdict"), Val: sym("Reproduced")},
		xdr.ScMapEntry{Key: sym("notes_hash"), Val: bytesv(hash)},
	))
	if err != nil {
		t.Fatalf("verdict_cast: %v", err)
	}

	err = idx.ApplyDecodedEvent(ctx, 103, []xdr.ScVal{
		sym("bounty_finalized"),
		u64v(1),
	}, mapv(
		xdr.ScMapEntry{Key: sym("outcome"), Val: sym("Reproduced")},
		xdr.ScMapEntry{Key: sym("certificate_id"), Val: u64v(1)},
	))
	if err != nil {
		t.Fatalf("bounty_finalized: %v", err)
	}

	err = idx.ApplyDecodedEvent(ctx, 103, []xdr.ScVal{
		sym("certificate_minted"),
		u64v(1),
		u64v(1),
	}, mapv(
		xdr.ScMapEntry{Key: sym("artifact_hash"), Val: bytesv(hash)},
		xdr.ScMapEntry{Key: sym("replicator"), Val: strv("GCLAIMANT456")},
		xdr.ScMapEntry{Key: sym("domain"), Val: sym("CS_SYS")},
		xdr.ScMapEntry{Key: sym("outcome"), Val: sym("Reproduced")},
		xdr.ScMapEntry{Key: sym("quorum_votes"), Val: u32v(2)},
	))
	if err != nil {
		t.Fatalf("certificate_minted: %v", err)
	}

	b, err := st.GetBounty(ctx, 1)
	if err != nil {
		t.Fatalf("get bounty: %v", err)
	}
	if b.Status != "Finalized" || b.ReproducedVotes != 1 || *b.CertificateID != 1 {
		t.Fatalf("unexpected bounty state: %+v", b)
	}
	certs, _ := st.ListCertificates(ctx, store.CertificateFilter{ArtifactHash: b.ArtifactHash})
	if len(certs) != 1 || certs[0].Outcome != "Reproduced" {
		t.Fatalf("unexpected certificates: %+v", certs)
	}

	// Every lifecycle event lands in the activity feed, newest first, with context filled in.
	feed, total, err := st.ListActivity(ctx, store.ActivityFilter{BountyID: 1})
	if err != nil {
		t.Fatalf("list activity: %v", err)
	}
	if total != 5 || len(feed) != 5 {
		t.Fatalf("expected 5 activity events for bounty 1, got %d: %+v", total, feed)
	}
	if feed[len(feed)-1].Kind != "bounty_created" || feed[len(feed)-1].Actor != "GSPONSOR123" || feed[len(feed)-1].Amount != 100_0000000 {
		t.Fatalf("unexpected oldest activity: %+v", feed[len(feed)-1])
	}
	byKind := map[string]models.ActivityEvent{}
	for _, a := range feed {
		byKind[a.Kind] = a
		if a.Domain != "CS_SYS" {
			t.Fatalf("activity %s missing domain: %+v", a.Kind, a)
		}
	}
	if v := byKind["verdict_cast"]; v.Actor != "GREV1" || v.Detail != "Reproduced" {
		t.Fatalf("unexpected verdict activity: %+v", v)
	}
	if m := byKind["certificate_minted"]; m.CertID == nil || *m.CertID != 1 || m.Actor != "GCLAIMANT456" {
		t.Fatalf("unexpected mint activity: %+v", m)
	}

	// Replaying an event is idempotent.
	_ = idx.ApplyDecodedEvent(ctx, 102, []xdr.ScVal{sym("verdict_cast"), u64v(1), strv("GREV1")}, mapv(
		xdr.ScMapEntry{Key: sym("verdict"), Val: sym("Reproduced")},
		xdr.ScMapEntry{Key: sym("notes_hash"), Val: bytesv(hash)},
	))
	if _, total, _ := st.ListActivity(ctx, store.ActivityFilter{Kind: "verdict_cast"}); total != 1 {
		t.Fatalf("replayed verdict duplicated activity: total %d", total)
	}
	if page, total, _ := st.ListActivity(ctx, store.ActivityFilter{Actor: "GCLAIMANT456", Limit: 1}); total != 2 || len(page) != 1 || page[0].Kind != "certificate_minted" {
		t.Fatalf("unexpected actor activity page: total %d %+v", total, page)
	}

	// Verify steward_updated assign/revoke, bounty_topped_up, and bounty_expired
	if err := idx.ApplyDecodedEvent(ctx, 110, []xdr.ScVal{
		sym("steward_updated"),
		sym("BIOMED"),
	}, mapv(
		xdr.ScMapEntry{Key: sym("steward"), Val: strv("GBIOMEDSTEWARD")},
	)); err != nil {
		t.Fatalf("steward_updated assign: %v", err)
	}
	stewards, _ := st.ListDomainStewards(ctx)
	if len(stewards) != 1 || stewards[0].Steward != "GBIOMEDSTEWARD" {
		t.Fatalf("expected BIOMED steward, got %+v", stewards)
	}
	if err := idx.ApplyDecodedEvent(ctx, 111, []xdr.ScVal{
		sym("steward_updated"),
		sym("BIOMED"),
	}, mapv(
		xdr.ScMapEntry{Key: sym("steward"), Val: xdr.ScVal{Type: xdr.ScValTypeScvVoid}},
	)); err != nil {
		t.Fatalf("steward_updated clear: %v", err)
	}
	if stewardsAfter, _ := st.ListDomainStewards(ctx); len(stewardsAfter) != 0 {
		t.Fatalf("expected cleared stewards, got %+v", stewardsAfter)
	}

	if err := idx.ApplyDecodedEvent(ctx, 112, []xdr.ScVal{
		sym("bounty_created"),
		u64v(2),
		strv("GSPONSOR123"),
	}, mapv(
		xdr.ScMapEntry{Key: sym("domain"), Val: sym("STEM")},
		xdr.ScMapEntry{Key: sym("artifact_hash"), Val: bytesv(hash)},
		xdr.ScMapEntry{Key: sym("reward_amount"), Val: i128v(50_0000000)},
		xdr.ScMapEntry{Key: sym("reviewer_pool"), Val: i128v(10_0000000)},
		xdr.ScMapEntry{Key: sym("required_quorum"), Val: u32v(2)},
		xdr.ScMapEntry{Key: sym("claim_deadline"), Val: u64v(2000000)},
	)); err != nil {
		t.Fatalf("bounty_created #2: %v", err)
	}
	if err := idx.ApplyDecodedEvent(ctx, 113, []xdr.ScVal{
		sym("bounty_topped_up"),
		u64v(2),
		strv("GSPONSOR123"),
	}, mapv(
		xdr.ScMapEntry{Key: sym("additional_amount"), Val: i128v(25_0000000)},
		xdr.ScMapEntry{Key: sym("new_reward_amount"), Val: i128v(75_0000000)},
	)); err != nil {
		t.Fatalf("bounty_topped_up: %v", err)
	}
	b2, _ := st.GetBounty(ctx, 2)
	if b2.RewardAmount != 75_0000000 {
		t.Fatalf("expected topped up reward 75_0000000, got %d", b2.RewardAmount)
	}
	if err := idx.ApplyDecodedEvent(ctx, 114, []xdr.ScVal{
		sym("bounty_expired"),
		u64v(2),
	}, mapv()); err != nil {
		t.Fatalf("bounty_expired: %v", err)
	}
	b2Exp, _ := st.GetBounty(ctx, 2)
	if b2Exp.Status != "Expired" || b2Exp.ClaimBondHeld != 0 || b2Exp.Claimant != nil {
		t.Fatalf("unexpected expired bounty state: %+v", b2Exp)
	}
}

func TestDecodeBountyScVal(t *testing.T) {
	hash := make([]byte, 32)
	hash[0] = 0x55
	sc := mapv(
		xdr.ScMapEntry{Key: sym("id"), Val: u64v(7)},
		xdr.ScMapEntry{Key: sym("sponsor"), Val: strv("GSPONSOR")},
		xdr.ScMapEntry{Key: sym("title"), Val: strv("Hydrated Title")},
		xdr.ScMapEntry{Key: sym("artifact_hash"), Val: bytesv(hash)},
		xdr.ScMapEntry{Key: sym("rubric_uri"), Val: strv("ipfs://rubric7")},
		xdr.ScMapEntry{Key: sym("domain"), Val: sym("STEM")},
		xdr.ScMapEntry{Key: sym("reward_amount"), Val: i128v(500_0000000)},
		xdr.ScMapEntry{Key: sym("reviewer_pool"), Val: i128v(100_0000000)},
		xdr.ScMapEntry{Key: sym("required_quorum"), Val: u32v(2)},
		xdr.ScMapEntry{Key: sym("claim_deadline"), Val: u64v(1800000000)},
		xdr.ScMapEntry{Key: sym("status"), Val: sym("Open")},
		xdr.ScMapEntry{Key: sym("final_outcome"), Val: sym("Pending")},
	)
	b, err := soroban.DecodeBountyScVal(sc)
	if err != nil {
		t.Fatalf("DecodeBountyScVal: %v", err)
	}
	if b.ID != 7 || b.Title != "Hydrated Title" || b.RubricURI != "ipfs://rubric7" || b.FinalOutcome != nil {
		t.Fatalf("unexpected decoded bounty: %+v", b)
	}
}

func vecv(vals ...xdr.ScVal) xdr.ScVal {
	v := xdr.ScVec(vals)
	pv := &v
	return xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &pv}
}

func TestHydrateAndSyncWithMockRPC(t *testing.T) {
	hash := make([]byte, 32)
	hash[0] = 0x77

	bountySC := mapv(
		xdr.ScMapEntry{Key: sym("id"), Val: u64v(1)},
		xdr.ScMapEntry{Key: sym("sponsor"), Val: strv("GSPONSOR")},
		xdr.ScMapEntry{Key: sym("title"), Val: strv("Mock RPC Bounty")},
		xdr.ScMapEntry{Key: sym("artifact_hash"), Val: bytesv(hash)},
		xdr.ScMapEntry{Key: sym("rubric_uri"), Val: strv("ipfs://mock")},
		xdr.ScMapEntry{Key: sym("domain"), Val: sym("STEM")},
		xdr.ScMapEntry{Key: sym("reward_amount"), Val: i128v(100_0000000)},
		xdr.ScMapEntry{Key: sym("reviewer_pool"), Val: i128v(20_0000000)},
		xdr.ScMapEntry{Key: sym("required_quorum"), Val: u32v(2)},
		xdr.ScMapEntry{Key: sym("claim_deadline"), Val: u64v(1900000000)},
		xdr.ScMapEntry{Key: sym("status"), Val: sym("Open")},
		xdr.ScMapEntry{Key: sym("final_outcome"), Val: sym("Pending")},
	)

	bountyCountB64, _ := xdr.MarshalBase64(u64v(1))
	bountyPageB64, _ := xdr.MarshalBase64(vecv(bountySC))
	emptyVecB64, _ := xdr.MarshalBase64(vecv())
	zeroCountB64, _ := xdr.MarshalBase64(u64v(0))

	simCalls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "simulateTransaction":
			simCalls++
			var resXDR string
			switch simCalls {
			case 1:
				resXDR = bountyCountB64
			case 2:
				resXDR = bountyPageB64
			case 3:
				resXDR = emptyVecB64
			default:
				resXDR = zeroCountB64
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"result": map[string]any{
					"results": []map[string]string{{"xdr": resXDR}},
				},
			})
		case "getLatestLedger":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"result":  map[string]any{"sequence": 1000},
			})
		case "getEvents":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"result": map[string]any{
					"latestLedger": 1005,
					"events":       []any{},
				},
			})
		}
	}))
	defer srv.Close()

	st := store.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	escrowID := "CDDPEMFUP3QHVC4BIDU4MUOYDBNVWFWB3WXXKZVL4TCW7DILOIE46M5F"
	repID := "CC65YGOBLMTOFTGAHXGYYCQ2JHA2QOFNAD6SELHPTBYHVXRLYPVHNYT2"
	idx := New(soroban.NewRPCClient(srv.URL), st, []string{escrowID, repID}, 0, time.Second, logger)
	idx.SetContracts(escrowID, repID)

	ctx := context.Background()
	idx.HydrateFromChain(ctx)

	b, err := st.GetBounty(ctx, 1)
	if err != nil {
		t.Fatalf("expected hydrated bounty #1: %v", err)
	}
	if b.Title != "Mock RPC Bounty" || b.Domain != "STEM" {
		t.Fatalf("unexpected hydrated bounty: %+v", b)
	}

	if err := idx.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	lastLedger, _ := st.GetLastLedger(ctx)
	if lastLedger != 1005 {
		t.Fatalf("expected last_ledger 1005, got %d", lastLedger)
	}
}

func TestIndexerEventEdgeCases(t *testing.T) {
	st := store.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	idx := New(soroban.NewRPCClient("http://localhost"), st, nil, 0, time.Second, logger)
	ctx := context.Background()

	// Short/malformed topic arrays must return nil cleanly without failing sync
	for _, evName := range []string{"steward_updated", "bounty_topped_up", "bounty_pool_topped_up", "bounty_expired"} {
		if err := idx.ApplyDecodedEvent(ctx, 200, []xdr.ScVal{sym(evName)}, mapv()); err != nil {
			t.Fatalf("short topic array %s returned error: %v", evName, err)
		}
	}

	hash := make([]byte, 32)
	hash[0] = 0x77
	_ = idx.ApplyDecodedEvent(ctx, 201, []xdr.ScVal{
		sym("bounty_created"),
		u64v(9),
		strv("GSPONSOR"),
	}, mapv(
		xdr.ScMapEntry{Key: sym("domain"), Val: sym("STEM")},
		xdr.ScMapEntry{Key: sym("artifact_hash"), Val: bytesv(hash)},
		xdr.ScMapEntry{Key: sym("reward_amount"), Val: i128v(40_0000000)},
		xdr.ScMapEntry{Key: sym("reviewer_pool"), Val: i128v(10_0000000)},
		xdr.ScMapEntry{Key: sym("required_quorum"), Val: u32v(2)},
		xdr.ScMapEntry{Key: sym("claim_deadline"), Val: u64v(2000000)},
	))

	// bounty_topped_up without new_reward_amount falls back to adding additional_amount
	if err := idx.ApplyDecodedEvent(ctx, 202, []xdr.ScVal{sym("bounty_topped_up"), u64v(9)}, mapv(
		xdr.ScMapEntry{Key: sym("additional_amount"), Val: i128v(15_0000000)},
	)); err != nil {
		t.Fatalf("bounty_topped_up fallback: %v", err)
	}
	if err := idx.ApplyDecodedEvent(ctx, 203, []xdr.ScVal{sym("bounty_pool_topped_up"), u64v(9)}, mapv(
		xdr.ScMapEntry{Key: sym("pool_added"), Val: i128v(6_0000000)},
		xdr.ScMapEntry{Key: sym("new_reviewer_pool"), Val: i128v(16_0000000)},
	)); err != nil {
		t.Fatalf("bounty_pool_topped_up: %v", err)
	}

	b, err := st.GetBounty(ctx, 9)
	if err != nil {
		t.Fatalf("get bounty #9: %v", err)
	}
	if b.RewardAmount != 55_0000000 || b.ReviewerPool != 16_0000000 {
		t.Fatalf("unexpected reward/pool after edge-case top-ups: %+v", b)
	}
}

func TestIndexerRunGracefulShutdown(t *testing.T) {
	st := store.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	idx := New(soroban.NewRPCClient("http://localhost"), st, nil, 0, 10*time.Millisecond, logger)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		idx.Run(ctx)
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Indexer.Run did not exit cleanly after context cancellation")
	}
}

func TestIndexerCommitRevealAndAffiliationEvents(t *testing.T) {
	st := store.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	idx := New(soroban.NewRPCClient("http://localhost"), st, nil, 0, time.Second, logger)
	ctx := context.Background()

	hash := make([]byte, 32)
	hash[0] = 0x33
	newAff := make([]byte, 32)
	newAff[0] = 0x99
	commit := make([]byte, 32)
	commit[0] = 0xaa

	_ = idx.ApplyDecodedEvent(ctx, 300, []xdr.ScVal{
		sym("reviewer_registered"),
		strv("GREV_CR1"),
		sym("CS_SYS"),
	}, mapv(xdr.ScMapEntry{Key: sym("affiliation_hash"), Val: bytesv(hash)}))

	if err := idx.ApplyDecodedEvent(ctx, 301, []xdr.ScVal{
		sym("reviewer_affiliation_updated"),
		strv("GREV_CR1"),
	}, mapv(xdr.ScMapEntry{Key: sym("affiliation_hash"), Val: bytesv(newAff)})); err != nil {
		t.Fatalf("reviewer_affiliation_updated: %v", err)
	}
	rev, _ := st.GetReviewer(ctx, "GREV_CR1")
	if rev.AffiliationHash[:2] != "99" {
		t.Fatalf("expected updated affiliation hash, got %q", rev.AffiliationHash)
	}

	_ = idx.ApplyDecodedEvent(ctx, 302, []xdr.ScVal{
		sym("bounty_created"),
		u64v(10),
		strv("GSPONSOR"),
	}, mapv(
		xdr.ScMapEntry{Key: sym("domain"), Val: sym("CS_SYS")},
		xdr.ScMapEntry{Key: sym("artifact_hash"), Val: bytesv(hash)},
		xdr.ScMapEntry{Key: sym("reward_amount"), Val: i128v(50_0000000)},
		xdr.ScMapEntry{Key: sym("reviewer_pool"), Val: i128v(10_0000000)},
		xdr.ScMapEntry{Key: sym("required_quorum"), Val: u32v(1)},
		xdr.ScMapEntry{Key: sym("claim_deadline"), Val: u64v(2000000)},
	))

	if err := idx.ApplyDecodedEvent(ctx, 303, []xdr.ScVal{
		sym("verdict_committed"),
		u64v(10),
		strv("GREV_CR1"),
	}, mapv(xdr.ScMapEntry{Key: sym("commitment"), Val: bytesv(commit)})); err != nil {
		t.Fatalf("verdict_committed: %v", err)
	}
	commits, _ := st.GetCommitments(ctx, 10)
	if len(commits) != 1 || commits[0].Reviewer != "GREV_CR1" {
		t.Fatalf("expected 1 pending commitment, got %+v", commits)
	}

	// Reveal emits verdict_cast which deletes the pending commitment
	_ = idx.ApplyDecodedEvent(ctx, 304, []xdr.ScVal{
		sym("verdict_cast"),
		u64v(10),
		strv("GREV_CR1"),
	}, mapv(
		xdr.ScMapEntry{Key: sym("verdict"), Val: sym("Reproduced")},
		xdr.ScMapEntry{Key: sym("notes_hash"), Val: bytesv(hash)},
	))
	commitsAfterReveal, _ := st.GetCommitments(ctx, 10)
	if len(commitsAfterReveal) != 0 {
		t.Fatalf("expected commitment removed after reveal, got %+v", commitsAfterReveal)
	}

	// Finalizing updates reviewer stats
	_ = idx.ApplyDecodedEvent(ctx, 305, []xdr.ScVal{
		sym("bounty_finalized"),
		u64v(10),
	}, mapv(
		xdr.ScMapEntry{Key: sym("outcome"), Val: sym("Reproduced")},
		xdr.ScMapEntry{Key: sym("certificate_id"), Val: u64v(99)},
	))
	revAfter, _ := st.GetReviewer(ctx, "GREV_CR1")
	if revAfter.VerdictsSubmitted != 1 || revAfter.QuorumAgreements != 1 {
		t.Fatalf("expected updated reviewer stats (1/1), got %+v", revAfter)
	}

	if err := idx.ApplyDecodedEvent(ctx, 306, []xdr.ScVal{
		sym("bounty_deadline_extended"),
		u64v(10),
		strv("GSPONSOR"),
	}, mapv(
		xdr.ScMapEntry{Key: sym("old_deadline"), Val: u64v(2000000)},
		xdr.ScMapEntry{Key: sym("new_deadline"), Val: u64v(3500000)},
	)); err != nil {
		t.Fatalf("bounty_deadline_extended: %v", err)
	}
	b10, _ := st.GetBounty(ctx, 10)
	if b10.ClaimDeadline != 3500000 {
		t.Fatalf("expected extended claim deadline 3500000, got %d", b10.ClaimDeadline)
	}
}

func TestIndexerCertificateChallengeEvents(t *testing.T) {
	st := store.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	idx := New(soroban.NewRPCClient("http://localhost"), st, nil, 0, time.Second, logger)
	ctx := context.Background()

	_ = st.UpsertCertificate(ctx, models.Certificate{CertID: 7, BountyID: 3, Domain: "BIOMED", Outcome: "Reproduced"})
	evidence := make([]byte, 32)
	evidence[0] = 0xee

	if err := idx.ApplyDecodedEvent(ctx, 400, []xdr.ScVal{
		sym("challenge_opened"), u64v(1), u64v(7),
	}, mapv(
		xdr.ScMapEntry{Key: sym("challenger"), Val: strv("GCHALLENGER")},
		xdr.ScMapEntry{Key: sym("evidence_hash"), Val: bytesv(evidence)},
		xdr.ScMapEntry{Key: sym("evidence_uri"), Val: strv("ipfs://bafyevidence")},
	)); err != nil {
		t.Fatalf("challenge_opened: %v", err)
	}
	open, _ := st.ListChallenges(ctx, store.ChallengeFilter{Status: "Open"})
	if len(open) != 1 || open[0].CertID != 7 || open[0].Challenger != "GCHALLENGER" || open[0].EvidenceURI != "ipfs://bafyevidence" {
		t.Fatalf("unexpected open challenges: %+v", open)
	}

	if err := idx.ApplyDecodedEvent(ctx, 401, []xdr.ScVal{
		sym("challenge_resolved"), u64v(1), u64v(7),
	}, mapv(
		xdr.ScMapEntry{Key: sym("resolver"), Val: strv("GSTEWARD")},
		xdr.ScMapEntry{Key: sym("upheld"), Val: boolv(true)},
	)); err != nil {
		t.Fatalf("challenge_resolved: %v", err)
	}
	_ = idx.ApplyDecodedEvent(ctx, 401, []xdr.ScVal{
		sym("certificate_disputed"), u64v(7),
	}, mapv(xdr.ScMapEntry{Key: sym("disputed"), Val: boolv(true)}))

	c, err := st.GetChallenge(ctx, 1)
	if err != nil || c.Status != "Upheld" || c.Resolver == nil || *c.Resolver != "GSTEWARD" {
		t.Fatalf("unexpected resolved challenge: %+v (%v)", c, err)
	}
	cert, _ := st.GetCertificate(ctx, 7)
	if !cert.Disputed {
		t.Fatalf("expected certificate 7 to be disputed")
	}

	// Resolving an unknown challenge surfaces ErrNotFound.
	err = idx.ApplyDecodedEvent(ctx, 402, []xdr.ScVal{
		sym("challenge_resolved"), u64v(99), u64v(7),
	}, mapv(
		xdr.ScMapEntry{Key: sym("resolver"), Val: strv("GADMIN")},
		xdr.ScMapEntry{Key: sym("upheld"), Val: boolv(false)},
	))
	if err == nil {
		t.Fatalf("expected error resolving unknown challenge")
	}
}

func TestParseLedgerClosedAt(t *testing.T) {
	if got := parseLedgerClosedAt("2026-12-07T10:00:00Z"); got != 1796637600 {
		t.Fatalf("unexpected unix time %d", got)
	}
	if parseLedgerClosedAt("") != 0 || parseLedgerClosedAt("not-a-time") != 0 {
		t.Fatal("expected 0 for empty or invalid timestamps")
	}
}

func TestApplyEventUsesLedgerCloseTimeAndRPCID(t *testing.T) {
	st := store.NewMemoryStore()
	idx := New(soroban.NewRPCClient("http://localhost"), st, nil, 0, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx := context.Background()
	meta := EventMeta{ID: "0000000500-0000000001", Ledger: 500, ClosedAt: 1_700_000_000, Contract: "CREG"}
	if err := idx.ApplyEvent(ctx, meta, []xdr.ScVal{sym("reviewer_registered"), strv("GREV9"), sym("BIOMED")},
		mapv(xdr.ScMapEntry{Key: sym("affiliation_hash"), Val: strv("aff")})); err != nil {
		t.Fatalf("apply: %v", err)
	}
	r, err := st.GetReviewer(ctx, "GREV9")
	if err != nil || r.RegisteredAt != 1_700_000_000 {
		t.Fatalf("expected registered_at from ledger close time, got %+v (%v)", r, err)
	}
	feed, _, _ := st.ListActivity(ctx, store.ActivityFilter{})
	if len(feed) != 1 || feed[0].ID != meta.ID || feed[0].Contract != "CREG" || feed[0].At != 1_700_000_000 || feed[0].Domain != "BIOMED" {
		t.Fatalf("unexpected activity: %+v", feed)
	}
}

func TestIndexerChallengeBondEvents(t *testing.T) {
	st := store.NewMemoryStore()
	idx := New(soroban.NewRPCClient("http://localhost"), st, nil, 0, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx := context.Background()

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(idx.ApplyDecodedEvent(ctx, 600, []xdr.ScVal{sym("challenge_bond_updated")}, mapv(
		xdr.ScMapEntry{Key: sym("token"), Val: strv("CTOKEN")},
		xdr.ScMapEntry{Key: sym("amount"), Val: i128v(50_000_000)},
	)))
	must(idx.ApplyDecodedEvent(ctx, 601, []xdr.ScVal{sym("challenge_opened"), u64v(2), u64v(1)}, mapv(
		xdr.ScMapEntry{Key: sym("challenger"), Val: strv("GCHAL")},
		xdr.ScMapEntry{Key: sym("evidence_hash"), Val: strv("ee")},
		xdr.ScMapEntry{Key: sym("evidence_uri"), Val: strv("ipfs://e")},
		xdr.ScMapEntry{Key: sym("bond_amount"), Val: i128v(50_000_000)},
	)))
	must(idx.ApplyDecodedEvent(ctx, 602, []xdr.ScVal{sym("challenge_resolved"), u64v(2), u64v(1)}, mapv(
		xdr.ScMapEntry{Key: sym("resolver"), Val: strv("GADMIN")},
		xdr.ScMapEntry{Key: sym("upheld"), Val: boolv(false)},
	)))
	must(idx.ApplyDecodedEvent(ctx, 602, []xdr.ScVal{sym("challenge_bond_settled"), u64v(2), u64v(1)}, mapv(
		xdr.ScMapEntry{Key: sym("recipient"), Val: strv("GREPLICATOR")},
		xdr.ScMapEntry{Key: sym("amount"), Val: i128v(50_000_000)},
		xdr.ScMapEntry{Key: sym("refunded"), Val: boolv(false)},
	)))

	c, err := st.GetChallenge(ctx, 2)
	if err != nil || c.BondAmount != 50_000_000 || c.Status != "Rejected" || c.BondRecipient == nil || *c.BondRecipient != "GREPLICATOR" {
		t.Fatalf("unexpected bonded challenge: %+v (%v)", c, err)
	}

	settled, _, _ := st.ListActivity(ctx, store.ActivityFilter{Kind: "challenge_bond_settled"})
	if len(settled) != 1 || settled[0].Actor != "GREPLICATOR" || settled[0].Amount != 50_000_000 || settled[0].Detail != "paid_to_replicator" {
		t.Fatalf("unexpected settlement activity: %+v", settled)
	}
	opened, _, _ := st.ListActivity(ctx, store.ActivityFilter{Kind: "challenge_opened"})
	if len(opened) != 1 || opened[0].Amount != 50_000_000 {
		t.Fatalf("expected bond amount on challenge_opened activity: %+v", opened)
	}
	if updated, total, _ := st.ListActivity(ctx, store.ActivityFilter{Kind: "challenge_bond_updated"}); total != 1 || updated[0].Amount != 50_000_000 {
		t.Fatalf("unexpected bond update activity: %+v", updated)
	}
}
