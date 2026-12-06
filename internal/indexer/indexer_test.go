package indexer

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/xdr"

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
	certs, _ := st.ListCertificates(ctx, b.ArtifactHash)
	if len(certs) != 1 || certs[0].Outcome != "Reproduced" {
		t.Fatalf("unexpected certificates: %+v", certs)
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
