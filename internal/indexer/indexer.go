package indexer

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/Labquorum/labquorum-indexer/internal/models"
	"github.com/Labquorum/labquorum-indexer/internal/soroban"
	"github.com/Labquorum/labquorum-indexer/internal/store"
)

type Indexer struct {
	rpc            *soroban.RPCClient
	store          store.Store
	contractIDs    []string
	escrowContract string
	repRegContract string
	startLedger    uint64
	interval       time.Duration
	logger         *slog.Logger
	metrics        *SyncMetrics
}

func New(
	rpc *soroban.RPCClient,
	st store.Store,
	contractIDs []string,
	startLedger uint64,
	interval time.Duration,
	logger *slog.Logger,
) *Indexer {
	var clean []string
	for _, id := range contractIDs {
		if id != "" {
			clean = append(clean, id)
		}
	}
	return &Indexer{
		rpc:         rpc,
		store:       st,
		contractIDs: clean,
		startLedger: startLedger,
		interval:    interval,
		logger:      logger,
		metrics:     &SyncMetrics{},
	}
}

func (idx *Indexer) Metrics() *SyncMetrics {
	return idx.metrics
}

func (idx *Indexer) SetContracts(escrowID, repRegistryID string) {
	idx.escrowContract = escrowID
	idx.repRegContract = repRegistryID
}

func (idx *Indexer) HydrateFromChain(ctx context.Context) {
	if idx.escrowContract != "" {
		cntVal, err := idx.rpc.SimulateReadOnly(ctx, idx.escrowContract, "bounty_count")
		if err == nil {
			total := soroban.ScValToInt64(cntVal)
			for offset := int64(0); offset < total; offset += 25 {
				uOff := xdr.Uint64(offset)
				uLim := xdr.Uint32(25)
				pageVal, err := idx.rpc.SimulateReadOnly(
					ctx,
					idx.escrowContract,
					"get_bounties_paginated",
					xdr.ScVal{Type: xdr.ScValTypeScvU64, U64: &uOff},
					xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &uLim},
				)
				if err != nil || pageVal.Vec == nil || *pageVal.Vec == nil {
					break
				}
				for _, item := range **pageVal.Vec {
					b, err := soroban.DecodeBountyScVal(item)
					if err != nil {
						continue
					}
					if err := idx.store.UpsertBounty(ctx, *b); err != nil {
						continue
					}
					uID := xdr.Uint64(b.ID)
					if votesVal, err := idx.rpc.SimulateReadOnly(ctx, idx.escrowContract, "get_votes", xdr.ScVal{Type: xdr.ScValTypeScvU64, U64: &uID}); err == nil && votesVal.Vec != nil && *votesVal.Vec != nil {
						for _, vItem := range **votesVal.Vec {
							if v, err := soroban.DecodeVoteScVal(b.ID, vItem); err == nil {
								_ = idx.store.UpsertVote(ctx, *v)
							}
						}
					}
				}
			}
		}
	}

	if idx.repRegContract != "" {
		cntVal, err := idx.rpc.SimulateReadOnly(ctx, idx.repRegContract, "cert_count")
		if err == nil {
			total := soroban.ScValToInt64(cntVal)
			for offset := int64(0); offset < total; offset += 25 {
				uOff := xdr.Uint64(offset)
				uLim := xdr.Uint32(25)
				pageVal, err := idx.rpc.SimulateReadOnly(
					ctx,
					idx.repRegContract,
					"get_certificates_paginated",
					xdr.ScVal{Type: xdr.ScValTypeScvU64, U64: &uOff},
					xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &uLim},
				)
				if err != nil || pageVal.Vec == nil || *pageVal.Vec == nil {
					break
				}
				for _, item := range **pageVal.Vec {
					if c, err := soroban.DecodeCertificateScVal(item); err == nil {
						_ = idx.store.UpsertCertificate(ctx, *c)
					}
				}
			}
		}
		idx.hydrateChallenges(ctx)
	}
}

// hydrateChallenges loads every challenge from replication_registry state, so challenges stay
// complete even when their events are older than RPC retention. Bond data is kept from what
// events already recorded; for open challenges the locked bond is read from the contract.
func (idx *Indexer) hydrateChallenges(ctx context.Context) {
	cntVal, err := idx.rpc.SimulateReadOnly(ctx, idx.repRegContract, "challenge_count")
	if err != nil {
		return
	}
	total := soroban.ScValToInt64(cntVal)
	for offset := int64(0); offset < total; offset += 25 {
		uOff := xdr.Uint64(offset)
		uLim := xdr.Uint32(25)
		pageVal, err := idx.rpc.SimulateReadOnly(ctx, idx.repRegContract, "get_challenges_paginated",
			xdr.ScVal{Type: xdr.ScValTypeScvU64, U64: &uOff},
			xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &uLim},
		)
		if err != nil || pageVal.Vec == nil || *pageVal.Vec == nil {
			return
		}
		for _, item := range **pageVal.Vec {
			c, err := soroban.DecodeChallengeScVal(item)
			if err != nil {
				continue
			}
			if existing, err := idx.store.GetChallenge(ctx, c.ChallengeID); err == nil {
				c.BondAmount, c.BondRecipient = existing.BondAmount, existing.BondRecipient
			}
			if c.Status == "Open" && c.BondAmount == 0 {
				uID := xdr.Uint64(c.ChallengeID)
				if held, err := idx.rpc.SimulateReadOnly(ctx, idx.repRegContract, "get_challenge_bond_held",
					xdr.ScVal{Type: xdr.ScValTypeScvU64, U64: &uID}); err == nil && held.Type == xdr.ScValTypeScvMap {
					c.BondAmount = soroban.ScValToInt64(soroban.ScValMapToGo(held)["amount"])
				}
			}
			_ = idx.store.UpsertChallenge(ctx, *c)
		}
	}
}

func (idx *Indexer) Run(ctx context.Context) {
	if len(idx.contractIDs) == 0 {
		idx.logger.Warn("no contract IDs configured; event poller idle")
		<-ctx.Done()
		return
	}

	idx.HydrateFromChain(ctx)

	ticker := time.NewTicker(idx.interval)
	defer ticker.Stop()

	if err := idx.SyncOnce(ctx); err != nil {
		idx.logger.Error("initial sync failed", "error", err)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := idx.SyncOnce(ctx); err != nil {
				idx.logger.Error("sync iteration failed", "error", err)
			}
		}
	}
}

func (idx *Indexer) SyncOnce(ctx context.Context) error {
	if idx.metrics != nil {
		idx.metrics.IncSyncRuns()
	}
	lastLedger, err := idx.store.GetLastLedger(ctx)
	if err != nil {
		if idx.metrics != nil {
			idx.metrics.IncSyncErrors()
		}
		return err
	}
	fromLedger := uint64(lastLedger)
	if fromLedger == 0 {
		if idx.startLedger > 0 {
			fromLedger = idx.startLedger
		} else {
			latest, err := idx.rpc.GetLatestLedger(ctx)
			if err != nil {
				if idx.metrics != nil {
					idx.metrics.IncSyncErrors()
				}
				return err
			}
			if latest > 5000 {
				fromLedger = latest - 5000
			} else {
				fromLedger = 1
			}
		}
	} else {
		fromLedger++
	}

	checkpoint, err := idx.syncEvents(ctx, fromLedger)
	if checkpoint > 0 {
		if serr := idx.store.SetLastLedger(ctx, int64(checkpoint)); serr != nil {
			if idx.metrics != nil {
				idx.metrics.IncSyncErrors()
			}
			return serr
		}
	}
	if err != nil {
		if idx.metrics != nil {
			idx.metrics.IncSyncErrors()
		}
		return err
	}
	if idx.metrics != nil {
		idx.metrics.SetLastSyncUnix(time.Now().Unix())
	}
	return nil
}

const (
	eventsPageSize  = 100
	maxPagesPerSync = 50
)

// syncEvents pages through contract events from fromLedger using the RPC cursor and applies
// them in order. It returns the ledger up to which every event has been applied (0 if none).
//
// Events of the last ledger seen in a page are held back until a later page (or the end of
// the stream) shows that ledger is complete. The checkpoint therefore always falls on a ledger
// boundary: if the RPC fails mid-stream or the page cap is reached, the next sync resumes at
// the first incomplete ledger and no event is applied twice or skipped.
func (idx *Indexer) syncEvents(ctx context.Context, fromLedger uint64) (uint64, error) {
	params := soroban.GetEventsParams{
		StartLedger: fromLedger,
		Filters: []soroban.EventFilter{{
			Type:        "contract",
			ContractIDs: idx.contractIDs,
		}},
		Pagination: &soroban.Pagination{Limit: eventsPageSize},
	}
	var (
		held       []soroban.RawEvent // events of the newest, possibly incomplete, ledger
		checkpoint uint64
	)
	apply := func(evs []soroban.RawEvent) {
		for _, ev := range evs {
			if err := idx.HandleRawEvent(ctx, ev); err != nil {
				idx.logger.Warn("failed to handle contract event", "id", ev.ID, "error", err)
				continue
			}
			if idx.metrics != nil {
				idx.metrics.IncEventsIndexed(1)
			}
		}
	}
	// heldBoundary is the last ledger known to be complete while events are held back.
	heldBoundary := func() uint64 {
		if len(held) == 0 || held[0].Ledger == 0 {
			return checkpoint
		}
		return held[0].Ledger - 1
	}

	for page := 0; ; page++ {
		if page == maxPagesPerSync {
			idx.logger.Info("event backlog exceeds one sync; resuming next tick", "checkpoint", heldBoundary())
			return heldBoundary(), nil
		}
		res, err := idx.rpc.GetEvents(ctx, params)
		if err != nil && page == 0 && params.StartLedger > 0 {
			// The RPC rejects start ledgers outside [oldest, latest]. Ahead of latest means we are
			// caught up. Behind oldest means those ledgers aged out of retention and can no longer
			// be fetched from this RPC, so continue from the oldest retained ledger.
			if h, herr := idx.rpc.GetHealth(ctx); herr == nil {
				switch {
				case params.StartLedger > h.LatestLedger:
					return 0, nil
				case params.StartLedger < h.OldestLedger:
					idx.logger.Warn("start ledger is outside RPC retention; skipping unretained ledgers",
						"from", params.StartLedger, "oldest_retained", h.OldestLedger)
					params.StartLedger = h.OldestLedger
					res, err = idx.rpc.GetEvents(ctx, params)
				}
			}
		}
		if err != nil {
			return heldBoundary(), err
		}

		events := append(held, res.Events...)
		held = nil
		if len(res.Events) < eventsPageSize {
			// A short page means the RPC finished scanning its window (Stellar RPC scans a
			// bounded number of ledgers per request), so every ledger up to the cursor is
			// complete. Keep going until the window reaches the latest ledger.
			apply(events)
			scanned, ok := cursorLedger(res.Cursor)
			if !ok || scanned >= res.LatestLedger {
				return res.LatestLedger, nil
			}
			checkpoint = scanned
			params = soroban.GetEventsParams{
				Filters:    params.Filters,
				Pagination: &soroban.Pagination{Cursor: res.Cursor, Limit: eventsPageSize},
			}
			continue
		}

		// Hold back the trailing ledger; everything before it is complete.
		tail := events[len(events)-1].Ledger
		cut := len(events)
		for cut > 0 && events[cut-1].Ledger == tail {
			cut--
		}
		apply(events[:cut])
		held = append(held, events[cut:]...)
		if cut > 0 {
			checkpoint = tail - 1
		}

		params = soroban.GetEventsParams{
			Filters:    params.Filters,
			Pagination: &soroban.Pagination{Cursor: res.Cursor, Limit: eventsPageSize},
		}
	}
}

func (idx *Indexer) HandleRawEvent(ctx context.Context, ev soroban.RawEvent) error {
	if len(ev.Topic) == 0 {
		return nil
	}
	topics := make([]xdr.ScVal, 0, len(ev.Topic))
	for _, rawT := range ev.Topic {
		v, err := soroban.DecodeScValBase64(rawT)
		if err != nil {
			return err
		}
		topics = append(topics, v)
	}
	val, err := soroban.DecodeScValBase64(ev.Value)
	if err != nil {
		return err
	}
	return idx.ApplyEvent(ctx, EventMeta{
		ID:       ev.ID,
		Ledger:   ev.Ledger,
		ClosedAt: parseLedgerClosedAt(ev.LedgerAt),
		Contract: ev.ContractID,
	}, topics, val)
}

// EventMeta carries the RPC envelope fields of a contract event.
type EventMeta struct {
	ID       string
	Ledger   uint64
	ClosedAt int64
	Contract string
}

// ApplyDecodedEvent applies an event that has no RPC envelope (used by tests and replays).
func (idx *Indexer) ApplyDecodedEvent(ctx context.Context, ledger uint64, topics []xdr.ScVal, value xdr.ScVal) error {
	return idx.ApplyEvent(ctx, EventMeta{Ledger: ledger}, topics, value)
}

// ApplyEvent updates indexed state for one event and records it in the activity feed.
func (idx *Indexer) ApplyEvent(ctx context.Context, meta EventMeta, topics []xdr.ScVal, value xdr.ScVal) error {
	if len(topics) == 0 {
		return nil
	}
	ts := meta.ClosedAt
	if ts == 0 {
		ts = time.Now().Unix()
	}
	if err := idx.applyState(ctx, meta.Ledger, ts, topics, value); err != nil {
		return err
	}
	if err := idx.recordActivity(ctx, meta, ts, topics, value); err != nil {
		idx.logger.Warn("failed to record activity", "id", meta.ID, "error", err)
	}
	return nil
}

func (idx *Indexer) applyState(ctx context.Context, ledger uint64, ts int64, topics []xdr.ScVal, value xdr.ScVal) error {
	name := soroban.ScValToString(topics[0])
	fields := soroban.ScValMapToGo(value)

	switch name {
	case "reviewer_registered":
		if len(topics) < 3 {
			return nil
		}
		return idx.store.UpsertReviewer(ctx, models.Reviewer{
			Address:         soroban.ScValToString(topics[1]),
			Domain:          soroban.ScValToString(topics[2]),
			AffiliationHash: soroban.ScValToString(fields["affiliation_hash"]),
			Active:          true,
			RegisteredAt:    ts,
		})

	case "reviewer_status_updated":
		if len(topics) < 2 {
			return nil
		}
		return idx.store.SetReviewerStatus(ctx, soroban.ScValToString(topics[1]), soroban.ScValToBool(fields["active"]))

	case "reviewer_affiliation_updated":
		if len(topics) < 2 {
			return nil
		}
		return idx.store.UpdateReviewerAffiliation(ctx, soroban.ScValToString(topics[1]), soroban.ScValToString(fields["affiliation_hash"]))

	case "steward_updated":
		if len(topics) < 2 {
			return nil
		}
		domain := soroban.ScValToString(topics[1])
		steward := soroban.ScValToString(fields["steward"])
		return idx.store.SetDomainSteward(ctx, domain, steward, ts)

	case "bounty_topped_up":
		if len(topics) < 2 {
			return nil
		}
		b, err := idx.store.GetBounty(ctx, soroban.ScValToInt64(topics[1]))
		if err != nil {
			return err
		}
		if newReward := soroban.ScValToInt64(fields["new_reward_amount"]); newReward > 0 {
			b.RewardAmount = newReward
		} else {
			b.RewardAmount += soroban.ScValToInt64(fields["additional_amount"])
		}
		return idx.store.UpsertBounty(ctx, *b)

	case "bounty_pool_topped_up":
		if len(topics) < 2 {
			return nil
		}
		b, err := idx.store.GetBounty(ctx, soroban.ScValToInt64(topics[1]))
		if err != nil {
			return err
		}
		if newPool := soroban.ScValToInt64(fields["new_reviewer_pool"]); newPool > 0 {
			b.ReviewerPool = newPool
		} else {
			b.ReviewerPool += soroban.ScValToInt64(fields["pool_added"])
		}
		return idx.store.UpsertBounty(ctx, *b)

	case "bounty_deadline_extended":
		if len(topics) < 2 {
			return nil
		}
		b, err := idx.store.GetBounty(ctx, soroban.ScValToInt64(topics[1]))
		if err != nil {
			return err
		}
		if newDeadline := soroban.ScValToInt64(fields["new_deadline"]); newDeadline > 0 {
			b.ClaimDeadline = newDeadline
		}
		return idx.store.UpsertBounty(ctx, *b)

	case "bounty_created":
		if len(topics) < 3 {
			return nil
		}
		bountyID := soroban.ScValToInt64(topics[1])
		b := models.Bounty{
			ID:             bountyID,
			Sponsor:        soroban.ScValToString(topics[2]),
			ArtifactHash:   soroban.ScValToString(fields["artifact_hash"]),
			Domain:         soroban.ScValToString(fields["domain"]),
			RewardAmount:   soroban.ScValToInt64(fields["reward_amount"]),
			ReviewerPool:   soroban.ScValToInt64(fields["reviewer_pool"]),
			RequiredQuorum: int32(soroban.ScValToInt64(fields["required_quorum"])),
			ClaimDeadline:  soroban.ScValToInt64(fields["claim_deadline"]),
			Status:         "Open",
			CreatedAt:      ts,
		}
		if idx.escrowContract != "" {
			uID := xdr.Uint64(bountyID)
			if fullVal, err := idx.rpc.SimulateReadOnly(ctx, idx.escrowContract, "get_bounty", xdr.ScVal{Type: xdr.ScValTypeScvU64, U64: &uID}); err == nil {
				if hydrated, err := soroban.DecodeBountyScVal(fullVal); err == nil {
					b.Title = hydrated.Title
					b.RubricURI = hydrated.RubricURI
				}
			}
		}
		return idx.store.UpsertBounty(ctx, b)

	case "bounty_cancelled":
		if len(topics) < 2 {
			return nil
		}
		b, err := idx.store.GetBounty(ctx, soroban.ScValToInt64(topics[1]))
		if err != nil {
			return err
		}
		b.Status = "Cancelled"
		return idx.store.UpsertBounty(ctx, *b)

	case "bounty_claimed":
		if len(topics) < 3 {
			return nil
		}
		b, err := idx.store.GetBounty(ctx, soroban.ScValToInt64(topics[1]))
		if err != nil {
			return err
		}
		claimant := soroban.ScValToString(topics[2])
		b.Status = "Claimed"
		b.Claimant = &claimant
		b.ClaimBondHeld = soroban.ScValToInt64(fields["bond_amount"])
		b.ClaimExpiresAt = soroban.ScValToInt64(fields["claim_expires_at"])
		return idx.store.UpsertBounty(ctx, *b)

	case "claim_slashed":
		if len(topics) < 2 {
			return nil
		}
		b, err := idx.store.GetBounty(ctx, soroban.ScValToInt64(topics[1]))
		if err != nil {
			return err
		}
		forfeited := soroban.ScValToInt64(fields["forfeited_bond"])
		b.ClaimBondHeld = 0
		b.Claimant = nil
		b.ClaimExpiresAt = 0
		if soroban.ScValToBool(fields["expired_bounty"]) {
			b.Status = "Expired"
		} else {
			b.Status = "Open"
			b.RewardAmount += forfeited
		}
		return idx.store.UpsertBounty(ctx, *b)

	case "replication_submitted":
		if len(topics) < 2 {
			return nil
		}
		b, err := idx.store.GetBounty(ctx, soroban.ScValToInt64(topics[1]))
		if err != nil {
			return err
		}
		rHash := soroban.ScValToString(fields["report_hash"])
		rURI := soroban.ScValToString(fields["report_uri"])
		b.Status = "Submitted"
		b.ReportHash = &rHash
		b.ReportURI = &rURI
		b.ReviewExpiresAt = soroban.ScValToInt64(fields["review_expires_at"])
		return idx.store.UpsertBounty(ctx, *b)

	case "verdict_committed":
		if len(topics) < 3 {
			return nil
		}
		return idx.store.UpsertCommitment(ctx, models.VerdictCommitment{
			BountyID:    soroban.ScValToInt64(topics[1]),
			Reviewer:    soroban.ScValToString(topics[2]),
			Commitment:  soroban.ScValToString(fields["commitment"]),
			CommittedAt: ts,
		})

	case "verdict_cast":
		if len(topics) < 3 {
			return nil
		}
		bountyID := soroban.ScValToInt64(topics[1])
		reviewer := soroban.ScValToString(topics[2])
		verdict := soroban.DecodeVerdictOutcome(fields["verdict"])
		if err := idx.store.UpsertVote(ctx, models.VerdictVote{
			BountyID:  bountyID,
			Reviewer:  reviewer,
			Verdict:   verdict,
			NotesHash: soroban.ScValToString(fields["notes_hash"]),
			CastAt:    ts,
		}); err != nil {
			return err
		}
		_ = idx.store.DeleteCommitment(ctx, bountyID, reviewer)
		b, err := idx.store.GetBounty(ctx, bountyID)
		if err != nil {
			return nil
		}
		switch verdict {
		case "Reproduced":
			b.ReproducedVotes++
		case "FailedToReproduce":
			b.FailedVotes++
		case "Inconclusive":
			b.InconclusiveVotes++
		}
		return idx.store.UpsertBounty(ctx, *b)

	case "bounty_finalized":
		if len(topics) < 2 {
			return nil
		}
		bountyID := soroban.ScValToInt64(topics[1])
		b, err := idx.store.GetBounty(ctx, bountyID)
		if err != nil {
			return err
		}
		outcome := soroban.DecodeVerdictOutcome(fields["outcome"])
		certID := soroban.ScValToInt64(fields["certificate_id"])
		b.Status = "Finalized"
		b.ClaimBondHeld = 0
		b.FinalOutcome = &outcome
		b.CertificateID = &certID
		if votes, vErr := idx.store.GetVotes(ctx, bountyID); vErr == nil {
			for _, v := range votes {
				_ = idx.store.IncrementReviewerStats(ctx, v.Reviewer, v.Verdict == outcome)
			}
		}
		return idx.store.UpsertBounty(ctx, *b)

	case "submission_rejected":
		if len(topics) < 2 {
			return nil
		}
		bountyID := soroban.ScValToInt64(topics[1])
		if votes, vErr := idx.store.GetVotes(ctx, bountyID); vErr == nil {
			for _, v := range votes {
				_ = idx.store.IncrementReviewerStats(ctx, v.Reviewer, v.Verdict == "Inconclusive")
			}
		}
		_ = idx.store.ClearVotes(ctx, bountyID)
		b, err := idx.store.GetBounty(ctx, bountyID)
		if err != nil {
			return err
		}
		b.ClaimBondHeld = 0
		b.Claimant = nil
		b.ClaimExpiresAt = 0
		b.ReportHash = nil
		b.ReportURI = nil
		b.ReviewExpiresAt = 0
		b.ReproducedVotes = 0
		b.FailedVotes = 0
		b.InconclusiveVotes = 0
		if soroban.ScValToBool(fields["reopened"]) {
			b.Status = "Open"
		} else {
			b.Status = "Expired"
		}
		return idx.store.UpsertBounty(ctx, *b)

	case "bounty_expired":
		if len(topics) < 2 {
			return nil
		}
		b, err := idx.store.GetBounty(ctx, soroban.ScValToInt64(topics[1]))
		if err != nil {
			return err
		}
		b.Status = "Expired"
		b.ClaimBondHeld = 0
		b.Claimant = nil
		b.ClaimExpiresAt = 0
		b.ReviewExpiresAt = 0
		return idx.store.UpsertBounty(ctx, *b)

	case "certificate_minted":
		if len(topics) < 3 {
			return nil
		}
		certID := soroban.ScValToInt64(topics[1])
		bountyID := soroban.ScValToInt64(topics[2])
		var targetURI, reportHash, reportURI string
		if b, err := idx.store.GetBounty(ctx, bountyID); err == nil {
			targetURI = b.RubricURI
			if b.ReportHash != nil {
				reportHash = *b.ReportHash
			}
			if b.ReportURI != nil {
				reportURI = *b.ReportURI
			}
		}
		return idx.store.UpsertCertificate(ctx, models.Certificate{
			CertID:       certID,
			BountyID:     bountyID,
			ArtifactHash: soroban.ScValToString(fields["artifact_hash"]),
			TargetURI:    targetURI,
			ReportHash:   reportHash,
			ReportURI:    reportURI,
			Domain:       soroban.ScValToString(fields["domain"]),
			Replicator:   soroban.ScValToString(fields["replicator"]),
			Outcome:      soroban.DecodeVerdictOutcome(fields["outcome"]),
			QuorumVotes:  int32(soroban.ScValToInt64(fields["quorum_votes"])),
			IssuedAt:     ts,
			Disputed:     false,
		})

	case "certificate_disputed":
		if len(topics) < 2 {
			return nil
		}
		return idx.store.SetCertificateDisputed(ctx, soroban.ScValToInt64(topics[1]), soroban.ScValToBool(fields["disputed"]))

	case "challenge_opened":
		if len(topics) < 3 {
			return nil
		}
		return idx.store.UpsertChallenge(ctx, models.CertificateChallenge{
			ChallengeID:  soroban.ScValToInt64(topics[1]),
			CertID:       soroban.ScValToInt64(topics[2]),
			Challenger:   soroban.ScValToString(fields["challenger"]),
			EvidenceHash: soroban.ScValToString(fields["evidence_hash"]),
			EvidenceURI:  soroban.ScValToString(fields["evidence_uri"]),
			OpenedAt:     ts,
			Status:       "Open",
			BondAmount:   soroban.ScValToInt64(fields["bond_amount"]),
		})

	case "challenge_resolved":
		if len(topics) < 3 {
			return nil
		}
		return idx.store.ResolveChallenge(ctx,
			soroban.ScValToInt64(topics[1]),
			soroban.ScValToBool(fields["upheld"]),
			soroban.ScValToString(fields["resolver"]),
			ts,
		)

	case "challenge_bond_settled":
		if len(topics) < 2 {
			return nil
		}
		return idx.store.SettleChallengeBond(ctx,
			soroban.ScValToInt64(topics[1]),
			soroban.ScValToString(fields["recipient"]),
		)
	}

	return nil
}

// cursorLedger extracts the ledger from a getEvents cursor ("<toid>-<index>", where the
// TOID's high 32 bits are the ledger sequence).
func cursorLedger(cursor string) (uint64, bool) {
	toid, _, found := strings.Cut(cursor, "-")
	if !found || toid == "" {
		return 0, false
	}
	n, err := strconv.ParseUint(toid, 10, 64)
	if err != nil {
		return 0, false
	}
	return n >> 32, true
}

// parseLedgerClosedAt converts the RPC ledgerClosedAt (RFC 3339) to Unix seconds, or 0 if absent.
func parseLedgerClosedAt(raw string) int64 {
	if raw == "" {
		return 0
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return 0
	}
	return t.Unix()
}
