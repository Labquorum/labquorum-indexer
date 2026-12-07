package indexer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/Labquorum/labquorum-indexer/internal/models"
	"github.com/Labquorum/labquorum-indexer/internal/soroban"
)

// recordActivity flattens a known contract event into an ActivityEvent.
// Unknown event names are ignored. It runs after applyState, so bounty and
// certificate rows already reflect the event when they are read for context.
func (idx *Indexer) recordActivity(ctx context.Context, meta EventMeta, ts int64, topics []xdr.ScVal, value xdr.ScVal) error {
	name := soroban.ScValToString(topics[0])
	fields := soroban.ScValMapToGo(value)
	a, ok := activityFromEvent(name, topics, fields)
	if !ok {
		return nil
	}
	a.ID = meta.ID
	if a.ID == "" {
		a.ID = syntheticEventID(meta.Ledger, topics, value)
	}
	a.Ledger = int64(meta.Ledger)
	a.At = ts
	a.Contract = meta.Contract

	// Fill in context the event itself does not carry.
	if a.BountyID != nil && (a.Domain == "" || a.Actor == "") {
		if b, err := idx.store.GetBounty(ctx, *a.BountyID); err == nil {
			if a.Domain == "" {
				a.Domain = b.Domain
			}
			if a.Actor == "" {
				switch name {
				case "replication_submitted", "submission_rejected", "claim_slashed":
					if b.Claimant != nil {
						a.Actor = *b.Claimant
					}
				case "bounty_cancelled", "bounty_topped_up", "bounty_pool_topped_up", "bounty_deadline_extended":
					a.Actor = b.Sponsor
				}
			}
		}
	}
	if a.CertID != nil && a.Domain == "" {
		if c, err := idx.store.GetCertificate(ctx, *a.CertID); err == nil {
			a.Domain = c.Domain
			if a.BountyID == nil {
				bountyID := c.BountyID
				a.BountyID = &bountyID
			}
		}
	}
	return idx.store.RecordActivity(ctx, a)
}

func activityFromEvent(name string, topics []xdr.ScVal, fields map[string]xdr.ScVal) (models.ActivityEvent, bool) {
	a := models.ActivityEvent{Kind: name}
	topicInt := func(i int) *int64 {
		if len(topics) <= i {
			return nil
		}
		v := soroban.ScValToInt64(topics[i])
		return &v
	}
	topicStr := func(i int) string {
		if len(topics) <= i {
			return ""
		}
		return soroban.ScValToString(topics[i])
	}
	field := func(k string) string { return soroban.ScValToString(fields[k]) }
	fieldInt := func(k string) int64 { return soroban.ScValToInt64(fields[k]) }

	switch name {
	case "reviewer_registered":
		a.Actor, a.Domain = topicStr(1), topicStr(2)
	case "reviewer_status_updated":
		a.Actor = topicStr(1)
		a.Detail = "inactive"
		if soroban.ScValToBool(fields["active"]) {
			a.Detail = "active"
		}
	case "reviewer_affiliation_updated":
		a.Actor = topicStr(1)
	case "steward_updated":
		a.Domain, a.Actor = topicStr(1), field("steward")
	case "bounty_created":
		a.BountyID, a.Actor = topicInt(1), topicStr(2)
		a.Domain, a.Amount = field("domain"), fieldInt("reward_amount")
	case "bounty_topped_up":
		a.BountyID, a.Amount = topicInt(1), fieldInt("additional_amount")
	case "bounty_pool_topped_up":
		a.BountyID, a.Amount = topicInt(1), fieldInt("pool_added")
	case "bounty_deadline_extended", "bounty_cancelled", "bounty_expired", "replication_submitted":
		a.BountyID = topicInt(1)
	case "bounty_claimed":
		a.BountyID, a.Actor, a.Amount = topicInt(1), topicStr(2), fieldInt("bond_amount")
	case "claim_slashed":
		a.BountyID, a.Amount = topicInt(1), fieldInt("forfeited_bond")
		if soroban.ScValToBool(fields["expired_bounty"]) {
			a.Detail = "expired"
		}
	case "submission_rejected":
		a.BountyID = topicInt(1)
		if soroban.ScValToBool(fields["reopened"]) {
			a.Detail = "reopened"
		}
	case "verdict_committed":
		a.BountyID, a.Actor = topicInt(1), topicStr(2)
	case "verdict_cast":
		a.BountyID, a.Actor = topicInt(1), topicStr(2)
		a.Detail = soroban.DecodeVerdictOutcome(fields["verdict"])
	case "bounty_finalized":
		a.BountyID = topicInt(1)
		a.Detail = soroban.DecodeVerdictOutcome(fields["outcome"])
		if certID := fieldInt("certificate_id"); certID > 0 {
			a.CertID = &certID
		}
	case "certificate_minted":
		a.CertID, a.BountyID = topicInt(1), topicInt(2)
		a.Actor, a.Domain = field("replicator"), field("domain")
		a.Detail = soroban.DecodeVerdictOutcome(fields["outcome"])
	case "certificate_disputed":
		a.CertID = topicInt(1)
		if soroban.ScValToBool(fields["disputed"]) {
			a.Detail = "disputed"
		}
	case "challenge_opened":
		a.ChallengeID, a.CertID, a.Actor = topicInt(1), topicInt(2), field("challenger")
		a.Amount = fieldInt("bond_amount")
	case "challenge_bond_settled":
		a.ChallengeID, a.CertID, a.Actor = topicInt(1), topicInt(2), field("recipient")
		a.Amount = fieldInt("amount")
		a.Detail = "paid_to_replicator"
		if soroban.ScValToBool(fields["refunded"]) {
			a.Detail = "refunded"
		}
	case "challenge_bond_updated":
		a.Amount = fieldInt("amount")
	case "challenge_resolved":
		a.ChallengeID, a.CertID, a.Actor = topicInt(1), topicInt(2), field("resolver")
		a.Detail = "Rejected"
		if soroban.ScValToBool(fields["upheld"]) {
			a.Detail = "Upheld"
		}
	default:
		return a, false
	}
	return a, true
}

// syntheticEventID builds a stable id for events that arrive without an RPC id,
// so replaying the same event does not create a duplicate row.
func syntheticEventID(ledger uint64, topics []xdr.ScVal, value xdr.ScVal) string {
	h := sha256.New()
	for _, t := range topics {
		if b, err := t.MarshalBinary(); err == nil {
			h.Write(b)
		}
	}
	if b, err := value.MarshalBinary(); err == nil {
		h.Write(b)
	}
	return fmt.Sprintf("%019d-%s", ledger, hex.EncodeToString(h.Sum(nil))[:16])
}
