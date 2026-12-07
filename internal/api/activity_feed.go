package api

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Labquorum/labquorum-indexer/internal/models"
	"github.com/Labquorum/labquorum-indexer/internal/store"
)

const activityFeedSize = 50

// feedLink returns an absolute URL for a feed entry: the web app page when
// PUBLIC_APP_URL is configured, otherwise the indexer API resource on this host.
func (s *Server) feedLink(r *http.Request, appPath, apiPath string) string {
	if s.cfg.PublicAppURL != "" {
		return s.cfg.PublicAppURL + appPath
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if s.cfg.TrustProxyHeaders {
		if p := r.Header.Get("X-Forwarded-Proto"); p == "http" || p == "https" {
			scheme = p
		}
	}
	return scheme + "://" + r.Host + apiPath
}

// activityLinks maps an event to the web page and API resource that best describe it.
func activityLinks(e models.ActivityEvent) (appPath, apiPath string) {
	switch {
	case strings.HasPrefix(e.Kind, "challenge_") && e.ChallengeID != nil && e.CertID != nil:
		return fmt.Sprintf("/challenges?cert=%d", *e.CertID), fmt.Sprintf("/api/v1/challenges/%d", *e.ChallengeID)
	case strings.HasPrefix(e.Kind, "certificate_") && e.CertID != nil:
		return fmt.Sprintf("/certificates/%d", *e.CertID), fmt.Sprintf("/api/v1/certificates/%d", *e.CertID)
	case e.BountyID != nil:
		return fmt.Sprintf("/bounties/%d", *e.BountyID), fmt.Sprintf("/api/v1/bounties/%d", *e.BountyID)
	case e.Kind == "steward_updated":
		return "/steward", "/api/v1/stewards"
	case strings.HasPrefix(e.Kind, "reviewer_") && e.Actor != "":
		return "/reviewers/" + url.PathEscape(e.Actor), "/api/v1/reviewers/" + url.PathEscape(e.Actor)
	case e.Actor != "":
		return "/replicators/" + url.PathEscape(e.Actor), "/api/v1/replicators/" + url.PathEscape(e.Actor)
	default:
		return "/", "/api/v1/activity"
	}
}

func shortAddress(addr string) string {
	if len(addr) <= 12 {
		return addr
	}
	return addr[:6] + "…" + addr[len(addr)-4:]
}

func formatUSDC(stroops int64) string {
	return fmt.Sprintf("%d.%02d USDC", stroops/10_000_000, (stroops%10_000_000)/100_000)
}

// describeActivity renders a plain-language sentence for an activity event.
func describeActivity(e models.ActivityEvent) string {
	text := activitySentence(e)
	if text == "" {
		return text
	}
	return strings.ToUpper(text[:1]) + text[1:]
}

func activitySentence(e models.ActivityEvent) string {
	who := "Someone"
	if e.Actor != "" {
		who = shortAddress(e.Actor)
	}
	bounty := "a bounty"
	if e.BountyID != nil {
		bounty = fmt.Sprintf("bounty #%d", *e.BountyID)
	}
	cert := "a certificate"
	if e.CertID != nil {
		cert = fmt.Sprintf("certificate #%d", *e.CertID)
	}
	challenge := "a challenge"
	if e.ChallengeID != nil {
		challenge = fmt.Sprintf("challenge #%d", *e.ChallengeID)
	}
	or := func(v, fallback string) string {
		if v == "" {
			return fallback
		}
		return v
	}
	switch e.Kind {
	case "bounty_created":
		return fmt.Sprintf("%s posted %s with a %s reward", who, bounty, formatUSDC(e.Amount))
	case "bounty_topped_up":
		return fmt.Sprintf("%s added %s to the reward on %s", who, formatUSDC(e.Amount), bounty)
	case "bounty_pool_topped_up":
		return fmt.Sprintf("%s added %s to the reviewer pool on %s", who, formatUSDC(e.Amount), bounty)
	case "bounty_deadline_extended":
		return "Claim deadline extended on " + bounty
	case "bounty_cancelled":
		return "Cancelled " + bounty
	case "bounty_expired":
		return bounty + " expired unclaimed"
	case "bounty_claimed":
		return fmt.Sprintf("%s claimed %s, bonding %s", who, bounty, formatUSDC(e.Amount))
	case "claim_slashed":
		return fmt.Sprintf("%s lost a %s claim bond on %s", who, formatUSDC(e.Amount), bounty)
	case "replication_submitted":
		return fmt.Sprintf("%s submitted a replication report for %s", who, bounty)
	case "submission_rejected":
		if e.Detail == "reopened" {
			return "Submission on " + bounty + " was rejected and the bounty reopened"
		}
		return "Submission on " + bounty + " was rejected"
	case "verdict_committed":
		return fmt.Sprintf("%s committed a sealed verdict on %s", who, bounty)
	case "verdict_cast":
		return fmt.Sprintf("%s voted %s on %s", who, or(e.Detail, "a verdict"), bounty)
	case "bounty_finalized":
		return fmt.Sprintf("%s finalized as %s", bounty, or(e.Detail, "settled"))
	case "certificate_minted":
		return fmt.Sprintf("%s issued to %s (%s)", cert, who, or(e.Detail, "outcome recorded"))
	case "certificate_disputed":
		return cert + " flagged as disputed"
	case "challenge_opened":
		if e.Amount > 0 {
			return fmt.Sprintf("%s opened %s against %s, bonding %s", who, challenge, cert, formatUSDC(e.Amount))
		}
		return fmt.Sprintf("%s opened %s against %s", who, challenge, cert)
	case "challenge_bond_settled":
		if e.Detail == "refunded" {
			return fmt.Sprintf("%s bond of %s refunded to %s", challenge, formatUSDC(e.Amount), who)
		}
		return fmt.Sprintf("%s bond of %s paid to replicator %s", challenge, formatUSDC(e.Amount), who)
	case "challenge_bond_updated":
		if e.Amount == 0 {
			return "Challenge bond removed"
		}
		return "Challenge bond set to " + formatUSDC(e.Amount)
	case "challenge_resolved":
		return fmt.Sprintf("%s on %s was %s", challenge, cert, strings.ToLower(or(e.Detail, "resolved")))
	case "reviewer_registered":
		return fmt.Sprintf("%s joined the %s reviewer pool", who, or(e.Domain, "protocol"))
	case "reviewer_status_updated":
		return fmt.Sprintf("%s was marked %s", who, or(e.Detail, "updated"))
	case "reviewer_affiliation_updated":
		return who + " updated their affiliation"
	case "steward_updated":
		if e.Actor == "" {
			return "Steward for " + e.Domain + " was removed"
		}
		return fmt.Sprintf("%s became steward of %s", who, e.Domain)
	default:
		return e.Kind
	}
}

func activityFeedTitle(f store.ActivityFilter) string {
	parts := []string{}
	if f.BountyID > 0 {
		parts = append(parts, fmt.Sprintf("bounty #%d", f.BountyID))
	}
	if f.CertID > 0 {
		parts = append(parts, fmt.Sprintf("certificate #%d", f.CertID))
	}
	if f.Actor != "" {
		parts = append(parts, shortAddress(f.Actor))
	}
	if f.Kind != "" {
		parts = append(parts, f.Kind)
	}
	if len(parts) == 0 {
		return "LabQuorum protocol activity"
	}
	return "LabQuorum activity: " + strings.Join(parts, ", ")
}

// handleActivityFeedXML serves the activity timeline as an Atom feed, with the same filters as /api/v1/activity.
func (s *Server) handleActivityFeedXML(w http.ResponseWriter, r *http.Request) {
	filter, ok := s.parseActivityFilter(w, r)
	if !ok {
		return
	}
	filter.Limit = activityFeedSize
	events, _, err := s.store.ListActivity(r.Context(), filter)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load activity feed")
		return
	}

	updated := time.Now().UTC().Format(time.RFC3339)
	entries := make([]atomEntry, 0, len(events))
	for i, e := range events {
		ts := updated
		if e.At > 0 {
			ts = time.Unix(e.At, 0).UTC().Format(time.RFC3339)
		}
		if i == 0 {
			updated = ts
		}
		appPath, apiPath := activityLinks(e)
		summary := fmt.Sprintf("Ledger %d · %s", e.Ledger, e.Kind)
		if e.Domain != "" {
			summary += " · " + e.Domain
		}
		if e.Actor != "" {
			summary += " · " + e.Actor
		}
		entries = append(entries, atomEntry{
			Title:   describeActivity(e),
			ID:      "urn:labquorum:event:" + e.ID,
			Updated: ts,
			Link:    atomLink{Href: s.feedLink(r, appPath, apiPath)},
			Summary: summary,
		})
	}

	feed := atomFeed{
		Xmlns:   "http://www.w3.org/2005/Atom",
		Title:   activityFeedTitle(filter),
		ID:      "urn:labquorum:activity:" + r.URL.RawQuery,
		Updated: updated,
		Entries: entries,
	}
	w.Header().Set("Content-Type", "application/atom+xml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_ = xml.NewEncoder(w).Encode(feed)
}
