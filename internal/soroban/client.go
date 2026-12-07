package soroban

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/Labquorum/labquorum-indexer/internal/models"
)

type RPCClient struct {
	endpoint    string
	httpClient  *http.Client
	maxRetries  int
	baseBackoff time.Duration
}

func NewRPCClient(endpoint string) *RPCClient {
	return &RPCClient{
		endpoint:    endpoint,
		httpClient:  &http.Client{Timeout: 15 * time.Second},
		maxRetries:  3,
		baseBackoff: 150 * time.Millisecond,
	}
}

func (c *RPCClient) SetRetryConfig(maxRetries int, baseBackoff time.Duration) {
	c.maxRetries = maxRetries
	c.baseBackoff = baseBackoff
}

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int    `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int             `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *rpcError       `json:"error"`
}

type LatestLedgerResult struct {
	Sequence uint64 `json:"sequence"`
}

type EventFilter struct {
	Type        string   `json:"type,omitempty"`
	ContractIDs []string `json:"contractIds,omitempty"`
}

type GetEventsParams struct {
	StartLedger uint64        `json:"startLedger,omitempty"`
	Filters     []EventFilter `json:"filters,omitempty"`
	Pagination  *Pagination   `json:"pagination,omitempty"`
}

type Pagination struct {
	Cursor string `json:"cursor,omitempty"`
	Limit  int    `json:"limit,omitempty"`
}

type RawEvent struct {
	Type       string   `json:"type"`
	Ledger     uint64   `json:"ledger"`
	LedgerAt   string   `json:"ledgerClosedAt"`
	ContractID string   `json:"contractId"`
	ID         string   `json:"id"`
	Topic      []string `json:"topic"`
	Value      string   `json:"value"`
}

type GetEventsResult struct {
	LatestLedger uint64     `json:"latestLedger"`
	Cursor       string     `json:"cursor"`
	Events       []RawEvent `json:"events"`
}

func (c *RPCClient) call(ctx context.Context, method string, params any, out any) error {
	body, err := json.Marshal(rpcRequest{
		JSONRPC: "2.0",
		ID:      1,
		Method:  method,
		Params:  params,
	})
	if err != nil {
		return fmt.Errorf("marshal rpc request: %w", err)
	}

	var lastErr error
	attempts := c.maxRetries + 1
	if attempts < 1 {
		attempts = 1
	}

	for attempt := 0; attempt < attempts; attempt++ {
		retryable, callErr := c.doOnce(ctx, body, method, out)
		if callErr == nil {
			return nil
		}
		lastErr = callErr
		if !retryable || attempt == attempts-1 || ctx.Err() != nil {
			break
		}
		wait := c.baseBackoff << attempt
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	return lastErr
}

func (c *RPCClient) doOnce(ctx context.Context, body []byte, method string, out any) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return false, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return ctx.Err() == nil, fmt.Errorf("rpc call %s: %w", method, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return false, fmt.Errorf("read rpc response: %w", err)
	}
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
		return true, fmt.Errorf("rpc status %d: %s", resp.StatusCode, string(raw))
	}
	if resp.StatusCode >= 400 {
		return false, fmt.Errorf("rpc status %d: %s", resp.StatusCode, string(raw))
	}

	var parsed rpcResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return false, fmt.Errorf("decode rpc envelope: %w", err)
	}
	if parsed.Error != nil {
		return false, fmt.Errorf("rpc error %d: %s", parsed.Error.Code, parsed.Error.Message)
	}
	if out != nil {
		if err := json.Unmarshal(parsed.Result, out); err != nil {
			return false, fmt.Errorf("decode rpc result: %w", err)
		}
	}
	return false, nil
}

func (c *RPCClient) GetLatestLedger(ctx context.Context) (uint64, error) {
	var res LatestLedgerResult
	if err := c.call(ctx, "getLatestLedger", nil, &res); err != nil {
		return 0, err
	}
	return res.Sequence, nil
}

// Health is the subset of getHealth the indexer uses.
type Health struct {
	Status       string `json:"status"`
	LatestLedger uint64 `json:"latestLedger"`
	OldestLedger uint64 `json:"oldestLedger"`
}

func (c *RPCClient) GetHealth(ctx context.Context) (*Health, error) {
	var res Health
	if err := c.call(ctx, "getHealth", nil, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (c *RPCClient) GetEvents(ctx context.Context, params GetEventsParams) (*GetEventsResult, error) {
	var res GetEventsResult
	if err := c.call(ctx, "getEvents", params, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func DecodeScValBase64(b64 string) (xdr.ScVal, error) {
	var val xdr.ScVal
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return val, fmt.Errorf("base64 decode: %w", err)
	}
	if err := val.UnmarshalBinary(raw); err != nil {
		return val, fmt.Errorf("xdr unmarshal: %w", err)
	}
	return val, nil
}

func ScValToString(val xdr.ScVal) string {
	switch val.Type {
	case xdr.ScValTypeScvSymbol:
		if val.Sym != nil {
			return string(*val.Sym)
		}
	case xdr.ScValTypeScvString:
		if val.Str != nil {
			return string(*val.Str)
		}
	case xdr.ScValTypeScvBytes:
		if val.Bytes != nil {
			return hex.EncodeToString(*val.Bytes)
		}
	case xdr.ScValTypeScvAddress:
		if val.Address != nil {
			if s, err := val.Address.String(); err == nil {
				return s
			}
		}
	case xdr.ScValTypeScvVec:
		if val.Vec != nil && *val.Vec != nil && len(**val.Vec) > 0 {
			return ScValToString((**val.Vec)[0])
		}
	case xdr.ScValTypeScvU32:
		if val.U32 != nil {
			return strconv.FormatUint(uint64(*val.U32), 10)
		}
	}
	return ""
}

func ScValToInt64(val xdr.ScVal) int64 {
	switch val.Type {
	case xdr.ScValTypeScvU64:
		if val.U64 != nil {
			return int64(*val.U64)
		}
	case xdr.ScValTypeScvI64:
		if val.I64 != nil {
			return int64(*val.I64)
		}
	case xdr.ScValTypeScvU32:
		if val.U32 != nil {
			return int64(*val.U32)
		}
	case xdr.ScValTypeScvI32:
		if val.I32 != nil {
			return int64(*val.I32)
		}
	case xdr.ScValTypeScvI128:
		if val.I128 != nil {
			return int64(val.I128.Lo)
		}
	case xdr.ScValTypeScvTimepoint:
		if val.Timepoint != nil {
			return int64(*val.Timepoint)
		}
	}
	return 0
}

func ScValToBool(val xdr.ScVal) bool {
	if val.Type == xdr.ScValTypeScvBool && val.B != nil {
		return *val.B
	}
	return false
}

func ScValMapToGo(val xdr.ScVal) map[string]xdr.ScVal {
	out := make(map[string]xdr.ScVal)
	if val.Type != xdr.ScValTypeScvMap || val.Map == nil || *val.Map == nil {
		return out
	}
	for _, entry := range **val.Map {
		k := ScValToString(entry.Key)
		if k != "" {
			out[k] = entry.Val
		}
	}
	return out
}

func DecodeVerdictOutcome(val xdr.ScVal) string {
	s := ScValToString(val)
	switch s {
	case "Reproduced", "1":
		return "Reproduced"
	case "FailedToReproduce", "2":
		return "FailedToReproduce"
	case "Inconclusive", "3":
		return "Inconclusive"
	default:
		return s
	}
}

type simulateTxResult struct {
	Error   string `json:"error"`
	Results []struct {
		XDR string `json:"xdr"`
	} `json:"results"`
}

func (c *RPCClient) SimulateReadOnly(ctx context.Context, contractID string, method string, args ...xdr.ScVal) (xdr.ScVal, error) {
	var zero xdr.ScVal
	rawID, err := strkey.Decode(strkey.VersionByteContract, contractID)
	if err != nil {
		return zero, fmt.Errorf("decode contract id %s: %w", contractID, err)
	}
	var cid xdr.ContractId
	copy(cid[:], rawID)

	srcRaw, err := strkey.Decode(strkey.VersionByteAccountID, "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF")
	if err != nil {
		return zero, err
	}
	var srcKey xdr.Uint256
	copy(srcKey[:], srcRaw)
	srcAccount := xdr.MuxedAccount{
		Type:    xdr.CryptoKeyTypeKeyTypeEd25519,
		Ed25519: &srcKey,
	}

	op := xdr.Operation{
		Body: xdr.OperationBody{
			Type: xdr.OperationTypeInvokeHostFunction,
			InvokeHostFunctionOp: &xdr.InvokeHostFunctionOp{
				HostFunction: xdr.HostFunction{
					Type: xdr.HostFunctionTypeHostFunctionTypeInvokeContract,
					InvokeContract: &xdr.InvokeContractArgs{
						ContractAddress: xdr.ScAddress{
							Type:       xdr.ScAddressTypeScAddressTypeContract,
							ContractId: &cid,
						},
						FunctionName: xdr.ScSymbol(method),
						Args:         args,
					},
				},
			},
		},
	}

	env := xdr.TransactionEnvelope{
		Type: xdr.EnvelopeTypeEnvelopeTypeTx,
		V1: &xdr.TransactionV1Envelope{
			Tx: xdr.Transaction{
				SourceAccount: srcAccount,
				Fee:           100,
				SeqNum:        1,
				Cond:          xdr.Preconditions{Type: xdr.PreconditionTypePrecondNone},
				Operations:    []xdr.Operation{op},
			},
		},
	}

	b64, err := xdr.MarshalBase64(env)
	if err != nil {
		return zero, fmt.Errorf("marshal tx envelope: %w", err)
	}

	var res simulateTxResult
	if err := c.call(ctx, "simulateTransaction", map[string]string{"transaction": b64}, &res); err != nil {
		return zero, err
	}
	if res.Error != "" {
		return zero, fmt.Errorf("simulate %s error: %s", method, res.Error)
	}
	if len(res.Results) == 0 || res.Results[0].XDR == "" {
		return zero, fmt.Errorf("simulate %s returned empty result", method)
	}
	return DecodeScValBase64(res.Results[0].XDR)
}

func DecodeBountyScVal(val xdr.ScVal) (*models.Bounty, error) {
	if val.Type != xdr.ScValTypeScvMap || val.Map == nil || *val.Map == nil {
		return nil, fmt.Errorf("expected ScvMap for Bounty, got %v", val.Type)
	}
	fields := ScValMapToGo(val)
	b := &models.Bounty{
		ID:                ScValToInt64(fields["id"]),
		Sponsor:           ScValToString(fields["sponsor"]),
		Title:             ScValToString(fields["title"]),
		ArtifactHash:      ScValToString(fields["artifact_hash"]),
		RubricURI:         ScValToString(fields["rubric_uri"]),
		Domain:            ScValToString(fields["domain"]),
		RewardAmount:      ScValToInt64(fields["reward_amount"]),
		ReviewerPool:      ScValToInt64(fields["reviewer_pool"]),
		RequiredQuorum:    int32(ScValToInt64(fields["required_quorum"])),
		ClaimDeadline:     ScValToInt64(fields["claim_deadline"]),
		Status:            ScValToString(fields["status"]),
		ClaimBondHeld:     ScValToInt64(fields["claim_bond_held"]),
		ClaimExpiresAt:    ScValToInt64(fields["claim_expires_at"]),
		ReviewExpiresAt:   ScValToInt64(fields["review_expires_at"]),
		ReproducedVotes:   int32(ScValToInt64(fields["reproduced_votes"])),
		FailedVotes:       int32(ScValToInt64(fields["failed_votes"])),
		InconclusiveVotes: int32(ScValToInt64(fields["inconclusive_votes"])),
		CreatedAt:         ScValToInt64(fields["created_at"]),
	}
	if c := ScValToString(fields["claimant"]); c != "" {
		b.Claimant = &c
	}
	if rh := ScValToString(fields["report_hash"]); rh != "" {
		b.ReportHash = &rh
	}
	if ru := ScValToString(fields["report_uri"]); ru != "" {
		b.ReportURI = &ru
	}
	if fo := DecodeVerdictOutcome(fields["final_outcome"]); fo != "" && fo != "Pending" {
		b.FinalOutcome = &fo
	}
	if cert, ok := fields["certificate_id"]; ok && cert.Type != xdr.ScValTypeScvVoid {
		id := ScValToInt64(cert)
		if id > 0 {
			b.CertificateID = &id
		}
	}
	return b, nil
}

func DecodeCertificateScVal(val xdr.ScVal) (*models.Certificate, error) {
	if val.Type != xdr.ScValTypeScvMap || val.Map == nil || *val.Map == nil {
		return nil, fmt.Errorf("expected ScvMap for Certificate, got %v", val.Type)
	}
	fields := ScValMapToGo(val)
	return &models.Certificate{
		CertID:       ScValToInt64(fields["cert_id"]),
		BountyID:     ScValToInt64(fields["bounty_id"]),
		ArtifactHash: ScValToString(fields["artifact_hash"]),
		TargetURI:    ScValToString(fields["target_uri"]),
		ReportHash:   ScValToString(fields["report_hash"]),
		ReportURI:    ScValToString(fields["report_uri"]),
		Domain:       ScValToString(fields["domain"]),
		Replicator:   ScValToString(fields["replicator"]),
		Outcome:      DecodeVerdictOutcome(fields["outcome"]),
		QuorumVotes:  int32(ScValToInt64(fields["quorum_votes"])),
		IssuedAt:     ScValToInt64(fields["issued_at"]),
		Disputed:     ScValToBool(fields["disputed"]),
	}, nil
}

// DecodeChallengeScVal decodes a replication_registry CertificateChallenge struct.
// Bond fields are not part of the struct and are left zero.
func DecodeChallengeScVal(val xdr.ScVal) (*models.CertificateChallenge, error) {
	if val.Type != xdr.ScValTypeScvMap || val.Map == nil || *val.Map == nil {
		return nil, fmt.Errorf("expected ScvMap for CertificateChallenge, got %v", val.Type)
	}
	fields := ScValMapToGo(val)
	c := &models.CertificateChallenge{
		ChallengeID:  ScValToInt64(fields["challenge_id"]),
		CertID:       ScValToInt64(fields["cert_id"]),
		Challenger:   ScValToString(fields["challenger"]),
		EvidenceHash: ScValToString(fields["evidence_hash"]),
		EvidenceURI:  ScValToString(fields["evidence_uri"]),
		OpenedAt:     ScValToInt64(fields["opened_at"]),
		Status:       ScValToString(fields["status"]),
		ResolvedAt:   ScValToInt64(fields["resolved_at"]),
	}
	if r := ScValToString(fields["resolver"]); r != "" {
		c.Resolver = &r
	}
	return c, nil
}

func DecodeVoteScVal(bountyID int64, val xdr.ScVal) (*models.VerdictVote, error) {
	if val.Type != xdr.ScValTypeScvMap || val.Map == nil || *val.Map == nil {
		return nil, fmt.Errorf("expected ScvMap for VoteRecord, got %v", val.Type)
	}
	fields := ScValMapToGo(val)
	return &models.VerdictVote{
		BountyID:  bountyID,
		Reviewer:  ScValToString(fields["reviewer"]),
		Verdict:   DecodeVerdictOutcome(fields["verdict"]),
		NotesHash: ScValToString(fields["notes_hash"]),
		CastAt:    ScValToInt64(fields["cast_at"]),
	}, nil
}
