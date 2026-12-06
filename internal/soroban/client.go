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

	"github.com/stellar/go-stellar-sdk/xdr"
)

type RPCClient struct {
	endpoint   string
	httpClient *http.Client
}

func NewRPCClient(endpoint string) *RPCClient {
	return &RPCClient{
		endpoint:   endpoint,
		httpClient: &http.Client{Timeout: 15 * time.Second},
	}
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
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("rpc call %s: %w", method, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("read rpc response: %w", err)
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("rpc status %d: %s", resp.StatusCode, string(raw))
	}

	var parsed rpcResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return fmt.Errorf("decode rpc envelope: %w", err)
	}
	if parsed.Error != nil {
		return fmt.Errorf("rpc error %d: %s", parsed.Error.Code, parsed.Error.Message)
	}
	if out != nil {
		if err := json.Unmarshal(parsed.Result, out); err != nil {
			return fmt.Errorf("decode rpc result: %w", err)
		}
	}
	return nil
}

func (c *RPCClient) GetLatestLedger(ctx context.Context) (uint64, error) {
	var res LatestLedgerResult
	if err := c.call(ctx, "getLatestLedger", nil, &res); err != nil {
		return 0, err
	}
	return res.Sequence, nil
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
