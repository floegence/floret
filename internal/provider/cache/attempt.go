package cache

import "github.com/floegence/floret/v7/internal/providertransport"

// AttemptEvidence extends the terminal response. Prepared candidates remain
// exclusively on the compaction decision. Absent evidence is never reconstructed.
type AttemptEvidence struct {
	OperationID       string                       `json:"operation_id,omitempty"`
	CompactionID      string                       `json:"compaction_id,omitempty"`
	Generation        int                          `json:"generation,omitempty"`
	Role              string                       `json:"role"`
	Step              int                          `json:"step"`
	LogicalRequestID  string                       `json:"logical_request_id"`
	Attempt           int                          `json:"attempt"`
	Outcome           string                       `json:"outcome"`
	Sends             []providertransport.Dispatch `json:"sends,omitempty"`
	Omitted           int                          `json:"omitted,omitempty"`
	CacheReadReported bool                         `json:"cache_read_reported,omitempty"`
	TotalReported     bool                         `json:"total_reported,omitempty"`
}
